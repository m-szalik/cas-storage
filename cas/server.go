package cas

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/m-szalik/goutils"
)

// maxLabelBody caps the body of PUT /objects/{hash}/labels/{key}, and
// maxLabelsBody that of PUT /objects/{hash}/labels.
const (
	maxLabelBody  = 4 << 10
	maxLabelsBody = 64 << 10
	// startingRetryAfter is the Retry-After (seconds) of a namespace that
	// is starting.
	startingRetryAfter = 10
)

// PutResult is the JSON returned when an object is stored.
type PutResult struct {
	Hash    string `json:"hash"`
	Size    int64  `json:"size"`
	Existed bool   `json:"existed"`
}

// DeleteResult is the JSON returned by DELETE /objects/{hash}.
type DeleteResult struct {
	Size    int64 `json:"size"`
	Deleted bool  `json:"deleted"`
}

// FindResult is the JSON returned by GET /objects?label=...
type FindResult struct {
	Hashes []string `json:"hashes"`
}

type accessCtxKey struct{}

// accessOf returns what the authenticated request's key grants.
func accessOf(r *http.Request) *access { return r.Context().Value(accessCtxKey{}).(*access) }

// storeOf returns the namespace store of the authenticated request.
func storeOf(r *http.Request) *Store { return accessOf(r).store }

// Handler builds the cas-storage HTTP router. Every route but /healthz needs
// an API key (X-API-Key or Authorization: Bearer) and works on that key's
// namespace: 401 for a missing or unknown key, 403 without the permission.
//
//	PUT    /objects        store bytes, returns {hash,size,existed}       CREATE
//	GET    /objects/{hash}  stream object (supports Range), 404 if absent  READ
//	HEAD   /objects/{hash}  existence + size                               READ
//	DELETE /objects/{hash}?unused_before=<RFC 3339>                        DELETE
//	                        remove it unless put since then (allowDelete only):
//	                        200 {size,deleted}, 404 if absent
//	GET    /objects/{hash}/labels       {key:value,...}, 404 if absent     READ
//	PUT    /objects/{hash}/labels       body = {key:value,...}: replaces   LABEL
//	                                    all labels in one commit, 204
//	PUT    /objects/{hash}/labels/{key} body = value, 204                  LABEL
//	DELETE /objects/{hash}/labels/{key} 204 (idempotent)                   LABEL
//	GET    /objects?label=k=v&label=k2  {hashes:[...]}, all must match     READ
//	GET    /list?label=..&unused_before=..&after=<hash>&limit=1000          READ
//	                        a page of objects with metadata, in hash order:
//	                        {objects:[...], next} (next: after of the next page)
//	GET    /backup?since=<token>&blobs=false                                 BACKUP
//	                        tar stream: full, or incremental since a token;
//	                        X-Backup-Token answers the next since; 410 when
//	                        the token is too old (take a full backup)
//	POST   /restore?prev=<token>&label=k=v                                  RESTORE
//	                        body = a backup (tar): applies it, syncs once,
//	                        200 {manifest,objects,new,labels,deleted};
//	                        label (repeated) is added to every object of it;
//	                        400 not a backup, 409 refused (chain, deletes,
//	                        labels of an absent object, too many labels, a
//	                        restore running)
//	GET    /status          version, uptime, the namespace's counts       STATUS
//	GET    /metrics         Prometheus metrics of the namespace and the   STATUS
//	                        instance (all namespaces: MetricsHandler)
//	GET    /healthz         liveness, no key
func Handler(auth *Auth, log *slog.Logger, allowDelete bool) http.Handler {
	mux := http.NewServeMux()
	handle := func(pattern string, perm Permission, h http.HandlerFunc) {
		_, route, _ := strings.Cut(pattern, " ")
		route = strings.Replace(route, "...}", "}", 1) // the metrics' route label
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			if rec, ok := w.(*statusRecorder); ok {
				rec.route = route
			}
			if !accessOf(r).perms[perm] {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
			// While its store is being prepared (migrated, counted), a
			// namespace answers only its status and metrics.
			if st := storeOf(r); st != nil && st.starting.Load() && perm != PermStatus {
				w.Header().Set("Retry-After", strconv.Itoa(startingRetryAfter))
				http.Error(w, "namespace starting (see GET /status), try again later", http.StatusServiceUnavailable)
				return
			}
			h(w, r)
		})
	}

	if allowDelete {
		handle("DELETE /objects/{hash}", PermDelete, func(w http.ResponseWriter, r *http.Request) {
			before, err := time.Parse(time.RFC3339, r.URL.Query().Get("unused_before"))
			if err != nil {
				http.Error(w, "unused_before (RFC 3339) required", http.StatusBadRequest)
				return
			}
			hash := r.PathValue("hash")
			size, deleted, err := storeOf(r).Delete(hash, before)
			if errors.Is(err, ErrNotFound) {
				http.NotFound(w, r)
				return
			}
			if err != nil {
				log.Error("delete object", "namespace", accessOf(r).namespace, "hash", hash, "err", err)
				http.Error(w, "delete failed", http.StatusInternalServerError)
				return
			}
			if deleted {
				log.Info("object deleted", "namespace", accessOf(r).namespace, "hash", hash, "bytes", size)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(DeleteResult{Size: size, Deleted: deleted})
		})
	}

	handle("PUT /objects", PermCreate, func(w http.ResponseWriter, r *http.Request) {
		store := storeOf(r)
		body := r.Body
		if store.MaxUploadSize > 0 {
			if r.ContentLength > store.MaxUploadSize {
				http.Error(w, "object too large", http.StatusRequestEntityTooLarge)
				return
			}
			body = http.MaxBytesReader(w, r.Body, store.MaxUploadSize)
		}
		hash, size, existed, err := store.Put(body)
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "object too large", http.StatusRequestEntityTooLarge)
			return
		}
		if backendUnavailable(w, log, "put object", accessOf(r).namespace, err) {
			return
		}
		if err != nil {
			log.Error("put object", "namespace", accessOf(r).namespace, "err", err)
			http.Error(w, "store failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Location", "/objects/"+hash)
		w.Header().Set("Content-Type", "application/json")
		if existed {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusCreated)
		}
		_ = json.NewEncoder(w).Encode(PutResult{Hash: hash, Size: size, Existed: existed})
	})

	serveObject := func(w http.ResponseWriter, r *http.Request) {
		hash := r.PathValue("hash")
		f, fi, err := storeOf(r).Open(hash)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				http.NotFound(w, r)
				return
			}
			if backendUnavailable(w, log, "open object", accessOf(r).namespace, err, "hash", hash) {
				return
			}
			log.Error("open object", "namespace", accessOf(r).namespace, "hash", hash, "err", err)
			http.Error(w, "open failed", http.StatusInternalServerError)
			return
		}
		defer goutils.CloseQuietly(f)
		// ServeContent adds Range, conditional and content sniffing for free.
		http.ServeContent(w, r, hash, fi.ModTime, f)
	}
	handle("GET /objects/{hash}", PermRead, serveObject)
	handle("HEAD /objects/{hash}", PermRead, serveObject)

	handle("GET /objects/{hash}/labels", PermRead, func(w http.ResponseWriter, r *http.Request) {
		labels, err := storeOf(r).Labels(r.PathValue("hash"))
		if labelError(w, r, log, "read labels", err) {
			return
		}
		if labels == nil {
			labels = map[string]string{}
		}
		writeJSON(w, labels)
	})

	handle("PUT /objects/{hash}/labels", PermLabel, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxLabelsBody))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				http.Error(w, "labels too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "read body failed", http.StatusBadRequest)
			return
		}
		var labels map[string]string
		if err := json.Unmarshal(body, &labels); err != nil {
			http.Error(w, "body must be a JSON object of string labels", http.StatusBadRequest)
			return
		}
		err = storeOf(r).ReplaceLabels(r.PathValue("hash"), labels)
		if labelError(w, r, log, "replace labels", err) {
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	handle("PUT /objects/{hash}/labels/{key...}", PermLabel, func(w http.ResponseWriter, r *http.Request) {
		value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxLabelBody))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				http.Error(w, "label value too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "read body failed", http.StatusBadRequest)
			return
		}
		err = storeOf(r).SetLabel(r.PathValue("hash"), r.PathValue("key"), string(value))
		if labelError(w, r, log, "set label", err) {
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	handle("DELETE /objects/{hash}/labels/{key...}", PermLabel, func(w http.ResponseWriter, r *http.Request) {
		err := storeOf(r).DeleteLabel(r.PathValue("hash"), r.PathValue("key"))
		if labelError(w, r, log, "delete label", err) {
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	handle("GET /objects", PermRead, func(w http.ResponseWriter, r *http.Request) {
		sel, ok := labelSelectors(w, r)
		if !ok {
			return
		}
		if len(sel) == 0 {
			http.Error(w, "at least one label=<key>[=<value>] required", http.StatusBadRequest)
			return
		}
		hashes, err := storeOf(r).FindByLabels(sel)
		if labelError(w, r, log, "find by labels", err) {
			return
		}
		if hashes == nil {
			hashes = []string{}
		}
		writeJSON(w, FindResult{Hashes: hashes})
	})

	handle("GET /list", PermRead, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		var o ListOptions
		var ok bool
		if o.Labels, ok = labelSelectors(w, r); !ok {
			return
		}
		if v := q.Get("unused_before"); v != "" {
			t, err := time.Parse(time.RFC3339, v)
			if err != nil {
				http.Error(w, "unused_before: want RFC 3339", http.StatusBadRequest)
				return
			}
			o.UnusedBefore = t
		}
		if o.After = q.Get("after"); o.After != "" && !ValidHash(o.After) {
			http.Error(w, "after: want an object hash", http.StatusBadRequest)
			return
		}
		if v := q.Get("limit"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > MaxListLimit {
				http.Error(w, "limit: want 1.."+strconv.Itoa(MaxListLimit), http.StatusBadRequest)
				return
			}
			o.Limit = n
		}
		page, err := storeOf(r).List(o)
		if labelError(w, r, log, "list objects", err) {
			return
		}
		writeJSON(w, page)
	})

	handle("GET /backup", PermBackup, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		blobs := q.Get("blobs") != "false"
		b, err := storeOf(r).NewBackup(q.Get("since"))
		switch {
		case errors.Is(err, ErrBadToken):
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		case errors.Is(err, ErrTokenExpired):
			http.Error(w, err.Error(), http.StatusGone)
			return
		case err != nil:
			log.Error("backup", "namespace", accessOf(r).namespace, "err", err)
			http.Error(w, "backup failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/x-tar")
		w.Header().Set("X-Backup-Token", b.Token())
		if err := b.WriteTo(r.Context(), w, accessOf(r).namespace, blobs); err != nil {
			log.Error("backup", "namespace", accessOf(r).namespace, "err", err)
			// Break the connection: a cut tar must not look complete.
			panic(http.ErrAbortHandler)
		}
		log.Info("backup written", "namespace", accessOf(r).namespace, "since", q.Get("since"), "token", b.Token())
	})

	handle("POST /restore", PermRestore, func(w http.ResponseWriter, r *http.Request) {
		ns := accessOf(r).namespace
		extra, err := queryLabels(r.URL.Query()["label"])
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		res, err := storeOf(r).RestoreWithLabels(r.Context(), r.Body, r.URL.Query().Get("prev"), allowDelete, extra)
		switch {
		case err != nil && r.Context().Err() != nil:
			log.Warn("restore cancelled", "namespace", ns, "err", err)
			return
		case errors.Is(err, ErrBadArchive):
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		case errors.Is(err, ErrRestoreRefused):
			http.Error(w, err.Error(), http.StatusConflict)
			return
		case backendUnavailable(w, log, "restore", ns, err):
			return
		case err != nil:
			log.Error("restore", "namespace", ns, "err", err)
			http.Error(w, "restore failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
		log.Info("backup restored", "namespace", ns, "kind", res.Manifest.Kind, "objects", res.Objects,
			"new", res.New, "labels", res.Labels, "deleted", res.Deleted)
		writeJSON(w, res)
	})

	handle("GET /status", PermStatus, func(w http.ResponseWriter, r *http.Request) {
		acc := accessOf(r)
		ns, err := acc.store.Status(acc.namespace, allowDelete)
		if err != nil {
			log.Error("status", "namespace", acc.namespace, "err", err)
			http.Error(w, "status failed", http.StatusInternalServerError)
			return
		}
		writeJSON(w, Status{Version: Version, Started: started,
			UptimeSeconds: int64(time.Since(started).Seconds()), Namespace: ns})
	})

	handle("GET /metrics", PermStatus, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		auth.WriteMetrics(w, accessOf(r).namespace)
	})

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if rec, ok := w.(*statusRecorder); ok {
			rec.route = "/healthz"
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	})
	root.Handle("/", withAuth(mux, auth))
	return withLogging(root, log, auth.metrics())
}

// backendUnavailable answers 503 with Retry-After when err is a backend that
// does not answer (ErrUnavailable: network, timeout, 429, 5xx; for a write,
// one without a fallback, or whose fallback failed too), and reports whether
// it did.
func backendUnavailable(w http.ResponseWriter, log *slog.Logger, op, namespace string, err error, attrs ...any) bool {
	if !errors.Is(err, ErrUnavailable) {
		return false
	}
	log.Warn(op, append([]any{"namespace", namespace, "err", err}, attrs...)...)
	// As long as new objects skip a backend that failed.
	w.Header().Set("Retry-After", strconv.Itoa(int(unavailableFor/time.Second)))
	http.Error(w, "backend unavailable, try again later", http.StatusServiceUnavailable)
	return true
}

// labelError answers err (nil: nothing) as 404, 400 or 500 and reports
// whether it did.
// labelSelectors reads the label=<key>[=<value>] parameters (none: an empty
// map); false when it answered 400.
func labelSelectors(w http.ResponseWriter, r *http.Request) (map[string]string, bool) {
	params := r.URL.Query()["label"]
	sel := make(map[string]string, len(params))
	for _, p := range params {
		k, v, _ := strings.Cut(p, "=")
		if old, dup := sel[k]; dup && old != v {
			http.Error(w, "conflicting selectors for label "+k, http.StatusBadRequest)
			return nil, false
		}
		sel[k] = v
	}
	return sel, true
}

func labelError(w http.ResponseWriter, r *http.Request, log *slog.Logger, op string, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, ErrNotFound):
		http.NotFound(w, r)
	case errors.Is(err, ErrInvalidLabel):
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		log.Error(op, "namespace", accessOf(r).namespace, "path", r.URL.Path, "err", err)
		http.Error(w, op+" failed", http.StatusInternalServerError)
	}
	return true
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// withAuth resolves the request's API key and passes its access on in the
// context; a missing or unknown key gets 401.
func withAuth(next http.Handler, auth *Auth) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-API-Key")
		if key == "" {
			if scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " "); ok && strings.EqualFold(scheme, "Bearer") {
				key = strings.TrimSpace(token)
			}
		}
		acc := auth.lookup(key)
		if acc == nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if rec, ok := w.(*statusRecorder); ok {
			rec.namespace = acc.namespace
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), accessCtxKey{}, acc)))
	})
}

// withLogging logs method, path, namespace, status and latency for each
// request and adds it to the request metrics m.
func withLogging(next http.Handler, log *slog.Logger, m *requestMetrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		m.enter(start)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		body := &countingReader{r: r.Body}
		r.Body = body
		// Deferred: a handler may abort with panic(http.ErrAbortHandler).
		defer func() {
			end := time.Now()
			m.leave(end)
			dur := end.Sub(start)
			route := rec.route
			if route == "" {
				route = "other"
			}
			m.observe(rec.namespace, route, r.Method, rec.status, body.n, rec.written, dur)
			log.Info("request",
				"method", r.Method, "path", r.URL.Path, "namespace", rec.namespace,
				"status", rec.status, "dur", dur.String(), "dur_ms", dur.Milliseconds())
		}()
		next.ServeHTTP(rec, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status    int
	namespace string
	route     string // the route pattern's path, set by the handler
	written   int64
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	n, err := s.ResponseWriter.Write(b)
	s.written += int64(n)
	return n, err
}

// ReadFrom keeps the ResponseWriter's sendfile path for file bodies.
func (s *statusRecorder) ReadFrom(r io.Reader) (int64, error) {
	n, err := io.Copy(s.ResponseWriter, r)
	s.written += n
	return n, err
}

// Unwrap lets http.ResponseController reach the ResponseWriter.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// countingReader counts the bytes read from a request body.
type countingReader struct {
	r io.ReadCloser
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (c *countingReader) Close() error { return c.r.Close() }

// queryLabels reads key=value labels of query parameters; none is nil.
func queryLabels(vals []string) (map[string]string, error) {
	if len(vals) == 0 {
		return nil, nil
	}
	m := make(map[string]string, len(vals))
	for _, kv := range vals {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			return nil, fmt.Errorf("label %q: want key=value", kv)
		}
		if _, dup := m[k]; dup {
			return nil, fmt.Errorf("label %q given twice", k)
		}
		m[k] = v
	}
	if err := CheckLabels(m); err != nil {
		return nil, err
	}
	return m, nil
}
