package cas

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics in the Prometheus text format, written by hand (a handful of
// counters, gauges and one histogram need no client library). The request
// metrics are collected by the logging middleware; the store metrics come
// from each namespace's counts when scraped.

// durationBuckets are the upper bounds, in seconds, of the request-duration
// histogram.
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// peakWindow is how far back cas_http_requests_in_flight_max_1m looks.
const peakWindow = 60

// requestMetrics are the counters of the HTTP API.
type requestMetrics struct {
	inFlight atomic.Int64

	// Peaks of inFlight: since start, and per second of the last peakWindow
	// (slot i holds second secs[i]).
	peakMu    sync.Mutex
	peakEver  int64
	peakSecs  [peakWindow]int64
	peakLevel [peakWindow]int64

	mu        sync.Mutex
	requests  map[requestKey]int64
	bytesIn   map[string]int64 // namespace -> request body bytes
	bytesOut  map[string]int64 // namespace -> response body bytes
	durations map[string]*histogram
}

type requestKey struct{ namespace, route, method, code string }

type histogram struct {
	counts []int64 // per bucket, not cumulative; the last one is +Inf
	sum    float64
	n      int64
}

func newRequestMetrics() *requestMetrics {
	return &requestMetrics{requests: map[requestKey]int64{}, bytesIn: map[string]int64{},
		bytesOut: map[string]int64{}, durations: map[string]*histogram{}}
}

// enter counts a request starting.
func (m *requestMetrics) enter(now time.Time) {
	m.peakMu.Lock()
	defer m.peakMu.Unlock()
	m.notePeak(now, m.inFlight.Add(1))
}

// leave counts a request finishing. The level before it counts as a peak:
// a load that ends within the window shows in it even when it began earlier.
func (m *requestMetrics) leave(now time.Time) {
	m.peakMu.Lock()
	defer m.peakMu.Unlock()
	m.notePeak(now, m.inFlight.Add(-1)+1)
}

func (m *requestMetrics) notePeak(now time.Time, n int64) {
	sec := now.Unix()
	i := sec % peakWindow
	if m.peakSecs[i] != sec {
		m.peakSecs[i], m.peakLevel[i] = sec, 0
	}
	m.peakLevel[i] = max(m.peakLevel[i], n)
	m.peakEver = max(m.peakEver, n)
}

// peaks answers the most requests served at once in the last peakWindow
// seconds and since start.
func (m *requestMetrics) peaks(now time.Time) (window, ever int64) {
	m.peakMu.Lock()
	defer m.peakMu.Unlock()
	window = m.inFlight.Load()
	for i, sec := range m.peakSecs {
		if now.Unix()-sec < peakWindow {
			window = max(window, m.peakLevel[i])
		}
	}
	return window, m.peakEver
}

// observe records one finished request.
func (m *requestMetrics) observe(namespace, route, method string, code int, in, out int64, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[requestKey{namespace, route, method, strconv.Itoa(code)}]++
	m.bytesIn[namespace] += in
	m.bytesOut[namespace] += out
	h := m.durations[route]
	if h == nil {
		h = &histogram{counts: make([]int64, len(durationBuckets)+1)}
		m.durations[route] = h
	}
	sec := d.Seconds()
	i := sort.SearchFloat64s(durationBuckets, sec)
	h.counts[i]++
	h.sum += sec
	h.n++
}

// metrics answers the Auth's request metrics, created on first use.
func (a *Auth) metrics() *requestMetrics {
	a.metricsOnce.Do(func() { a.reqMetrics = newRequestMetrics() })
	return a.reqMetrics
}

// MetricsHandler serves GET /metrics of every namespace without a key: for
// a separate address (METRICS_ADDR) that Prometheus scrapes.
func MetricsHandler(a *Auth) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		a.WriteMetrics(w, "")
	})
	return mux
}

// WriteMetrics writes the metrics in the Prometheus text format: those of
// namespace only, plus the instance-wide ones, or of every namespace when
// namespace is "".
func (a *Auth) WriteMetrics(w io.Writer, namespace string) {
	p := &promWriter{w: w, only: namespace}
	p.family("cas_build_info", "gauge", "The server's version.")
	p.sample("cas_build_info", 1, "version", Version)
	p.family("cas_start_time_seconds", "gauge", "When the server started, Unix seconds.")
	p.sample("cas_start_time_seconds", float64(started.Unix()))

	m := a.metrics()
	p.family("cas_http_requests_in_flight", "gauge", "Requests being served.")
	p.sample("cas_http_requests_in_flight", float64(m.inFlight.Load()))
	window, ever := m.peaks(time.Now())
	p.family("cas_http_requests_in_flight_max_1m", "gauge", "Most requests served at once in the last minute.")
	p.sample("cas_http_requests_in_flight_max_1m", float64(window))
	p.family("cas_http_requests_in_flight_max", "gauge", "Most requests served at once since start.")
	p.sample("cas_http_requests_in_flight_max", float64(ever))
	m.mu.Lock()
	keys := make([]requestKey, 0, len(m.requests))
	for k := range m.requests {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		return a.namespace+a.route+a.method+a.code < b.namespace+b.route+b.method+b.code
	})
	p.family("cas_http_requests_total", "counter", "Requests answered, by namespace (empty: no valid key), route, method and status code.")
	for _, k := range keys {
		p.sample("cas_http_requests_total", float64(m.requests[k]), "namespace", k.namespace, "route", k.route, "method", k.method, "code", k.code)
	}
	p.family("cas_http_request_bytes_total", "counter", "Request body bytes read.")
	for _, ns := range sortedKeys(m.bytesIn) {
		p.sample("cas_http_request_bytes_total", float64(m.bytesIn[ns]), "namespace", ns)
	}
	p.family("cas_http_response_bytes_total", "counter", "Response body bytes written.")
	for _, ns := range sortedKeys(m.bytesOut) {
		p.sample("cas_http_response_bytes_total", float64(m.bytesOut[ns]), "namespace", ns)
	}
	p.family("cas_http_request_duration_seconds", "histogram", "Request duration by route, all namespaces.")
	for _, route := range sortedKeys(m.durations) {
		h := m.durations[route]
		var cum int64
		for i, le := range durationBuckets {
			cum += h.counts[i]
			p.sample("cas_http_request_duration_seconds_bucket", float64(cum), "route", route, "le", strconv.FormatFloat(le, 'g', -1, 64))
		}
		p.sample("cas_http_request_duration_seconds_bucket", float64(h.n), "route", route, "le", "+Inf")
		p.sample("cas_http_request_duration_seconds_sum", h.sum, "route", route)
		p.sample("cas_http_request_duration_seconds_count", float64(h.n), "route", route)
	}
	m.mu.Unlock()

	var stats []nsStat
	p.family("cas_namespace_ready", "gauge", "1 once the namespace serves, 0 while it starts (migrations, counting); its other metrics only when ready.")
	for _, name := range sortedKeys(a.Namespaces) {
		if namespace != "" && name != namespace {
			continue
		}
		s := a.Namespaces[name]
		if s.starting.Load() {
			p.sample("cas_namespace_ready", 0, "namespace", name)
			continue
		}
		p.sample("cas_namespace_ready", 1, "namespace", name)
		st, err := s.metricsStatus()
		if err == nil {
			stats = append(stats, nsStat{name, st})
		}
	}
	gauge := func(name, typ, help string, value func(NamespaceStatus) float64, labels ...string) {
		p.family(name, typ, help)
		for _, s := range stats {
			p.sample(name, value(s.st), append([]string{"namespace", s.name}, labels...)...)
		}
	}
	p.family("cas_objects", "gauge", "Objects stored, by where their bytes are.")
	for _, s := range stats {
		p.sample("cas_objects", float64(s.st.Objects.Inline.Count), "namespace", s.name, "storage", "inline")
		p.sample("cas_objects", float64(s.st.Objects.Files.Count), "namespace", s.name, "storage", "file")
	}
	p.family("cas_stored_bytes", "gauge", "Bytes the objects take as stored, by where they are.")
	for _, s := range stats {
		p.sample("cas_stored_bytes", float64(s.st.Objects.Inline.StoredBytes), "namespace", s.name, "storage", "inline")
		p.sample("cas_stored_bytes", float64(s.st.Objects.Files.StoredBytes), "namespace", s.name, "storage", "file")
	}
	gauge("cas_object_bytes", "gauge", "Uncompressed bytes of all objects.", func(s NamespaceStatus) float64 { return float64(s.Objects.Bytes) })
	gauge("cas_gzip_objects", "gauge", "Objects stored gzipped.", func(s NamespaceStatus) float64 { return float64(s.Objects.Gzip) })
	gauge("cas_mirror_copies", "gauge", "Mirror copies of objects, besides the objects.", func(s NamespaceStatus) float64 { return float64(s.Objects.Mirrors.Count) })
	gauge("cas_mirror_stored_bytes", "gauge", "Bytes the mirror copies take as stored.", func(s NamespaceStatus) float64 { return float64(s.Objects.Mirrors.StoredBytes) })
	gauge("cas_fallback_objects", "gauge", "Objects on a fallback backend, waiting for theirs.", func(s NamespaceStatus) float64 { return float64(s.Objects.Fallback) })
	gauge("cas_database_bytes", "gauge", "Size of the catalog database.", func(s NamespaceStatus) float64 { return float64(s.DatabaseBytes) })
	gauge("cas_database_free_bytes", "gauge", "Free pages of the catalog database, reused by later writes (the file never shrinks).",
		func(s NamespaceStatus) float64 { return float64(s.DatabaseFreeBytes) })
	gauge("cas_changelog_sequence", "counter", "Changes logged since the database was created.", func(s NamespaceStatus) float64 {
		_, seq, _ := strings.Cut(s.ChangeLog.Token, "-")
		n, _ := strconv.ParseFloat(seq, 64)
		return n
	})
	gauge("cas_orphans_removed_total", "counter", "Orphan blobs removed since start.", func(s NamespaceStatus) float64 { return float64(s.Orphans.Removed) })
	gauge("cas_orphan_freed_bytes_total", "counter", "Bytes of orphan blobs removed since start.", func(s NamespaceStatus) float64 { return float64(s.Orphans.FreedBytes) })
	p.family("cas_volume_bytes", "gauge", "The namespace's file system: total and free bytes.")
	for _, s := range stats {
		if v := s.st.Volume; v != nil {
			p.sample("cas_volume_bytes", float64(v.TotalBytes), "namespace", s.name, "kind", "total")
			p.sample("cas_volume_bytes", float64(v.FreeBytes), "namespace", s.name, "kind", "free")
		}
	}
	p.family("cas_backend_objects", "gauge", "Object files on a backend, mirror copies included.")
	for _, s := range stats {
		for _, b := range s.st.Backends {
			p.sample("cas_backend_objects", float64(b.Objects.Count), "namespace", s.name, "backend", b.Name)
		}
	}
	p.family("cas_backend_stored_bytes", "gauge", "Bytes of the object files on a backend.")
	for _, s := range stats {
		for _, b := range s.st.Backends {
			p.sample("cas_backend_stored_bytes", float64(b.Objects.StoredBytes), "namespace", s.name, "backend", b.Name)
		}
	}
	p.family("cas_backend_volume_bytes", "gauge", "A backend's file system: total and free bytes.")
	for _, s := range stats {
		for _, b := range s.st.Backends {
			if v := b.Volume; v != nil {
				p.sample("cas_backend_volume_bytes", float64(v.TotalBytes), "namespace", s.name, "backend", b.Name, "kind", "total")
				p.sample("cas_backend_volume_bytes", float64(v.FreeBytes), "namespace", s.name, "backend", b.Name, "kind", "free")
			}
		}
	}
	writeBackendMetrics(p, a, stats)
	writeReplicatorMetrics(p, stats)
	p.family("cas_tasks_running", "gauge", "Background tasks and backups running, by task (replicators: cas_replicator_*).")
	for _, s := range stats {
		running := map[string]int{}
		for _, t := range s.st.Tasks {
			if t.Replication != nil {
				continue
			}
			running[t.Name] += 0 // finished runs show the task at 0
			if t.State == "running" {
				running[t.Name]++
			}
		}
		for _, name := range sortedKeys(running) {
			p.sample("cas_tasks_running", float64(running[name]), "namespace", s.name, "task", name)
		}
	}
	p.family("cas_task_progress_ratio", "gauge", "Share of the objects done by a running task that knows its total (the oldest run of a task).")
	for _, s := range stats {
		seen := map[string]bool{}
		for _, t := range s.st.Tasks {
			if t.State == "running" && t.Total > 0 && !seen[t.Name] {
				seen[t.Name] = true
				p.sample("cas_task_progress_ratio", min(1, float64(t.Items)/float64(t.Total)), "namespace", s.name, "task", t.Name)
			}
		}
	}
}

// writeReplicatorMetrics writes the metrics of the namespaces' replicators.
func writeReplicatorMetrics(p *promWriter, stats []nsStat) {
	type repl struct {
		labels []string
		r      *ReplicationStatus
		up     float64
	}
	var repls []repl
	for _, s := range stats {
		for _, t := range s.st.Tasks {
			if r := t.Replication; r != nil {
				up := 1.0
				if r.FailingSince != nil {
					up = 0
				}
				repls = append(repls, repl{[]string{"namespace", s.name, "replicator", r.Replicator, "kind", r.Kind, "target", r.Target}, r, up})
			}
		}
	}
	family := func(name, typ, help string, value func(r *ReplicationStatus) (float64, bool)) {
		p.family(name, typ, help)
		for _, e := range repls {
			if v, ok := value(e.r); ok {
				p.sample(name, v, e.labels...)
			}
		}
	}
	p.family("cas_replicator_up", "gauge", "1 when the replicator's target takes objects, 0 while it is failing.")
	for _, e := range repls {
		p.sample("cas_replicator_up", e.up, e.labels...)
	}
	family("cas_replicator_copies", "gauge", "Mirror copies on the target of a mirror replicator.", func(r *ReplicationStatus) (float64, bool) {
		if r.Copies == nil {
			return 0, false
		}
		return float64(r.Copies.Count), true
	})
	family("cas_replicator_pending_objects", "gauge", "Objects waiting for the replicator.", func(r *ReplicationStatus) (float64, bool) {
		return float64(r.Pending.Count), true
	})
	family("cas_replicator_pending_bytes", "gauge", "Stored bytes of the objects waiting for the replicator.", func(r *ReplicationStatus) (float64, bool) {
		return float64(r.Pending.StoredBytes), true
	})
	family("cas_replicator_lag_seconds", "gauge", "How long the oldest object waiting for the replicator waits.", func(r *ReplicationStatus) (float64, bool) {
		return r.LagSeconds, true
	})
	family("cas_replicator_copied_total", "counter", "Copies made (fallback: objects moved) since start.", func(r *ReplicationStatus) (float64, bool) {
		return float64(r.Copied.Count), true
	})
	family("cas_replicator_copied_bytes_total", "counter", "Bytes copied (fallback: moved) since start.", func(r *ReplicationStatus) (float64, bool) {
		return float64(r.Copied.StoredBytes), true
	})
	family("cas_replicator_removed_total", "counter", "Copies no longer wanted removed since start.", func(r *ReplicationStatus) (float64, bool) {
		return float64(r.Removed), true
	})
	family("cas_replicator_failures_total", "counter", "Objects skipped after an error since start.", func(r *ReplicationStatus) (float64, bool) {
		return float64(r.Failed), true
	})
	family("cas_replicator_last_success_timestamp_seconds", "gauge", "When the replicator last did an object's work (Unix time).", func(r *ReplicationStatus) (float64, bool) {
		if r.LastSuccess == nil {
			return 0, false
		}
		return float64(r.LastSuccess.UnixNano()) / 1e9, true
	})
}

// nsStat is a namespace's status, for the metrics.
type nsStat struct {
	name string
	st   NamespaceStatus
}

// writeBackendMetrics writes the metrics of the namespaces' backends and
// catalog databases.
func writeBackendMetrics(p *promWriter, a *Auth, stats []nsStat) {
	type backendSnap struct {
		labels []string // namespace, backend, type
		typ    string
		m      *backendMetrics
	}
	var backs []backendSnap
	dbs := map[string]*histogram{}
	for _, s := range stats {
		store := a.Namespaces[s.name]
		dbs[s.name] = store.dbm.snapshot()
		for _, b := range store.sortedBackends() {
			backs = append(backs, backendSnap{[]string{"namespace", s.name, "backend", b.Name, "type", b.Type}, b.Type, b.m.snapshot()})
		}
	}
	with := func(labels []string, more ...string) []string { return slices.Concat(labels, more) }
	remote := func(typ string) bool { return typ == "s3" || typ == "cas" }

	p.family("cas_backend_operations_total", "counter", "Backend operations (import, open, stat, remove, walk) by result: ok, not_found, error.")
	for _, b := range backs {
		keys := make([][2]string, 0, len(b.m.ops))
		for k := range b.m.ops {
			keys = append(keys, k)
		}
		slices.SortFunc(keys, func(x, y [2]string) int { return strings.Compare(x[0]+" "+x[1], y[0]+" "+y[1]) })
		for _, k := range keys {
			p.sample("cas_backend_operations_total", float64(b.m.ops[k]), with(b.labels, "op", k[0], "result", k[1])...)
		}
	}
	p.family("cas_backend_operation_duration_seconds", "histogram", "Duration of backend operations (open: until the content can be read).")
	for _, b := range backs {
		for _, op := range sortedKeys(b.m.opTimes) {
			p.histogram("cas_backend_operation_duration_seconds", ioBuckets, b.m.opTimes[op], with(b.labels, "op", op)...)
		}
	}
	p.family("cas_backend_written_bytes_total", "counter", "Bytes imported into a backend, as stored.")
	for _, b := range backs {
		p.sample("cas_backend_written_bytes_total", float64(b.m.written), b.labels...)
	}
	p.family("cas_backend_read_bytes_total", "counter", "Bytes read from a backend's blobs.")
	for _, b := range backs {
		p.sample("cas_backend_read_bytes_total", float64(b.m.read), b.labels...)
	}
	p.family("cas_backend_fsyncs_total", "counter", "Fsyncs of a file-system backend (local: also of the staged uploads).")
	for _, b := range backs {
		if b.typ == "fs" {
			p.sample("cas_backend_fsyncs_total", float64(b.m.fsyncTime.n), b.labels...)
		}
	}
	p.family("cas_backend_fsync_duration_seconds", "histogram", "Duration of the fsyncs of a file-system backend.")
	for _, b := range backs {
		if b.typ == "fs" {
			p.histogram("cas_backend_fsync_duration_seconds", ioBuckets, b.m.fsyncTime, b.labels...)
		}
	}
	p.family("cas_backend_http_requests_total", "counter", "HTTP requests of a remote backend by method and status code (error: no answer).")
	for _, b := range backs {
		keys := make([][2]string, 0, len(b.m.requests))
		for k := range b.m.requests {
			keys = append(keys, k)
		}
		slices.SortFunc(keys, func(x, y [2]string) int { return strings.Compare(x[0]+" "+x[1], y[0]+" "+y[1]) })
		for _, k := range keys {
			p.sample("cas_backend_http_requests_total", float64(b.m.requests[k]), with(b.labels, "method", k[0], "code", k[1])...)
		}
	}
	p.family("cas_backend_http_request_duration_seconds", "histogram", "Time of a remote backend's HTTP requests until the response headers.")
	for _, b := range backs {
		for _, method := range sortedKeys(b.m.reqTimes) {
			p.histogram("cas_backend_http_request_duration_seconds", ioBuckets, b.m.reqTimes[method], with(b.labels, "method", method)...)
		}
	}
	p.family("cas_backend_network_sent_bytes_total", "counter", "Request body bytes a remote backend sent.")
	for _, b := range backs {
		if remote(b.typ) {
			p.sample("cas_backend_network_sent_bytes_total", float64(b.m.sent), b.labels...)
		}
	}
	p.family("cas_backend_network_received_bytes_total", "counter", "Response body bytes a remote backend received.")
	for _, b := range backs {
		if remote(b.typ) {
			p.sample("cas_backend_network_received_bytes_total", float64(b.m.received), b.labels...)
		}
	}
	p.family("cas_db_commits_total", "counter", "Commits of the catalog database (each one fsyncs it).")
	for _, s := range stats {
		p.sample("cas_db_commits_total", float64(dbs[s.name].n), "namespace", s.name)
	}
	p.family("cas_db_commit_duration_seconds", "histogram", "Duration of a catalog database commit, from its first change to its end, fsyncs included.")
	for _, s := range stats {
		p.histogram("cas_db_commit_duration_seconds", ioBuckets, dbs[s.name], "namespace", s.name)
	}
}

// promWriter writes families and samples, keeping only the samples without
// a namespace label or of the namespace only (all when only is "").
type promWriter struct {
	w    io.Writer
	only string
}

func (p *promWriter) family(name, typ, help string) {
	_, _ = fmt.Fprintf(p.w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

// sample writes name{labels} value; labels are name, value pairs.
func (p *promWriter) sample(name string, value float64, labels ...string) {
	var b strings.Builder
	b.WriteString(name)
	for i := 0; i+1 < len(labels); i += 2 {
		if labels[i] == "namespace" && p.only != "" && labels[i+1] != p.only {
			return
		}
		if i == 0 {
			b.WriteByte('{')
		} else {
			b.WriteByte(',')
		}
		b.WriteString(labels[i])
		b.WriteString(`="`)
		b.WriteString(labelEscaper.Replace(labels[i+1]))
		b.WriteByte('"')
	}
	if len(labels) > 0 {
		b.WriteByte('}')
	}
	_, _ = fmt.Fprintf(p.w, "%s %s\n", b.String(), strconv.FormatFloat(value, 'g', -1, 64))
}

// histogram writes the samples of h, a histogram over bounds.
func (p *promWriter) histogram(name string, bounds []float64, h *histogram, labels ...string) {
	var cum int64
	for i, le := range bounds {
		cum += h.counts[i]
		p.sample(name+"_bucket", float64(cum), slices.Concat(labels, []string{"le", strconv.FormatFloat(le, 'g', -1, 64)})...)
	}
	p.sample(name+"_bucket", float64(h.n), slices.Concat(labels, []string{"le", "+Inf"})...)
	p.sample(name+"_sum", h.sum, labels...)
	p.sample(name+"_count", float64(h.n), labels...)
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// metricsStatus is Status without the parts that walk a bucket (labelled
// objects, change-log entries), cheap enough for every scrape.
func (s *Store) metricsStatus() (NamespaceStatus, error) {
	return s.status("", false, false)
}
