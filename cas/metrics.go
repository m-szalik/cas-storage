package cas

import (
	"fmt"
	"io"
	"net/http"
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

	type nsStat struct {
		name string
		st   NamespaceStatus
	}
	var stats []nsStat
	for _, name := range sortedKeys(a.Namespaces) {
		if namespace != "" && name != namespace {
			continue
		}
		st, err := a.Namespaces[name].metricsStatus()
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
	gauge("cas_database_bytes", "gauge", "Size of the catalog database.", func(s NamespaceStatus) float64 { return float64(s.DatabaseBytes) })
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
	p.family("cas_backend_objects", "gauge", "Object files on a backend.")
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
	p.family("cas_tasks_running", "gauge", "Background tasks and backups running, by task.")
	for _, s := range stats {
		running := map[string]int{}
		for _, t := range s.st.Tasks {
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
