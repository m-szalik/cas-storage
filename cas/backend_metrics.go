package cas

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Metrics of a store's backends and catalog database, collected as they
// work and written with the other metrics (metrics.go): operations, bytes
// and durations of every backend, fsyncs of file-system backends, HTTP
// requests and traffic of remote ones (s3, cas), commits of the database.

// ioBuckets are the upper bounds, in seconds, of the backend and database
// duration histograms: finer than the requests' (an fsync may take 1 ms).
var ioBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

func newHistogram(bounds []float64) *histogram {
	return &histogram{counts: make([]int64, len(bounds)+1)}
}

func (h *histogram) observe(bounds []float64, d time.Duration) {
	sec := d.Seconds()
	h.counts[sort.SearchFloat64s(bounds, sec)]++
	h.sum += sec
	h.n++
}

func (h *histogram) clone() *histogram {
	return &histogram{counts: slices.Clone(h.counts), sum: h.sum, n: h.n}
}

// backendMetrics are the counters of one backend of a store. A nil one
// counts nothing (a backend used without a store).
type backendMetrics struct {
	mu        sync.Mutex
	ops       map[[2]string]int64   // op, result -> calls
	opTimes   map[string]*histogram // op
	written   int64                 // bytes imported, as stored
	read      int64                 // bytes read from opened blobs
	fsyncTime *histogram            // fsyncs of files and directories (fs)
	requests  map[[2]string]int64   // method, code -> HTTP requests (s3, cas)
	reqTimes  map[string]*histogram // method
	sent      int64                 // request body bytes
	received  int64                 // response body bytes
}

func newBackendMetrics() *backendMetrics {
	return &backendMetrics{ops: map[[2]string]int64{}, opTimes: map[string]*histogram{},
		fsyncTime: newHistogram(ioBuckets), requests: map[[2]string]int64{}, reqTimes: map[string]*histogram{}}
}

// op records an operation started at start that ended with err.
func (m *backendMetrics) op(op string, start time.Time, err error) {
	if m == nil {
		return
	}
	d := time.Since(start)
	result := "ok"
	switch {
	case errors.Is(err, ErrNotFound):
		result = "not_found"
	case err != nil:
		result = "error"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ops[[2]string{op, result}]++
	h := m.opTimes[op]
	if h == nil {
		h = newHistogram(ioBuckets)
		m.opTimes[op] = h
	}
	h.observe(ioBuckets, d)
}

// fsync records an fsync (or syncfs) started at start.
func (m *backendMetrics) fsync(start time.Time) {
	if m == nil {
		return
	}
	d := time.Since(start)
	m.mu.Lock()
	m.fsyncTime.observe(ioBuckets, d)
	m.mu.Unlock()
}

// add adds n to the counter *c.
func (m *backendMetrics) add(c *int64, n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.mu.Lock()
	*c += n
	m.mu.Unlock()
}

// request records an HTTP request; code is "error" when it got no answer.
func (m *backendMetrics) request(method, code string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests[[2]string{method, code}]++
	h := m.reqTimes[method]
	if h == nil {
		h = newHistogram(ioBuckets)
		m.reqTimes[method] = h
	}
	h.observe(ioBuckets, d)
}

// snapshot answers a copy, for writing.
func (m *backendMetrics) snapshot() *backendMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &backendMetrics{ops: maps.Clone(m.ops), opTimes: cloneHists(m.opTimes), written: m.written, read: m.read,
		fsyncTime: m.fsyncTime.clone(), requests: maps.Clone(m.requests), reqTimes: cloneHists(m.reqTimes),
		sent: m.sent, received: m.received}
}

func cloneHists(m map[string]*histogram) map[string]*histogram {
	c := make(map[string]*histogram, len(m))
	for k, h := range m {
		c[k] = h.clone()
	}
	return c
}

// meteredBackend is a Backend that reports to its store's metrics: the
// fsyncs of a file-system backend, the HTTP requests of a remote one.
type meteredBackend interface {
	setMetrics(m *backendMetrics)
}

// The storeBackend methods call the Backend's and count them.

func (b *storeBackend) Import(path string, blob Blob, mtime time.Time) error {
	return b.importBlob(path, blob, mtime, true)
}

// importBlob is Import; without sync, a file-system backend leaves the
// blob unsynced (see FSBackend.importFile).
func (b *storeBackend) importBlob(path string, blob Blob, mtime time.Time, sync bool) error {
	var size int64
	if fi, err := os.Stat(path); err == nil {
		size = fi.Size()
	}
	start := time.Now()
	var err error
	if fsb, ok := b.Backend.(*FSBackend); ok && !sync {
		err = fsb.importFile(path, blob, mtime)
	} else {
		err = b.Backend.Import(path, blob, mtime)
	}
	b.m.op("import", start, err)
	if err == nil {
		b.m.add(&b.m.written, size)
	}
	b.noteWrite(err)
	return err
}

func (b *storeBackend) Open(blob Blob) (io.ReadSeekCloser, BlobInfo, error) {
	start := time.Now()
	r, info, err := b.Backend.Open(blob)
	b.m.op("open", start, err)
	if err != nil || b.m == nil {
		return r, info, err
	}
	if f, ok := r.(*os.File); ok {
		pos, _ := f.Seek(0, io.SeekCurrent)
		return &meteredFile{File: f, m: b.m, pos: pos}, info, nil
	}
	return meteredReader{r, b.m}, info, nil
}

func (b *storeBackend) Stat(blob Blob) (BlobInfo, error) {
	start := time.Now()
	info, err := b.Backend.Stat(blob)
	b.m.op("stat", start, err)
	return info, err
}

func (b *storeBackend) Remove(blob Blob) error {
	start := time.Now()
	err := b.Backend.Remove(blob)
	b.m.op("remove", start, err)
	return err
}

func (b *storeBackend) Walk(ctx context.Context, fn func(b Blob, info BlobInfo) error) error {
	start := time.Now()
	err := b.Backend.Walk(ctx, fn)
	b.m.op("walk", start, err)
	return err
}

// meteredReader counts the bytes read through it.
type meteredReader struct {
	io.ReadSeekCloser
	m *backendMetrics
}

func (r meteredReader) Read(p []byte) (int, error) {
	n, err := r.ReadSeekCloser.Read(p)
	r.m.add(&r.m.read, int64(n))
	return n, err
}

// meteredFile counts the bytes read from a file by how far its offset
// moves, so that the sendfile path of an HTTP response (which reads the
// file without Read) is kept, and counted.
type meteredFile struct {
	*os.File
	m   *backendMetrics
	pos int64 // the offset after the last count
}

// count adds the bytes read since the last count.
func (f *meteredFile) count() {
	if cur, err := f.File.Seek(0, io.SeekCurrent); err == nil {
		f.m.add(&f.m.read, cur-f.pos)
		f.pos = cur
	}
}

func (f *meteredFile) Seek(offset int64, whence int) (int64, error) {
	f.count()
	n, err := f.File.Seek(offset, whence)
	if err == nil {
		f.pos = n
	}
	return n, err
}

func (f *meteredFile) Close() error {
	f.count()
	return f.File.Close()
}

// meteredClient answers a copy of c whose requests count in m.
func meteredClient(c *http.Client, m *backendMetrics) *http.Client {
	mc := *c
	base := mc.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	mc.Transport = meteredTransport{base, m}
	return &mc
}

// meteredTransport counts a remote backend's HTTP requests and traffic.
type meteredTransport struct {
	base http.RoundTripper
	m    *backendMetrics
}

func (t meteredTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	start := time.Now()
	resp, err := t.base.RoundTrip(req)
	code := "error"
	if err == nil {
		code = strconv.Itoa(resp.StatusCode)
		t.m.add(&t.m.sent, req.ContentLength)
		resp.Body = countingBody{resp.Body, t.m}
	}
	t.m.request(req.Method, code, time.Since(start))
	return resp, err
}

// countingBody counts a response body's bytes as received.
type countingBody struct {
	io.ReadCloser
	m *backendMetrics
}

func (b countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.m.add(&b.m.received, int64(n))
	return n, err
}

// dbMetrics are the commits of a store's catalog database.
type dbMetrics struct {
	mu    sync.Mutex
	tx    *bolt.Tx // the write transaction being built (bbolt has one at a time)
	times *histogram
}

// wrap answers fn counting the commit of the transaction it runs in: from
// its first change to the end of the commit, fsyncs included.
func (m *dbMetrics) wrap(fn func(*bolt.Tx) error) func(*bolt.Tx) error {
	return func(tx *bolt.Tx) error {
		m.mu.Lock()
		if m.tx != tx {
			m.tx = tx
			start := time.Now()
			tx.OnCommit(func() {
				d := time.Since(start)
				m.mu.Lock()
				if m.times == nil {
					m.times = newHistogram(ioBuckets)
				}
				m.times.observe(ioBuckets, d)
				m.mu.Unlock()
			})
		}
		m.mu.Unlock()
		return fn(tx)
	}
}

// snapshot answers a copy of the commit durations.
func (m *dbMetrics) snapshot() *histogram {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.times == nil {
		return newHistogram(ioBuckets)
	}
	return m.times.clone()
}

// update runs fn in a write transaction of its own.
func (s *Store) update(fn func(*bolt.Tx) error) error { return s.db.Update(s.dbm.wrap(fn)) }

// batch runs fn in a write transaction that concurrent writes share (Batch:
// fn may run more than once).
func (s *Store) batch(fn func(*bolt.Tx) error) error { return s.db.Batch(s.dbm.wrap(fn)) }

// syncStaged flushes a staged file (<root>/tmp), counted as an fsync of the
// local backend: the same volume.
func (s *Store) syncStaged(f *os.File) error {
	start := time.Now()
	err := f.Sync()
	s.backends[locLocal].m.fsync(start)
	return err
}
