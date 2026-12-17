package cas

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Failure modes of a flakyServer.
const (
	flakyUp    = iota
	flaky503   // answers 503
	flakyReset // cuts the connection before answering
)

// flakyServer serves h like a remote system that fails: it answers 503,
// cuts connections, or is down (stop: connection refused) and comes back on
// the same address (start).
type flakyServer struct {
	t      *testing.T
	h      http.Handler
	addr   string
	mode   atomic.Int32
	okLeft atomic.Int64 // requests still served normally in a failure mode

	mu  sync.Mutex
	srv *http.Server
}

func newFlakyServer(t *testing.T, h http.Handler) *flakyServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &flakyServer{t: t, h: h, addr: ln.Addr().String()}
	f.serve(ln)
	t.Cleanup(f.stop)
	return f
}

func (f *flakyServer) URL() string { return "http://" + f.addr }

func (f *flakyServer) serve(ln net.Listener) {
	f.mu.Lock()
	defer f.mu.Unlock()
	srv := &http.Server{Handler: f, ReadHeaderTimeout: 5 * time.Second}
	f.srv = srv
	go func() { _ = srv.Serve(ln) }()
}

// stop takes the server down: its connections close, new ones are refused.
func (f *flakyServer) stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.srv != nil {
		_ = f.srv.Close()
		f.srv = nil
	}
}

// start brings the server back on its address.
func (f *flakyServer) start() {
	f.t.Helper()
	var ln net.Listener
	var err error
	for range 100 {
		if ln, err = net.Listen("tcp", f.addr); err == nil {
			f.serve(ln)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	f.t.Fatalf("restart on %s: %v", f.addr, err)
}

// fail makes the server fail in mode after ok more requests.
func (f *flakyServer) fail(mode int32, ok int64) {
	f.okLeft.Store(ok)
	f.mode.Store(mode)
}

func (f *flakyServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if m := f.mode.Load(); m != flakyUp && f.okLeft.Add(-1) < 0 {
		switch m {
		case flaky503:
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "remote overloaded")
			return
		case flakyReset:
			if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = c.Close()
			}
			return
		}
	}
	f.h.ServeHTTP(w, r)
}

// remoteTarget is a backend on a remote system that can fail.
type remoteTarget struct {
	spec   BackendSpec
	server *flakyServer
	remote *Store // cas: the other server's store
}

// s3Target is an S3 backend on a flaky fake S3.
func s3Target(t *testing.T, name string) remoteTarget {
	t.Helper()
	srv := newFlakyServer(t, &fakeS3{t: t, objects: map[string]fakeObject{}})
	b, err := NewS3Backend(S3Config{Endpoint: srv.URL(), Region: "eu-1", Bucket: "bucket", Prefix: "pre/ns/",
		PathStyle: true, AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	return remoteTarget{spec: BackendSpec{Name: name, Type: "s3", Backend: b}, server: srv}
}

// casTarget is a cas backend on another, flaky cas-storage server.
func casTarget(t *testing.T, name string) remoteTarget {
	t.Helper()
	rs, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rs.Close() })
	srv := newFlakyServer(t, Handler(testAuth(rs), slog.New(slog.DiscardHandler), true))
	b, err := NewCASBackend(CASConfig{URL: srv.URL(), APIKey: testKey})
	if err != nil {
		t.Fatal(err)
	}
	return remoteTarget{spec: BackendSpec{Name: name, Type: "cas", Backend: b}, server: srv, remote: rs}
}

// batchSeq makes the objects of each testObjects call new.
var batchSeq atomic.Int64

// testObjects puts new objects of every kind: inline, gzipped,
// incompressible, and n small files; it answers their contents by hash.
func testObjects(t *testing.T, s *Store, n int) map[string][]byte {
	t.Helper()
	batch := batchSeq.Add(1)
	random := make([]byte, 200<<10)
	_, _ = rand.Read(random)
	objs := map[string][]byte{}
	contents := [][]byte{[]byte(fmt.Sprintf("tiny %d", batch)), append(bytes.Clone(xmlDoc), fmt.Sprint(batch)...), random}
	for i := range n {
		contents = append(contents, []byte(strings.Repeat(fmt.Sprintf("file %d of batch %d, ", i, batch), 10)))
	}
	for _, c := range contents {
		h, _, _, err := s.Put(bytes.NewReader(c))
		if err != nil {
			t.Fatal(err)
		}
		objs[h] = c
	}
	return objs
}

// checkCopies fails unless every object of objs has a copy on loc with its
// content.
func checkCopies(t *testing.T, s *Store, loc uint8, objs map[string][]byte) {
	t.Helper()
	for h, want := range objs {
		rec := recordOf(t, s, h)
		c, ok := copyAt(rec.copies, loc)
		if !ok {
			t.Fatalf("%s has no copy on %s (copies %+v)", h, s.locName(loc), rec.copies)
		}
		r, err := s.openBlob(h, loc, c.gzip)
		if err != nil {
			t.Fatalf("copy of %s on %s: %v", h, s.locName(loc), err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("copy of %s on %s differs (%v)", h, s.locName(loc), err)
		}
	}
}

// failing checks that the replicator name fails with a reason containing
// want (or one of its |-separated alternatives) and has pending objects.
func failing(t *testing.T, s *Store, name, want string, pending int64) ReplicationStatus {
	t.Helper()
	if err := replicateAll(t, s, name); err == nil {
		t.Fatalf("%s: replication succeeded", name)
	}
	k := replicatorTask(t, s, name)
	r := *k.Replication
	matches := false
	for _, w := range strings.Split(want, "|") {
		matches = matches || strings.Contains(k.Error, w)
	}
	if k.State != replFailing || !matches || r.FailingSince == nil || r.RetryAt == nil ||
		r.Pending.Count != pending {
		t.Fatalf("%s: task %+v, replication %+v; want failing with %q, %d pending", name, k, r, want, pending)
	}
	return r
}

// recovered checks that the replicator name gets in sync, having copied n
// objects since start.
func recovered(t *testing.T, s *Store, name string, copied int64) {
	t.Helper()
	if err := replicateAll(t, s, name); err != nil {
		t.Fatalf("%s: replication after recovery: %v", name, err)
	}
	k := replicatorTask(t, s, name)
	if r := k.Replication; k.State != replInSync || k.Error != "" || r.FailingSince != nil || r.Pending.Count != 0 ||
		r.Copied.Count != copied {
		t.Fatalf("%s: task %+v, replication %+v; want in sync, %d copied", name, k, r, copied)
	}
}

// Mirror replicators to remote systems (S3, another cas-storage server):
// the remote fails in every way, from the start and midway, and recovers.
func TestReplicationRemoteFailures(t *testing.T) {
	for _, kind := range []string{"s3", "cas"} {
		for _, mode := range []struct {
			name string
			fail func(r remoteTarget)
			want string
		}{
			{"503", func(r remoteTarget) { r.server.fail(flaky503, 0) }, "503"},
			{"connection cut", func(r remoteTarget) { r.server.fail(flakyReset, 0) }, `Put "`}, // a transport error, worded in many ways
			{"down", func(r remoteTarget) { r.server.stop() }, "connection refused"},
		} {
			t.Run(kind+"/"+mode.name, func(t *testing.T) {
				target := s3Target(t, "remote")
				if kind == "cas" {
					target = casTarget(t, "remote")
				}
				s := replStore(t, []BackendSpec{target.spec}, Replicator{Name: "offsite", Target: "remote"})
				s.Compress, s.InlineMaxSize = true, 64
				loc := s.backends[s.locOf("remote")].loc

				// Down from the start.
				mode.fail(target)
				objs := testObjects(t, s, 5)
				r := failing(t, s, "offsite", mode.want, int64(len(objs)))
				if r.Copied.Count != 0 {
					t.Fatalf("copied %d while down", r.Copied.Count)
				}
				// Reads do not need the remote.
				for h, want := range objs {
					if !bytes.Equal(content(t, s, h), want) {
						t.Fatalf("read of %s while the remote is down", h)
					}
				}
				target.server.fail(flakyUp, 0)
				if mode.name == "down" {
					target.server.start()
				}
				recovered(t, s, "offsite", int64(len(objs)))
				checkCopies(t, s, loc, objs)
				if target.remote != nil {
					for h, want := range objs {
						if got := content(t, target.remote, h); !bytes.Equal(got, want) {
							t.Fatalf("%s on the other server differs", h)
						}
					}
				}

				// Failing midway: two copies go, then the remote fails.
				more := testObjects(t, s, 6)
				if mode.name == "down" {
					// Down midway: the third request finds it gone.
					target.server.fail(flaky503, 2)
					mode.want = "503"
				} else {
					mode.fail(target)
					target.server.okLeft.Store(2)
				}
				r = failing(t, s, "offsite", mode.want, int64(len(more)-2))
				if r.Copied.Count != int64(len(objs))+2 {
					t.Fatalf("copied %d before failing midway, want %d", r.Copied.Count, len(objs)+2)
				}
				target.server.fail(flakyUp, 0)
				recovered(t, s, "offsite", int64(len(objs)+len(more)))
				checkCopies(t, s, loc, more)

				// The object's own copy gone, reads use the remote copy.
				for h, want := range more {
					rec := recordOf(t, s, h)
					if rec.loc == locInline {
						continue
					}
					s.dropBlob(rec.loc, Blob{Hash: h, Gzip: rec.gzip})
					if !bytes.Equal(content(t, s, h), want) {
						t.Fatalf("read of %s from the remote copy differs", h)
					}
					break
				}
			})
		}
	}
}

// locOf answers the loc of the backend name.
func (s *Store) locOf(name string) uint8 {
	for loc, b := range s.backends {
		if b.Name == name {
			return loc
		}
	}
	return locInline
}

// Mirror replicators to file systems (another volume, local): a full volume
// (min_free) and a volume that cannot be written fail them until fixed.
func TestReplicationVolumeFailures(t *testing.T) {
	for _, target := range []string{"volume", LocalBackend} {
		t.Run(target, func(t *testing.T) {
			dir := t.TempDir()
			vol, err := NewFSBackend(dir)
			if err != nil {
				t.Fatal(err)
			}
			specs := []BackendSpec{{Name: "volume", Type: "fs", Backend: vol}}
			s, err := Open(filepath.Join(t.TempDir(), "ns"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			s.Compress, s.InlineMaxSize = true, 64
			// Objects belong on the other backend, so local can be a target.
			def := "volume"
			if target == "volume" {
				def = ""
			}
			if err := s.SetBackends(specs, def, nil, []Replicator{{Name: "copy", Target: target}}); err != nil {
				t.Fatal(err)
			}
			loc := s.locOf(target)
			b := s.backends[loc]

			b.MinFree = 1 << 62 // full
			objs := testObjects(t, s, 3)
			failing(t, s, "copy", "not enough free space", int64(len(objs)))
			b.MinFree = 0
			recovered(t, s, "copy", int64(len(objs)))
			checkCopies(t, s, loc, objs)

			if os.Geteuid() == 0 {
				return // root writes anywhere
			}
			root := filepath.Join(dir)
			if target == LocalBackend {
				root = filepath.Join(s.root, "objects")
			}
			setMode := func(mode fs.FileMode) {
				_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
					if err == nil && d.IsDir() {
						_ = os.Chmod(p, mode)
					}
					return nil
				})
			}
			setMode(0o555)
			t.Cleanup(func() { setMode(0o755) })
			more := testObjects(t, s, 4)
			failing(t, s, "copy", "permission denied", int64(len(more)))
			setMode(0o755)
			recovered(t, s, "copy", int64(len(objs)+len(more)))
			checkCopies(t, s, loc, more)
		})
	}
}

// Fallback replicators: while the backend new objects go to fails, they go
// to its fallback, and its replicator moves them once it is back.
func TestReplicationFallbackRecovery(t *testing.T) {
	for _, kind := range []string{"s3", "cas", "fs"} {
		t.Run(kind, func(t *testing.T) {
			var target remoteTarget
			var vol *FSBackend
			switch kind {
			case "s3":
				target = s3Target(t, "primary")
			case "cas":
				target = casTarget(t, "primary")
			default:
				var err error
				if vol, err = NewFSBackend(t.TempDir()); err != nil {
					t.Fatal(err)
				}
				target.spec = BackendSpec{Name: "primary", Type: "fs", Backend: vol}
			}
			target.spec.Fallback = LocalBackend
			s, err := Open(filepath.Join(t.TempDir(), "ns"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			s.InlineMaxSize = 64 // plain: a remote cas takes plain blobs only
			if err := s.SetBackends([]BackendSpec{target.spec}, "primary", nil, nil); err != nil {
				t.Fatal(err)
			}
			primary := s.locOf("primary")
			repl := fallbackName("primary")
			want := "connection refused"
			if kind == "fs" {
				s.backends[primary].MinFree = 1 << 62
				want = "not enough free space"
			} else {
				target.server.stop()
			}

			objs := testObjects(t, s, 4)
			files := 0
			for h := range objs {
				rec := recordOf(t, s, h)
				if rec.loc == locInline {
					continue
				}
				files++
				if rec.loc != locLocal || !rec.fallback {
					t.Fatalf("%s on %s (fallback %v) while the backend fails", h, s.locName(rec.loc), rec.fallback)
				}
			}
			r := failing(t, s, repl, want, int64(files))
			if r.Source != LocalBackend || r.Target != "primary" || r.Kind != kindFallback {
				t.Fatalf("fallback replication = %+v", r)
			}
			if st, _ := backendStatus(t, s); st.Objects.Fallback != int64(files) {
				t.Fatalf("objects on the fallback = %d, want %d", st.Objects.Fallback, files)
			}

			if kind == "fs" {
				s.backends[primary].MinFree = 0
			} else {
				target.server.start()
			}
			recovered(t, s, repl, int64(files))
			for h, want := range objs {
				rec := recordOf(t, s, h)
				if rec.loc != locInline && (rec.loc != primary || rec.fallback) {
					t.Fatalf("%s on %s (fallback %v) after recovery", h, s.locName(rec.loc), rec.fallback)
				}
				if rec.loc != locInline {
					if _, err := os.Stat(objectPath(s, h)); !os.IsNotExist(err) {
						t.Fatalf("%s left on the fallback: %v", h, err)
					}
				}
				if !bytes.Equal(content(t, s, h), want) {
					t.Fatalf("%s differs after recovery", h)
				}
				if target.remote != nil && rec.loc != locInline && !bytes.Equal(content(t, target.remote, h), want) {
					t.Fatalf("%s on the other server differs", h)
				}
			}
			if st, _ := backendStatus(t, s); st.Objects.Fallback != 0 {
				t.Fatalf("objects on the fallback after recovery = %d", st.Objects.Fallback)
			}
		})
	}
}

// cas -> cas end to end, run by the store's own workers: the other server
// goes down while objects are written, comes back, and everything gets
// there by itself; the fallback and a mirror replicator work side by side.
func TestReplicationCASToCASAutomatic(t *testing.T) {
	old := MovePauseRetry
	MovePauseRetry = 50 * time.Millisecond
	t.Cleanup(func() { MovePauseRetry = old })
	primary, mirror := casTarget(t, "primary"), casTarget(t, "mirror")
	primary.spec.Fallback = LocalBackend
	s, err := Open(filepath.Join(t.TempDir(), "ns"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.InlineMaxSize = 64
	if err := s.SetBackends([]BackendSpec{primary.spec, mirror.spec}, "primary", nil,
		[]Replicator{{Name: "offsite", Target: "mirror"}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.RunMover(ctx, slog.New(slog.DiscardHandler), 0)

	before := testObjects(t, s, 3)
	waitState(t, s, "offsite", replInSync)

	primary.server.stop()
	mirror.server.stop()
	during := testObjects(t, s, 8)
	waitState(t, s, "offsite", replFailing)
	waitState(t, s, fallbackName("primary"), replFailing)
	for h, want := range during {
		if !bytes.Equal(content(t, s, h), want) {
			t.Fatalf("read of %s while both servers are down", h)
		}
	}

	mirror.server.start()
	waitState(t, s, "offsite", replInSync)
	primary.server.start()
	waitState(t, s, fallbackName("primary"), replInSync)

	all := map[string][]byte{}
	for _, m := range []map[string][]byte{before, during} {
		for h, c := range m {
			all[h] = c
		}
	}
	checkCopies(t, s, s.locOf("mirror"), all)
	for h, want := range all {
		rec := recordOf(t, s, h)
		if rec.loc == locInline {
			continue
		}
		if rec.loc != s.locOf("primary") || rec.fallback {
			t.Fatalf("%s on %s (fallback %v) after recovery", h, s.locName(rec.loc), rec.fallback)
		}
		if !bytes.Equal(content(t, primary.remote, h), want) || !bytes.Equal(content(t, mirror.remote, h), want) {
			t.Fatalf("%s differs on the other servers", h)
		}
	}
	if k := replicatorTask(t, s, "offsite"); k.Replication.Failed != 0 {
		t.Fatalf("offsite failed %d objects", k.Replication.Failed)
	}
}

// The other server refuses what it will never take (above its upload limit):
// that object is skipped as failed, the others are copied, and the
// replicator does not fail. A rejected key makes it fail.
func TestReplicationCASRefusals(t *testing.T) {
	target := casTarget(t, "remote")
	target.remote.MaxUploadSize = 100 << 10
	s := replStore(t, []BackendSpec{target.spec}, Replicator{Name: "offsite", Target: "remote"})
	objs := testObjects(t, s, 2) // the random one is 200 KiB
	if err := replicateAll(t, s, "offsite"); err != nil {
		t.Fatal(err)
	}
	if k := replicatorTask(t, s, "offsite"); k.State != replInSync || k.Replication.Failed != 1 ||
		k.Replication.Copied.Count != int64(len(objs)-1) {
		t.Fatalf("after a refusal: %+v %+v", k, k.Replication)
	}

	wrongKey, err := NewCASBackend(CASConfig{URL: target.server.URL(), APIKey: "not-the-key-0123456789"})
	if err != nil {
		t.Fatal(err)
	}
	s2 := replStore(t, []BackendSpec{{Name: "remote", Type: "cas", Backend: wrongKey}}, Replicator{Name: "offsite", Target: "remote"})
	testObjects(t, s2, 1)
	failing(t, s2, "offsite", "401", 4) // the inline one is copied too
}

// A read of an object whose backend does not answer is 503 with
// Retry-After, not 500; a backend that answers stays as it was.
func TestReadUnavailableBackend(t *testing.T) {
	for _, kind := range []string{"s3", "cas"} {
		t.Run(kind, func(t *testing.T) {
			target := s3Target(t, "remote")
			if kind == "cas" {
				target = casTarget(t, "remote")
			}
			s, err := Open(filepath.Join(t.TempDir(), "ns"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			s.InlineMaxSize = 0
			if err := s.SetBackends([]BackendSpec{target.spec}, "remote", nil, nil); err != nil {
				t.Fatal(err)
			}
			h, _, _, err := s.Put(strings.NewReader("on the remote backend"))
			if err != nil {
				t.Fatal(err)
			}
			srv := Handler(testAuth(s), slog.New(slog.DiscardHandler), false)
			get := func() *http.Response {
				req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "/objects/"+h, nil)
				req.Header.Set("X-API-Key", testKey)
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, req)
				return w.Result()
			}
			for _, fail := range []struct {
				name string
				set  func()
				want int
			}{
				{"up", func() {}, http.StatusOK},
				{"503", func() { target.server.fail(flaky503, 0) }, http.StatusServiceUnavailable},
				{"connection cut", func() { target.server.fail(flakyReset, 0) }, http.StatusServiceUnavailable},
				{"down", target.server.stop, http.StatusServiceUnavailable},
			} {
				fail.set()
				resp := get()
				if resp.StatusCode != fail.want {
					t.Fatalf("%s: GET = %d, want %d", fail.name, resp.StatusCode, fail.want)
				}
				if ra := resp.Header.Get("Retry-After"); fail.want == http.StatusServiceUnavailable && ra != "30" {
					t.Fatalf("%s: Retry-After %q", fail.name, ra)
				}
			}
			target.server.fail(flakyUp, 0)
			target.server.start()
			if resp := get(); resp.StatusCode != http.StatusOK {
				t.Fatalf("back up: GET = %d", resp.StatusCode)
			}
			// Gone from the backend that answers: not a backend failure.
			s.dropBlob(s.locOf("remote"), Blob{Hash: h})
			if resp := get(); resp.StatusCode != http.StatusInternalServerError {
				t.Fatalf("blob missing: GET = %d", resp.StatusCode)
			}
		})
	}
}

// Missing from its backend, with its copy on a backend that does not answer:
// 503, as it can be read once that backend is back.
func TestReadCopyUnavailable(t *testing.T) {
	target := casTarget(t, "remote")
	s := replStore(t, []BackendSpec{target.spec}, Replicator{Name: "offsite", Target: "remote"})
	s.InlineMaxSize = 0
	h, _, _, err := s.Put(strings.NewReader("kept on remote too"))
	if err != nil {
		t.Fatal(err)
	}
	if err := replicateAll(t, s, "offsite"); err != nil {
		t.Fatal(err)
	}
	rec := recordOf(t, s, h)
	s.dropBlob(rec.loc, Blob{Hash: h, Gzip: rec.gzip})
	target.server.stop()
	if _, _, err := s.Open(h); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Open = %v, want ErrUnavailable", err)
	}
	target.server.start()
	if !bytes.Equal(content(t, s, h), []byte("kept on remote too")) {
		t.Fatal("read from the copy once the backend is back")
	}
}

func TestUnavailableIf(t *testing.T) {
	base := errors.New("x")
	for status, want := range map[int]bool{400: false, 401: false, 403: false, 404: false, 413: false,
		429: true, 500: true, 502: true, 503: true, 504: true} {
		err := unavailableIf(status, base)
		if errors.Is(err, ErrUnavailable) != want || !errors.Is(err, base) || err.Error() != "x" {
			t.Errorf("%d: %v (unavailable %v)", status, err, errors.Is(err, ErrUnavailable))
		}
	}
}

// A write (PUT /objects, POST /restore) to a backend that does not answer,
// without a fallback, is 503 with Retry-After; with a fallback it succeeds.
func TestWriteUnavailableBackend(t *testing.T) {
	for _, kind := range []string{"s3", "cas"} {
		for _, fallback := range []string{"", LocalBackend} {
			t.Run(kind+"/fallback="+fallback, func(t *testing.T) {
				target := s3Target(t, "remote")
				if kind == "cas" {
					target = casTarget(t, "remote")
				}
				target.spec.Fallback = fallback
				s, err := Open(filepath.Join(t.TempDir(), "ns"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close() })
				s.InlineMaxSize = 0
				if err := s.SetBackends([]BackendSpec{target.spec}, "remote", nil, nil); err != nil {
					t.Fatal(err)
				}
				srv := Handler(testAuth(s), slog.New(slog.DiscardHandler), false)
				send := func(method, path, body string) *http.Response {
					req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
					req.Header.Set("X-API-Key", testKey)
					w := httptest.NewRecorder()
					srv.ServeHTTP(w, req)
					return w.Result()
				}
				src, err := Open(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = src.Close() })
				src.InlineMaxSize = 0
				_, _, _, _ = src.Put(strings.NewReader("restored while the backend is down"))
				backup, _ := backupOf(t, src, "")

				for i, fail := range []func(){
					func() { target.server.fail(flaky503, 0) },
					func() { target.server.fail(flakyReset, 0) },
					target.server.stop,
				} {
					fail()
					resp := send(http.MethodPut, "/objects", fmt.Sprintf("new object %d", i))
					if fallback == "" {
						if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "30" {
							t.Fatalf("PUT %d without a fallback = %d, Retry-After %q", i, resp.StatusCode, resp.Header.Get("Retry-After"))
						}
					} else if resp.StatusCode != http.StatusCreated {
						t.Fatalf("PUT %d with a fallback = %d", i, resp.StatusCode)
					}
				}
				resp := send(http.MethodPost, "/restore", string(backup))
				want := http.StatusOK
				if fallback == "" {
					want = http.StatusServiceUnavailable
				}
				if resp.StatusCode != want {
					t.Fatalf("restore = %d, want %d", resp.StatusCode, want)
				}
				target.server.fail(flakyUp, 0)
				target.server.start()
				if resp := send(http.MethodPut, "/objects", "after recovery"); resp.StatusCode != http.StatusCreated {
					t.Fatalf("PUT after recovery = %d", resp.StatusCode)
				}
			})
		}
	}
}
