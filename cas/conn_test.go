package cas

import (
	"errors"
	"fmt"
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

// Remote backends keep their connections for the next request, also when
// several requests run at once.
func TestS3ConnectionReuse(t *testing.T) {
	f := &fakeS3{t: t, objects: map[string]fakeObject{}}
	var conns atomic.Int64
	srv := httptest.NewUnstartedServer(f)
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	b, err := NewS3Backend(S3Config{Endpoint: srv.URL, Region: "eu-1", Bucket: "bucket", Prefix: "pre/ns/",
		PathStyle: true, AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	const workers, each = 16, 20
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range each {
				path := filepath.Join(dir, strings.Repeat("x", w+1)+strings.Repeat("y", i+1))
				_ = os.WriteFile(path, []byte("blob"), 0o644)
				hash := strings.Repeat("0", 60) + string("0123456789abcdef"[w]) + string("0123456789abcdef"[i%16]) + "00"
				if err := b.Import(path, Blob{Hash: hash}, time.Now()); err != nil {
					t.Error(err)
				}
				if _, err := b.Stat(Blob{Hash: hash}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	t.Logf("%d requests, %d connections", workers*each*2, conns.Load())
	if n := conns.Load(); n > 2*workers {
		t.Fatalf("%d requests of %d workers opened %d connections", workers*each*2, workers, n)
	}
}

// A replicator copying to another cas-storage server keeps one connection.
func TestReplicationToCASReusesConnection(t *testing.T) {
	rs, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rs.Close() })
	var conns atomic.Int64
	srv := httptest.NewUnstartedServer(Handler(testAuth(rs), slog.New(slog.DiscardHandler), true))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	remote, err := NewCASBackend(CASConfig{URL: srv.URL, APIKey: testKey})
	if err != nil {
		t.Fatal(err)
	}
	s := replStore(t, []BackendSpec{{Name: "remote", Type: "cas", Backend: remote}}, Replicator{Name: "offsite", Target: "remote"})
	s.Compress = true
	for i := range 100 {
		data := strings.Repeat(fmt.Sprintf("object %d ", i), 1+i*50) // small and large, some gzipped here
		if _, _, _, err := s.Put(strings.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	if err := replicateAll(t, s, "offsite"); err != nil {
		t.Fatal(err)
	}
	if k := replicatorTask(t, s, "offsite"); k.State != replInSync || k.Replication.Copied.Count != 100 {
		t.Fatalf("replicator = %+v %+v", k, k.Replication)
	}
	t.Logf("100 copies to the remote cas: %d connections", conns.Load())
	if n := conns.Load(); n > 3 {
		t.Fatalf("100 copies opened %d connections", n)
	}

	// An error answer with a body (404 of a delete) keeps the connection too.
	conns.Store(0)
	for i := range 100 {
		missing := fmt.Sprintf("%064x", i)
		if err := remote.Remove(Blob{Hash: missing}); !errors.Is(err, ErrNotFound) {
			t.Fatalf("remove of a missing object: %v", err)
		}
	}
	t.Logf("100 removes of missing objects: %d connections", conns.Load())
	if n := conns.Load(); n > 1 {
		t.Fatalf("100 removes of missing objects opened %d connections", n)
	}
}
