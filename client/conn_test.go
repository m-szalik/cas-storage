package client

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/m-szalik/cas-storage/cas"
)

// countingServer is newServer that counts the TCP connections it accepts.
func countingServer(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	auth, err := cas.Config{
		Namespaces: map[string]cas.NamespaceConfig{"test": {}},
		Keys: []cas.KeyConfig{{Key: testKey, Namespace: "test", Permissions: []cas.Permission{
			cas.PermRead, cas.PermCreate, cas.PermDelete, cas.PermLabel}}},
	}.Open(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	var conns atomic.Int64
	srv := httptest.NewUnstartedServer(cas.Handler(auth, slog.New(slog.DiscardHandler), true))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, &conns
}

func TestConnectionReuse(t *testing.T) {
	srv, conns := countingServer(t)
	c := New(srv.URL, WithAPIKey(testKey))
	ctx := context.Background()
	for i := range 300 {
		body := []byte(fmt.Sprintf("object %d", i))
		h, err := c.PutObject(ctx, body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.PutStream(ctx, bytes.NewReader(bytes.Repeat(body, 10000))); err != nil {
			t.Fatal(err)
		}
		if err := c.SetLabel(ctx, h, "i", fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
		if _, err := c.GetObject(ctx, h); err != nil {
			t.Fatal(err)
		}
		if _, err := c.HeadObject(ctx, h); err != nil {
			t.Fatal(err)
		}
		if _, err := c.GetObject(ctx, "0000000000000000000000000000000000000000000000000000000000000000"); err == nil {
			t.Fatal("missing object found")
		}
	}
	// Go may dial once more while a connection is on its way back to the
	// idle pool; then both are reused.
	t.Logf("connections: %d", conns.Load())
	if n := conns.Load(); n > 3 {
		t.Fatalf("1800 sequential requests opened %d connections", n)
	}

	// Concurrent requests keep a connection each.
	conns.Store(0)
	const workers = 16
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range 50 {
				if _, err := c.PutStream(ctx, strings.NewReader(fmt.Sprintf("worker %d object %d", w, i))); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	t.Logf("concurrent connections: %d", conns.Load())
	if n := conns.Load(); n > 2*workers {
		t.Fatalf("%d workers opened %d connections", workers, n)
	}
}
