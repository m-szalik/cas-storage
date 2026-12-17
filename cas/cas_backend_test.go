package cas

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// remoteCAS serves a store over HTTP (deletes allowed) and answers a
// CASBackend on it, and the store.
func remoteCAS(t *testing.T) (*CASBackend, *Store) {
	t.Helper()
	rs, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rs.Close() })
	srv := httptest.NewServer(Handler(testAuth(rs), slog.New(slog.DiscardHandler), true))
	t.Cleanup(srv.Close)
	b, err := NewCASBackend(CASConfig{URL: srv.URL, APIKey: testKey})
	if err != nil {
		t.Fatal(err)
	}
	return b, rs
}

func TestCASBackend(t *testing.T) {
	b, _ := remoteCAS(t)
	data := []byte("hello remote backend")
	sum := sha256.Sum256(data)
	blob := Blob{Hash: hex.EncodeToString(sum[:])}
	stage := func(content []byte) string {
		p := filepath.Join(t.TempDir(), "staged")
		_ = os.WriteFile(p, content, 0o644)
		return p
	}
	if _, err := b.Stat(blob); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Stat(absent) = %v", err)
	}
	if err := b.Remove(blob); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Remove(absent) = %v", err)
	}
	src := stage(data)
	if err := b.Import(src, blob, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(src); !os.IsNotExist(err) {
		t.Fatal("staged file kept")
	}
	r, info, err := b.Open(blob)
	if err != nil || info.Size != int64(len(data)) {
		t.Fatalf("Open = %+v, %v", info, err)
	}
	if _, err := r.Seek(6, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	tail, _ := io.ReadAll(r)
	_ = r.Close()
	if string(tail) != "remote backend" {
		t.Fatalf("after seek: %q", tail)
	}
	var seen []Blob
	_ = b.Walk(context.Background(), func(bl Blob, _ BlobInfo) error { seen = append(seen, bl); return nil })
	if len(seen) != 1 || seen[0] != blob {
		t.Fatalf("Walk = %v", seen)
	}
	if err := b.Import(stage(data), Blob{Hash: blob.Hash, Gzip: true}, time.Now()); !errors.Is(err, ErrPermanent) {
		t.Fatalf("Import of a gzip blob = %v", err)
	}
	if err := b.Import(stage([]byte("other")), blob, time.Now()); err == nil || !strings.Contains(err.Error(), "stored") {
		t.Fatalf("Import under a wrong hash = %v", err)
	}
	if err := b.Remove(blob); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Stat(blob); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Stat after Remove = %v", err)
	}
}

func TestStoreMovesToRemoteCAS(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	b, rs := remoteCAS(t)
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	s.Compress = true
	if err := s.SetBackends([]BackendSpec{{Name: "remote", Type: "cas", Backend: b}}, "",
		[]Rule{{Labels: map[string]string{"tier": "remote"}, Backend: "remote"}}, nil); err != nil {
		t.Fatal(err)
	}
	h, _, _, _ := s.Put(bytes.NewReader(xmlDoc)) // gzipped here
	_ = s.SetLabel(h, "tier", "remote")
	if err := s.moveAll(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	if locOf(t, s, h) != "remote" || !rs.exists(h) {
		t.Fatalf("at %s, on the remote %v", locOf(t, s, h), rs.exists(h))
	}
	if !bytes.Equal(content(t, s, h), xmlDoc) {
		t.Fatal("content changed")
	}
	_ = s.DeleteLabel(h, "tier")
	if err := s.moveAll(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	if locOf(t, s, h) != "local" || rs.exists(h) {
		t.Fatalf("back at %s, still on the remote %v", locOf(t, s, h), rs.exists(h))
	}
}

func TestCASConfig(t *testing.T) {
	t.Setenv("TEST_REMOTE_KEY", "k")
	open := func(text string) (*Auth, error) {
		var c Config
		if err := yaml.Unmarshal([]byte(text), &c); err != nil {
			t.Fatal(err)
		}
		return c.Open(t.TempDir(), false)
	}
	auth, err := open(`
backends:
  remote: {type: cas, url: "https://cas2.example", api_key_env: TEST_REMOTE_KEY, namespace: docs, insecure_skip_tls_verify: true}
namespaces:
  docs: {rules: [{labels: {tier: remote}, backend: remote}]}
  other: {}`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = auth.Close() }()
	if len(auth.Namespaces["docs"].backends) != 2 || len(auth.Namespaces["other"].backends) != 1 {
		t.Fatal("the remote backend is not docs' only")
	}
	for text, want := range map[string]string{
		"backends: {r: {type: cas, url: x, api_key_env: NOPE_UNSET}}":                                         "NOPE_UNSET is not set",
		"backends: {r: {type: cas, url: x, api_key_env: TEST_REMOTE_KEY, namespace: nope}}":                   "not configured",
		"backends: {r: {type: cas, url: x, api_key_env: TEST_REMOTE_KEY, namespace: d}}\nnamespaces: {d: {}}": "url",
		"backends: {r: {type: cas, url: \"https://x\", api_key_env: TEST_REMOTE_KEY, namespace: d}}\n" +
			"namespaces: {d: {}, e: {rules: [{labels: {a: b}, backend: r}]}}": "not configured",
	} {
		if _, err := open(text); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", text, err, want)
		}
	}
}
