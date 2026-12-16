package cas

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// plainMem is a memBackend that keeps plain blobs only (like another CAS).
type plainMem struct{ *memBackend }

func (plainMem) PlainOnly() bool { return true }

// moverStore opens a store with backend "archive" (a file system directory),
// "plain" (plain blobs only) and the rules tier=archive -> archive,
// tier=plain -> plain.
func moverStore(t *testing.T, root string) (*Store, *FSBackend, plainMem) {
	t.Helper()
	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.InlineMaxSize = 64
	archive, err := NewFSBackend(filepath.Join(root, "..", "archive"))
	if err != nil {
		t.Fatal(err)
	}
	plain := plainMem{newMemBackend()}
	err = s.SetBackends([]BackendSpec{
		{Name: "archive", Type: "fs", Backend: archive},
		{Name: "plain", Type: "mem", Backend: plain},
	}, "", nil, []Rule{
		{Labels: map[string]string{"tier": "archive"}, Backend: "archive"},
		{Labels: map[string]string{"tier": "plain"}, Backend: "plain"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s, archive, plain
}

func content(t *testing.T, s *Store, hash string) []byte {
	t.Helper()
	r, _, err := s.Open(hash)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func locOf(t *testing.T, s *Store, hash string) string {
	t.Helper()
	rec, found, err := s.record(hash)
	if err != nil || !found {
		t.Fatalf("record of %s: %v %v", hash, found, err)
	}
	return s.locName(rec.loc)
}

func TestMover(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	ctx := context.Background()
	s, archive, plain := moverStore(t, filepath.Join(t.TempDir(), "ns"))
	s.Compress = true
	bigData := bytes.Repeat([]byte{0x9c, 0x01, 0x7f}, 1000)
	big, _, _, _ := s.Put(bytes.NewReader(bigData))
	small, _, _, _ := s.Put(strings.NewReader("small object"))
	doc, _, _, _ := s.Put(bytes.NewReader(xmlDoc)) // stored gzipped
	if locOf(t, s, big) != "local" || locOf(t, s, small) != "inline" || locOf(t, s, doc) != "local" {
		t.Fatalf("placed at %s, %s, %s", locOf(t, s, big), locOf(t, s, small), locOf(t, s, doc))
	}

	_ = s.SetLabel(big, "tier", "archive")
	_ = s.SetLabel(small, "tier", "archive")
	_ = s.SetLabel(doc, "tier", "plain")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if locOf(t, s, big) != "archive" || locOf(t, s, small) != "archive" || locOf(t, s, doc) != "plain" {
		t.Fatalf("moved to %s, %s, %s", locOf(t, s, big), locOf(t, s, small), locOf(t, s, doc))
	}
	if !bytes.Equal(content(t, s, big), bigData) || string(content(t, s, small)) != "small object" ||
		!bytes.Equal(content(t, s, doc), xmlDoc) {
		t.Fatal("content changed by the move")
	}
	if _, err := os.Stat(objectPath(s, big)); !os.IsNotExist(err) {
		t.Fatalf("local copy kept: %v", err)
	}
	if _, err := archive.Stat(Blob{Hash: small}); err != nil {
		t.Fatalf("small object not on archive: %v", err)
	}
	if _, err := plain.Stat(Blob{Hash: doc}); err != nil {
		t.Fatalf("gzip object not stored plain on the plain backend: %v", err)
	}
	st, _ := s.Status("ns", false)
	byName := map[string]BackendStatus{}
	for _, b := range st.Backends {
		byName[b.Name] = b
	}
	if byName["archive"].Objects.Count != 2 || byName["local"].Objects.Count != 0 || byName["plain"].Objects.Count != 1 ||
		!byName["local"].Default || st.Objects.Inline.Count != 0 {
		t.Fatalf("backends = %+v, inline %d", st.Backends, st.Objects.Inline.Count)
	}
	task := taskOf(s, "move-objects")
	if len(task) != 1 || task[0].State != "done" || task[0].Affected != 3 {
		t.Fatalf("task = %+v", task)
	}

	// Without the labels they go back: big to the default backend, small inline.
	_ = s.DeleteLabel(big, "tier")
	_ = s.DeleteLabel(small, "tier")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if locOf(t, s, big) != "local" || locOf(t, s, small) != "inline" {
		t.Fatalf("moved back to %s, %s", locOf(t, s, big), locOf(t, s, small))
	}
	if _, err := archive.Stat(Blob{Hash: big}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("archive copy kept: %v", err)
	}
	if string(content(t, s, small)) != "small object" {
		t.Fatal("inline content changed")
	}
}

func TestMoverQueueAndPause(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	s, _, _ := moverStore(t, filepath.Join(t.TempDir(), "ns"))
	big, _, _, _ := s.Put(bytes.NewReader(bytes.Repeat([]byte("x"), 1000)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.RunMover(ctx, log, 0); close(done) }()
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; tasks %+v", what, s.tasks.snapshot())
			}
		}
	}
	waitFor("the first scan", func() bool {
		tk := taskOf(s, "move-objects")
		return len(tk) == 1 && tk[0].State == "done"
	})
	_ = s.SetLabel(big, "tier", "archive")
	waitFor("the move", func() bool { return locOf(t, s, big) == "archive" })

	// A backend short of space pauses the mover.
	s.backends[s.rules[0].loc].MinFree = 1 << 62
	_ = s.DeleteLabel(big, "tier")
	waitFor("local", func() bool { return locOf(t, s, big) == "local" })
	_ = s.SetLabel(big, "tier", "archive")
	waitFor("the pause", func() bool {
		for _, tk := range taskOf(s, "move-objects") {
			if tk.State == "paused" && strings.Contains(tk.Error, "archive: not enough free space") {
				return true
			}
		}
		return false
	})
	cancel()
	<-done
	if locOf(t, s, big) != "local" {
		t.Fatal("moved despite the minimum free space")
	}
}

func TestDrainAndDefaultBackend(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	root := filepath.Join(t.TempDir(), "ns")
	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	s.InlineMaxSize = 0
	old, _ := NewFSBackend(filepath.Join(root, "..", "old"))
	if err := s.SetBackends([]BackendSpec{{Name: "old", Type: "fs", Backend: old}}, "old", nil, nil); err != nil {
		t.Fatal(err)
	}
	h, _, _, _ := s.Put(strings.NewReader("on the default backend"))
	if locOf(t, s, h) != "old" {
		t.Fatalf("put to %s", locOf(t, s, h))
	}
	_ = s.Close()

	// Dropping a backend that holds objects is refused.
	s, _ = Open(root)
	if err := s.SetBackends(nil, "", nil, nil); err == nil || !strings.Contains(err.Error(), "old holds 1 objects") {
		t.Fatalf("SetBackends without old = %v", err)
	}
	if err := s.SetBackends([]BackendSpec{{Name: "old", Type: "fs", Backend: old, Drain: true}}, "old", nil, nil); err == nil {
		t.Fatal("a drained default backend accepted")
	}
	// Drained, it is emptied.
	if err := s.SetBackends([]BackendSpec{{Name: "old", Type: "fs", Backend: old, Drain: true}}, "", nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.moveAll(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	if locOf(t, s, h) != "local" {
		t.Fatalf("drained object at %s", locOf(t, s, h))
	}
	_ = s.Close()
	s, _ = Open(root)
	defer func() { _ = s.Close() }()
	if err := s.SetBackends(nil, "", nil, nil); err != nil {
		t.Fatalf("dropping an empty backend: %v", err)
	}
}

func TestOrphansOnEveryBackend(t *testing.T) {
	root := filepath.Join(t.TempDir(), "ns")
	s, archive, _ := moverStore(t, root)
	h, _, _, _ := s.Put(bytes.NewReader(bytes.Repeat([]byte("y"), 1000)))
	_ = s.SetLabel(h, "tier", "archive")
	if err := s.moveAll(context.Background(), slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	// A copy left on local (a crash between commit and removal).
	stray := filepath.Join(t.TempDir(), "stray")
	_ = os.WriteFile(stray, bytes.Repeat([]byte("y"), 1000), 0o644)
	if err := s.backends[locLocal].Backend.Import(stray, Blob{Hash: h}, time.Now()); err != nil {
		t.Fatal(err)
	}
	s.wasClean = false
	if err := s.CollectOrphans(context.Background(), slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(objectPath(s, h)); !os.IsNotExist(err) {
		t.Fatalf("orphan kept: %v", err)
	}
	if _, err := archive.Stat(Blob{Hash: h}); err != nil {
		t.Fatalf("the object's own copy removed: %v", err)
	}
}

func TestBackendConfig(t *testing.T) {
	dir := t.TempDir()
	parse := func(text string) (*Auth, error) {
		var c Config
		if err := yaml.Unmarshal([]byte(text), &c); err != nil {
			t.Fatal(err)
		}
		return c.Open(filepath.Join(dir, "data"), false)
	}
	auth, err := parse(`
backends:
  archive: {type: fs, path: ` + filepath.Join(dir, "archive") + `, min_free: 2GiB}
mover: {rate_limit: 10MiB, scan_interval: 1h}
namespaces:
  docs:
    backend: archive
    rules:
      - {labels: {tier: hot}, backend: local}
`)
	if err != nil {
		t.Fatal(err)
	}
	s := auth.Namespaces["docs"]
	if auth.MoveScanInterval != time.Hour || s.limiter.rate != 10<<20 || s.locName(s.defaultLoc) != "archive" ||
		s.backends[s.defaultLoc].MinFree != 2<<30 || len(s.rules) != 1 {
		t.Fatalf("auth = %+v, store default %s", auth, s.locName(s.defaultLoc))
	}
	if _, err := os.Stat(filepath.Join(dir, "archive", "docs")); err != nil {
		t.Fatalf("backend directory of the namespace: %v", err)
	}
	_ = auth.Close()

	for text, want := range map[string]string{
		"backends: {x: {type: ftp}}":                                     "unknown type",
		"backends: {x: {type: fs}}":                                      "path required",
		"backends: {local: {type: fs, path: /tmp/x}}":                    "invalid backend name",
		"default_backend: nope":                                          "not configured",
		"namespaces: {docs: {rules: [{labels: {a: b}, backend: nope}]}}": "not configured",
		"backends: {x: {type: fs, path: " + filepath.Join(dir) + "}}\nnamespaces: {data: {}}": "overlaps namespace",
	} {
		if _, err := parse(text); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", text, err, want)
		}
	}
}

func TestRateLimiter(t *testing.T) {
	l := NewRateLimiter(1 << 20) // 1 MiB/s
	start := time.Now()
	for range 4 {
		if err := l.wait(context.Background(), 64<<10); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d < 200*time.Millisecond {
		t.Fatalf("256 KiB at 1 MiB/s took %v", d)
	}
	if err := (*RateLimiter)(nil).wait(context.Background(), 1<<30); err != nil {
		t.Fatal(err)
	}
}

func TestListShowsBackend(t *testing.T) {
	s, _, _ := moverStore(t, filepath.Join(t.TempDir(), "ns"))
	h, _, _, _ := s.Put(bytes.NewReader(bytes.Repeat([]byte("x"), 100<<10)))
	_ = s.SetLabel(h, "tier", "archive")
	if err := s.moveAll(context.Background(), slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	page, err := s.List(ListOptions{})
	if err != nil || len(page.Objects) != 1 || page.Objects[0].Storage != "file" || page.Objects[0].Backend != "archive" {
		t.Fatalf("List = %+v, %v", page.Objects, err)
	}
}
