package cas

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// The migrations of this version are numbered 1, 2, 3... in order.
func TestMigrationsNumbered(t *testing.T) {
	for i, m := range migrations {
		if m.n != uint32(i+1) || m.name == "" || m.run == nil {
			t.Fatalf("migrations[%d] = %d %q", i, m.n, m.name)
		}
	}
}

// fakeMigrations replaces the migrations with n steps that record their
// runs in ran; fail makes a step fail.
func fakeMigrations(t *testing.T, n int, ran *[]uint32, fail map[uint32]error) {
	t.Helper()
	old := migrations
	t.Cleanup(func() { migrations = old })
	migrations = nil
	for i := range n {
		num := uint32(i + 1)
		migrations = append(migrations, migration{n: num, name: "step " + string(rune('a'+i)),
			run: func(_ context.Context, s *Store, k *task) error {
				if err := fail[num]; err != nil {
					return err
				}
				*ran = append(*ran, num)
				k.update(func(st *TaskStatus) { st.Affected++ })
				// A step changes the database, e.g. a marker per step.
				return s.update(func(tx *bolt.Tx) error {
					return tx.Bucket(metaBucket).Put([]byte("step"), []byte{byte(num)})
				})
			}})
	}
}

func schemaAt(t *testing.T, s *Store) uint32 {
	t.Helper()
	var n uint32
	_ = s.db.View(func(tx *bolt.Tx) error { n = schemaOf(tx.Bucket(metaBucket)); return nil })
	return n
}

func setSchema(t *testing.T, root string, n uint32) {
	t.Helper()
	db, err := bolt.Open(filepath.Join(root, dbFile), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err := db.Update(func(tx *bolt.Tx) error { return putSchema(tx.Bucket(metaBucket), n) }); err != nil {
		t.Fatal(err)
	}
}

func preCopies(t *testing.T, root string) []string {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(root, preCopyPrefix+"*"))
	for i := range m {
		m[i] = filepath.Base(m[i])
	}
	return m
}

func TestMigrate(t *testing.T) {
	root := filepath.Join(t.TempDir(), "ns")
	// A database of a version without migrations: schema 0.
	var ran []uint32
	fakeMigrations(t, 0, &ran, nil)
	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	h, _, _, _ := s.Put(strings.NewReader("kept across migrations"))
	_ = s.Close()

	// A version with three: all run, in order, after a copy of store.db.
	fakeMigrations(t, 3, &ran, nil)
	s, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ran, []uint32{1, 2, 3}) || schemaAt(t, s) != 3 {
		t.Fatalf("ran %v, schema %d", ran, schemaAt(t, s))
	}
	k := taskOf(s, "migrate")
	if len(k) != 1 || k[0].State != "done" || k[0].Items != 3 || k[0].Total != 3 || k[0].Affected != 3 ||
		k[0].Detail != "3/3: step c" {
		t.Fatalf("migrate task = %+v", k)
	}
	if got := content(t, s, h); string(got) != "kept across migrations" {
		t.Fatalf("object after migrating = %q", got)
	}
	_ = s.Close()
	if c := preCopies(t, root); !slices.Equal(c, []string{"store.db.pre-0"}) {
		t.Fatalf("copies %v", c)
	}
	// The copy is the database as it was: schema 0, no step marker.
	old, err := bolt.Open(filepath.Join(root, "store.db.pre-0"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = old.View(func(tx *bolt.Tx) error {
		if n := schemaOf(tx.Bucket(metaBucket)); n != 0 || tx.Bucket(metaBucket).Get([]byte("step")) != nil {
			t.Errorf("copy at schema %d", n)
		}
		return nil
	})
	_ = old.Close()

	// The next start has nothing to run, and removes the copy.
	ran = nil
	s, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(ran) != 0 || len(taskOf(s, "migrate")) != 0 {
		t.Fatalf("second start ran %v, tasks %+v", ran, taskOf(s, "migrate"))
	}
	_ = s.Close()
	if c := preCopies(t, root); len(c) != 0 {
		t.Fatalf("copies after the next start %v", c)
	}

	// From version 1 to version 5 (skipping some): 2..5, in order.
	setSchema(t, root, 1)
	fakeMigrations(t, 5, &ran, nil)
	s, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ran, []uint32{2, 3, 4, 5}) || schemaAt(t, s) != 5 {
		t.Fatalf("from 1: ran %v, schema %d", ran, schemaAt(t, s))
	}
	_ = s.Close()
}

// A failing migration stops the start at the schema it reached; the next
// start goes on from there.
func TestMigrateFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "ns")
	var ran []uint32
	fakeMigrations(t, 0, &ran, nil)
	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	broken := errors.New("disk on fire")
	fakeMigrations(t, 3, &ran, map[uint32]error{2: broken})
	if _, err := Open(root); !errors.Is(err, broken) || !strings.Contains(err.Error(), "migration 2 (step b)") {
		t.Fatalf("Open = %v", err)
	}
	db, err := bolt.Open(filepath.Join(root, dbFile), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.View(func(tx *bolt.Tx) error {
		if n := schemaOf(tx.Bucket(metaBucket)); n != 1 {
			t.Errorf("schema after a failure in 2: %d", n)
		}
		return nil
	})
	_ = db.Close()

	ran = nil
	fakeMigrations(t, 3, &ran, nil)
	s, err = Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if !slices.Equal(ran, []uint32{2, 3}) || schemaAt(t, s) != 3 {
		t.Fatalf("after the fix: ran %v, schema %d", ran, schemaAt(t, s))
	}
	// The first copy (schema 0) is kept, besides the one of this start.
	if c := preCopies(t, root); !slices.Equal(c, []string{"store.db.pre-0", "store.db.pre-1"}) {
		t.Fatalf("copies %v", c)
	}
}

// A database written by a later version (a later schema) is refused before
// anything is written to it.
func TestMigrateNewerSchema(t *testing.T) {
	root := filepath.Join(t.TempDir(), "ns")
	var ran []uint32
	fakeMigrations(t, 2, &ran, nil)
	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close() // marks it clean
	setSchema(t, root, 3)
	before, _ := os.ReadFile(filepath.Join(root, dbFile))
	if _, err := Open(root); err == nil || !strings.Contains(err.Error(), "schema 3") ||
		!strings.Contains(err.Error(), "schema 2 at most") {
		t.Fatalf("Open of a later schema = %v", err)
	}
	if after, _ := os.ReadFile(filepath.Join(root, dbFile)); !bytes.Equal(before, after) {
		t.Fatal("refused database changed")
	}
}

// A new store needs no migration: it is at the latest schema at once.
func TestMigrateNewStore(t *testing.T) {
	var ran []uint32
	fakeMigrations(t, 2, &ran, nil)
	root := filepath.Join(t.TempDir(), "ns")
	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if len(ran) != 0 || schemaAt(t, s) != 2 || len(taskOf(s, "migrate")) != 0 || len(preCopies(t, root)) != 0 {
		t.Fatalf("new store: ran %v, schema %d", ran, schemaAt(t, s))
	}
}

// While a namespace is prepared (here: a migration that waits), the server
// answers its status (state starting, the task "migrate") and metrics, and
// 503 to everything else; then it serves.
func TestPrepareDeferred(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Namespaces: map[string]NamespaceConfig{"test": {}},
		Keys: []KeyConfig{{Key: testKey, Namespace: "test",
			Permissions: []Permission{PermRead, PermCreate, PermStatus}}}}
	var ran []uint32
	fakeMigrations(t, 0, &ran, nil)
	auth, err := cfg.Open(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	h, _, _, _ := auth.Namespaces["test"].Put(strings.NewReader("before the upgrade"))
	_ = auth.Close()

	release, running := make(chan struct{}), make(chan struct{})
	fakeMigrations(t, 1, &ran, nil)
	migrations[0].run = func(ctx context.Context, _ *Store, _ *task) error {
		close(running)
		<-release
		return nil
	}
	auth, err = cfg.OpenDeferred(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = auth.Close() })
	srv := Handler(auth, slog.New(slog.DiscardHandler), false)
	do := func(method, path string) (int, http.Header, string) {
		req := httptest.NewRequestWithContext(context.Background(), method, path, nil)
		req.Header.Set("X-API-Key", testKey)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		body, _ := io.ReadAll(w.Result().Body)
		return w.Code, w.Result().Header, string(body)
	}

	var wg sync.WaitGroup
	var readyNames []string
	wg.Go(func() {
		if err := auth.Prepare(context.Background(), slog.New(slog.DiscardHandler), func(name string, _ *Store) {
			readyNames = append(readyNames, name)
		}); err != nil {
			t.Error(err)
		}
	})
	<-running
	if code, hdr, _ := do(http.MethodGet, "/objects/"+h); code != http.StatusServiceUnavailable || hdr.Get("Retry-After") != "10" {
		t.Fatalf("GET while starting = %d, Retry-After %q", code, hdr.Get("Retry-After"))
	}
	code, _, body := do(http.MethodGet, "/status")
	if code != http.StatusOK || !strings.Contains(body, `"state":"starting"`) ||
		!strings.Contains(body, `"name":"migrate","state":"running","detail":"1/1: step a"`) {
		t.Fatalf("status while starting = %d %s", code, body)
	}
	if code, _, body := do(http.MethodGet, "/metrics"); code != http.StatusOK ||
		!strings.Contains(body, `cas_namespace_ready{namespace="test"} 0`) || strings.Contains(body, "cas_objects{") {
		t.Fatalf("metrics while starting = %d %s", code, body)
	}

	close(release)
	wg.Wait()
	if !slices.Equal(readyNames, []string{"test"}) {
		t.Fatalf("ready called for %v", readyNames)
	}
	if code, _, body := do(http.MethodGet, "/objects/"+h); code != http.StatusOK || body != "before the upgrade" {
		t.Fatalf("GET when ready = %d %q", code, body)
	}
	code, _, body = do(http.MethodGet, "/status")
	if code != http.StatusOK || !strings.Contains(body, `"state":"ready"`) || !strings.Contains(body, `"name":"migrate","state":"done"`) ||
		!strings.Contains(body, `"count":1`) {
		t.Fatalf("status when ready = %d %s", code, body)
	}
	if _, _, body := do(http.MethodGet, "/metrics"); !strings.Contains(body, `cas_namespace_ready{namespace="test"} 1`) {
		t.Fatal("metrics: not ready")
	}
}

// The databases open in Prepare, all namespaces at once, while the server
// listens: meanwhile each answers its status (the task "open", the size of
// its file) and 503 to the rest. A database of a later schema fails Prepare.
func TestPrepareOpensDatabases(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Namespaces: map[string]NamespaceConfig{"a": {}, "b": {}},
		Keys: []KeyConfig{{Key: testKey, Namespace: "a", Permissions: []Permission{PermRead, PermStatus}}}}
	auth, err := cfg.Open(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	h, _, _, _ := auth.Namespaces["a"].Put(strings.NewReader("kept"))
	_ = auth.Close()

	auth, err = cfg.OpenDeferred(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = auth.Close() })
	// Not opened yet: the files are free to lock, here until both opens wait.
	var holders []*bolt.DB
	for _, name := range []string{"a", "b"} {
		db, err := bolt.Open(filepath.Join(auth.Namespaces[name].root, dbFile), 0o600, &bolt.Options{Timeout: time.Second})
		if err != nil {
			t.Fatalf("namespace %s: database opened by OpenDeferred: %v", name, err)
		}
		holders = append(holders, db)
	}
	srv := Handler(auth, slog.New(slog.DiscardHandler), false)
	do := func(path string) (int, string) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, path, nil)
		req.Header.Set("X-API-Key", testKey)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		body, _ := io.ReadAll(w.Result().Body)
		return w.Code, string(body)
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		if err := auth.Prepare(context.Background(), slog.New(slog.DiscardHandler), nil); err != nil {
			t.Error(err)
		}
	})
	opening := func(name string) bool {
		k := taskOf(auth.Namespaces[name], "open")
		return len(k) == 1 && k[0].State == "running"
	}
	for deadline := time.Now().Add(3 * time.Second); !opening("a") || !opening("b"); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the namespaces do not open side by side")
		}
	}
	if code, _ := do("/objects/" + h); code != http.StatusServiceUnavailable {
		t.Fatalf("GET while opening = %d", code)
	}
	fi, _ := os.Stat(filepath.Join(auth.Namespaces["a"].root, dbFile))
	code, body := do("/status")
	if code != http.StatusOK || !strings.Contains(body, `"state":"starting"`) ||
		!strings.Contains(body, `"name":"open","state":"running","detail":"store.db"`) ||
		!strings.Contains(body, fmt.Sprintf(`"database_bytes":%d,`, fi.Size())) {
		t.Fatalf("status while opening = %d %s", code, body)
	}
	if code, body := do("/metrics"); code != http.StatusOK || !strings.Contains(body, `cas_namespace_ready{namespace="a"} 0`) {
		t.Fatalf("metrics while opening = %d %s", code, body)
	}
	for _, db := range holders {
		_ = db.Close()
	}
	wg.Wait()
	if code, body := do("/objects/" + h); code != http.StatusOK || body != "kept" {
		t.Fatalf("GET when ready = %d %q", code, body)
	}
	if code, body := do("/status"); code != http.StatusOK || !strings.Contains(body, `"state":"ready"`) ||
		!strings.Contains(body, `"name":"open","state":"done"`) {
		t.Fatalf("status when ready = %d %s", code, body)
	}
	_ = auth.Close()

	// A later schema: OpenDeferred takes it, Prepare refuses it.
	var ran []uint32
	fakeMigrations(t, 1, &ran, nil)
	setSchema(t, filepath.Join(dir, "b"), 2)
	if auth, err = cfg.OpenDeferred(dir, false); err != nil {
		t.Fatal(err)
	}
	if err := auth.Prepare(context.Background(), slog.New(slog.DiscardHandler), nil); err == nil ||
		!strings.Contains(err.Error(), "namespace b") || !strings.Contains(err.Error(), "schema 2") {
		t.Fatalf("Prepare of a later schema = %v", err)
	}
}

// MoveInline works only when inline_max_size changed since it last ran.
func TestMoveInlineOnChange(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	s.InlineMaxSize = 16 << 10
	if err := s.MoveInline(context.Background(), log); err != nil { // first run: records 16 KiB
		t.Fatal(err)
	}
	s.InlineMaxSize = 0
	h, _, _, _ := s.Put(strings.NewReader("small, stored as a file"))
	s.InlineMaxSize = 16 << 10
	if err := s.MoveInline(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	if recordOf(t, s, h).loc == locInline {
		t.Fatal("moved although inline_max_size did not change")
	}
	// Lowered: nothing to move in (the mover moves objects out).
	s.InlineMaxSize = 8 << 10
	if err := s.MoveInline(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	if recordOf(t, s, h).loc == locInline || len(taskOf(s, "move-inline")) != 1 {
		t.Fatalf("after lowering: tasks %+v", taskOf(s, "move-inline"))
	}
	// Raised again: moved in, as a task.
	s.InlineMaxSize = 16 << 10
	if err := s.MoveInline(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	if recordOf(t, s, h).loc != locInline {
		t.Fatal("not moved inline after raising inline_max_size")
	}
	if k := taskOf(s, "move-inline"); len(k) != 1 || k[0].State != "done" || k[0].Affected != 1 ||
		k[0].Detail != "inline_max_size 16.0 KiB" {
		t.Fatalf("move-inline task = %+v", k)
	}
}

// The status tells the database's free pages (freed, e.g., by inline objects
// deleted), which the file keeps.
func TestDatabaseFreeBytes(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	s.InlineMaxSize = 64 << 10
	var hashes []string
	for i := range 50 {
		h, _, _, err := s.Put(bytes.NewReader(bytes.Repeat([]byte{byte(i)}, 40<<10)))
		if err != nil {
			t.Fatal(err)
		}
		hashes = append(hashes, h)
	}
	before, _ := s.Status("test", true)
	for _, h := range hashes {
		if _, _, err := s.Delete(h, time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	after, _ := s.Status("test", true)
	if after.DatabaseBytes < before.DatabaseBytes || after.DatabaseFreeBytes < 1<<20 ||
		after.DatabaseFreeBytes > after.DatabaseBytes {
		t.Fatalf("database %d bytes, %d free (before: %d, %d free)", after.DatabaseBytes, after.DatabaseFreeBytes,
			before.DatabaseBytes, before.DatabaseFreeBytes)
	}
}
