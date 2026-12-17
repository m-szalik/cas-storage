package cas

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func sha256Hex(data string) string {
	h := sha256.Sum256([]byte(data))
	return hex.EncodeToString(h[:])
}

// backendStatus answers the status of the backends of s by name.
func backendStatus(t *testing.T, s *Store) (NamespaceStatus, map[string]BackendStatus) {
	t.Helper()
	st, err := s.Status("ns", false)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]BackendStatus{}
	for _, b := range st.Backends {
		byName[b.Name] = b
	}
	return st, byName
}

// replicatorTask answers the task of the replicator name.
func replicatorTask(t *testing.T, s *Store, name string) TaskStatus {
	t.Helper()
	for _, k := range s.replicatorTasks() {
		if k.Detail == name {
			return k
		}
	}
	t.Fatalf("no replicator %s", name)
	return TaskStatus{}
}

func recordOf(t *testing.T, s *Store, hash string) record {
	t.Helper()
	rec, found, err := s.record(hash)
	if err != nil || !found {
		t.Fatalf("record of %s: %v %v", hash, found, err)
	}
	return rec
}

func replicatorOf(s *Store, name string) *replicator {
	for _, r := range s.replicators {
		if r.name == name {
			return r
		}
	}
	return nil
}

// replicateAll drains the queue of the replicator name.
func replicateAll(t *testing.T, s *Store, name string) error {
	t.Helper()
	return s.replicate(context.Background(), slog.New(slog.DiscardHandler), replicatorOf(s, name))
}

func TestMirror(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "ns")
	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.InlineMaxSize, s.Compress = 64, true
	plain := plainMem{newMemBackend()}
	archive, err := NewFSBackend(filepath.Join(root, "..", "archive"))
	if err != nil {
		t.Fatal(err)
	}
	specs := []BackendSpec{{Name: "plain", Type: "mem", Backend: plain}, {Name: "archive", Type: "fs", Backend: archive}}
	rules := []Rule{{Labels: map[string]string{"tier": "plain"}, Backend: "plain"}}
	repls := []Replicator{
		{Name: "everything", Target: "plain"},
		{Name: "videos", Labels: map[string]string{"kind": "video"}, Target: "archive"},
	}
	if err := s.SetBackends(specs, "", rules, repls); err != nil {
		t.Fatal(err)
	}
	if k := replicatorTask(t, s, "videos"); k.State != replInSync || k.Replication.Target != "archive" || k.Replication.Kind != kindMirror {
		t.Fatalf("idle replicator task = %+v %+v", k, k.Replication)
	}
	doc, _, _, _ := s.Put(bytes.NewReader(xmlDoc)) // stored gzipped
	small, _, _, _ := s.Put(strings.NewReader("small object"))
	k := replicatorTask(t, s, "everything")
	if k.State != replWorking || k.Replication.Pending.Count != 2 || k.Replication.LagSeconds <= 0 {
		t.Fatalf("replicator with new objects = %+v %+v", k, k.Replication)
	}

	// The queue outlives a restart.
	if err := s.SetBackends(specs, "", rules, repls); err != nil {
		t.Fatal(err)
	}
	if k := replicatorTask(t, s, "everything"); k.Replication.Pending.Count != 2 {
		t.Fatalf("pending after a restart = %+v", k.Replication.Pending)
	}

	if err := replicateAll(t, s, "everything"); err != nil {
		t.Fatal(err)
	}
	if _, err := plain.Stat(Blob{Hash: doc}); err != nil {
		t.Fatalf("gzip object not mirrored plain: %v", err)
	}
	if _, err := plain.Stat(Blob{Hash: small}); err != nil {
		t.Fatalf("inline object not mirrored: %v", err)
	}
	if locOf(t, s, doc) != "local" || locOf(t, s, small) != "inline" {
		t.Fatalf("primary copies moved to %s, %s", locOf(t, s, doc), locOf(t, s, small))
	}
	k = replicatorTask(t, s, "everything")
	if r := k.Replication; k.State != replInSync || r.Pending.Count != 0 || r.Copied.Count != 2 || r.Copies.Count != 2 ||
		r.LagSeconds != 0 || r.LastSuccess == nil {
		t.Fatalf("replicator after its work = %+v %+v", k, r)
	}
	st, byName := backendStatus(t, s)
	if st.Objects.Mirrors.Count != 2 || byName["plain"].Objects.Count != 2 || byName["local"].Objects.Count != 1 {
		t.Fatalf("mirrors %+v, backends %+v", st.Objects.Mirrors, st.Backends)
	}
	page, err := s.List(ListOptions{Limit: 10})
	if err != nil || len(page.Objects) != 2 || !slices.Equal(page.Objects[0].Mirrors, []string{"plain"}) {
		t.Fatalf("list = %+v, %v", page, err)
	}

	// A full scan finds nothing to do.
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if k := replicatorTask(t, s, "everything"); k.Replication.Pending.Count != 0 {
		t.Fatalf("pending after a scan = %+v", k.Replication.Pending)
	}

	// The orphan collection leaves mirror copies alone.
	if err := s.CollectOrphans(ctx, log); err != nil {
		t.Fatal(err)
	}
	if _, err := plain.Stat(Blob{Hash: doc}); err != nil {
		t.Fatalf("mirror copy collected as an orphan: %v", err)
	}

	// Reads fall back to the mirror copy.
	if err := os.Remove(s.backends[locLocal].Backend.(*FSBackend).path(Blob{Hash: doc, Gzip: true})); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(content(t, s, doc), xmlDoc) {
		t.Fatal("read from the mirror copy differs")
	}

	// A rule placing it on the mirror promotes the copy.
	_ = s.SetLabel(doc, "tier", "plain")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	cs := recordOf(t, s, doc).copies
	if locOf(t, s, doc) != "plain" || len(cs) != 0 || !bytes.Equal(content(t, s, doc), xmlDoc) {
		t.Fatalf("after promotion: on %s, copies %+v", locOf(t, s, doc), cs)
	}

	// A label change queues the object for the replicator it now matches;
	// the mover removes the copy once it no longer does.
	_ = s.SetLabel(small, "kind", "video")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if k := replicatorTask(t, s, "videos"); k.Replication.Pending.Count != 1 {
		t.Fatalf("videos pending = %+v", k.Replication.Pending)
	}
	if err := replicateAll(t, s, "videos"); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.Stat(Blob{Hash: small}); err != nil {
		t.Fatalf("video not mirrored: %v", err)
	}
	_ = s.DeleteLabel(small, "kind")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.Stat(Blob{Hash: small}); err == nil {
		t.Fatal("unwanted mirror copy kept")
	}

	// Delete removes the mirror copies and the pending work.
	other, _, _, _ := s.Put(strings.NewReader("deleted before its copy"))
	for _, h := range []string{small, other} {
		if _, deleted, err := s.Delete(h, time.Now().Add(time.Hour)); err != nil || !deleted {
			t.Fatalf("delete: %v %v", deleted, err)
		}
	}
	if _, err := plain.Stat(Blob{Hash: small}); err == nil {
		t.Fatal("mirror copy kept after delete")
	}
	if k := replicatorTask(t, s, "everything"); k.Replication.Pending.Count != 0 {
		t.Fatalf("pending after delete = %+v", k.Replication.Pending)
	}
	if st, byName := backendStatus(t, s); st.Objects.Mirrors.Count != 0 || byName["plain"].Objects.Count != 1 {
		t.Fatalf("mirrors %+v, backends %+v", st.Objects.Mirrors, st.Backends)
	}

	// Counted again from the catalog, the counts agree.
	before, _ := backendStatus(t, s)
	s.counts = counts{}
	if err := s.countObjects(); err != nil {
		t.Fatal(err)
	}
	if after, _ := backendStatus(t, s); after.Objects != before.Objects {
		t.Fatalf("recounted %+v, was %+v", after.Objects, before.Objects)
	}

	// A replicator no longer configured leaves no queue behind.
	_, _, _, _ = s.Put(strings.NewReader("queued, then unconfigured"))
	if err := s.SetBackends(specs, "", rules, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.SetBackends(specs, "", rules, repls); err != nil {
		t.Fatal(err)
	}
	if k := replicatorTask(t, s, "everything"); k.Replication.Pending.Count != 0 {
		t.Fatalf("pending of a re-added replicator = %+v", k.Replication.Pending)
	}
}

func TestFallback(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "ns"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	f, b := newFakeS3(t)
	err = s.SetBackends([]BackendSpec{{Name: "s3", Type: "s3", Backend: b, Fallback: LocalBackend}}, "s3", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	const repl = "fallback:s3"
	if k := replicatorTask(t, s, repl); k.State != replInSync || k.Replication.Source != "local" || k.Replication.Target != "s3" {
		t.Fatalf("fallback replicator = %+v %+v", k, k.Replication)
	}
	f.failPut = true
	h1, _, _, err := s.Put(strings.NewReader("written while s3 is down"))
	if err != nil {
		t.Fatalf("put with s3 down: %v", err)
	}
	h2, _, _, err := s.Put(strings.NewReader("written while s3 is skipped"))
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{h1, h2} {
		if rec, _, _ := s.record(h); s.locName(rec.loc) != "local" || !rec.fallback {
			t.Fatalf("%s on %s, fallback %v", h, s.locName(rec.loc), rec.fallback)
		}
	}
	st, byName := backendStatus(t, s)
	if st.Objects.Fallback != 2 || !byName["s3"].Unavailable || byName["s3"].Fallback != "local" {
		t.Fatalf("status %+v, backends %+v", st.Objects, st.Backends)
	}
	if string(content(t, s, h1)) != "written while s3 is down" {
		t.Fatal("content on the fallback differs")
	}
	data := "restored while s3 is down"
	h3 := sha256Hex(data)
	if _, err := s.Restore(ctx, bytes.NewReader(archive("manifest.json", `{"format":1,"kind":"full"}`, "objects/"+h3, data)), "", false); err != nil {
		t.Fatalf("restore with s3 down: %v", err)
	}
	if rec, _, _ := s.record(h3); s.locName(rec.loc) != "local" || !rec.fallback {
		t.Fatalf("restored on %s, fallback %v", s.locName(rec.loc), rec.fallback)
	}
	if k := replicatorTask(t, s, repl); k.State != replWorking || k.Replication.Pending.Count != 3 {
		t.Fatalf("fallback replicator = %+v %+v", k, k.Replication)
	}

	// The mover leaves them to the replicator, so a backend that is down
	// does not hold it up.
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if err := replicateAll(t, s, repl); err == nil {
		t.Fatal("replication with s3 down succeeded")
	}
	k := replicatorTask(t, s, repl)
	if r := k.Replication; k.State != replFailing || !strings.Contains(k.Error, "SlowDown") || r.FailingSince == nil ||
		r.RetryAt == nil || r.Pending.Count != 3 {
		t.Fatalf("failing replicator = %+v %+v", k, r)
	}
	nst, err := s.Status("ns", false)
	if err != nil {
		t.Fatal(err)
	}
	var metrics bytes.Buffer
	writeReplicatorMetrics(&promWriter{w: &metrics}, []nsStat{{"ns", nst}})
	labels := `{namespace="ns",replicator="fallback:s3",kind="fallback",target="s3"}`
	for _, want := range []string{"cas_replicator_up" + labels + " 0", "cas_replicator_pending_objects" + labels + " 3",
		"# TYPE cas_replicator_copied_total counter"} {
		if !strings.Contains(metrics.String(), want) {
			t.Fatalf("metrics lack %q:\n%s", want, metrics.String())
		}
	}

	f.failPut = false
	if err := replicateAll(t, s, repl); err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{h1, h2, h3} {
		if rec, _, _ := s.record(h); s.locName(rec.loc) != "s3" || rec.fallback {
			t.Fatalf("%s on %s, fallback %v", h, s.locName(rec.loc), rec.fallback)
		}
		if _, err := os.Stat(objectPath(s, h)); !os.IsNotExist(err) {
			t.Fatalf("fallback copy kept: %v", err)
		}
	}
	k = replicatorTask(t, s, repl)
	if r := k.Replication; k.State != replInSync || r.FailingSince != nil || r.Copied.Count != 3 || r.Pending.Count != 0 {
		t.Fatalf("replicator after recovery = %+v %+v", k, r)
	}
	st, byName = backendStatus(t, s)
	if st.Objects.Fallback != 0 || byName["s3"].Unavailable || byName["s3"].Objects.Count != 3 {
		t.Fatalf("status %+v, backends %+v", st.Objects, st.Backends)
	}
	if string(content(t, s, h2)) != "written while s3 is skipped" {
		t.Fatal("content on s3 differs")
	}
}

// A fallback that is a mirror target keeps the object as its mirror copy
// once it reaches its backend.
func TestFallbackMirror(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "ns"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	f, b := newFakeS3(t)
	err = s.SetBackends([]BackendSpec{{Name: "s3", Type: "s3", Backend: b, Fallback: LocalBackend}}, "s3", nil,
		[]Replicator{{Name: "on-site", Target: LocalBackend}})
	if err != nil {
		t.Fatal(err)
	}
	f.failPut = true
	h, _, _, err := s.Put(strings.NewReader("mirrored on the fallback"))
	if err != nil {
		t.Fatal(err)
	}
	f.failPut = false
	if err := replicateAll(t, s, "fallback:s3"); err != nil {
		t.Fatal(err)
	}
	if err := replicateAll(t, s, "on-site"); err != nil {
		t.Fatal(err)
	}
	cs := recordOf(t, s, h).copies
	if locOf(t, s, h) != "s3" || len(cs) != 1 || s.locName(cs[0].loc) != "local" {
		t.Fatalf("on %s, copies %+v", locOf(t, s, h), cs)
	}
	if _, err := os.Stat(objectPath(s, h)); err != nil {
		t.Fatalf("mirror copy on the fallback: %v", err)
	}
}

func TestReplicatorConfig(t *testing.T) {
	dir := t.TempDir()
	parse := func(text string) (*Auth, error) {
		var c Config
		if err := yaml.Unmarshal([]byte(text), &c); err != nil {
			t.Fatal(err)
		}
		return c.Open(filepath.Join(dir, "data"), false)
	}
	a := "a: {type: fs, path: " + filepath.Join(dir, "a")
	auth, err := parse("backends: {" + a + ", fallback: local}}\nnamespaces: {docs: {backend: a, replicators: [{name: copy, target: local}, {name: videos, labels: {kind: video}, target: a}]}}")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, r := range auth.Namespaces["docs"].replicators {
		names = append(names, r.name+">"+auth.Namespaces["docs"].locName(r.target))
	}
	_ = auth.Close()
	if !slices.Equal(names, []string{"copy>local", "fallback:a>a", "videos>a"}) {
		t.Fatalf("replicators = %v", names)
	}
	for text, want := range map[string]string{
		"backends: {" + a + ", fallback: a}}":    "fallback to itself",
		"backends: {" + a + ", fallback: nope}}": `fallback "nope" is not configured`,
		"backends: {" + a + ", fallback: b}, b: {type: fs, path: " + filepath.Join(dir, "b") + ", drain: true}}": `fallback "b" is drained`,
		"namespaces: {docs: {replicators: [{name: x, target: nope}]}}":                                           `target "nope" is not configured`,
		"namespaces: {docs: {replicators: [{name: x}]}}":                                                         "target required",
		"namespaces: {docs: {replicators: [{name: x, target: local}, {name: x, target: local}]}}":                "configured twice",
		"namespaces: {docs: {replicators: [{name: 'a:b', target: local}]}}":                                      "invalid name",
		"backends: {" + a + ", drain: true}}\nnamespaces: {docs: {replicators: [{name: x, target: a}]}}":         `target "a" is drained`,
	} {
		if auth, err := parse(text); err == nil || !strings.Contains(err.Error(), want) {
			if err == nil {
				_ = auth.Close()
			}
			t.Errorf("%s: %v, want %q", text, err, want)
		}
	}
}

// The replicator's worker keeps up with concurrent writes and deletes.
func TestReplicatorWorker(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "ns"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	mirror := newMemBackend()
	err = s.SetBackends([]BackendSpec{{Name: "m", Type: "mem", Backend: mirror}}, "", nil, []Replicator{{Name: "all", Target: "m"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.RunMover(ctx, slog.New(slog.DiscardHandler), 0)
	var wg sync.WaitGroup
	hashes := make([]string, 40)
	for i := range hashes {
		wg.Go(func() {
			h, _, _, err := s.Put(strings.NewReader(fmt.Sprintf("object %d", i)))
			if err != nil {
				t.Error(err)
			}
			hashes[i] = h
			if i%4 == 0 {
				_, _, _ = s.Delete(h, time.Now().Add(time.Hour))
			}
		})
	}
	wg.Wait()
	deadline := time.Now().Add(10 * time.Second)
	for {
		k := replicatorTask(t, s, "all")
		if k.State == replInSync {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("replicator still %s: %+v", k.State, k.Replication)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for i, h := range hashes {
		_, err := mirror.Stat(Blob{Hash: h})
		if (i%4 != 0) != (err == nil) {
			t.Errorf("object %d (deleted %v): mirror copy %v", i, i%4 == 0, err)
		}
	}
	if st, _ := backendStatus(t, s); st.Objects.Mirrors.Count != 30 {
		t.Fatalf("mirror copies = %+v", st.Objects.Mirrors)
	}
}
