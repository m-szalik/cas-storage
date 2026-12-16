package cas

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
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

func TestMirror(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	ctx := context.Background()
	s, err := Open(filepath.Join(t.TempDir(), "ns"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.InlineMaxSize, s.Compress = 64, true
	plain := plainMem{newMemBackend()}
	err = s.SetBackends([]BackendSpec{{Name: "plain", Type: "mem", Backend: plain}}, "", []string{"plain"}, []Rule{
		{Labels: map[string]string{"mirror": "no"}, Backend: LocalBackend, Mirror: []string{}},
		{Labels: map[string]string{"tier": "plain"}, Backend: "plain"},
	})
	if err != nil {
		t.Fatal(err)
	}
	doc, _, _, _ := s.Put(bytes.NewReader(xmlDoc)) // stored gzipped
	small, _, _, _ := s.Put(strings.NewReader("small object"))
	if n := len(s.moveQ); n != 2 {
		t.Fatalf("mover notified of %d new objects, want 2", n)
	}
	if err := s.moveAll(ctx, log); err != nil {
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
	st, byName := backendStatus(t, s)
	if st.Objects.Mirrors.Count != 2 || byName["plain"].Objects.Count != 2 || byName["local"].Objects.Count != 1 {
		t.Fatalf("mirrors %+v, backends %+v", st.Objects.Mirrors, st.Backends)
	}
	page, err := s.List(ListOptions{Limit: 10})
	if err != nil || len(page.Objects) != 2 || !slices.Equal(page.Objects[0].Mirrors, []string{"plain"}) {
		t.Fatalf("list = %+v, %v", page, err)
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
	cs, _ := s.copies(doc)
	if locOf(t, s, doc) != "plain" || len(cs) != 0 || !bytes.Equal(content(t, s, doc), xmlDoc) {
		t.Fatalf("after promotion: on %s, copies %+v", locOf(t, s, doc), cs)
	}

	// A rule with an empty mirror removes the copies.
	_ = s.SetLabel(small, "mirror", "no")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if _, err := plain.Stat(Blob{Hash: small}); err == nil {
		t.Fatal("unwanted mirror copy kept")
	}
	if st, _ := backendStatus(t, s); st.Objects.Mirrors.Count != 0 {
		t.Fatalf("mirrors %+v", st.Objects.Mirrors)
	}

	// Delete removes the mirror copies too.
	_ = s.DeleteLabel(small, "mirror")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if _, err := plain.Stat(Blob{Hash: small}); err != nil {
		t.Fatalf("mirror copy not added back: %v", err)
	}
	if _, deleted, err := s.Delete(small, time.Now().Add(time.Hour)); err != nil || !deleted {
		t.Fatalf("delete: %v %v", deleted, err)
	}
	if _, err := plain.Stat(Blob{Hash: small}); err == nil {
		t.Fatal("mirror copy kept after delete")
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

	f.failPut = false
	if err := s.moveAll(ctx, log); err != nil {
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
	st, byName = backendStatus(t, s)
	if st.Objects.Fallback != 0 || byName["s3"].Unavailable || byName["s3"].Objects.Count != 3 {
		t.Fatalf("status %+v, backends %+v", st.Objects, st.Backends)
	}
	if string(content(t, s, h2)) != "written while s3 is skipped" {
		t.Fatal("content on s3 differs")
	}
}

// A fallback that is a mirror keeps the object as its mirror copy once it
// reaches its backend.
func TestFallbackMirror(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	s, err := Open(filepath.Join(t.TempDir(), "ns"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	f, b := newFakeS3(t)
	err = s.SetBackends([]BackendSpec{{Name: "s3", Type: "s3", Backend: b, Fallback: LocalBackend}}, "s3", []string{LocalBackend}, nil)
	if err != nil {
		t.Fatal(err)
	}
	f.failPut = true
	h, _, _, err := s.Put(strings.NewReader("mirrored on the fallback"))
	if err != nil {
		t.Fatal(err)
	}
	f.failPut = false
	if err := s.moveAll(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	cs, _ := s.copies(h)
	if locOf(t, s, h) != "s3" || len(cs) != 1 || s.locName(cs[0].loc) != "local" {
		t.Fatalf("on %s, copies %+v", locOf(t, s, h), cs)
	}
	if _, err := os.Stat(objectPath(s, h)); err != nil {
		t.Fatalf("mirror copy on the fallback: %v", err)
	}
}

func TestMirrorConfig(t *testing.T) {
	dir := t.TempDir()
	parse := func(text string) error {
		var c Config
		if err := yaml.Unmarshal([]byte(text), &c); err != nil {
			t.Fatal(err)
		}
		auth, err := c.Open(filepath.Join(dir, "data"), false)
		if err == nil {
			_ = auth.Close()
		}
		return err
	}
	a := "a: {type: fs, path: " + filepath.Join(dir, "a")
	if err := parse("backends: {" + a + ", fallback: local}}\nnamespaces: {docs: {backend: a, mirror: [local], rules: [{labels: {x: y}, backend: a, mirror: []}]}}"); err != nil {
		t.Fatal(err)
	}
	for text, want := range map[string]string{
		"backends: {" + a + ", fallback: a}}":    "fallback to itself",
		"backends: {" + a + ", fallback: nope}}": `fallback "nope" is not configured`,
		"backends: {" + a + ", fallback: b}, b: {type: fs, path: " + filepath.Join(dir, "b") + ", drain: true}}": `fallback "b" is drained`,
		"namespaces: {docs: {mirror: [nope]}}":                                            `mirror backend "nope" is not configured`,
		"namespaces: {docs: {rules: [{labels: {a: b}, backend: local, mirror: [nope]}]}}": `rule #1: mirror backend "nope"`,
	} {
		if err := parse(text); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", text, err, want)
		}
	}
}
