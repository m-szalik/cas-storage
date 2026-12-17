package cas

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// readInfo parses an InfoFile, checking its header.
func readInfo(t *testing.T, data []byte) backendInfo {
	t.Helper()
	if !bytes.HasPrefix(data, []byte(infoHeader)) {
		t.Fatalf("no header:\n%s", data)
	}
	var info backendInfo
	if err := yaml.Unmarshal(data, &info); err != nil {
		t.Fatalf("%v:\n%s", err, data)
	}
	return info
}

func TestWriteInfo(t *testing.T) {
	root := filepath.Join(t.TempDir(), "docs")
	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	archiveDir, oldDir := filepath.Join(t.TempDir(), "docs"), filepath.Join(t.TempDir(), "docs")
	archive, _ := NewFSBackend(archiveDir)
	old, _ := NewFSBackend(oldDir)
	fake, cold := newFakeS3(t)
	remote, err := NewCASBackend(CASConfig{URL: "http://127.0.0.1:1", APIKey: testKey})
	if err != nil {
		t.Fatal(err)
	}
	err = s.SetBackends([]BackendSpec{
		{Name: "archive", Type: "fs", Backend: archive},
		{Name: "cold", Type: "s3", Backend: cold, Fallback: "archive"},
		{Name: "old", Type: "fs", Backend: old, Drain: true},
		{Name: "remote", Type: "cas", Backend: remote},
	}, "cold", []Rule{{Labels: map[string]string{"tier": "archive", "any": ""}, Backend: "archive"}},
		[]Replicator{{Name: "offsite", Target: "archive"}})
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	s.WriteInfo("docs", "host-1", slog.New(slog.NewTextHandler(&logs, nil)))
	if logs.Len() > 0 {
		t.Fatalf("logged: %s", logs.String())
	}

	files := map[string][]byte{}
	for name, dir := range map[string]string{"local": root, "archive": archiveDir, "old": oldDir} {
		data, err := os.ReadFile(filepath.Join(dir, InfoFile))
		if err != nil {
			t.Fatal(err)
		}
		files[name] = data
	}
	files["cold"] = fake.objects["pre/ns/"+InfoFile].data
	want := map[string][]string{
		"local":   {},
		"archive": {"rule any,tier=archive", "fallback of cold", "mirror of replicator offsite"},
		"cold":    {"default"},
		"old":     {"drain"},
	}
	for name, roles := range want {
		info := readInfo(t, files[name])
		if info.Software != "cas-storage" || info.Version != Version || info.Instance != "host-1" ||
			info.Namespace != "docs" || len(info.DatabaseID) != 16 || info.Backend != name || info.Written.IsZero() ||
			!slices.Equal(info.Roles, roles) {
			t.Fatalf("%s: %+v, want roles %q", name, info, roles)
		}
	}
	if len(fake.objects) != 1 {
		t.Fatalf("s3 objects: %d", len(fake.objects))
	}

	// The info files are no objects: not walked, not collected as orphans.
	hash, _, _, err := s.Put(strings.NewReader(strings.Repeat("object ", 10000))) // on cold, the default
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string]Backend{"archive": archive, "cold": cold} {
		var walked []string
		if err := b.Walk(context.Background(), func(b Blob, _ BlobInfo) error {
			walked = append(walked, b.Hash)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if want := map[string]int{"archive": 0, "cold": 1}[name]; len(walked) != want || (want == 1 && walked[0] != hash) {
			t.Fatalf("%s walked %v", name, walked)
		}
	}
	if err := s.CollectOrphans(context.Background(), slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(archiveDir, InfoFile)); err != nil {
		t.Fatal(err)
	}

	// A backend that fails gets a warning; the others are written anyway.
	fake.failPut = true
	_ = os.Remove(filepath.Join(archiveDir, InfoFile))
	logs.Reset()
	s.WriteInfo("docs", "host-2", slog.New(slog.NewTextHandler(&logs, nil)))
	if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "backend=cold") {
		t.Fatalf("logged: %s", logs.String())
	}
	data, err := os.ReadFile(filepath.Join(archiveDir, InfoFile))
	if err != nil || readInfo(t, data).Instance != "host-2" {
		t.Fatalf("archive info: %v", err)
	}
	if left, _ := filepath.Glob(filepath.Join(archiveDir, InfoFile+".*")); len(left) > 0 {
		t.Fatalf("temp files left: %v", left)
	}
}
