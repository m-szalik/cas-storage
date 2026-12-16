package cas

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// backupEntries writes b and answers its entries by name, and their order.
func backupEntries(t *testing.T, b *Backup, blobs bool) (map[string][]byte, []string) {
	t.Helper()
	var buf bytes.Buffer
	if err := b.WriteTo(context.Background(), &buf, "ns", blobs); err != nil {
		t.Fatal(err)
	}
	return readTar(t, &buf)
}

func readTar(t *testing.T, r io.Reader) (map[string][]byte, []string) {
	t.Helper()
	files := map[string][]byte{}
	var names []string
	tr := tar.NewReader(r)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return files, names
		}
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		files[h.Name] = data
		names = append(names, h.Name)
	}
}

func manifestOf(t *testing.T, files map[string][]byte) BackupManifest {
	t.Helper()
	var m BackupManifest
	if err := json.Unmarshal(files["manifest.json"], &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestFullAndIncrementalBackup(t *testing.T) {
	s, _ := Open(t.TempDir())
	s.InlineMaxSize, s.Compress = 16<<10, true
	small, _, _, _ := s.Put(strings.NewReader(`{"a":1}`))
	text, _, _, _ := s.Put(bytes.NewReader(xmlDoc)) // inline, gzipped
	big := bytes.Repeat([]byte{0x9c, 0x01}, 20<<10)
	file, _, _, _ := s.Put(bytes.NewReader(big))
	gone, _, _, _ := s.Put(strings.NewReader("to be deleted"))
	_ = s.SetLabel(small, "kind", "json")

	full, err := s.NewBackup("")
	if err != nil {
		t.Fatal(err)
	}
	files, names := backupEntries(t, full, true)
	if names[0] != "manifest.json" {
		t.Fatalf("first entry %s", names[0])
	}
	if m := manifestOf(t, files); m.Kind != "full" || m.Token != full.Token() || m.Namespace != "ns" || !m.Blobs || m.Objects != 4 {
		t.Fatalf("manifest %+v", m)
	}
	for hash, want := range map[string][]byte{small: []byte(`{"a":1}`), text: xmlDoc, file: big, gone: []byte("to be deleted")} {
		if !bytes.Equal(files["objects/"+hash], want) {
			t.Fatalf("object %s: %d bytes", hash, len(files["objects/"+hash]))
		}
	}
	if string(files["labels/"+small+".json"]) != `{"kind":"json"}` || files["labels/"+text+".json"] != nil {
		t.Fatalf("labels: %q, %q", files["labels/"+small+".json"], files["labels/"+text+".json"])
	}

	// Changes after the full backup.
	added, _, _, _ := s.Put(strings.NewReader("added later"))
	_, _, _, _ = s.Put(bytes.NewReader(xmlDoc)) // a re-put changes nothing
	_ = s.SetLabel(file, "size", "big")
	_ = s.DeleteLabel(small, "kind")
	_, _, _ = s.Delete(gone, time.Now().Add(time.Hour))

	inc, err := s.NewBackup(full.Token())
	if err != nil {
		t.Fatal(err)
	}
	files, names = backupEntries(t, inc, true)
	if m := manifestOf(t, files); m.Kind != "incremental" || m.Since != full.Token() || m.Token != inc.Token() || m.Objects != 1 {
		t.Fatalf("manifest %+v", m)
	}
	want := []string{"manifest.json", "objects/" + added, "labels/" + added + ".json"}
	for _, h := range []string{small, file} {
		want = append(want, "labels/"+h+".json")
	}
	want = append(want, "deleted.txt")
	got := append([]string{}, names...)
	if !sameSet(got, want) || names[len(names)-1] != "deleted.txt" {
		t.Fatalf("entries %v, want %v", names, want)
	}
	if string(files["labels/"+small+".json"]) != `{}` || string(files["labels/"+file+".json"]) != `{"size":"big"}` {
		t.Fatalf("labels %q %q", files["labels/"+small+".json"], files["labels/"+file+".json"])
	}
	if string(files["deleted.txt"]) != gone+"\n" {
		t.Fatalf("deleted.txt %q", files["deleted.txt"])
	}

	// Nothing since the last one: only the manifest.
	again, _ := s.NewBackup(inc.Token())
	if _, names := backupEntries(t, again, true); !reflect.DeepEqual(names, []string{"manifest.json"}) {
		t.Fatalf("empty incremental: %v", names)
	}
	// Without blobs: inline objects only.
	files, _ = backupEntries(t, full, false)
	if files["objects/"+file] != nil || files["objects/"+text] == nil {
		t.Fatal("blobs=false kept a file object or dropped an inline one")
	}
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	m := map[string]int{}
	for _, x := range a {
		m[x]++
	}
	for _, x := range b {
		m[x]--
	}
	for _, n := range m {
		if n != 0 {
			return false
		}
	}
	return true
}

func TestBackupTokens(t *testing.T) {
	s, _ := Open(t.TempDir())
	_, _, _, _ = s.Put(strings.NewReader("one"))
	full, _ := s.NewBackup("")
	id := strings.Split(full.Token(), "-")[0]
	for token, want := range map[string]error{
		"garbage":            ErrBadToken,
		id + "-x":            ErrBadToken,
		id + "-99":           ErrBadToken,
		"0123456789abcdef-1": ErrTokenExpired,
		full.Token():         nil,
		id + "-0":            nil,
	} {
		if _, err := s.NewBackup(token); !errors.Is(err, want) {
			t.Errorf("%q: %v, want %v", token, err, want)
		}
	}
	_, _, _, _ = s.Put(strings.NewReader("two"))
	if n, err := s.TrimLog(time.Now().Add(time.Second)); err != nil || n != 2 {
		t.Fatalf("TrimLog = %d, %v", n, err)
	}
	if _, err := s.NewBackup(full.Token()); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("trimmed token: %v", err)
	}
	latest, _ := s.NewBackup("")
	if _, err := s.NewBackup(latest.Token()); err != nil {
		t.Fatalf("latest token after trim: %v", err)
	}
	if n, _ := s.TrimLog(time.Now().Add(-time.Hour)); n != 0 {
		t.Fatalf("trimmed %d recent entries", n)
	}
}

func TestBackupRoute(t *testing.T) {
	s, _ := Open(t.TempDir())
	hash, _, _, _ := s.Put(strings.NewReader("backed up"))
	srv := httptest.NewServer(withTestKey(Handler(testAuth(s), slog.New(slog.DiscardHandler), false)))
	defer srv.Close()
	get := func(query string) *http.Response {
		resp, err := http.Get(srv.URL + "/backup" + query)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	resp := get("")
	files, _ := readTar(t, resp.Body)
	_ = resp.Body.Close()
	token := resp.Header.Get("X-Backup-Token")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/x-tar" ||
		token == "" || manifestOf(t, files).Token != token || string(files["objects/"+hash]) != "backed up" {
		t.Fatalf("full backup %d token %q, %d entries", resp.StatusCode, token, len(files))
	}
	for query, want := range map[string]int{
		"?since=" + token:           http.StatusOK,
		"?since=bad":                http.StatusBadRequest,
		"?since=0123456789abcdef-0": http.StatusGone,
	} {
		resp := get(query)
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s: %d, want %d", query, resp.StatusCode, want)
		}
	}
	h := withTestKey(Handler(testAuth(s, PermRead), slog.New(slog.DiscardHandler), false))
	if code, _ := call(t, h, http.MethodGet, "/backup", ""); code != http.StatusForbidden {
		t.Fatalf("backup without BACKUP = %d", code)
	}
}
