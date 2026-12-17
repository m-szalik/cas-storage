package cas

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

// backupOf answers a backup of s: full (since "") or incremental.
func backupOf(t *testing.T, s *Store, since string) ([]byte, string) {
	t.Helper()
	b, err := s.NewBackup(since)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := b.WriteTo(context.Background(), &buf, "src", true); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), b.Token()
}

// archive builds a tar of name, body pairs.
func archive(entries ...string) []byte {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for i := 0; i < len(entries); i += 2 {
		_ = tw.WriteHeader(&tar.Header{Name: entries[i], Mode: 0o644, Size: int64(len(entries[i+1]))})
		_, _ = tw.Write([]byte(entries[i+1]))
	}
	_ = tw.Close()
	return buf.Bytes()
}

// blobFiles answers the blob files under the local backend.
func blobFiles(t *testing.T, s *Store) []string {
	t.Helper()
	var out []string
	err := s.backends[locLocal].Backend.Walk(context.Background(), func(b Blob, _ BlobInfo) error {
		out = append(out, b.Hash)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRestore(t *testing.T) {
	ctx := context.Background()
	src, _ := Open(t.TempDir())
	src.InlineMaxSize = 16 << 10
	small, _, _, _ := src.Put(strings.NewReader(`{"a":1}`))
	text, _, _, _ := src.Put(bytes.NewReader(xmlDoc))
	big := bytes.Repeat([]byte{0x9c, 0x01}, 20<<10)
	file, _, _, _ := src.Put(bytes.NewReader(big))
	gone, _, _, _ := src.Put(strings.NewReader("to be deleted"))
	_ = src.SetLabel(small, "kind", "json")
	_ = src.SetLabel(gone, "kind", "old")
	full, token := backupOf(t, src, "")

	added, _, _, _ := src.Put(strings.NewReader("added later"))
	_ = src.SetLabel(file, "size", "big")
	_ = src.DeleteLabel(small, "kind")
	_, _, _ = src.Delete(gone, time.Now().Add(time.Hour))
	inc, token2 := backupOf(t, src, token)

	dst, _ := Open(t.TempDir())
	dst.InlineMaxSize, dst.Compress = 16<<10, true
	res, err := dst.Restore(ctx, bytes.NewReader(full), "", true)
	if err != nil || res.Objects != 4 || res.New != 4 || res.Labels != 2 || res.Manifest.Token != token {
		t.Fatalf("restore full = %+v, %v", res, err)
	}
	for hash, want := range map[string][]byte{small: []byte(`{"a":1}`), text: xmlDoc, file: big} {
		r, _, err := dst.Open(hash)
		if err != nil {
			t.Fatalf("open %s: %v", hash, err)
		}
		got, _ := io.ReadAll(r)
		_ = r.Close()
		if !bytes.Equal(got, want) {
			t.Fatalf("object %s: %d bytes", hash, len(got))
		}
	}
	if !inlineRow(t, dst, small) || !inlineRow(t, dst, text) || inlineRow(t, dst, file) {
		t.Fatal("restored objects not stored like Put stores them")
	}
	if m, _ := dst.Labels(small); m["kind"] != "json" {
		t.Fatalf("labels of small = %v", m)
	}
	if k := taskOf(dst, "restore"); len(k) != 1 || k[0].State != "done" || k[0].Items != 4 || k[0].Total != 4 ||
		k[0].Affected != 4 || k[0].Bytes != int64(len(full)) || !strings.Contains(k[0].Detail, "full of src") {
		t.Fatalf("restore task = %+v", k)
	}

	// A broken chain is refused before anything is applied.
	if _, err := dst.Restore(ctx, bytes.NewReader(inc), "other-1", true); !errors.Is(err, ErrRestoreRefused) {
		t.Fatalf("broken chain = %v", err)
	}
	res, err = dst.Restore(ctx, bytes.NewReader(inc), token, true)
	if err != nil || res.Objects != 1 || res.New != 1 || res.Labels != 3 || res.Deleted != 1 || res.Manifest.Token != token2 {
		t.Fatalf("restore incremental = %+v, %v", res, err)
	}
	if dst.exists(gone) || !dst.exists(added) {
		t.Fatal("incremental restore: deleted object present or added one missing")
	}
	if m, _ := dst.Labels(small); len(m) != 0 {
		t.Fatalf("labels of small = %v", m)
	}
	if m, _ := dst.Labels(file); m["size"] != "big" {
		t.Fatalf("labels of file = %v", m)
	}

	// Applied again: nothing new, last-put times refreshed.
	setPutTime(t, dst, file, time.Unix(1000, 0))
	before := time.Now()
	res, err = dst.Restore(ctx, bytes.NewReader(full), "", true)
	if err != nil || res.Objects != 4 || res.New != 1 { // gone comes back
		t.Fatalf("restore full again = %+v, %v", res, err)
	}
	if rec, _, _ := dst.record(file); rec.mtime.Before(before) {
		t.Fatalf("last-put time of file not refreshed: %v", rec.mtime)
	}
	if st, _ := dst.Status("dst", true); st.Objects.Count != 5 {
		t.Fatalf("objects counted %d, want 5", st.Objects.Count)
	}

	// The restored store backs up incrementally like any other.
	b, _ := dst.NewBackup("")
	files, _ := backupEntries(t, b, true)
	if files["objects/"+added] == nil || string(files["labels/"+gone+".json"]) != `{"kind":"old"}` {
		t.Fatal("backup of the restored store misses objects or labels")
	}
}

func TestRestoreFailureLeavesNothing(t *testing.T) {
	ctx := context.Background()
	big := bytes.Repeat([]byte{0x9c, 0x01}, 20<<10)
	hash, _, _, _ := func() (string, int64, bool, error) {
		s, _ := Open(t.TempDir())
		return s.Put(bytes.NewReader(big))
	}()
	other := strings.Repeat("a", 64)
	manifest := `{"format":1,"kind":"full","objects":2}`

	for _, tc := range []struct {
		name    string
		data    []byte
		del     bool
		wantErr error
	}{
		{"bad content", archive("manifest.json", manifest, "objects/"+hash, string(big), "objects/"+other, "not a"), true, ErrBadArchive},
		{"cut", archive("manifest.json", manifest, "objects/"+hash, string(big))[:20<<10], true, ErrBadArchive},
		{"deletes disabled", archive("manifest.json", manifest, "objects/"+hash, string(big), "deleted.txt", other+"\n"), false, ErrRestoreRefused},
		{"labels of absent", archive("manifest.json", manifest, "objects/"+hash, string(big), "labels/"+other+".json", `{"k":"v"}`), true, ErrRestoreRefused},
		{"bad labels", archive("manifest.json", manifest, "objects/"+hash, string(big), "labels/"+hash+".json", `{"-k":"v"}`), true, ErrBadArchive},
		{"no manifest", archive("objects/"+hash, string(big)), true, ErrBadArchive},
		{"format", archive("manifest.json", `{"format":9}`), true, ErrBadArchive},
		{"unknown entry", archive("manifest.json", manifest, "x", ""), true, ErrBadArchive},
		{"empty", nil, true, ErrBadArchive},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			s, _ := Open(root)
			res, err := s.Restore(ctx, bytes.NewReader(tc.data), "", tc.del)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("restore = %+v, %v; want %v", res, err, tc.wantErr)
			}
			if s.exists(hash) || len(blobFiles(t, s)) != 0 {
				t.Fatal("a failed restore left an object behind")
			}
			if tmp, _ := os.ReadDir(s.tmpDir); len(tmp) != 0 {
				t.Fatalf("staged files left: %v", tmp)
			}
			if k := taskOf(s, "restore"); len(k) != 1 || k[0].State != "failed" || k[0].Error == "" {
				t.Fatalf("restore task = %+v", k)
			}
		})
	}
}

func TestRestoreCancelledAndOneAtATime(t *testing.T) {
	s, _ := Open(t.TempDir())
	big := bytes.Repeat([]byte{0x9c, 0x01}, 20<<10)
	hash, _, _, _ := func() (string, int64, bool, error) {
		o, _ := Open(t.TempDir())
		return o.Put(bytes.NewReader(big))
	}()
	data := archive("manifest.json", `{"format":1,"kind":"full"}`, "objects/"+hash, string(big))

	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	done := make(chan error)
	go func() {
		_, err := s.Restore(ctx, pr, "", true)
		done <- err
	}()
	_, _ = pw.Write(data[:len(data)-1024]) // the object is read, not the archive's end
	if _, err := s.Restore(context.Background(), bytes.NewReader(data), "", true); !errors.Is(err, ErrRestoreRefused) {
		t.Fatalf("second restore = %v", err)
	}
	cancel()
	_ = pw.CloseWithError(context.Canceled) // the connection drops
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled restore = %v", err)
	}
	if k := taskOf(s, "restore"); len(k) != 1 || k[0].State != "cancelled" {
		t.Fatalf("restore task = %+v", k)
	}
	if s.exists(hash) || len(blobFiles(t, s)) != 0 {
		t.Fatal("a cancelled restore left an object behind")
	}

	// Sent again, it completes.
	if res, err := s.Restore(context.Background(), bytes.NewReader(data), "", true); err != nil || res.New != 1 {
		t.Fatalf("restore again = %+v, %v", res, err)
	}
}

func TestRestoreWithLabels(t *testing.T) {
	ctx := context.Background()
	src, _ := Open(t.TempDir())
	labelled, _, _, _ := src.Put(strings.NewReader("labelled"))
	_ = src.SetLabel(labelled, "kind", "txt")
	_ = src.SetLabel(labelled, "source", "src")
	plain, _, _, _ := src.Put(strings.NewReader("plain"))
	shared, _, _, _ := src.Put(strings.NewReader("on both"))
	full, token := backupOf(t, src, "")
	_ = src.DeleteLabel(labelled, "kind")
	_ = src.DeleteLabel(labelled, "source")
	later, _, _, _ := src.Put(strings.NewReader("later"))
	inc, _ := backupOf(t, src, token)

	dst, _ := Open(t.TempDir())
	if _, _, _, err := dst.Put(strings.NewReader("on both")); err != nil {
		t.Fatal(err)
	}
	_ = dst.SetLabel(shared, "owner", "dst")
	extra := map[string]string{"source": "import", "batch": "7"}
	if _, err := dst.RestoreWithLabels(ctx, bytes.NewReader(full), "", true, extra); err != nil {
		t.Fatal(err)
	}
	want := map[string]map[string]string{
		labelled: {"kind": "txt", "source": "import", "batch": "7"},  // over the backup's labels
		plain:    {"source": "import", "batch": "7"},                 // none in the backup
		shared:   {"owner": "dst", "source": "import", "batch": "7"}, // kept those it had
	}
	for hash, w := range want {
		if m, _ := dst.Labels(hash); !maps.Equal(m, w) {
			t.Fatalf("labels of %s = %v, want %v", hash, m, w)
		}
	}
	if got, _ := dst.FindByLabels(map[string]string{"batch": "7"}); len(got) != 3 {
		t.Fatalf("found by the added label: %v", got)
	}
	// All labels removed ({} in the backup): only the added ones.
	if _, err := dst.RestoreWithLabels(ctx, bytes.NewReader(inc), token, true, map[string]string{"batch": "8"}); err != nil {
		t.Fatal(err)
	}
	for hash, w := range map[string]map[string]string{labelled: {"batch": "8"}, later: {"batch": "8"}} {
		if m, _ := dst.Labels(hash); !maps.Equal(m, w) {
			t.Fatalf("labels of %s = %v, want %v", hash, m, w)
		}
	}
}

func TestRestoreWithLabelsTooMany(t *testing.T) {
	ctx := context.Background()
	extra := map[string]string{"a": "1", "b": "2"}
	many := map[string]string{}
	for i := range maxLabels - 1 {
		many[fmt.Sprintf("k%d", i)] = "v"
	}
	body := "too many"
	hash := sha256Hex(body)
	labels, _ := json.Marshal(many)

	// Too many with the labels of the backup: refused while read, nothing stored.
	s, _ := Open(t.TempDir())
	tarball := archive(`manifest.json`, `{"format":1,"kind":"full"}`, "objects/"+hash, body, "labels/"+hash+".json", string(labels))
	if _, err := s.RestoreWithLabels(ctx, bytes.NewReader(tarball), "", false, extra); !errors.Is(err, ErrBadArchive) {
		t.Fatalf("restore = %v, want ErrBadArchive", err)
	}
	if s.exists(hash) {
		t.Fatal("object stored")
	}
	// Too many with the labels it has on the server: refused while committed.
	if _, _, _, err := s.Put(strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	for k, v := range many {
		_ = s.SetLabel(hash, k, v)
	}
	tarball = archive(`manifest.json`, `{"format":1,"kind":"full"}`, "objects/"+hash, body)
	if _, err := s.RestoreWithLabels(ctx, bytes.NewReader(tarball), "", false, extra); !errors.Is(err, ErrRestoreRefused) {
		t.Fatalf("restore = %v, want ErrRestoreRefused", err)
	}
	if m, _ := s.Labels(hash); !maps.Equal(m, many) {
		t.Fatalf("labels changed: %d", len(m))
	}
	if _, err := s.RestoreWithLabels(ctx, bytes.NewReader(tarball), "", false, map[string]string{"a": "1"}); err != nil {
		t.Fatalf("restore with %d labels in all: %v", maxLabels, err)
	}
}

func TestRestoreLabelParameter(t *testing.T) {
	s, _ := Open(t.TempDir())
	t.Cleanup(func() { _ = s.Close() })
	srv := httptest.NewServer(Handler(testAuth(s), slog.New(slog.DiscardHandler), true))
	t.Cleanup(srv.Close)
	body := "object"
	hash := sha256Hex(body)
	tarball := archive(`manifest.json`, `{"format":1,"kind":"full"}`, "objects/"+hash, body)
	for _, tc := range []struct {
		query string
		code  int
	}{
		{"label=nokey", http.StatusBadRequest},
		{"label==v", http.StatusBadRequest},
		{"label=k=", http.StatusBadRequest},
		{"label=k=1&label=k=2", http.StatusBadRequest},
		{"label=bad%20key=v", http.StatusBadRequest},
		{"label=k=v&label=x=a%3Db", http.StatusOK},
	} {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/restore?"+tc.query, bytes.NewReader(tarball))
		req.Header.Set("X-API-Key", testKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.code {
			t.Fatalf("%s: %d, want %d", tc.query, resp.StatusCode, tc.code)
		}
	}
	if m, _ := s.Labels(hash); !maps.Equal(m, map[string]string{"k": "v", "x": "a=b"}) {
		t.Fatalf("labels = %v", m)
	}
}
