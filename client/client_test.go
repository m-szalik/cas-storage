package client

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/m-szalik/cas-storage/cas"
)

const testKey = "client-key-0123456789"

// newServer serves one namespace; testKey may do perms (all when none given).
func newServer(t *testing.T, perms ...cas.Permission) *httptest.Server {
	t.Helper()
	if len(perms) == 0 {
		perms = []cas.Permission{cas.PermRead, cas.PermCreate, cas.PermDelete, cas.PermLabel, cas.PermBackup}
	}
	auth, err := cas.Config{
		Namespaces: map[string]cas.NamespaceConfig{"test": {}},
		Keys:       []cas.KeyConfig{{Key: testKey, Namespace: "test", Permissions: perms}},
	}.Open(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(cas.Handler(auth, slog.New(slog.DiscardHandler), true))
	t.Cleanup(srv.Close)
	return srv
}

func TestRoundTrip(t *testing.T) {
	srv := newServer(t)
	c := New(srv.URL, WithAPIKey(testKey))
	ctx := context.Background()

	body := []byte("hello, cas")
	hash, err := c.PutObject(ctx, body)
	if err != nil {
		t.Fatal(err)
	}
	streamed, err := c.PutStream(ctx, bytes.NewReader(body))
	if err != nil || streamed != hash {
		t.Fatalf("PutStream = %q, %v; want %q", streamed, err, hash)
	}

	got, err := c.GetObject(ctx, hash)
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("GetObject = %q, %v", got, err)
	}
	r, err := c.OpenObject(ctx, hash)
	if err != nil {
		t.Fatal(err)
	}
	streamedBody, _ := io.ReadAll(r)
	_ = r.Close()
	if !bytes.Equal(streamedBody, body) {
		t.Fatalf("OpenObject = %q", streamedBody)
	}

	if ok, err := c.HeadObject(ctx, hash); err != nil || !ok {
		t.Fatalf("HeadObject = %v, %v", ok, err)
	}
	missing := strings.Repeat("0", 64)
	if ok, err := c.HeadObject(ctx, missing); err != nil || ok {
		t.Fatalf("HeadObject(missing) = %v, %v", ok, err)
	}

	size, deleted, err := c.DeleteObject(ctx, hash, time.Now().Add(time.Minute))
	if err != nil || !deleted || size != int64(len(body)) {
		t.Fatalf("DeleteObject = %d, %v, %v", size, deleted, err)
	}
	if _, deleted, err := c.DeleteObject(ctx, hash, time.Now().Add(time.Minute)); err != nil || deleted {
		t.Fatalf("DeleteObject(again) = %v, %v", deleted, err)
	}
}

func TestLabels(t *testing.T) {
	srv := newServer(t)
	c := New(srv.URL, WithAPIKey(testKey))
	ctx := context.Background()

	a, _ := c.PutObject(ctx, []byte("a"))
	b, _ := c.PutObject(ctx, []byte("b"))
	if labels, err := c.Labels(ctx, a); err != nil || len(labels) != 0 {
		t.Fatalf("Labels(unlabelled) = %v, %v", labels, err)
	}
	for _, l := range [][3]string{{a, "kind", "pdf"}, {a, "src/site", "x y&z"}, {b, "kind", "xml"}} {
		if err := c.SetLabel(ctx, l[0], l[1], l[2]); err != nil {
			t.Fatalf("SetLabel %v: %v", l, err)
		}
	}
	labels, err := c.Labels(ctx, a)
	if err != nil || len(labels) != 2 || labels["kind"] != "pdf" || labels["src/site"] != "x y&z" {
		t.Fatalf("Labels = %v, %v", labels, err)
	}
	if got, err := c.FindByLabels(ctx, map[string]string{"kind": "pdf", "src/site": "x y&z"}); err != nil || len(got) != 1 || got[0] != a {
		t.Fatalf("FindByLabels(kind=pdf, src/site) = %v, %v", got, err)
	}
	if got, err := c.FindByLabels(ctx, map[string]string{"kind": ""}); err != nil || len(got) != 2 {
		t.Fatalf("FindByLabels(kind) = %v, %v", got, err)
	}
	if err := c.DeleteLabel(ctx, a, "src/site"); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteLabel(ctx, a, "src/site"); err != nil {
		t.Fatalf("DeleteLabel(again) = %v", err)
	}
	if got, err := c.FindByLabels(ctx, map[string]string{"src/site": ""}); err != nil || len(got) != 0 {
		t.Fatalf("FindByLabels(src/site) after delete = %v, %v", got, err)
	}

	if err := c.ReplaceLabels(ctx, b, map[string]string{"lang": "en"}); err != nil {
		t.Fatal(err)
	}
	if labels, err := c.Labels(ctx, b); err != nil || len(labels) != 1 || labels["lang"] != "en" {
		t.Fatalf("Labels after ReplaceLabels = %v, %v", labels, err)
	}

	missing := strings.Repeat("0", 64)
	if err := c.ReplaceLabels(ctx, missing, nil); err == nil {
		t.Fatal("ReplaceLabels(missing): no error")
	}
	if _, err := c.Labels(ctx, missing); err == nil {
		t.Fatal("Labels(missing): no error")
	}
	if err := c.SetLabel(ctx, missing, "k", "v"); err == nil {
		t.Fatal("SetLabel(missing): no error")
	}
	if _, err := c.FindByLabels(ctx, nil); err == nil {
		t.Fatal("FindByLabels(nil): no error")
	}
}

func TestAPIKey(t *testing.T) {
	srv := newServer(t, cas.PermRead)
	ctx := context.Background()
	if _, err := New(srv.URL).PutObject(ctx, []byte("x")); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("PutObject without key = %v, want 401", err)
	}
	if _, err := New(srv.URL, WithAPIKey(testKey)).PutObject(ctx, []byte("x")); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("PutObject read-only = %v, want 403", err)
	}
	if ok, err := New(srv.URL, WithAPIKey(testKey)).HeadObject(ctx, strings.Repeat("0", 64)); err != nil || ok {
		t.Fatalf("HeadObject = %v, %v", ok, err)
	}
}

func TestBackupAndRestore(t *testing.T) {
	ctx := context.Background()
	src := New(newServer(t).URL, WithAPIKey(testKey))
	dst := New(newServer(t).URL, WithAPIKey(testKey))

	a, _ := src.PutObject(ctx, []byte("object a"))
	b, _ := src.PutObject(ctx, []byte("object b"))
	_ = src.SetLabel(ctx, a, "kind", "a")
	_ = src.SetLabel(ctx, b, "kind", "b")

	full, token, err := src.Backup(ctx, "", true)
	if err != nil || token == "" {
		t.Fatalf("full backup: %q, %v", token, err)
	}
	fullData, _ := io.ReadAll(full)
	_ = full.Close()

	c, _ := src.PutObject(ctx, []byte("object c"))
	_ = src.DeleteLabel(ctx, a, "kind")
	_ = src.SetLabel(ctx, a, "new", "1")
	if _, deleted, err := src.DeleteObject(ctx, b, time.Now().Add(time.Hour)); err != nil || !deleted {
		t.Fatalf("delete b: %v, %v", deleted, err)
	}
	inc, token2, err := src.Backup(ctx, token, true)
	if err != nil {
		t.Fatal(err)
	}
	incData, _ := io.ReadAll(inc)
	_ = inc.Close()

	// An incremental backup that does not follow the previous one is refused.
	if _, err := dst.Restore(ctx, bytes.NewReader(incData), "other-0"); err == nil {
		t.Fatal("broken chain restored")
	}
	res, err := dst.Restore(ctx, bytes.NewReader(fullData), "")
	if err != nil || res.Objects != 2 || res.Labels != 2 || res.Manifest.Token != token {
		t.Fatalf("restore full = %+v, %v", res, err)
	}
	res, err = dst.Restore(ctx, bytes.NewReader(incData), token)
	if err != nil || res.Objects != 1 || res.Deleted != 1 || res.Manifest.Token != token2 {
		t.Fatalf("restore incremental = %+v, %v", res, err)
	}
	if ok, _ := dst.HeadObject(ctx, b); ok {
		t.Fatal("deleted object restored")
	}
	if got, _ := dst.GetObject(ctx, c); string(got) != "object c" {
		t.Fatalf("object c = %q", got)
	}
	if m, _ := dst.Labels(ctx, a); len(m) != 1 || m["new"] != "1" {
		t.Fatalf("labels of a = %v", m)
	}

	if _, _, err := src.Backup(ctx, "0123456789abcdef-0", true); err != ErrBackupExpired {
		t.Fatalf("foreign token = %v", err)
	}
}

// TestRestoreOnOlderServer restores labels label by label on a server
// without PUT /objects/{hash}/labels.
func TestRestoreOnOlderServer(t *testing.T) {
	ctx := context.Background()
	src := New(newServer(t).URL, WithAPIKey(testKey))
	a, _ := src.PutObject(ctx, []byte("object a"))
	_ = src.SetLabel(ctx, a, "kind", "a")
	full, _, err := src.Backup(ctx, "", true)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(full)
	_ = full.Close()

	newer := newServer(t)
	older := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/labels") {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		newer.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(older.Close)
	dst := New(older.URL, WithAPIKey(testKey))
	_, _ = dst.PutObject(ctx, []byte("object a"))
	_ = dst.SetLabel(ctx, a, "stale", "x")

	if res, err := dst.Restore(ctx, bytes.NewReader(data), ""); err != nil || res.Labels != 1 {
		t.Fatalf("restore = %+v, %v", res, err)
	}
	if m, _ := dst.Labels(ctx, a); len(m) != 1 || m["kind"] != "a" {
		t.Fatalf("labels of a = %v", m)
	}
}

func TestRestoreConcurrent(t *testing.T) {
	ctx := context.Background()
	src := New(newServer(t).URL, WithAPIKey(testKey))
	var hashes []string
	for i := range 60 {
		h, err := src.PutObject(ctx, []byte(fmt.Sprintf("object %d", i)))
		if err != nil {
			t.Fatal(err)
		}
		hashes = append(hashes, h)
		if i%2 == 0 {
			_ = src.SetLabel(ctx, h, "n", strconv.Itoa(i))
		}
	}
	big, err := src.PutStream(ctx, bytes.NewReader(bytes.Repeat([]byte("b"), restoreBuffer+1)))
	if err != nil {
		t.Fatal(err)
	}
	_ = src.SetLabel(ctx, big, "size", "big")
	full, token, _ := src.Backup(ctx, "", true)
	fullData, _ := io.ReadAll(full)
	_ = full.Close()
	for _, h := range hashes[:10] {
		_, _, _ = src.DeleteObject(ctx, h, time.Now().Add(time.Hour))
	}
	_ = src.SetLabel(ctx, hashes[11], "late", "yes")
	inc, _, _ := src.Backup(ctx, token, true)
	incData, _ := io.ReadAll(inc)
	_ = inc.Close()

	dst := New(newServer(t).URL, WithAPIKey(testKey))
	res, err := dst.Restore(ctx, bytes.NewReader(fullData), "", RestoreWorkers(8))
	if err != nil || res.Objects != 61 || res.Labels != 31 {
		t.Fatalf("restore full = %+v, %v", res, err)
	}
	res, err = dst.Restore(ctx, bytes.NewReader(incData), token, RestoreWorkers(8))
	if err != nil || res.Deleted != 10 || res.Labels != 1 {
		t.Fatalf("restore incremental = %+v, %v", res, err)
	}
	for i, h := range hashes {
		ok, _ := dst.HeadObject(ctx, h)
		if ok != (i >= 10) {
			t.Fatalf("object %d present = %v", i, ok)
		}
	}
	if m, _ := dst.Labels(ctx, hashes[12]); m["n"] != "12" {
		t.Fatalf("labels of 12 = %v", m)
	}
	if m, _ := dst.Labels(ctx, hashes[11]); len(m) != 1 || m["late"] != "yes" {
		t.Fatalf("labels of 11 = %v", m)
	}
	if m, _ := dst.Labels(ctx, big); m["size"] != "big" {
		t.Fatalf("labels of big = %v", m)
	}

	// A bad object stops the restore with its error.
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	add := func(name, body string) {
		_ = tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body))})
		_, _ = tw.Write([]byte(body))
	}
	add("manifest.json", `{"format":1,"kind":"full"}`)
	bad := strings.Repeat("a", 64)
	add("objects/"+bad, "not a")
	add("labels/"+bad+".json", `{"k":"v"}`)
	_ = tw.Close()
	if _, err := dst.Restore(ctx, &buf, "", RestoreWorkers(4)); err == nil || !strings.Contains(err.Error(), "content hashes to") {
		t.Fatalf("bad object = %v", err)
	}
}
