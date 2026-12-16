package cas

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// The examples of the AWS documentation ("Signature Calculations for the
// Authorization Header: Transferring Payload in a Single Chunk").
func TestSignV4(t *testing.T) {
	const ak, sk = "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	at := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	empty := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	for _, c := range []struct {
		url, rng, want string
	}{
		{"https://examplebucket.s3.amazonaws.com/test.txt", "bytes=0-9",
			"f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"},
		{"https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J", "",
			"34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"},
	} {
		req, _ := http.NewRequest(http.MethodGet, c.url, nil)
		if c.rng != "" {
			req.Header.Set("Range", c.rng)
		}
		req.Header.Set("X-Amz-Content-Sha256", empty)
		signV4(req, ak, sk, "us-east-1", at)
		if got := req.Header.Get("Authorization"); !strings.HasSuffix(got, "Signature="+c.want) {
			t.Errorf("%s: Authorization = %s", c.url, got)
		}
	}
}

// fakeS3 is an S3 bucket in memory, for path-style requests to /bucket,
// that checks every request's signature.
type fakeS3 struct {
	t       *testing.T
	mu      sync.Mutex
	objects map[string]fakeObject
	failPut bool
}

type fakeObject struct {
	data  []byte
	mtime string
	when  time.Time
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	check := r.Clone(r.Context())
	check.URL.Host = r.Host
	got := r.Header.Get("Authorization")
	date, _ := time.Parse("20060102T150405Z", r.Header.Get("X-Amz-Date"))
	check.Header.Del("Authorization")
	signV4(check, "ak", "sk", "eu-1", date)
	if got == "" || check.Header.Get("Authorization") != got {
		f.t.Errorf("%s %s: bad signature %q", r.Method, r.URL, got)
		w.WriteHeader(http.StatusForbidden)
		return
	}
	key, ok := strings.CutPrefix(r.URL.Path, "/bucket/")
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	obj, found := f.objects[key]
	switch {
	case r.Method == http.MethodGet && key == "":
		f.list(w, r)
	case r.Method == http.MethodPut:
		if f.failPut {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "<Error><Code>SlowDown</Code><Message>later</Message></Error>")
			return
		}
		data, _ := io.ReadAll(r.Body)
		f.objects[key] = fakeObject{data, r.Header.Get("X-Amz-Meta-Mtime"), time.Now().UTC().Truncate(time.Second)}
	case !found && r.Method != http.MethodDelete:
		w.WriteHeader(http.StatusNotFound)
	case r.Method == http.MethodHead:
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.Header().Set("X-Amz-Meta-Mtime", obj.mtime)
	case r.Method == http.MethodGet:
		from := 0
		if rng := r.Header.Get("Range"); rng != "" {
			from, _ = strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(rng, "bytes="), "-"))
			w.WriteHeader(http.StatusPartialContent)
		}
		_, _ = w.Write(obj.data[from:])
	case r.Method == http.MethodDelete:
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)
	}
}

// list answers ListObjectsV2, one key per page.
func (f *fakeS3) list(w http.ResponseWriter, r *http.Request) {
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, r.URL.Query().Get("prefix")) && k > r.URL.Query().Get("continuation-token") {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var b bytes.Buffer
	b.WriteString("<ListBucketResult>")
	if len(keys) > 0 {
		k := keys[0]
		fmt.Fprintf(&b, "<Contents><Key>%s</Key><Size>%d</Size><LastModified>%s</LastModified></Contents>",
			k, len(f.objects[k].data), f.objects[k].when.Format(time.RFC3339))
		if len(keys) > 1 {
			fmt.Fprintf(&b, "<IsTruncated>true</IsTruncated><NextContinuationToken>%s</NextContinuationToken>", k)
		}
	}
	b.WriteString("</ListBucketResult>")
	_ = xml.Unmarshal(b.Bytes(), new(struct{})) // well-formed
	_, _ = w.Write(b.Bytes())
}

func newFakeS3(t *testing.T) (*fakeS3, *S3Backend) {
	t.Helper()
	f := &fakeS3{t: t, objects: map[string]fakeObject{}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	b, err := NewS3Backend(S3Config{Endpoint: srv.URL, Region: "eu-1", Bucket: "bucket", Prefix: "pre/ns/",
		PathStyle: true, AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	return f, b
}

func TestS3Backend(t *testing.T) {
	f, b := newFakeS3(t)
	testBackend(t, b)
	f.failPut = true
	staged := filepath.Join(t.TempDir(), "staged")
	_ = os.WriteFile(staged, []byte("x"), 0o644)
	if err := b.Import(staged, Blob{Hash: strings.Repeat("0", 64)}, time.Now()); err == nil || !strings.Contains(err.Error(), "SlowDown") {
		t.Fatalf("Import with S3 failing = %v", err)
	}
}

func TestStoreOnS3(t *testing.T) {
	f, b := newFakeS3(t)
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	s.Compress = true
	if err := s.SetBackends([]BackendSpec{{Name: "s3", Type: "s3", Backend: b}}, "s3", nil, nil); err != nil {
		t.Fatal(err)
	}
	h, _, _, err := s.Put(bytes.NewReader(xmlDoc))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := f.objects["pre/ns/"+h[:2]+"/"+h[2:4]+"/"+h+".gz"]; !ok {
		t.Fatalf("not stored gzipped on S3: %v", f.objects)
	}
	r, info, err := s.Open(h)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	if _, err := r.Seek(100, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	tail, _ := io.ReadAll(r)
	if !bytes.Equal(tail, xmlDoc[100:]) || info.Size != int64(len(xmlDoc)) {
		t.Fatalf("read %d bytes from offset 100, size %d", len(tail), info.Size)
	}
}

func TestS3Config(t *testing.T) {
	t.Setenv("TEST_S3_AK", "ak")
	t.Setenv("TEST_S3_SK", "sk")
	open := func(text string) (*Auth, error) {
		var c Config
		if err := yaml.Unmarshal([]byte(text), &c); err != nil {
			t.Fatal(err)
		}
		return c.Open(t.TempDir(), false)
	}
	auth, err := open(`
backends:
  cold: {type: s3, endpoint: "http://127.0.0.1:1", bucket: b, prefix: prod, path_style: true, access_key_env: TEST_S3_AK, secret_key_env: TEST_S3_SK}
namespaces: {docs: {}}`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = auth.Close() }()
	var s3b *S3Backend
	for _, b := range auth.Namespaces["docs"].backends {
		if v, ok := b.Backend.(*S3Backend); ok {
			s3b = v
		}
	}
	if s3b == nil || s3b.cfg.Prefix != "prod/docs/" || s3b.base.String() != "http://127.0.0.1:1/b" {
		t.Fatalf("s3 backend = %+v", s3b)
	}
	for text, want := range map[string]string{
		"backends: {c: {type: s3, bucket: b, access_key_env: TEST_S3_AK, secret_key_env: NOPE_UNSET}}": "NOPE_UNSET is not set",
		"backends: {c: {type: s3, access_key_env: TEST_S3_AK, secret_key_env: TEST_S3_SK}}":            "bucket",
		"backends:\n  a: {type: s3, bucket: b, prefix: x, access_key_env: TEST_S3_AK, secret_key_env: TEST_S3_SK}\n" +
			"  c: {type: s3, bucket: b, prefix: x/y, access_key_env: TEST_S3_AK, secret_key_env: TEST_S3_SK}": "overlap",
	} {
		if _, err := open(text); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", text, err, want)
		}
	}
}
