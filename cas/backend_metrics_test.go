package cas

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

// metricsText answers the metrics of auth's namespaces.
func metricsText(auth *Auth) string {
	var buf bytes.Buffer
	auth.WriteMetrics(&buf, "")
	return buf.String()
}

func wantMetrics(t *testing.T, text string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(text, w+"\n") {
			t.Errorf("metrics lack %q", w)
		}
	}
}

func TestFSBackendMetrics(t *testing.T) {
	s, _ := Open(t.TempDir())
	defer func() { _ = s.Close() }()
	auth := testAuth(s)
	srv := httptest.NewServer(withTestKey(Handler(auth, slog.New(slog.DiscardHandler), false)))
	defer srv.Close()
	content := strings.Repeat("file object ", 1000)
	commits := s.dbm.snapshot().n // opening commits too
	hash, _, _, _ := s.Put(strings.NewReader(content))

	get := func(method string, header ...string) {
		req, _ := http.NewRequest(method, srv.URL+"/objects/"+hash, nil)
		for i := 0; i+1 < len(header); i += 2 {
			req.Header.Set(header[i], header[i+1])
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	get(http.MethodGet)                       // the whole file (sendfile)
	get(http.MethodGet, "Range", "bytes=0-3") // 4 bytes
	get(http.MethodHead)                      // nothing read

	n := strconv.Itoa(len(content))
	labels := `namespace="test",backend="local",type="fs"`
	text := metricsText(auth)
	wantMetrics(t, text,
		`cas_backend_operations_total{`+labels+`,op="import",result="ok"} 1`,
		`cas_backend_operations_total{`+labels+`,op="open",result="ok"} 3`,
		`cas_backend_operation_duration_seconds_count{`+labels+`,op="open"} 3`,
		`cas_backend_written_bytes_total{`+labels+`} `+n,
		// Each request also reads 512 bytes to tell the content type.
		`cas_backend_read_bytes_total{`+labels+`} `+strconv.Itoa(len(content)+4+3*512),
		`cas_backend_fsyncs_total{`+labels+`} 2`, // the staged upload, the shard directory
		`cas_backend_fsync_duration_seconds_count{`+labels+`} 2`,
		`cas_db_commits_total{namespace="test"} `+strconv.FormatInt(commits+1, 10),
		`cas_db_commit_duration_seconds_count{namespace="test"} `+strconv.FormatInt(commits+1, 10),
	)
}

func TestRemoteBackendMetrics(t *testing.T) {
	f, b := newFakeS3(t)
	s, _ := Open(t.TempDir())
	defer func() { _ = s.Close() }()
	if err := s.SetBackends([]BackendSpec{{Name: "cold", Type: "s3", Backend: b}}, "cold", nil, nil); err != nil {
		t.Fatal(err)
	}
	content := strings.Repeat("s3 object ", 100)
	hash, _, _, err := s.Put(strings.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	r, _, err := s.Open(hash)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := io.ReadAll(r); string(got) != content {
		t.Fatalf("read %d bytes", len(got))
	}
	_ = r.Close()
	f.failPut = true
	if _, _, _, err := s.Put(strings.NewReader("refused")); err == nil {
		t.Fatal("put on a failing S3 succeeded")
	}

	n := strconv.Itoa(len(content))
	labels := `namespace="test",backend="cold",type="s3"`
	text := metricsText(testAuth(s))
	wantMetrics(t, text,
		`cas_backend_operations_total{`+labels+`,op="import",result="ok"} 1`,
		`cas_backend_operations_total{`+labels+`,op="import",result="error"} 1`,
		`cas_backend_http_requests_total{`+labels+`,method="PUT",code="200"} 1`,
		`cas_backend_http_requests_total{`+labels+`,method="PUT",code="503"} 1`,
		`cas_backend_http_request_duration_seconds_count{`+labels+`,method="PUT"} 2`,
		`cas_backend_network_sent_bytes_total{`+labels+`} `+strconv.Itoa(len(content)+len("refused")),
		`cas_backend_written_bytes_total{`+labels+`} `+n,
		`cas_backend_read_bytes_total{`+labels+`} `+n,
		`cas_backend_fsyncs_total{namespace="test",backend="local",type="fs"} 2`, // the staged uploads
	)
	if strings.Contains(text, `cas_backend_fsyncs_total{`+labels) || strings.Contains(text, `cas_backend_network_sent_bytes_total{namespace="test",backend="local"`) {
		t.Error("metrics of another backend type shown")
	}
	if !strings.Contains(text, `cas_backend_network_received_bytes_total{`+labels+`} `) {
		t.Error("no received bytes")
	}
}
