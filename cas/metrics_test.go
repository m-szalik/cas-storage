package cas

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetrics(t *testing.T) {
	docs, _ := Open(t.TempDir())
	other, _ := Open(t.TempDir())
	docs.InlineMaxSize = 16 << 10
	auth := testAuth(docs)
	auth.Namespaces["other"] = other
	h := withTestKey(Handler(auth, slog.New(slog.DiscardHandler), false))
	_, body := call(t, h, http.MethodPost, "/objects", "metric object")
	hash := body[strings.Index(body, `"hash":"`)+8:][:64]
	call(t, h, http.MethodGet, "/objects/"+hash, "")
	call(t, h, http.MethodPut, "/objects/"+hash+"/labels/kind", "x")
	call(t, h, http.MethodGet, "/objects/"+hash, "", "X-API-Key", "wrong-key-0123456789")
	_, _, _, _ = other.Put(strings.NewReader("other namespace"))

	code, text := call(t, h, http.MethodGet, "/metrics", "")
	if code != http.StatusOK {
		t.Fatalf("metrics = %d", code)
	}
	for _, want := range []string{
		`cas_build_info{version="dev"} 1`,
		`cas_http_requests_total{namespace="test",route="/objects",method="POST",code="201"} 1`,
		`cas_http_requests_total{namespace="test",route="/objects/{hash}",method="GET",code="200"} 1`,
		`cas_http_requests_total{namespace="test",route="/objects/{hash}/labels/{key}",method="PUT",code="204"} 1`,
		`cas_http_request_bytes_total{namespace="test"} 14`,
		`cas_http_response_bytes_total{namespace="test"} `,
		`cas_http_request_duration_seconds_count{route="/objects"} 1`,
		`cas_http_request_duration_seconds_bucket{route="/objects",le="+Inf"} 1`,
		`cas_objects{namespace="test",storage="inline"} 1`,
		`cas_objects{namespace="test",storage="file"} 0`,
		`cas_object_bytes{namespace="test"} 13`,
		`cas_changelog_sequence{namespace="test"} 2`,
		`# TYPE cas_http_request_duration_seconds histogram`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics lack %q", want)
		}
	}
	// A key sees its own namespace only; the 401 above has none.
	for _, absent := range []string{`namespace="other"`, `namespace=""`} {
		if strings.Contains(text, absent) {
			t.Errorf("key's metrics show %s", absent)
		}
	}

	// The scrape address shows every namespace, without a key.
	srv := httptest.NewServer(MetricsHandler(auth))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	all := string(raw)
	for _, want := range []string{`cas_objects{namespace="other",storage="file"} 1`, `cas_http_requests_total{namespace="",route="other",method="GET",code="401"} 1`} {
		if !strings.Contains(all, want) {
			t.Errorf("full metrics lack %q", want)
		}
	}

	h = withTestKey(Handler(testAuth(docs, PermRead), slog.New(slog.DiscardHandler), false))
	if code, _ := call(t, h, http.MethodGet, "/metrics", ""); code != http.StatusForbidden {
		t.Fatalf("metrics without STATUS = %d", code)
	}
}

func TestInFlightPeaks(t *testing.T) {
	m := newRequestMetrics()
	t0 := time.Unix(1_000_000, 0)
	for range 5 {
		m.enter(t0)
	}
	for range 5 {
		m.leave(t0.Add(10 * time.Second))
	}
	if w, e := m.peaks(t0.Add(30 * time.Second)); w != 5 || e != 5 {
		t.Fatalf("after 5 at once: window %d, ever %d", w, e)
	}
	// The peak leaves the window; a level held throughout still counts.
	m.enter(t0.Add(20 * time.Second))
	m.enter(t0.Add(20 * time.Second))
	if w, e := m.peaks(t0.Add(200 * time.Second)); w != 2 || e != 5 {
		t.Fatalf("a minute later: window %d, ever %d", w, e)
	}
	// A load that began before the window and ended within it counts.
	m.leave(t0.Add(250 * time.Second))
	m.leave(t0.Add(250 * time.Second))
	if w, _ := m.peaks(t0.Add(260 * time.Second)); w != 2 {
		t.Fatalf("after the long requests ended: window %d", w)
	}
	if w, _ := m.peaks(t0.Add(400 * time.Second)); w != 0 {
		t.Fatalf("idle: window %d", w)
	}

	var out strings.Builder
	a := &Auth{Namespaces: map[string]*Store{}}
	a.metrics().enter(time.Now())
	a.WriteMetrics(&out, "")
	for _, want := range []string{"cas_http_requests_in_flight_max_1m 1\n", "cas_http_requests_in_flight_max 1\n"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("metrics lack %q", want)
		}
	}
}
