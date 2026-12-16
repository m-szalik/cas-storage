package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/m-szalik/cas-storage/cas"
)

const testKey = "cli-key-0123456789abcdef"

func testServer(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(testHandler(t))
	t.Cleanup(srv.Close)
	return srv.URL
}

// testHandler serves namespace t, where testKey may do everything.
func testHandler(t *testing.T) http.Handler {
	t.Helper()
	auth, err := cas.Config{
		Namespaces: map[string]cas.NamespaceConfig{"t": {}},
		Keys: []cas.KeyConfig{{Key: testKey, Namespace: "t",
			Permissions: []cas.Permission{cas.PermRead, cas.PermCreate, cas.PermDelete, cas.PermLabel, cas.PermBackup, cas.PermStatus, cas.PermRestore}}},
	}.Open(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = auth.Close() })
	return cas.Handler(auth, slog.New(slog.DiscardHandler), true)
}

// envOf answers a getenv over vars only.
func envOf(vars map[string]string) func(string) string {
	return func(k string) string { return vars[k] }
}

// run executes cascli with args against url and returns its stdout.
func run(t *testing.T, url, stdin string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	cmd := newRootCmd(envOf(map[string]string{"CAS_URL": url, "CAS_API_KEY": testKey}), strings.NewReader(stdin), &out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func mustRun(t *testing.T, url, stdin string, args ...string) string {
	t.Helper()
	out, err := run(t, url, stdin, args...)
	if err != nil {
		t.Fatalf("cascli %v: %v", args, err)
	}
	return out
}

func TestCLI(t *testing.T) {
	url := testServer(t)
	dir := t.TempDir()
	src := filepath.Join(dir, "in.txt")
	if err := os.WriteFile(src, []byte("hello cli"), 0o644); err != nil {
		t.Fatal(err)
	}

	hash := strings.TrimSpace(mustRun(t, url, "", "put", src, "-l", "kind=txt", "-l", "src=test"))
	if !cas.ValidHash(hash) {
		t.Fatalf("put printed %q", hash)
	}
	if again := strings.TrimSpace(mustRun(t, url, "hello cli", "put", "-")); again != hash {
		t.Fatalf("put from stdin = %q, want %q", again, hash)
	}

	if got := mustRun(t, url, "", "get", hash); got != "hello cli" {
		t.Fatalf("get = %q", got)
	}
	dst := filepath.Join(dir, "out.txt")
	mustRun(t, url, "", "get", hash, "-o", dst)
	if b, _ := os.ReadFile(dst); string(b) != "hello cli" {
		t.Fatalf("get -o wrote %q", b)
	}

	mustRun(t, url, "", "exists", hash)
	if _, err := run(t, url, "", "exists", strings.Repeat("0", 64)); !errors.Is(err, errAbsent) {
		t.Fatalf("exists(absent) = %v", err)
	}

	mustRun(t, url, "", "label", "set", hash, "lang=en")
	mustRun(t, url, "", "label", "delete", hash, "src")
	if got := mustRun(t, url, "", "labels", hash); got != "kind=txt\nlang=en\n" {
		t.Fatalf("labels = %q", got)
	}
	if got := mustRun(t, url, "", "find", "kind=txt", "lang", "-q"); got != hash+"\n" {
		t.Fatalf("find -q = %q", got)
	}
	if got := mustRun(t, url, "", "find", "kind=pdf", "-q"); got != "" {
		t.Fatalf("find(no match) = %q", got)
	}
	other := strings.TrimSpace(mustRun(t, url, "other", "put", "-"))
	table := strings.Split(strings.TrimSpace(mustRun(t, url, "", "find")), "\n")
	if len(table) != 3 || !strings.HasPrefix(table[0], "HASH ") ||
		!strings.Contains(table[0], "LAST PUT") || !strings.Contains(strings.Join(table, "\n"), "kind=txt,lang=en") {
		t.Fatalf("find table:\n%s", strings.Join(table, "\n"))
	}
	var e cas.ObjectEntry
	if err := json.Unmarshal([]byte(mustRun(t, url, "", "find", "--json", "kind=txt")), &e); err != nil ||
		e.Hash != hash || e.Storage != "inline" || e.Labels["lang"] != "en" {
		t.Fatalf("find --json = %+v, %v", e, err)
	}
	if got := mustRun(t, url, "", "find", "-q", "--unused-before", time.Now().Add(time.Hour).UTC().Format(time.RFC3339)); !strings.Contains(got, other) {
		t.Fatalf("find --unused-before in the future = %q", got)
	}
	if got := mustRun(t, url, "", "find", "-q", "--unused-before", "1h"); got != "" {
		t.Fatalf("find --unused-before 1h = %q", got)
	}

	if got := mustRun(t, url, "", "delete", hash, "--unused-before", "1h"); !strings.HasPrefix(got, "kept") {
		t.Fatalf("delete of a fresh object = %q", got)
	}
	future := time.Now().Add(time.Minute).UTC().Format(time.RFC3339)
	if got := mustRun(t, url, "", "delete", hash, "--unused-before", future); got != "deleted 9 bytes\n" {
		t.Fatalf("delete = %q", got)
	}
	if got := mustRun(t, url, "", "delete", hash, "--unused-before", future); got != "absent 0 bytes\n" {
		t.Fatalf("delete again = %q", got)
	}
}

func TestCLIBackupRestore(t *testing.T) {
	src, dst := testServer(t), testServer(t)
	dir := t.TempDir()
	hash := strings.TrimSpace(mustRun(t, src, "kept", "put", "-", "-l", "kind=txt"))
	gone := strings.TrimSpace(mustRun(t, src, "gone", "put", "-"))
	full := filepath.Join(dir, "full.tar")
	token := strings.TrimSpace(mustRun(t, src, "", "backup", "-o", full))
	if token == "" {
		t.Fatal("no token printed")
	}
	mustRun(t, src, "", "delete", gone, "--unused-before", time.Now().Add(time.Minute).UTC().Format(time.RFC3339))
	inc := filepath.Join(dir, "inc.tar")
	mustRun(t, src, "", "backup", "--since", token, "-o", inc)

	out := mustRun(t, dst, "", "restore", full, inc)
	if !strings.Contains(out, "full backup of t: 2 objects (2 new), 1 label sets, 0 deleted") ||
		!strings.Contains(out, "incremental backup of t: 0 objects (0 new), 0 label sets, 1 deleted") {
		t.Fatalf("restore printed %q", out)
	}
	if got := mustRun(t, dst, "", "labels", hash); got != "kind=txt\n" {
		t.Fatalf("labels = %q", got)
	}
	if _, err := run(t, dst, "", "exists", gone); !errors.Is(err, errAbsent) {
		t.Fatalf("deleted object restored: %v", err)
	}
	// Two incrementals in a row that do not follow each other are refused.
	if _, err := run(t, dst, "", "restore", inc, inc); err == nil {
		t.Fatal("broken chain restored")
	}
	// A failed restore is an error, with the server's reason.
	bad := filepath.Join(dir, "bad.tar")
	if err := os.WriteFile(bad, []byte("not a tar archive"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := run(t, dst, "", "restore", bad); err == nil || !strings.Contains(err.Error(), "400") ||
		!strings.Contains(err.Error(), "invalid backup archive") {
		t.Fatalf("bad archive restore = %v", err)
	}
	if _, err := os.Stat(full + ".part"); !os.IsNotExist(err) {
		t.Fatal("temp file left")
	}
}

func TestCLIStatus(t *testing.T) {
	url := testServer(t)
	mustRun(t, url, "status data", "put", "-")
	out := mustRun(t, url, "", "status")
	for _, want := range []string{"namespace   t", "objects     1 (11 B)", "  inline    1 (11 B)", "inline_max_size=16.0 KiB", "tasks       none since start"} {
		if !strings.Contains(out, want) {
			t.Fatalf("status lacks %q:\n%s", want, out)
		}
	}
	if out := mustRun(t, url, "", "status", "--json"); !strings.Contains(out, `"count": 1`) {
		t.Fatalf("status --json = %s", out)
	}
}

func TestCLIMetrics(t *testing.T) {
	url := testServer(t)
	mustRun(t, url, "metric data", "put", "-")
	out := mustRun(t, url, "", "metrics")
	for _, want := range []string{"received   11 B", "/objects  PUT     201   1", "ROUTE     REQUESTS  AVG",
		"BACKEND  TYPE  OPS  ERRORS", "local    fs    0    0", "DATABASE  COMMITS"} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics lack %q:\n%s", want, out)
		}
	}
	if raw := mustRun(t, url, "", "metrics", "--raw"); !strings.Contains(raw, "# TYPE cas_http_requests_total counter") {
		t.Fatalf("metrics --raw = %s", raw)
	}
}

func TestParseMetrics(t *testing.T) {
	got := parseMetrics("# HELP x\nup 1\na{b=\"c\\\"d\",e=\"f\"} 2.5\nbroken{x=\"y 3\n")
	if len(got) != 2 || got[0].name != "up" || got[0].value != 1 ||
		got[1].labels["b"] != `c"d` || got[1].labels["e"] != "f" || got[1].value != 2.5 {
		t.Fatalf("parseMetrics = %+v", got)
	}
}

func TestHumanBytes(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1024: "1.0 KiB", 16 << 10: "16.0 KiB", 3 << 30: "3.0 GiB"} {
		if got := humanBytes(n); got != want {
			t.Errorf("humanBytes(%d) = %q, want %q", n, got, want)
		}
	}
}

func TestCLIErrors(t *testing.T) {
	url := testServer(t)
	for key, want := range map[string]string{"wrong-key-0123456789": "401", "": "CAS_API_KEY is not set"} {
		var out bytes.Buffer
		cmd := newRootCmd(envOf(map[string]string{"CAS_URL": url, "CAS_API_KEY": key}), strings.NewReader("x"), &out)
		cmd.SetArgs([]string{"put", "-"})
		if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("key %q: %v, want %q", key, err, want)
		}
	}
	for _, args := range [][]string{
		{"put", "-", "-l", "novalue"},
		{"label", "set", strings.Repeat("0", 64), "k"},
		{"find", "k=v", "k=w"},
		{"find", "--json", "-q"},
		{"delete", strings.Repeat("0", 64), "--unused-before", "yesterday"},
		{"delete", strings.Repeat("0", 64)},
	} {
		if _, err := run(t, url, "", args...); err == nil {
			t.Errorf("cascli %v: want an error", args)
		}
	}
}

func TestParseTime(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	for in, want := range map[string]time.Time{
		"24h":                  now.Add(-24 * time.Hour),
		"0s":                   now,
		"2026-01-02T03:04:05Z": time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	} {
		if got, err := parseTime(in, now); err != nil || !got.Equal(want) {
			t.Errorf("parseTime(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := parseTime("-1h", now); err == nil {
		t.Error("negative duration accepted")
	}
}

func TestCLIBackupDir(t *testing.T) {
	src, other, dst := testServer(t), testServer(t), testServer(t)
	dir := filepath.Join(t.TempDir(), "backups")
	files := func() []string {
		t.Helper()
		var out []string
		chains, err := loadChains(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range chains {
			for _, f := range c.files {
				rel, _ := filepath.Rel(dir, f)
				out = append(out, filepath.Base(filepath.Dir(rel))+"/"+filepath.Base(rel))
			}
		}
		return out
	}

	kept := strings.TrimSpace(mustRun(t, src, "kept", "put", "-", "-l", "kind=txt"))
	mustRun(t, src, "", "backup", "--dir", dir)
	gone := strings.TrimSpace(mustRun(t, src, "gone", "put", "-"))
	mustRun(t, src, "", "backup", "--dir", dir)
	mustRun(t, src, "", "delete", gone, "--unused-before", time.Now().Add(time.Minute).UTC().Format(time.RFC3339))
	mustRun(t, src, "", "backup", "--dir", dir)
	if out := mustRun(t, src, "", "backup", "--dir", dir); !strings.Contains(out, "no changes since") {
		t.Fatalf("unchanged backup printed %q", out)
	}
	got := files()
	if len(got) != 3 || !strings.HasSuffix(got[0], "/0000-full.tar") || !strings.HasSuffix(got[2], "/0002-inc.tar") {
		t.Fatalf("files = %v", got)
	}

	out := mustRun(t, dst, "", "restore", "--dir", dir)
	if strings.Count(out, "backup of t") != 3 {
		t.Fatalf("restore printed %q", out)
	}
	if got := mustRun(t, dst, "", "labels", kept); got != "kind=txt\n" {
		t.Fatalf("labels = %q", got)
	}
	if _, err := run(t, dst, "", "exists", gone); !errors.Is(err, errAbsent) {
		t.Fatalf("deleted object restored: %v", err)
	}

	// A token the server does not know (another database) starts a new chain.
	mustRun(t, other, "", "backup", "--dir", dir)
	// --full starts one too; --keep 2 removes the oldest chain.
	out = mustRun(t, src, "", "backup", "--dir", dir, "--full")
	if !strings.Contains(out, "removed") {
		t.Fatalf("full backup printed %q", out)
	}
	got = files()
	if len(got) != 2 || !strings.HasSuffix(got[0], "/0000-full.tar") || !strings.HasSuffix(got[1], "/0000-full.tar") {
		t.Fatalf("files after --full = %v", got)
	}

	for _, args := range [][]string{
		{"backup", "--dir", dir, "--since", "x"},
		{"backup", "--full"},
		{"backup", "--dir", dir, "--keep", "0"},
		{"restore", "--dir", dir, "x.tar"},
		{"restore", "--dir", t.TempDir()},
	} {
		if _, err := run(t, src, "", args...); err == nil {
			t.Fatalf("cascli %v: no error", args)
		}
	}
}

func TestCLICompletionNeedsNoServer(t *testing.T) {
	var out bytes.Buffer
	cmd := newRootCmd(envOf(map[string]string{"CASCLI_CONFIG": filepath.Join(t.TempDir(), "none.yaml")}), strings.NewReader(""), &out)
	cmd.SetArgs([]string{"completion", "bash"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "bash completion") {
		t.Fatalf("completion printed %.80q", out.String())
	}
}

func TestTaskLine(t *testing.T) {
	start := time.Date(2026, 12, 16, 7, 0, 0, 0, time.UTC)
	end := start.Add(90 * time.Second)
	for _, c := range []struct {
		task cas.TaskStatus
		want string
	}{
		{cas.TaskStatus{Name: "compress-existing", State: "running", Started: start, Items: 50, Total: 200, Affected: 7, Bytes: 2048},
			"compress-existing  running    50/200 objects (25%), 7 compressed, saved 2.0 KiB, for 10s"},
		{cas.TaskStatus{Name: "backup", State: "failed", Detail: "full", Started: start, Finished: &end, Items: 3, Bytes: 10, Error: "broken pipe"},
			"backup             failed     3 objects, 10 B sent, full, took 1m30s, finished 2026-12-16T07:01:30Z: broken pipe"},
		{cas.TaskStatus{Name: "restore", State: "running", Detail: "full of docs", Started: start, Items: 5, Total: 10, Affected: 4, Bytes: 4096},
			"restore            running    5/10 objects (50%), 4 new, 4.0 KiB received, full of docs, for 10s"},
	} {
		if got := taskLine(c.task, start.Add(10*time.Second)); got != c.want {
			t.Errorf("taskLine = %q, want %q", got, c.want)
		}
	}
}

func TestProgress(t *testing.T) {
	var w bytes.Buffer
	if r, _ := showProgress(&w, strings.NewReader("x")); r == nil || isTerminal(&w) {
		t.Fatal("progress on a non-terminal")
	}
	p := &progress{r: strings.NewReader(strings.Repeat("x", 3000)), w: &w, start: time.Now()}
	if _, err := io.Copy(io.Discard, p); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(w.String(), "\r2.9 KiB, ") {
		t.Fatalf("progress printed %q", w.String())
	}
}

func TestCLIPack(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("a.txt", "same")
	write("a.txt.labels.json", `{"kind":"txt"}`)
	write("sub/copy.txt", "same")
	write("sub/copy.txt.labels.json", `{"src":"copy"}`)
	write("sub/b.bin", "other")
	if err := os.Symlink(filepath.Join(dir, "a.txt"), filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "seed.tar") // inside the packed directory: left out
	// pack needs no server.
	mustRun(t, "http://127.0.0.1:1", "", "pack", dir, "-o", out)
	mustRun(t, "http://127.0.0.1:1", "", "pack", dir, "-o", out) // again, over the first

	srv := testServer(t)
	got := mustRun(t, srv, "", "restore", out)
	if !strings.Contains(got, "full backup of packed files: 2 objects (2 new), 1 label sets, 0 deleted") {
		t.Fatalf("restore printed %q", got)
	}
	same := strings.TrimSpace(mustRun(t, srv, "same", "put", "-"))
	if got := mustRun(t, srv, "", "labels", same); got != "kind=txt\nsrc=copy\n" {
		t.Fatalf("labels = %q", got)
	}

	for name, files := range map[string]map[string]string{
		"orphan labels":   {"x.labels.json": `{"k":"v"}`},
		"invalid label":   {"x": "x", "x.labels.json": `{"-bad":"v"}`},
		"not strings":     {"x": "x", "x.labels.json": `{"k":1}`},
		"labels conflict": {"x": "x", "x.labels.json": `{"k":"1"}`, "y": "x", "y.labels.json": `{"k":"2"}`},
	} {
		d := t.TempDir()
		for n, c := range files {
			if err := os.WriteFile(filepath.Join(d, n), []byte(c), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := run(t, "", "", "pack", d, "-o", filepath.Join(t.TempDir(), "x.tar")); err == nil {
			t.Errorf("%s: packed", name)
		}
	}
}

func TestMetricsSummaryBackends(t *testing.T) {
	text := `cas_backend_operations_total{namespace="n",backend="cold",type="s3",op="import",result="ok"} 3
cas_backend_operations_total{namespace="n",backend="cold",type="s3",op="open",result="error"} 1
cas_backend_operation_duration_seconds_bucket{namespace="n",backend="cold",type="s3",op="import",le="0.01"} 3
cas_backend_operation_duration_seconds_bucket{namespace="n",backend="cold",type="s3",op="import",le="+Inf"} 3
cas_backend_operation_duration_seconds_sum{namespace="n",backend="cold",type="s3",op="import"} 0.012
cas_backend_operation_duration_seconds_count{namespace="n",backend="cold",type="s3",op="import"} 3
cas_backend_read_bytes_total{namespace="n",backend="cold",type="s3"} 2048
cas_backend_written_bytes_total{namespace="n",backend="cold",type="s3"} 4096
cas_backend_http_requests_total{namespace="n",backend="cold",type="s3",method="PUT",code="200"} 3
cas_backend_http_requests_total{namespace="n",backend="cold",type="s3",method="GET",code="503"} 1
cas_backend_http_requests_total{namespace="n",backend="cold",type="s3",method="GET",code="error"} 1
cas_backend_network_sent_bytes_total{namespace="n",backend="cold",type="s3"} 4096
cas_backend_network_received_bytes_total{namespace="n",backend="cold",type="s3"} 2100
`
	var out bytes.Buffer
	if err := printMetricsSummary(&out, text); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "cold     s3    4    1       4ms  10ms    2.0 KiB  4.0 KiB  -       -          5         2       4.0 KiB  2.1 KiB") {
		t.Fatalf("summary:\n%s", out.String())
	}
}
