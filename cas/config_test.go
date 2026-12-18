package cas

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, yaml string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadConfig(t *testing.T) {
	dir := t.TempDir()
	custom := filepath.Join(t.TempDir(), "docs")
	auth, err := LoadConfig(writeConfig(t, `
namespaces:
  docs:
    path: `+custom+`
  images: {}
  empty:
keys:
  - key: "docs-key-0123456789"
    namespace: docs
    permissions: [READ, CREATE, DELETE, LABEL]
  - key: "images-key-0123456789"
    namespace: images
    permissions: [READ]
`), dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(auth.Namespaces) != 3 || auth.KeyCount() != 2 {
		t.Fatalf("namespaces = %d, keys = %d", len(auth.Namespaces), auth.KeyCount())
	}
	for _, d := range []string{filepath.Join(custom, "objects"), filepath.Join(dir, "images", "objects"), filepath.Join(dir, "empty", "objects")} {
		if _, err := os.Stat(d); err != nil {
			t.Fatalf("namespace dir: %v", err)
		}
	}
	if !auth.Namespaces["images"].Compress {
		t.Fatal("compress not set")
	}
	a := auth.lookup("images-key-0123456789")
	if a == nil || a.namespace != "images" || a.store != auth.Namespaces["images"] || !a.perms[PermRead] || a.perms[PermCreate] {
		t.Fatalf("images key = %+v", a)
	}
	if auth.lookup("images-key-012345678") != nil || auth.lookup("") != nil {
		t.Fatal("unknown key resolved")
	}
}

func TestLoadConfigMissingAndEmpty(t *testing.T) {
	if _, err := LoadConfig(filepath.Join(t.TempDir(), "nope.yaml"), t.TempDir(), false); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
	auth, err := LoadConfig(writeConfig(t, ""), t.TempDir(), false)
	if err != nil || auth.KeyCount() != 0 || len(auth.Namespaces) != 0 {
		t.Fatalf("empty file: %v, %+v", err, auth)
	}
}

func TestLoadConfigRejectsInvalid(t *testing.T) {
	key := func(k, ns, perms string) string {
		return "\n  - key: \"" + k + "\"\n    namespace: " + ns + "\n    permissions: [" + perms + "]"
	}
	good := "0123456789abcdef"
	for name, c := range map[string]struct{ yaml, want string }{
		"malformed":                {"namespaces: [", "yaml"},
		"unknown field":            {"namespace:\n  a: {}", "field namespace not found"},
		"bad ns name":              {"namespaces:\n  Docs: {}", "invalid namespace name"},
		"ns name too long":         {"namespaces:\n  " + strings.Repeat("a", 64) + ": {}", "invalid namespace name"},
		"shared path":              {"namespaces:\n  a: {path: /tmp/x}\n  b: {path: /tmp/x/}", "share the path"},
		"short key":                {"namespaces:\n  a: {}\nkeys:" + key("short", "a", "READ"), "shorter than 16"},
		"empty key":                {"namespaces:\n  a: {}\nkeys:" + key("", "a", "READ"), "shorter than 16"},
		"duplicate key":            {"namespaces:\n  a: {}\n  b: {}\nkeys:" + key(good, "a", "READ") + key(good, "b", "READ"), "duplicate key"},
		"unknown ns":               {"namespaces:\n  a: {}\nkeys:" + key(good, "b", "READ"), "unknown namespace"},
		"unknown perm":             {"namespaces:\n  a: {}\nkeys:" + key(good, "a", "READ, WRITE"), "unknown permission"},
		"lowercase perm":           {"namespaces:\n  a: {}\nkeys:" + key(good, "a", "read"), "unknown permission"},
		"no perms":                 {"namespaces:\n  a: {}\nkeys:" + key(good, "a", ""), "no permissions"},
		"ns in ns":                 {"namespaces:\n  a: {path: /tmp/x}\n  b: {path: /tmp/x/labels}", "path inside namespace a"},
		"bad size":                 {"max_upload_size: 5XB", "invalid size"},
		"negative size":            {"namespaces:\n  a: {max_upload_size: -1}", "invalid size"},
		"inline too big":           {"inline_max_size: 2MiB", "inline_max_size above"},
		"ns inline too big":        {"namespaces:\n  a: {inline_max_size: 2MiB}", "inline_max_size above"},
		"unquoted negation":        {"namespaces:\n  a:\n    rules: [{labels: {!tier: hot}, backend: local}]", `line 3: !tier: is a YAML tag; quote`},
		"unquoted negation, block": {"namespaces:\n  a:\n    replicators:\n      - name: r\n        target: local\n        labels:\n          !tier: hot", "line 7: !tier: is a YAML tag"},
		"bad negated key":          {"backends:\n  b: {type: fs, path: " + t.TempDir() + "}\nnamespaces:\n  a:\n    rules: [{labels: {\"!!tier\": hot}, backend: b}]", `rule #1: invalid label "!!tier"`},
	} {
		_, err := LoadConfig(writeConfig(t, c.yaml), t.TempDir(), false)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", name, err, c.want)
		}
	}
}

func TestMaxUploadSize(t *testing.T) {
	auth, err := LoadConfig(writeConfig(t, `
namespaces:
  dflt: {}
  big: {max_upload_size: 2GiB}
  open: {max_upload_size: 0}
`), t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	for ns, want := range map[string]int64{"dflt": 500_000_000, "big": 2 << 30, "open": 0} {
		if got := auth.Namespaces[ns].MaxUploadSize; got != want {
			t.Errorf("%s: MaxUploadSize = %d, want %d", ns, got, want)
		}
	}
	auth, err = LoadConfig(writeConfig(t, "max_upload_size: 10KB\nnamespaces:\n  a: {}\n  b: {max_upload_size: 1024}"), t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	if a, b := auth.Namespaces["a"].MaxUploadSize, auth.Namespaces["b"].MaxUploadSize; a != 10_000 || b != 1024 {
		t.Fatalf("a = %d, b = %d", a, b)
	}
}

func TestInlineMaxSize(t *testing.T) {
	auth, err := LoadConfig(writeConfig(t, `
namespaces:
  dflt: {}
  big: {inline_max_size: 64KiB}
  none: {inline_max_size: 0}
`), t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	for ns, want := range map[string]int64{"dflt": 16 << 10, "big": 64 << 10, "none": 0} {
		if got := auth.Namespaces[ns].InlineMaxSize; got != want {
			t.Errorf("%s: InlineMaxSize = %d, want %d", ns, got, want)
		}
	}
	auth, err = LoadConfig(writeConfig(t, "inline_max_size: 4KiB\nnamespaces:\n  a: {}"), t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	if got := auth.Namespaces["a"].InlineMaxSize; got != 4096 {
		t.Fatalf("a = %d", got)
	}
}

func TestParseByteSize(t *testing.T) {
	for in, want := range map[string]ByteSize{"0": 0, "1024": 1024, "12B": 12, "500MB": 500e6, "500 MB": 500e6, "1KiB": 1024, "3GiB": 3 << 30, "1TB": 1e12} {
		if got, err := ParseByteSize(in); err != nil || got != want {
			t.Errorf("ParseByteSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "MB", "-1", "1.5GB", "10mb", "99999999999TiB"} {
		if _, err := ParseByteSize(in); err == nil {
			t.Errorf("ParseByteSize(%q): want an error", in)
		}
	}
}
