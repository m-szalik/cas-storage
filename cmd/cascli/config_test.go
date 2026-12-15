package main

import (
	"bytes"
	"encoding/pem"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// cli runs cascli with exactly the environment vars.
func cli(t *testing.T, vars map[string]string, stdin string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	cmd := newRootCmd(envOf(vars), strings.NewReader(stdin), &out)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func mustCLI(t *testing.T, vars map[string]string, stdin string, args ...string) string {
	t.Helper()
	out, err := cli(t, vars, stdin, args...)
	if err != nil {
		t.Fatalf("cascli %v: %v", args, err)
	}
	return out
}

func TestContexts(t *testing.T) {
	a, b := testServer(t), testServer(t)
	cfg := filepath.Join(t.TempDir(), "cascli", "config.yaml")
	env := map[string]string{"CASCLI_CONFIG": cfg, "KEY_A": testKey}

	if _, err := cli(t, env, "x", "put", "-"); err == nil || !strings.Contains(err.Error(), "no context is in use") {
		t.Fatalf("put without context: %v", err)
	}
	mustCLI(t, env, "", "config", "set-context", "a", "--url", a+"/", "--api-key-env", "KEY_A")
	mustCLI(t, env, testKey+"\n", "config", "set-context", "b", "--url", b, "--api-key-stdin")
	if fi, _ := os.Stat(cfg); fi.Mode().Perm() != 0o600 {
		t.Fatalf("config mode %v", fi.Mode().Perm())
	}
	// The first context added is the current one.
	if got := mustCLI(t, env, "", "config", "current-context"); got != "a\n" {
		t.Fatalf("current-context = %q", got)
	}
	got := mustCLI(t, env, "", "config", "get-contexts")
	for _, want := range []string{"*        a     " + a + "  env:KEY_A", "b     " + b + "  inline"} {
		if !strings.Contains(got, want) {
			t.Fatalf("get-contexts lacks %q:\n%s", want, got)
		}
	}
	if v := mustCLI(t, env, "", "config", "view"); strings.Contains(v, testKey) || !strings.Contains(v, "*****") {
		t.Fatalf("view shows the key:\n%s", v)
	}

	hash := strings.TrimSpace(mustCLI(t, env, "in a", "put", "-"))
	if _, err := cli(t, env, "", "--context", "b", "exists", hash); err == nil {
		t.Fatal("object of a found through --context b")
	}
	mustCLI(t, env, "", "config", "use-context", "b")
	if _, err := cli(t, env, "", "exists", hash); err == nil {
		t.Fatal("object of a found through current context b")
	}
	// The environment wins over the current context.
	envA := map[string]string{"CASCLI_CONFIG": cfg, "CAS_URL": a, "CAS_API_KEY": testKey}
	mustCLI(t, envA, "", "exists", hash)

	if runtime.GOOS != "windows" {
		if err := os.Chmod(cfg, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := cli(t, env, "", "status"); err == nil || !strings.Contains(err.Error(), "chmod 600") {
			t.Fatalf("readable key file: %v", err)
		}
		_ = os.Chmod(cfg, 0o600)
		mustCLI(t, env, "", "config", "set-context", "cmd", "--url", a, "--api-key-command", "printf '%s\\n' "+testKey)
		mustCLI(t, env, "", "--context", "cmd", "exists", hash)
	}

	mustCLI(t, env, "", "config", "delete-context", "b")
	if _, err := cli(t, env, "", "config", "current-context"); err == nil {
		t.Fatal("deleted current context still current")
	}
	for _, args := range [][]string{
		{"config", "use-context", "nope"},
		{"config", "set-context", "c", "--url", a},                                        // no key
		{"config", "set-context", "c", "--api-key-env", "X"},                              // no url
		{"config", "set-context", "a", "--api-key-env", "X", "--api-key-command", "echo"}, // two keys
		{"--context", "nope", "status"},
	} {
		if _, err := cli(t, env, "", args...); err == nil {
			t.Errorf("cascli %v: want an error", args)
		}
	}
}

func TestContextTLS(t *testing.T) {
	srv := httptest.NewTLSServer(testHandler(t))
	defer srv.Close()
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config.yaml")
	env := map[string]string{"CASCLI_CONFIG": cfg, "K": testKey}
	mustCLI(t, env, "", "config", "set-context", "tls", "--url", srv.URL, "--api-key-env", "K")
	if _, err := cli(t, env, "x", "put", "-"); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("untrusted certificate accepted: %v", err)
	}
	mustCLI(t, env, "", "config", "set-context", "tls", "--insecure-skip-tls-verify")
	mustCLI(t, env, "x", "put", "-")

	ca := filepath.Join(dir, "ca.pem")
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(ca, data, 0o600); err != nil {
		t.Fatal(err)
	}
	mustCLI(t, env, "", "config", "set-context", "tls", "--insecure-skip-tls-verify=false", "--certificate-authority", ca)
	mustCLI(t, env, "y", "put", "-")
}
