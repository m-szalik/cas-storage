package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

// The config file lists instances (contexts), like a kubeconfig:
//
//	current-context: prod
//	contexts:
//	  prod:
//	    url: https://cas.example.com
//	    api-key-env: CAS_PROD_KEY        # or api-key-command, or api-key
//	    certificate-authority: /path/ca.pem
//	    insecure-skip-tls-verify: false
//
// Its path is $CASCLI_CONFIG, by default ~/.config/cascli/config.yaml.

const defaultURL = "http://localhost:8080"

type cliConfig struct {
	CurrentContext string                `yaml:"current-context,omitempty"`
	Contexts       map[string]cliContext `yaml:"contexts,omitempty"`
}

type cliContext struct {
	URL string `yaml:"url"`
	// Exactly one of the three holds the API key.
	APIKeyEnv     string `yaml:"api-key-env,omitempty"`
	APIKeyCommand string `yaml:"api-key-command,omitempty"`
	APIKey        string `yaml:"api-key,omitempty"`
	// CertificateAuthority is a PEM file of CAs trusted for https.
	CertificateAuthority string `yaml:"certificate-authority,omitempty"`
	// InsecureSkipTLSVerify accepts any server certificate (e.g. through a
	// port-forward to a name the certificate does not carry).
	InsecureSkipTLSVerify bool `yaml:"insecure-skip-tls-verify,omitempty"`
}

// keySource describes where a context's key comes from, without the key.
func (c cliContext) keySource() string {
	switch {
	case c.APIKeyEnv != "":
		return "env:" + c.APIKeyEnv
	case c.APIKeyCommand != "":
		return "command"
	case c.APIKey != "":
		return "inline"
	}
	return "none"
}

func (c cliContext) validate(name string) error {
	if c.URL == "" {
		return fmt.Errorf("context %s: no url", name)
	}
	n := 0
	for _, s := range []string{c.APIKeyEnv, c.APIKeyCommand, c.APIKey} {
		if s != "" {
			n++
		}
	}
	if n != 1 {
		return fmt.Errorf("context %s: needs exactly one of api-key-env, api-key-command, api-key", name)
	}
	return nil
}

// configPath answers $CASCLI_CONFIG or ~/.config/cascli/config.yaml.
func configPath(getenv func(string) string) string {
	if p := getenv("CASCLI_CONFIG"); p != "" {
		return p
	}
	home := getenv("HOME")
	if home == "" {
		home = getenv("USERPROFILE")
	}
	return filepath.Join(home, ".config", "cascli", "config.yaml")
}

// loadConfig reads the config at path; a missing file is an empty config.
func loadConfig(path string) (*cliConfig, error) {
	cfg := &cliConfig{}
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return cfg, nil
	}
	if err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

// save writes the config readable by its owner only, atomically.
func (c *cliConfig) save(path string) error {
	data, err := yaml.Marshal(c)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// target is the server a command talks to.
type target struct {
	url, key string
	tls      *tls.Config
}

// resolveTarget picks the server and key: the --context flag, else
// CAS_URL/CAS_API_KEY from the environment, else the current context.
func resolveTarget(getenv func(string) string, contextName string) (target, error) {
	if contextName == "" && (getenv("CAS_API_KEY") != "" || getenv("CAS_URL") != "") {
		t := target{url: getenv("CAS_URL"), key: getenv("CAS_API_KEY")}
		if t.url == "" {
			t.url = defaultURL
		}
		if t.key == "" {
			return t, errors.New("CAS_API_KEY is not set")
		}
		return t, nil
	}
	path := configPath(getenv)
	cfg, err := loadConfig(path)
	if err != nil {
		return target{}, err
	}
	if contextName == "" {
		contextName = cfg.CurrentContext
	}
	if contextName == "" {
		return target{}, errors.New("CAS_API_KEY is not set and no context is in use (see cascli config set-context)")
	}
	c, ok := cfg.Contexts[contextName]
	if !ok {
		return target{}, fmt.Errorf("no context %q in %s", contextName, path)
	}
	if err := c.validate(contextName); err != nil {
		return target{}, err
	}
	t := target{url: c.URL}
	switch {
	case c.APIKeyEnv != "":
		if t.key = getenv(c.APIKeyEnv); t.key == "" {
			return t, fmt.Errorf("context %s: %s is not set", contextName, c.APIKeyEnv)
		}
	case c.APIKeyCommand != "":
		if t.key, err = runKeyCommand(c.APIKeyCommand); err != nil {
			return t, fmt.Errorf("context %s: api-key-command: %w", contextName, err)
		}
	default:
		if err := checkPrivate(path); err != nil {
			return t, fmt.Errorf("context %s: %w", contextName, err)
		}
		t.key = c.APIKey
	}
	if c.CertificateAuthority != "" || c.InsecureSkipTLSVerify {
		t.tls = &tls.Config{InsecureSkipVerify: c.InsecureSkipTLSVerify} //nolint:gosec // asked for per context
		if c.CertificateAuthority != "" {
			pem, err := os.ReadFile(c.CertificateAuthority)
			if err != nil {
				return t, fmt.Errorf("context %s: %w", contextName, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return t, fmt.Errorf("context %s: no certificate in %s", contextName, c.CertificateAuthority)
			}
			t.tls.RootCAs = pool
		}
	}
	return t, nil
}

// runKeyCommand runs command in the shell and answers its first output line.
func runKeyCommand(command string) (string, error) {
	cmd := exec.Command("sh", "-c", command)
	if runtime.GOOS == "windows" {
		cmd = exec.Command("cmd", "/C", command)
	}
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	key, _, _ := strings.Cut(string(out), "\n")
	if key = strings.TrimSpace(key); key == "" {
		return "", errors.New("printed no key")
	}
	return key, nil
}

// checkPrivate refuses a config file holding a key that others can read.
func checkPrivate(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("%s holds an api-key and is readable by others: chmod 600 it", path)
	}
	return nil
}

// newConfigCmd builds `cascli config`, which manages the contexts.
func newConfigCmd(getenv func(string) string) *cobra.Command {
	path := func() string { return configPath(getenv) }
	cmd := &cobra.Command{
		Use:   "config",
		Short: "Manage the contexts (servers and keys) in the config file",
		Long: "Manage the contexts in the config file ($CASCLI_CONFIG, by default\n" +
			"~/.config/cascli/config.yaml). The server and key of a command come from --context,\n" +
			"else from CAS_URL/CAS_API_KEY, else from the current context.",
		// No server is needed: skip the root's key check.
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
	}
	update := func(change func(*cliConfig) error) error {
		cfg, err := loadConfig(path())
		if err != nil {
			return err
		}
		if err := change(cfg); err != nil {
			return err
		}
		return cfg.save(path())
	}

	cmd.AddCommand(&cobra.Command{
		Use:   "get-contexts",
		Short: "List the contexts (* marks the current one)",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			cfg, err := loadConfig(path())
			if err != nil {
				return err
			}
			tw := tabwriter.NewWriter(c.OutOrStdout(), 0, 0, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "CURRENT\tNAME\tURL\tKEY\tTLS")
			for _, name := range sortedNames(cfg.Contexts) {
				ctx := cfg.Contexts[name]
				cur := ""
				if name == cfg.CurrentContext {
					cur = "*"
				}
				tlsInfo := "-"
				switch {
				case ctx.InsecureSkipTLSVerify:
					tlsInfo = "insecure"
				case ctx.CertificateAuthority != "":
					tlsInfo = "ca:" + ctx.CertificateAuthority
				}
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", cur, name, ctx.URL, ctx.keySource(), tlsInfo)
			}
			return tw.Flush()
		},
	}, &cobra.Command{
		Use:   "current-context",
		Short: "Print the current context",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			cfg, err := loadConfig(path())
			if err != nil {
				return err
			}
			if cfg.CurrentContext == "" {
				return errors.New("no current context")
			}
			_, err = fmt.Fprintln(c.OutOrStdout(), cfg.CurrentContext)
			return err
		},
	}, &cobra.Command{
		Use:   "use-context <name>",
		Short: "Make a context the current one",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return update(func(cfg *cliConfig) error {
				if _, ok := cfg.Contexts[args[0]]; !ok {
					return fmt.Errorf("no context %q", args[0])
				}
				cfg.CurrentContext = args[0]
				return nil
			})
		},
	}, &cobra.Command{
		Use:   "delete-context <name>",
		Short: "Remove a context",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return update(func(cfg *cliConfig) error {
				if _, ok := cfg.Contexts[args[0]]; !ok {
					return fmt.Errorf("no context %q", args[0])
				}
				delete(cfg.Contexts, args[0])
				if cfg.CurrentContext == args[0] {
					cfg.CurrentContext = ""
				}
				return nil
			})
		},
	}, &cobra.Command{
		Use:   "view",
		Short: "Print the config file, keys masked",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			cfg, err := loadConfig(path())
			if err != nil {
				return err
			}
			for name, ctx := range cfg.Contexts {
				if ctx.APIKey != "" {
					ctx.APIKey = "*****"
					cfg.Contexts[name] = ctx
				}
			}
			data, err := yaml.Marshal(cfg)
			if err != nil {
				return err
			}
			_, err = c.OutOrStdout().Write(data)
			return err
		},
	}, newSetContextCmd(update))
	return cmd
}

func newSetContextCmd(update func(func(*cliConfig) error) error) *cobra.Command {
	var set cliContext
	var keyStdin bool
	cmd := &cobra.Command{
		Use:   "set-context <name>",
		Short: "Add a context or change some of its fields",
		Long: "Add a context or change the fields given. The key comes from exactly one of\n" +
			"--api-key-env (an environment variable), --api-key-command (a command printing it,\n" +
			"e.g. \"pass show cas/prod\") or --api-key-stdin (stored in the file, which is then\n" +
			"kept private). The first context added becomes the current one.",
		Args: cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			name := args[0]
			if keyStdin {
				line, err := bufio.NewReader(c.InOrStdin()).ReadString('\n')
				if err != nil && !errors.Is(err, io.EOF) {
					return err
				}
				if set.APIKey = strings.TrimSpace(line); set.APIKey == "" {
					return errors.New("no key on stdin")
				}
			}
			keys := 0
			for _, f := range []string{"api-key-env", "api-key-command", "api-key-stdin"} {
				if c.Flags().Changed(f) {
					keys++
				}
			}
			if keys > 1 {
				return errors.New("give one of --api-key-env, --api-key-command, --api-key-stdin")
			}
			return update(func(cfg *cliConfig) error {
				if cfg.Contexts == nil {
					cfg.Contexts = map[string]cliContext{}
				}
				ctx := cfg.Contexts[name]
				f := c.Flags()
				if f.Changed("url") {
					ctx.URL = strings.TrimRight(set.URL, "/")
				}
				if keys == 1 {
					ctx.APIKeyEnv, ctx.APIKeyCommand, ctx.APIKey = set.APIKeyEnv, set.APIKeyCommand, set.APIKey
				}
				if f.Changed("certificate-authority") {
					ctx.CertificateAuthority = set.CertificateAuthority
				}
				if f.Changed("insecure-skip-tls-verify") {
					ctx.InsecureSkipTLSVerify = set.InsecureSkipTLSVerify
				}
				if err := ctx.validate(name); err != nil {
					return err
				}
				cfg.Contexts[name] = ctx
				if cfg.CurrentContext == "" {
					cfg.CurrentContext = name
				}
				return nil
			})
		},
	}
	f := cmd.Flags()
	f.StringVar(&set.URL, "url", "", "server URL, e.g. https://cas.example.com")
	f.StringVar(&set.APIKeyEnv, "api-key-env", "", "environment variable holding the key")
	f.StringVar(&set.APIKeyCommand, "api-key-command", "", "shell command printing the key")
	f.BoolVar(&keyStdin, "api-key-stdin", false, "read the key from stdin and store it in the file")
	f.StringVar(&set.CertificateAuthority, "certificate-authority", "", "PEM file of the CAs to trust (empty: system CAs)")
	f.BoolVar(&set.InsecureSkipTLSVerify, "insecure-skip-tls-verify", false, "accept any server certificate (e.g. through a port-forward)")
	return cmd
}

func sortedNames(m map[string]cliContext) []string {
	names := make([]string, 0, len(m))
	for n := range m {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
