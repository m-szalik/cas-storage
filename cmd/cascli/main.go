// Command cascli is a command-line client for cas-storage.
//
// The server and the API key come from a context of the config file
// (--context, or the current one; see `cascli config`) or from the
// environment: CAS_URL (default http://localhost:8080) and CAS_API_KEY. The
// key is never a flag, so it stays out of the shell history and the process
// list.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/m-szalik/goutils"
	"github.com/spf13/cobra"

	"github.com/m-szalik/cas-storage/cas"
	"github.com/m-szalik/cas-storage/client"
)

// version is set at build time (-ldflags "-X main.version=...").
var version = "dev"

// errAbsent makes `exists` exit with 1 without printing an error.
var errAbsent = errors.New("object absent")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	err := newRootCmd(os.Getenv, os.Stdin, os.Stdout).ExecuteContext(ctx)
	switch {
	case err == nil:
	case errors.Is(err, errAbsent):
		os.Exit(1)
	default:
		fmt.Fprintln(os.Stderr, "cascli:", err)
		os.Exit(2)
	}
}

func newRootCmd(getenv func(string) string, in io.Reader, out io.Writer) *cobra.Command {
	var contextName string
	var tgt target // resolved before every command but `config`
	cl := func() *client.Client {
		return client.New(tgt.url, client.WithAPIKey(tgt.key), client.WithTLSConfig(tgt.tls))
	}

	root := &cobra.Command{
		Use:     "cascli",
		Short:   "Command-line client for cas-storage",
		Version: version,
		Long: "Command-line client for cas-storage.\n\n" +
			"The server and key come from --context, else from the environment, else from the\n" +
			"current context of the config file (see cascli config).\n\n" +
			"Environment:\n" +
			"  CAS_URL        server URL (default http://localhost:8080)\n" +
			"  CAS_API_KEY    API key\n" +
			"  CASCLI_CONFIG  config file (default ~/.config/cascli/config.yaml)",
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			if isCompletion(cmd) {
				return nil // shell completion needs no server
			}
			var err error
			tgt, err = resolveTarget(getenv, contextName)
			return err
		},
	}
	root.PersistentFlags().StringVar(&contextName, "context", "", "context of the config file to use")
	root.SetIn(in)
	root.SetOut(out)

	var putLabels []string
	put := &cobra.Command{
		Use:   "put <file|->...",
		Short: "Store files (- for stdin) and print their hashes",
		Long: "Store files (- for stdin) and print their hashes: the hash alone for one file, " +
			"\"<hash>  <file>\" lines for several. Several files share one connection to the server.",
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			sel, err := parseLabels(putLabels, false)
			if err != nil {
				return err
			}
			if n := len(slices.DeleteFunc(slices.Clone(args), func(a string) bool { return a != "-" })); n > 1 {
				return errors.New("stdin (-) given more than once")
			}
			c := cl()
			for _, name := range args {
				hash, err := putFile(cmd, c, name, sel)
				if err != nil {
					if len(args) > 1 {
						err = fmt.Errorf("%s: %w", name, err)
					}
					return err
				}
				line := hash
				if len(args) > 1 {
					line += "  " + name
				}
				if _, err := fmt.Fprintln(cmd.OutOrStdout(), line); err != nil {
					return err
				}
			}
			return nil
		},
	}
	put.Flags().StringArrayVarP(&putLabels, "label", "l", nil, "set a label key=value on the object (repeatable)")

	var output string
	get := &cobra.Command{
		Use:   "get <hash>",
		Short: "Write an object to stdout or to a file",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, err := cl().OpenObject(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			defer goutils.CloseQuietly(body)
			if output == "" || output == "-" {
				_, err = io.Copy(cmd.OutOrStdout(), body)
				return err
			}
			f, err := os.Create(output)
			if err != nil {
				return err
			}
			if _, err := io.Copy(f, body); err != nil {
				_ = f.Close()
				_ = os.Remove(output)
				return err
			}
			return f.Close()
		},
	}
	get.Flags().StringVarP(&output, "output", "o", "", "write to this file instead of stdout")

	exists := &cobra.Command{
		Use:   "exists <hash>",
		Short: "Exit with 0 when the object exists, 1 when it does not",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ok, err := cl().HeadObject(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			if !ok {
				return errAbsent
			}
			return nil
		},
	}

	var unusedBefore string
	del := &cobra.Command{
		Use:   "delete <hash>",
		Short: "Delete an object unless it was put at or after --unused-before",
		Long: "Delete an object unless it was put at or after --unused-before (RFC 3339 time, or a\n" +
			"duration such as 24h meaning that long ago). The server must allow deletes.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			before, err := parseTime(unusedBefore, time.Now())
			if err != nil {
				return err
			}
			size, deleted, err := cl().DeleteObject(cmd.Context(), args[0], before)
			if err != nil {
				return err
			}
			state := "kept (put since then)"
			switch {
			case deleted:
				state = "deleted"
			case size == 0:
				state = "absent"
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s %d bytes\n", state, size)
			return err
		},
	}
	del.Flags().StringVar(&unusedBefore, "unused-before", "", "RFC 3339 time or duration ago (required)")
	_ = del.MarkFlagRequired("unused-before")

	labels := &cobra.Command{
		Use:   "labels <hash>",
		Short: "Print an object's labels as key=value lines",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			m, err := cl().Labels(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			for _, k := range sortedKeys(m) {
				if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s=%s\n", k, m[k]); err != nil {
					return err
				}
			}
			return nil
		},
	}

	label := &cobra.Command{Use: "label", Short: "Set or remove an object's labels"}
	label.AddCommand(&cobra.Command{
		Use:   "set <hash> <key>=<value>...",
		Short: "Set labels",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			m, err := parseLabels(args[1:], false)
			if err != nil {
				return err
			}
			c := cl()
			for _, k := range sortedKeys(m) {
				if err := c.SetLabel(cmd.Context(), args[0], k, m[k]); err != nil {
					return fmt.Errorf("label %s: %w", k, err)
				}
			}
			return nil
		},
	}, &cobra.Command{
		Use:   "delete <hash> <key>...",
		Short: "Remove labels (a missing label is not an error)",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			c := cl()
			for _, k := range args[1:] {
				if err := c.DeleteLabel(cmd.Context(), args[0], k); err != nil {
					return fmt.Errorf("label %s: %w", k, err)
				}
			}
			return nil
		},
	})

	var findUnused string
	var findJSON, findQuiet bool
	find := &cobra.Command{
		Use:   "find [<key>[=<value>]...]",
		Short: "List the objects with their metadata: all, or those carrying every given label",
		Long: "List the objects of the key's namespace with their metadata, in hash order: all,\n" +
			"or those carrying every given label (a bare key matches any value). Prints a table,\n" +
			"JSON lines (--json) or only the hashes (-q).",
		RunE: func(cmd *cobra.Command, args []string) error {
			if findJSON && findQuiet {
				return errors.New("--json and -q exclude each other")
			}
			var o cas.ListOptions
			var err error
			if o.Labels, err = parseLabels(args, true); err != nil {
				return err
			}
			if findUnused != "" {
				if o.UnusedBefore, err = parseTime(findUnused, time.Now()); err != nil {
					return err
				}
			}
			w := cmd.OutOrStdout()
			enc := json.NewEncoder(w)
			if !findJSON && !findQuiet {
				if err := printObjectHeader(w); err != nil {
					return err
				}
			}
			c := cl()
			for {
				page, err := c.ListObjects(cmd.Context(), o)
				if err != nil {
					return err
				}
				for _, e := range page.Objects {
					switch {
					case findJSON:
						err = enc.Encode(e)
					case findQuiet:
						_, err = fmt.Fprintln(w, e.Hash)
					default:
						err = printObject(w, e)
					}
					if err != nil {
						return err
					}
				}
				if page.Next == "" {
					return nil
				}
				o.After = page.Next
			}
		},
	}
	find.Flags().StringVar(&findUnused, "unused-before", "", "only objects last put before this RFC 3339 time or duration ago (e.g. 720h)")
	find.Flags().BoolVar(&findJSON, "json", false, "print JSON lines, one object per line")
	find.Flags().BoolVarP(&findQuiet, "quiet", "q", false, "print only the hashes")

	var since, backupOut, backupDir string
	var noBlobs, fullBackup bool
	var keep int
	backup := &cobra.Command{
		Use:   "backup",
		Short: "Write a full or incremental backup (tar) of the key's namespace",
		Long: "Write a backup of the key's namespace as a tar archive: full, or with --since\n" +
			"incremental since the token of an earlier backup. The token of this backup is\n" +
			"printed on stdout when writing to a file (-o), on stderr otherwise. Needs BACKUP.\n\n" +
			"With --dir the directory keeps the backups and their tokens: each run adds an\n" +
			"incremental backup to the newest chain, or starts a new chain with a full backup\n" +
			"(with --full, with no chain yet, or when the server no longer has the changes\n" +
			"since the last backup). After a full backup only the newest --keep chains stay.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if backupDir != "" {
				if keep < 1 {
					return errors.New("--keep must be at least 1")
				}
				return backupToDir(cmd.Context(), cl(), backupDir, fullBackup, keep, !noBlobs, cmd.OutOrStdout(), cmd.ErrOrStderr())
			}
			if fullBackup || cmd.Flags().Changed("keep") {
				return errors.New("--full and --keep need --dir")
			}
			rc, token, err := cl().Backup(cmd.Context(), since, !noBlobs)
			if err != nil {
				return err
			}
			defer goutils.CloseQuietly(rc)
			body, endProgress := showProgress(cmd.ErrOrStderr(), rc)
			if backupOut == "" || backupOut == "-" {
				_, err := io.Copy(cmd.OutOrStdout(), body)
				endProgress()
				if err != nil {
					return err
				}
				_, err = fmt.Fprintln(cmd.ErrOrStderr(), "token:", token)
				return err
			}
			err = saveBackup(body, backupOut)
			endProgress()
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), token)
			return err
		},
	}
	backup.Flags().StringVar(&since, "since", "", "token of an earlier backup (incremental backup)")
	backup.Flags().BoolVar(&noBlobs, "no-blobs", false, "leave out objects stored as files on the server")
	backup.Flags().StringVarP(&backupOut, "output", "o", "", "write to this file instead of stdout")
	backup.Flags().StringVar(&backupDir, "dir", "", "backup directory: add the next backup there (tokens kept by the directory)")
	backup.Flags().BoolVar(&fullBackup, "full", false, "with --dir: start a new chain with a full backup")
	backup.Flags().IntVar(&keep, "keep", 2, "with --dir: chains kept after a full backup, the new one included")
	backup.MarkFlagsMutuallyExclusive("dir", "since")
	backup.MarkFlagsMutuallyExclusive("dir", "output")

	var restoreDir string
	var restoreLabels []string
	restore := &cobra.Command{
		Use:   "restore <file|->... | --dir <dir>",
		Short: "Apply backups to the key's namespace: a full one, then its incrementals in order",
		Long: "Apply backups to the key's namespace: a full one, then its incrementals in\n" +
			"order (each must continue the previous one). With --dir, the whole newest chain\n" +
			"of a backup directory (see backup --dir). Each backup is sent to the server,\n" +
			"which applies it in one go (progress: cascli status). Needs RESTORE; a backup\n" +
			"listing deletions needs a server allowing deletes. A failed restore can be run\n" +
			"again. --label adds a label to every object of the backups, over the same key\n" +
			"of its own (needs a server of 0.7.0 or later; an older one ignores it).",
		Args: func(cmd *cobra.Command, args []string) error {
			if restoreDir != "" {
				return cobra.NoArgs(cmd, args)
			}
			return cobra.MinimumNArgs(1)(cmd, args)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			extra, err := parseLabels(restoreLabels, false)
			if err != nil {
				return err
			}
			if restoreDir != "" {
				if args, err = newestChainFiles(restoreDir); err != nil {
					return err
				}
			}
			c := cl()
			prev := ""
			for _, name := range args {
				r := cmd.InOrStdin()
				if name != "-" {
					f, err := os.Open(name)
					if err != nil {
						return err
					}
					defer goutils.CloseQuietly(f)
					r = f
				}
				res, err := c.Restore(cmd.Context(), r, prev, client.RestoreLabels(extra))
				if err != nil {
					return fmt.Errorf("%s: %w", name, err)
				}
				m := res.Manifest
				prev = m.Token
				of := m.Namespace
				if of == "" {
					of = "packed files" // cascli pack
				}
				if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s: %s backup of %s: %d objects (%d new), %d label sets, %d deleted\n",
					name, m.Kind, of, res.Objects, res.New, res.Labels, res.Deleted); err != nil {
					return err
				}
			}
			return nil
		},
	}
	restore.Flags().StringVar(&restoreDir, "dir", "", "restore the newest chain of this backup directory")
	restore.Flags().StringArrayVarP(&restoreLabels, "label", "l", nil, "add a label key=value to every object of the backups (repeatable)")

	var statusJSON bool
	status := &cobra.Command{
		Use:   "status",
		Short: "Print the server's version and uptime and the status of the key's namespace",
		Long:  "Print the server's version and uptime and the status of the key's namespace. Needs STATUS.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := cl().Status(cmd.Context())
			if err != nil {
				return err
			}
			if statusJSON {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(st)
			}
			return printStatus(cmd.OutOrStdout(), tgt.url, st)
		},
	}
	status.Flags().BoolVar(&statusJSON, "json", false, "print the JSON answered by the server")

	var metricsRaw bool
	metrics := &cobra.Command{
		Use:   "metrics",
		Short: "Print the request metrics of the key's namespace as tables (--raw: Prometheus text)",
		Long: "Print the request metrics of the key's namespace and the instance: totals, counts by\n" +
			"route, method and code, latency by route. --raw prints the Prometheus text. Needs STATUS.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			text, err := cl().Metrics(cmd.Context())
			if err != nil {
				return err
			}
			if metricsRaw {
				_, err = io.WriteString(cmd.OutOrStdout(), text)
				return err
			}
			return printMetricsSummary(cmd.OutOrStdout(), text)
		},
	}
	metrics.Flags().BoolVar(&metricsRaw, "raw", false, "print the Prometheus text format")

	root.AddCommand(put, get, exists, del, labels, label, find, backup, restore, newPackCmd(), status, metrics, newConfigCmd(getenv))
	return root
}

// parseLabels reads key=value arguments; with anyValue a bare key stands for
// any value ("").
func parseLabels(args []string, anyValue bool) (map[string]string, error) {
	m := make(map[string]string, len(args))
	for _, a := range args {
		k, v, ok := strings.Cut(a, "=")
		if k == "" || (!ok && !anyValue) || (ok && v == "") {
			return nil, fmt.Errorf("invalid label %q, want key=value", a)
		}
		if _, dup := m[k]; dup {
			return nil, fmt.Errorf("label %q given twice", k)
		}
		m[k] = v
	}
	return m, nil
}

// parseTime reads an RFC 3339 time or a duration before now.
func parseTime(s string, now time.Time) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 0 {
		return time.Time{}, fmt.Errorf("invalid time %q, want RFC 3339 or a duration such as 24h", s)
	}
	return now.Add(-d), nil
}

// putFile stores the file name (- for stdin) with the labels sel and
// answers its hash.
func putFile(cmd *cobra.Command, c *client.Client, name string, sel map[string]string) (string, error) {
	r := cmd.InOrStdin()
	if name != "-" {
		f, err := os.Open(name)
		if err != nil {
			return "", err
		}
		defer goutils.CloseQuietly(f)
		r = f
	}
	hash, err := c.PutStream(cmd.Context(), r)
	if err != nil {
		return "", err
	}
	for _, k := range sortedKeys(sel) {
		if err := c.SetLabel(cmd.Context(), hash, k, sel[k]); err != nil {
			return "", fmt.Errorf("label %s: %w", k, err)
		}
	}
	return hash, nil
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// saveBackup writes body to path, aside first and renamed: a cut backup never
// looks complete.
func saveBackup(body io.Reader, path string) error {
	tmp := path + ".part"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, body); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

// isCompletion reports whether cmd generates or answers shell completion.
func isCompletion(cmd *cobra.Command) bool {
	switch cmd.Name() {
	case cobra.ShellCompRequestCmd, cobra.ShellCompNoDescRequestCmd:
		return true
	}
	p := cmd.Parent()
	return p != nil && p.Name() == "completion" && p.Parent() == cmd.Root()
}
