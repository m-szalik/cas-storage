package main

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"

	"github.com/m-szalik/goutils"

	"github.com/m-szalik/cas-storage/cas"
	"github.com/m-szalik/cas-storage/client"
)

// A backup directory holds chains: a subdirectory per full backup, named
// after its UTC time, with that full backup and its incrementals in order:
//
//	<dir>/20261216T071100.000Z/0000-full.tar
//	<dir>/20261216T071100.000Z/0001-inc.tar
//
// The token to continue from is the one in the manifest of the newest
// chain's last backup, so the directory is the only state.

const chainLayout = "20060102T150405.000Z"

var chainFileRe = regexp.MustCompile(`^(\d{4})-(full|inc)\.tar$`)

// chain is one chain directory and its backups in order (none when its full
// backup was never completed).
type chain struct {
	dir   string
	files []string
}

// loadChains answers the chains of dir, oldest first.
func loadChains(dir string) ([]chain, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []chain
	for _, e := range entries { // sorted by name, so by time
		if _, err := time.Parse(chainLayout, e.Name()); err != nil || !e.IsDir() {
			continue
		}
		c := chain{dir: filepath.Join(dir, e.Name())}
		if c.files, err = chainFiles(c.dir); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// chainFiles answers the backups of a chain directory in order: 0000-full,
// then 0001-inc, 0002-inc... with no gap.
func chainFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		m := chainFileRe.FindStringSubmatch(e.Name())
		if m == nil || e.IsDir() {
			continue
		}
		n, _ := strconv.Atoi(m[1])
		if n != len(out) || (n == 0) != (m[2] == "full") {
			return nil, fmt.Errorf("%s: unexpected %s in the backup chain", dir, e.Name())
		}
		out = append(out, filepath.Join(dir, e.Name()))
	}
	return out, nil
}

// newest answers the newest chain with a full backup, or nil.
func newest(chains []chain) *chain {
	for i := len(chains) - 1; i >= 0; i-- {
		if len(chains[i].files) > 0 {
			return &chains[i]
		}
	}
	return nil
}

// readManifest reads the manifest (the first entry) of a backup file.
func readManifest(path string) (cas.BackupManifest, error) {
	var m cas.BackupManifest
	f, err := os.Open(path)
	if err != nil {
		return m, err
	}
	defer goutils.CloseQuietly(f)
	tr := tar.NewReader(f)
	h, err := tr.Next()
	if err != nil {
		return m, fmt.Errorf("%s: %w", path, err)
	}
	if h.Name != "manifest.json" {
		return m, fmt.Errorf("%s: no manifest", path)
	}
	if err := json.NewDecoder(tr).Decode(&m); err != nil {
		return m, fmt.Errorf("%s: manifest: %w", path, err)
	}
	return m, nil
}

// backupToDir writes the next backup of dir: incremental after the newest
// chain's last backup, or a full one in a new chain (with full, with no
// chain yet, or when the server no longer has the changes since that backup).
// After a full backup only the newest keep chains are kept.
func backupToDir(ctx context.Context, c *client.Client, dir string, full bool, keep int, blobs bool, out, errOut io.Writer) error {
	chains, err := loadChains(dir)
	if err != nil {
		return err
	}
	last := newest(chains)
	since := ""
	if !full && last != nil {
		m, err := readManifest(last.files[len(last.files)-1])
		if err != nil {
			return err
		}
		since = m.Token
	}
	rc, token, err := c.Backup(ctx, since, blobs)
	if since != "" && errors.Is(err, client.ErrBackupExpired) {
		if _, err := fmt.Fprintln(errOut, "the server no longer has the changes since the last backup: taking a full backup"); err != nil {
			return err
		}
		since = ""
		rc, token, err = c.Backup(ctx, "", blobs)
	}
	if err != nil {
		return err
	}
	defer goutils.CloseQuietly(rc)
	body, endProgress := showProgress(errOut, rc)

	if since != "" {
		path := filepath.Join(last.dir, fmt.Sprintf("%04d-inc.tar", len(last.files)))
		err := saveBackup(body, path)
		endProgress()
		if err != nil {
			return err
		}
		if token == since {
			_, err = fmt.Fprintln(out, "no changes since", last.files[len(last.files)-1])
			return errors.Join(err, os.Remove(path))
		}
		_, err = fmt.Fprintln(out, path)
		return err
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	var chainDir string
	for t := time.Now().UTC(); ; t = t.Add(time.Millisecond) { // a later name when taken
		chainDir = filepath.Join(dir, t.Format(chainLayout))
		if err = os.Mkdir(chainDir, 0o700); !errors.Is(err, fs.ErrExist) {
			break
		}
	}
	if err != nil {
		return err
	}
	path := filepath.Join(chainDir, "0000-full.tar")
	err = saveBackup(body, path)
	endProgress()
	if err != nil {
		_ = os.Remove(chainDir)
		return err
	}
	if _, err := fmt.Fprintln(out, path); err != nil {
		return err
	}
	// The new chain is one of the keep; older chains past them go.
	kept := 1
	for i := len(chains) - 1; i >= 0; i-- {
		if kept < keep && len(chains[i].files) > 0 {
			kept++
			continue
		}
		if err := os.RemoveAll(chains[i].dir); err != nil {
			return err
		}
		if _, err := fmt.Fprintln(out, "removed", chains[i].dir); err != nil {
			return err
		}
	}
	return nil
}

// newestChainFiles answers the backups of the newest chain of dir, to
// restore in order.
func newestChainFiles(dir string) ([]string, error) {
	chains, err := loadChains(dir)
	if err != nil {
		return nil, err
	}
	last := newest(chains)
	if last == nil {
		return nil, fmt.Errorf("%s: no backup", dir)
	}
	return last.files, nil
}
