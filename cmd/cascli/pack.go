package main

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/m-szalik/goutils"
	"github.com/spf13/cobra"

	"github.com/m-szalik/cas-storage/cas"
)

// labelsSuffix marks a labels file: <file>.labels.json holds the labels of
// <file>, a JSON object of strings.
const labelsSuffix = ".labels.json"

// packed is one object of a pack: the first file with its content and the
// labels of every file with it.
type packed struct {
	path   string
	size   int64
	mtime  time.Time
	labels map[string]string
	from   map[string]string // label key -> labels file it came from
}

func newPackCmd() *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use:   "pack <file|dir>...",
		Short: "Build a full backup (tar) from files on disk, to feed a server with restore",
		Long: "Build a full backup (tar) from files on disk, without a server: each regular\n" +
			"file becomes an object (identical files one object), directories are walked\n" +
			"(symbolic links in them are skipped). <file>.labels.json, a JSON object of\n" +
			"strings, holds the labels of <file>; it is not packed itself. Apply the result\n" +
			"with `cascli restore`. The backup has no token: incrementals cannot follow it.",
		Args: cobra.MinimumNArgs(1),
		// No server needed.
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, args []string) error {
			objects, files, err := collectPack(cmd.Context(), args, output)
			if err != nil {
				return err
			}
			if output == "" || output == "-" {
				err = writePack(cmd.OutOrStdout(), objects)
			} else {
				pr, pw := io.Pipe()
				go func() { pw.CloseWithError(writePack(pw, objects)) }()
				err = saveBackup(pr, output)
				_ = pr.CloseWithError(err)
			}
			if err != nil {
				return err
			}
			var size int64
			for _, o := range objects {
				size += o.size
			}
			_, err = fmt.Fprintf(cmd.ErrOrStderr(), "packed %d files: %d objects, %d bytes\n", files, len(objects), size)
			return err
		},
	}
	cmd.Flags().StringVarP(&output, "output", "o", "", "write to this file instead of stdout")
	return cmd
}

// collectPack hashes the files of args (output, the pack being written, left
// out) and answers their objects by hash and how many files they came from.
func collectPack(ctx context.Context, args []string, output string) (map[string]*packed, int, error) {
	skip := map[string]bool{}
	if output != "" && output != "-" {
		for _, p := range []string{output, output + ".part"} {
			abs, err := filepath.Abs(p)
			if err != nil {
				return nil, 0, err
			}
			skip[abs] = true
		}
	}
	var paths []string // regular files, labels files included
	seen := map[string]bool{}
	add := func(p string) error {
		abs, err := filepath.Abs(p)
		if err != nil || skip[abs] || seen[abs] {
			return err
		}
		seen[abs] = true
		paths = append(paths, p)
		return nil
	}
	for _, arg := range args {
		fi, err := os.Stat(arg)
		if err != nil {
			return nil, 0, err
		}
		if !fi.IsDir() {
			if !fi.Mode().IsRegular() {
				return nil, 0, fmt.Errorf("%s: not a regular file", arg)
			}
			if err := add(arg); err != nil {
				return nil, 0, err
			}
			continue
		}
		err = filepath.WalkDir(arg, func(p string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() {
				return err
			}
			return add(p)
		})
		if err != nil {
			return nil, 0, err
		}
	}

	objects := map[string]*packed{}
	files := 0
	for _, p := range paths {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if base, ok := strings.CutSuffix(p, labelsSuffix); ok {
			if !seen[mustAbs(base)] {
				return nil, 0, fmt.Errorf("%s: labels of %s, which is not packed", p, base)
			}
			continue
		}
		hash, fi, err := hashFile(p)
		if err != nil {
			return nil, 0, err
		}
		labels, err := readLabelsFile(p + labelsSuffix)
		if err != nil {
			return nil, 0, err
		}
		files++
		o := objects[hash]
		if o == nil {
			o = &packed{path: p, size: fi.Size(), mtime: fi.ModTime(), labels: map[string]string{}, from: map[string]string{}}
			objects[hash] = o
		}
		for k, v := range labels {
			if old, ok := o.labels[k]; ok && old != v {
				return nil, 0, fmt.Errorf("%s and %s: same content, label %q differs", o.from[k], p+labelsSuffix, k)
			}
			o.labels[k], o.from[k] = v, p+labelsSuffix
		}
		if err := cas.CheckLabels(o.labels); err != nil {
			return nil, 0, fmt.Errorf("%s: %w", p+labelsSuffix, err)
		}
	}
	return objects, files, nil
}

func mustAbs(p string) string {
	abs, err := filepath.Abs(p)
	if err != nil {
		return p
	}
	return abs
}

func hashFile(p string) (string, os.FileInfo, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", nil, err
	}
	defer goutils.CloseQuietly(f)
	fi, err := f.Stat()
	if err != nil {
		return "", nil, err
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", nil, fmt.Errorf("%s: %w", p, err)
	}
	return hex.EncodeToString(h.Sum(nil)), fi, nil
}

// readLabelsFile answers the labels in p, none when there is no such file.
func readLabelsFile(p string) (map[string]string, error) {
	data, err := os.ReadFile(p)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var m map[string]string
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%s: want a JSON object of strings: %w", p, err)
	}
	return m, nil
}

// writePack writes objects to w as a full backup, in hash order.
func writePack(w io.Writer, objects map[string]*packed) error {
	tw := tar.NewWriter(w)
	now := time.Now().UTC()
	m, err := json.MarshalIndent(cas.BackupManifest{Format: cas.BackupFormat, Kind: "full", Created: now, Blobs: true, Objects: int64(len(objects))}, "", "  ")
	if err != nil {
		return err
	}
	if err := writeTarEntry(tw, "manifest.json", m, now); err != nil {
		return err
	}
	hashes := make([]string, 0, len(objects))
	for h := range objects {
		hashes = append(hashes, h)
	}
	sort.Strings(hashes)
	for _, hash := range hashes {
		o := objects[hash]
		if err := writePackedObject(tw, hash, o); err != nil {
			return err
		}
		if len(o.labels) == 0 {
			continue
		}
		data, err := json.Marshal(o.labels)
		if err != nil {
			return err
		}
		if err := writeTarEntry(tw, "labels/"+hash+".json", data, now); err != nil {
			return err
		}
	}
	return tw.Close()
}

// writePackedObject copies the object's file into tw, failing when it no
// longer has the content it was hashed with.
func writePackedObject(tw *tar.Writer, hash string, o *packed) error {
	f, err := os.Open(o.path)
	if err != nil {
		return err
	}
	defer goutils.CloseQuietly(f)
	if err := tw.WriteHeader(&tar.Header{Name: "objects/" + hash, Mode: 0o644, Size: o.size, ModTime: o.mtime}); err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tw, h), f)
	if err != nil {
		return fmt.Errorf("%s: %w", o.path, err)
	}
	if n != o.size || hex.EncodeToString(h.Sum(nil)) != hash {
		return fmt.Errorf("%s: changed while packed", o.path)
	}
	return nil
}

func writeTarEntry(tw *tar.Writer, name string, data []byte, mtime time.Time) error {
	if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(data)), ModTime: mtime}); err != nil {
		return err
	}
	_, err := tw.Write(data)
	return err
}
