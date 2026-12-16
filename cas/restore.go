package cas

import (
	"archive/tar"
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"strings"
	"time"

	"github.com/m-szalik/goutils"
	bolt "go.etcd.io/bbolt"
)

// Restore errors.
var (
	// ErrBadArchive is a restore body that is not a valid backup.
	ErrBadArchive = errors.New("invalid backup archive")
	// ErrRestoreRefused is a backup that cannot be applied to the store as
	// it is: an incremental one that does not continue the previous one,
	// labels or deletions the store cannot take, or another restore running.
	ErrRestoreRefused = errors.New("restore refused")
)

// RestoreResult counts what a restore applied.
type RestoreResult struct {
	Manifest BackupManifest `json:"manifest"`
	Objects  int            `json:"objects"` // objects in the backup
	New      int            `json:"new"`     // of those, the ones not stored before
	Labels   int            `json:"labels"`  // objects whose labels were set
	Deleted  int            `json:"deleted"` // objects deleted (absent ones not counted)
}

// restoreInlineBytes caps the inline objects one catalog commit of a restore
// carries.
const restoreInlineBytes = 64 << 20

// restoreEntry is an object of the backup: its content, its labels, or both.
type restoreEntry struct {
	hash    string
	content bool              // the backup holds its content
	existed bool              // already cataloged when read: only its last-put time changes
	size    int64             // of the content
	inline  string            // new inline object: its staged file
	back    *storeBackend     // new blob: the backend it went to
	rec     record            // new blob: its record, but for the last-put time
	labels  map[string]string // the labels to set; nil leaves them
	// cataloged: its record (new) is committed, so its blob is no orphan.
	cataloged bool
}

// restorer is one Store.Restore.
type restorer struct {
	s       *Store
	k       *task
	entries map[string]*restoreEntry
	order   []*restoreEntry // in the order of the backup
	deleted []string        // deleted.txt
	// unsynced are the blob files put on local file systems, by backend.
	unsynced map[*storeBackend][]string
	res      RestoreResult
}

// Restore applies a backup (the tar stream of Backup.WriteTo) to the store:
// it stores its objects, sets each listed object's labels to exactly the
// backed-up ones and deletes the objects listed as deleted (which needs
// allowDelete). A full backup, then its incrementals in order, rebuild a
// namespace; with prev, the token of the backup applied before, an
// incremental backup that does not continue it is refused. An object stored
// already only gets a new last-put time, so a backup can be applied again.
//
// Nothing is synced object by object: the whole backup is read and its blobs
// written, then each file system is flushed once and everything is cataloged
// in a few large commits. A restore that fails or is cancelled (ctx) before
// those commits leaves nothing behind; one failing in between keeps what was
// committed. One restore runs at a time.
func (s *Store) Restore(ctx context.Context, r io.Reader, prev string, allowDelete bool) (res RestoreResult, err error) {
	if !s.restoring.CompareAndSwap(false, true) {
		return res, fmt.Errorf("%w: another restore is running", ErrRestoreRefused)
	}
	defer s.restoring.Store(false)
	// The blobs written but not cataloged yet are no orphans.
	s.collecting.RLock()
	defer s.collecting.RUnlock()

	rs := &restorer{s: s, entries: map[string]*restoreEntry{}, unsynced: map[*storeBackend][]string{}}
	rs.k = s.tasks.start("restore", "", 0)
	defer func() {
		rs.cleanup()
		if err != nil && ctx.Err() != nil {
			err = ctx.Err()
		}
		rs.k.end(err)
	}()
	if err := rs.read(ctx, r, prev); err != nil {
		return rs.res, err
	}
	if len(rs.deleted) > 0 && !allowDelete {
		return rs.res, fmt.Errorf("%w: the backup lists deleted objects, deletes are not allowed", ErrRestoreRefused)
	}
	for back, files := range rs.unsynced {
		if err := syncFS(back.Backend.(*FSBackend).dir, files); err != nil {
			return rs.res, fmt.Errorf("cas: restore: sync backend %s: %w", back.Name, err)
		}
	}
	if err := rs.commit(); err != nil {
		return rs.res, err
	}
	for _, hash := range rs.deleted {
		if err := ctx.Err(); err != nil {
			return rs.res, err
		}
		// A future cut-off: deleted whenever it was put.
		_, deleted, err := s.Delete(hash, time.Now().Add(time.Hour))
		if err != nil && !errors.Is(err, ErrNotFound) {
			return rs.res, fmt.Errorf("cas: restore: delete %s: %w", hash, err)
		}
		if deleted {
			rs.res.Deleted++
		}
	}
	return rs.res, nil
}

// archiveReader reads the backup: its read errors are ErrBadArchive.
type archiveReader struct {
	r io.Reader
	k *task
}

func (a archiveReader) Read(p []byte) (int, error) {
	n, err := a.r.Read(p)
	if a.k != nil {
		a.k.update(func(st *TaskStatus) { st.Bytes += int64(n) })
	}
	if err != nil && err != io.EOF && !errors.Is(err, ErrBadArchive) {
		err = fmt.Errorf("%w: %w", ErrBadArchive, err)
	}
	return n, err
}

func badArchive(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrBadArchive, fmt.Sprintf(format, a...))
}

// read reads the backup: it stages and writes the objects (unsynced) and
// keeps what to catalog.
func (rs *restorer) read(ctx context.Context, r io.Reader, prev string) error {
	tr := tar.NewReader(archiveReader{r, rs.k})
	for first := true; ; first = false {
		h, err := tr.Next()
		if err == io.EOF {
			if first {
				return badArchive("empty")
			}
			return nil
		}
		if err != nil {
			if !errors.Is(err, ErrBadArchive) {
				err = fmt.Errorf("%w: %w", ErrBadArchive, err)
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		body := archiveReader{r: tr}
		name := h.Name
		if first != (name == "manifest.json") {
			return badArchive("%s: manifest.json must come first, once", name)
		}
		switch {
		case first:
			if err := rs.manifest(body, prev); err != nil {
				return err
			}
		case strings.HasPrefix(name, "objects/"):
			if err := rs.object(strings.TrimPrefix(name, "objects/"), body); err != nil {
				return err
			}
		case strings.HasPrefix(name, "labels/") && strings.HasSuffix(name, ".json"):
			if err := rs.labels(strings.TrimSuffix(strings.TrimPrefix(name, "labels/"), ".json"), body); err != nil {
				return err
			}
		case name == "deleted.txt":
			if err := rs.deletedList(body); err != nil {
				return err
			}
		default:
			return badArchive("unknown entry %s", name)
		}
	}
}

// manifest checks manifest.json and describes the restore's task.
func (rs *restorer) manifest(r io.Reader, prev string) error {
	m := &rs.res.Manifest
	if err := json.NewDecoder(r).Decode(m); err != nil {
		return badArchive("manifest: %v", err)
	}
	if m.Format != BackupFormat {
		return badArchive("backup format %d, want %d", m.Format, BackupFormat)
	}
	if prev != "" && m.Kind == "incremental" && m.Since != prev {
		return fmt.Errorf("%w: incremental backup since %s does not follow token %s", ErrRestoreRefused, m.Since, prev)
	}
	detail := m.Kind
	if m.Namespace != "" {
		detail += " of " + m.Namespace
	}
	if m.Since != "" {
		detail += " since " + m.Since
	}
	rs.k.update(func(st *TaskStatus) { st.Detail, st.Total = detail, max(m.Objects, 0) })
	return nil
}

// entry answers hash's entry, a new one the first time.
func (rs *restorer) entry(hash string) *restoreEntry {
	e := rs.entries[hash]
	if e == nil {
		e = &restoreEntry{hash: hash}
		rs.entries[hash] = e
		rs.order = append(rs.order, e)
	}
	return e
}

// object stages the content of objects/<hash> and, when the object is new
// and not inline, writes its blob.
func (rs *restorer) object(hash string, r io.Reader) error {
	s := rs.s
	if !ValidHash(hash) {
		return badArchive("objects/%s: not a hash", hash)
	}
	tmp, err := os.CreateTemp(s.tmpDir, "restore-*")
	if err != nil {
		return fmt.Errorf("cas: temp: %w", err)
	}
	name := tmp.Name()
	keep := false
	defer func() {
		if !keep {
			_ = os.Remove(name) // no-op after the import of its blob
		}
	}()
	h := sha256.New()
	size, err := io.Copy(io.MultiWriter(tmp, h), r)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("cas: restore %s: %w", hash, err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != hash {
		return badArchive("objects/%s: content hashes to %s", hash, got)
	}
	rs.res.Objects++
	rs.k.update(func(st *TaskStatus) { st.Items++ })
	e := rs.entry(hash)
	if e.content {
		return nil // listed twice
	}
	e.content, e.size = true, size
	switch {
	case s.exists(hash):
		e.existed = true
		return nil
	case s.InlineMaxSize > 0 && size <= s.InlineMaxSize:
		e.inline, keep = name, true
		return nil
	}
	return rs.importBlob(e, name)
}

// importBlob writes the staged file tmp as e's blob on the default backend,
// compressed like Put does, without syncing it on a local file system.
func (rs *restorer) importBlob(e *restoreEntry, tmp string) error {
	s := rs.s
	dst := s.backends[s.defaultLoc]
	src, b := tmp, Blob{Hash: e.hash}
	if s.Compress && !dst.plainOnly() {
		f, err := os.Open(tmp)
		if err != nil {
			return err
		}
		gz, err := s.compressFile(f, e.size, false)
		goutils.CloseQuietly(f)
		if err != nil {
			return fmt.Errorf("cas: compress: %w", err)
		}
		if gz != "" {
			defer func() { _ = os.Remove(gz) }() // no-op after the import
			src, b.Gzip = gz, true
		}
	}
	rec := record{loc: dst.loc, gzip: b.Gzip, size: e.size, stored: e.size}
	if b.Gzip {
		fi, err := os.Stat(src)
		if err != nil {
			return err
		}
		rec.stored = fi.Size()
	}
	defer s.lock(e.hash)()
	now := time.Now()
	if fsb, ok := dst.Backend.(*FSBackend); ok {
		if err := fsb.importFile(src, b, now); err != nil {
			return err
		}
		rs.unsynced[dst] = append(rs.unsynced[dst], fsb.path(b))
	} else if err := dst.Backend.Import(src, b, now); err != nil {
		return err
	}
	e.back, e.rec = dst, rec
	return nil
}

// labels keeps the labels of labels/<hash>.json, for an object of the backup
// or one stored already.
func (rs *restorer) labels(hash string, r io.Reader) error {
	if !ValidHash(hash) {
		return badArchive("labels/%s.json: not a hash", hash)
	}
	m := map[string]string{}
	if err := json.NewDecoder(r).Decode(&m); err != nil {
		return badArchive("labels of %s: %v", hash, err)
	}
	if err := CheckLabels(m); err != nil {
		return badArchive("labels of %s: %v", hash, err)
	}
	if e := rs.entries[hash]; (e == nil || !e.content) && !rs.s.exists(hash) {
		return fmt.Errorf("%w: labels of %s: no such object", ErrRestoreRefused, hash)
	}
	if m == nil {
		m = map[string]string{} // null: none
	}
	rs.entry(hash).labels = m
	return nil
}

// deletedList keeps the hashes of deleted.txt.
func (rs *restorer) deletedList(r io.Reader) error {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		hash := strings.TrimSpace(sc.Text())
		if hash == "" {
			continue
		}
		if !ValidHash(hash) {
			return badArchive("deleted.txt: %q is not a hash", hash)
		}
		rs.deleted = append(rs.deleted, hash)
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("%w: deleted.txt: %w", ErrBadArchive, err)
	}
	return nil
}

// commit catalogs the entries, in commits of up to catalogBatch entries and
// restoreInlineBytes of inline objects.
func (rs *restorer) commit() error {
	for start := 0; start < len(rs.order); {
		end, inline := start, int64(0)
		for end < len(rs.order) && end-start < catalogBatch && inline < restoreInlineBytes {
			if rs.order[end].inline != "" {
				inline += rs.order[end].size
			}
			end++
		}
		if err := rs.commitBatch(rs.order[start:end]); err != nil {
			return fmt.Errorf("cas: restore: catalog: %w", err)
		}
		start = end
	}
	return nil
}

// inlined is the bytes of a new inline object, as kept in the catalog.
type inlined struct {
	data []byte
	gzip bool
}

// commitBatch catalogs batch in one commit: new objects, the last-put time of
// those stored already, and labels. An object deleted meanwhile is skipped.
func (rs *restorer) commitBatch(batch []*restoreEntry) error {
	s := rs.s
	data := map[*restoreEntry]inlined{}
	for _, e := range batch {
		if e.inline != "" {
			d, gz, err := s.inlineData(e.inline)
			if err != nil {
				return err
			}
			data[e] = inlined{d, gz}
		}
	}
	now := time.Now()
	var added []*restoreEntry
	var addedRecs []record
	var relabelled []string
	labelled := 0
	err := s.db.Update(func(tx *bolt.Tx) error {
		for _, e := range batch {
			cur, found, err := getRecord(tx, e.hash)
			if err != nil {
				return err
			}
			switch {
			case found && e.content:
				cur.mtime = now
				if err := putRecord(tx, e.hash, cur); err != nil {
					return err
				}
			case found:
			case e.existed || !e.content:
				continue // deleted meanwhile
			case e.inline != "":
				d := data[e]
				rec := record{loc: locInline, gzip: d.gzip, size: e.size, stored: int64(len(d.data)), mtime: now}
				if err := putInline(tx, e.hash, rec, d.data); err != nil {
					return err
				}
				if err := logChange(tx, opPut, e.hash); err != nil {
					return err
				}
				added, addedRecs = append(added, e), append(addedRecs, rec)
			default:
				rec := e.rec
				rec.mtime = now
				if err := putRecord(tx, e.hash, rec); err != nil {
					return err
				}
				if err := logChange(tx, opPut, e.hash); err != nil {
					return err
				}
				added, addedRecs = append(added, e), append(addedRecs, rec)
			}
			if e.labels == nil {
				continue
			}
			labelled++
			old, err := getLabels(tx, e.hash)
			if err != nil {
				return err
			}
			if maps.Equal(old, e.labels) {
				continue
			}
			if err := putLabels(tx, e.hash, e.labels); err != nil {
				return err
			}
			if err := logChange(tx, opLabels, e.hash); err != nil {
				return err
			}
			relabelled = append(relabelled, e.hash)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for i, e := range added {
		e.cataloged = true
		s.counts.apply(nil, &addedRecs[i])
	}
	rs.res.New += len(added)
	rs.res.Labels += labelled
	rs.k.update(func(st *TaskStatus) { st.Affected += int64(len(added)) })
	for _, h := range relabelled {
		s.notifyLabels(h) // its place may change
	}
	return nil
}

// cleanup removes the staged files and the blobs written but not cataloged.
func (rs *restorer) cleanup() {
	for _, e := range rs.order {
		if e.inline != "" {
			_ = os.Remove(e.inline)
		}
		if e.back != nil && !e.cataloged {
			// Kept when a concurrent Put cataloged the same blob.
			if _, err := rs.s.removeOrphan(e.back, Blob{Hash: e.hash, Gzip: e.rec.gzip}); err != nil {
				rs.s.dirty.Store(true) // the next start collects it
			}
		}
	}
}
