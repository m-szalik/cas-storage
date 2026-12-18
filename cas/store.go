// Package cas implements a content-addressed file store over a pluggable
// storage Backend (the local file system by default).
//
// Objects are immutable: the id of a stored file is the hex SHA-256 of its
// bytes, so writing identical content twice stores nothing new. It does bump
// the object's last-put time: Delete checks it so an object a new writer just
// put again is never removed.
package cas

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/m-szalik/goutils"
	bolt "go.etcd.io/bbolt"
)

var (
	// ErrNotFound is returned when an object does not exist.
	ErrNotFound = errors.New("not found")

	hashRe = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// Store is a content-addressed store. Its blobs live on backends (see
// backends.go); the catalog of its objects (see catalog.go), their labels and
// the staged uploads are kept under a local root directory (a PV mount).
type Store struct {
	// backends by loc: "local" and the configured ones (SetBackends).
	backends    map[uint8]*storeBackend
	defaultLoc  uint8 // where new objects go
	rules       []rule
	replicators []*replicator // by name
	anyMirror   bool          // a replicator is a mirror one
	// moveQ has the objects whose labels changed, for the mover; past its
	// size moveRescan asks for a full scan.
	moveQ      chan string
	moveRescan atomic.Bool
	limiter    *RateLimiter // of the mover's copies
	// collecting is held by CollectOrphans, and shared by a move between
	// its copy's import and its commit (an orphan until then).
	collecting sync.RWMutex
	root       string
	tmpDir     string
	// Compress stores new text, XML, HTML and JSON objects gzipped (see
	// compress.go). Objects already gzipped are read either way.
	Compress bool
	// MaxUploadSize is the largest object the HTTP API accepts, 0 for no
	// limit (Put itself does not check it).
	MaxUploadSize int64
	// InlineMaxSize is the largest object kept inline, in the catalog
	// database instead of a blob of its own; 0 keeps none inline.
	InlineMaxSize int64
	// locks serialise, per hash, the steps that pick or change an object's
	// stored form or its labels (lock striping: different objects rarely
	// share a lock, so they do not wait for each other).
	locks [256]sync.Mutex
	// db holds the catalog and the labels; set once, then opened is true
	// (a deferred store opens it in prepare, while its status is read).
	db     *bolt.DB
	opened atomic.Bool
	// wasClean: the last run closed the store cleanly (or the catalog was
	// just built), so the Backend holds no orphan blobs.
	wasClean bool
	// dirty: a blob may have been left behind (a failed removal); the store
	// is then not marked clean at Close, so the next start collects it.
	dirty atomic.Bool
	// counts are the object counts for /status and /metrics.
	counts counts
	// tasks are the background tasks, backups and restores, for /status.
	tasks tasks
	// restoring: a Restore is running.
	restoring atomic.Bool
	// starting: the store is being prepared (migrated, counted) and serves
	// nothing but its status until then.
	starting atomic.Bool
	// dbm counts the commits of db.
	dbm dbMetrics
}

// ObjectInfo describes a stored object.
type ObjectInfo struct {
	// Size is the object's (uncompressed) length.
	Size int64
	// ModTime is when the object was last put.
	ModTime time.Time
	// Gzip reports that the object is stored compressed.
	Gzip bool
}

// Open returns a Store keeping its blobs on the file system in
// <root>/objects. Close it to release its database.
func Open(root string) (*Store, error) {
	blobs, err := NewFSBackend(filepath.Join(root, "objects"))
	if err != nil {
		return nil, err
	}
	return New(root, blobs)
}

// New returns a Store keeping its blobs in blobs, and its staged uploads
// (<root>/tmp), catalog and labels (<root>/store.db) under root, ready to
// serve: its database migrated, and a store without a catalog yet (from an
// earlier version) gets one first, from the blobs. Close it to release its
// database.
func New(root string, blobs Backend) (*Store, error) {
	s, err := openStore(root, blobs)
	if err != nil {
		return nil, err
	}
	if err := s.prepare(context.Background(), slog.Default()); err != nil {
		_ = s.db.Close()
		return nil, err
	}
	return s, nil
}

// openStore opens the Store's database (refusing one of a later schema) but
// does not prepare it: until prepare is done it is not ready to serve.
func openStore(root string, blobs Backend) (*Store, error) {
	s, err := newStore(root, blobs)
	if err != nil {
		return nil, err
	}
	if err := s.openDB(root); err != nil {
		return nil, err
	}
	return s, nil
}

// newStore answers the Store of root without opening its database: prepare
// opens it (reading all of a large one can take minutes on a slow disk).
func newStore(root string, blobs Backend) (*Store, error) {
	s := &Store{root: root, tmpDir: filepath.Join(root, "tmp"), defaultLoc: locLocal,
		moveQ: make(chan string, moveQueueLen),
		backends: map[uint8]*storeBackend{locLocal: newStoreBackend(
			BackendSpec{Name: LocalBackend, Type: "fs", Backend: blobs, MinFree: DefaultMinFree}, locLocal)}}
	if err := mkdirAll(s.tmpDir); err != nil {
		return nil, fmt.Errorf("cas: mkdir %s: %w", s.tmpDir, err)
	}
	// Purge leftover temp uploads from a crashed Put: the service is a
	// single-replica Recreate deployment, so nothing else is writing tmpDir.
	if entries, err := os.ReadDir(s.tmpDir); err == nil {
		for _, e := range entries {
			_ = os.Remove(filepath.Join(s.tmpDir, e.Name()))
		}
	}
	return s, nil
}

// lock takes the lock of hash's stripe and answers its unlock.
func (s *Store) lock(hash string) func() {
	n, _ := strconv.ParseUint(hash[:2], 16, 8)
	m := &s.locks[n]
	m.Lock()
	return m.Unlock
}

// ValidHash reports whether h is a well-formed object id.
func ValidHash(h string) bool { return hashRe.MatchString(h) }

// Put streams r to a temp file while hashing it, then imports it into the
// backend under its hash and catalogs it. existed is true when the content
// was already present (only its last-put time changes).
func (s *Store) Put(r io.Reader) (hash string, size int64, existed bool, err error) {
	tmp, err := os.CreateTemp(s.tmpDir, "put-*")
	if err != nil {
		return "", 0, false, fmt.Errorf("cas: temp: %w", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }() // no-op after a successful import

	h := sha256.New()
	size, err = io.Copy(io.MultiWriter(tmp, h), r)
	if err != nil {
		_ = tmp.Close()
		return "", 0, false, fmt.Errorf("cas: write: %w", err)
	}
	// Flush to disk before the import so a crash cannot leave a partial
	// object under its hash.
	if err := s.syncStaged(tmp); err != nil {
		_ = tmp.Close()
		return "", 0, false, fmt.Errorf("cas: sync temp: %w", err)
	}

	hash = hex.EncodeToString(h.Sum(nil))
	if err := tmp.Close(); err != nil {
		return "", 0, false, fmt.Errorf("cas: close temp: %w", err)
	}
	inline := s.InlineMaxSize > 0 && size <= s.InlineMaxSize
	var nb *newBlob
	if !inline {
		if nb, err = s.prepareBlob(tmpName, hash, size, true); err != nil {
			return "", 0, false, err
		}
		defer nb.done()
	}

	defer s.lock(hash)()
	now := time.Now()
	if found, err := s.touch(hash, now); err != nil || found {
		return hash, size, found, err
	}
	if inline {
		data, gz, err := s.inlineData(tmpName)
		if err != nil {
			return "", 0, false, err
		}
		rec := record{loc: locInline, gzip: gz, size: size, stored: int64(len(data)), mtime: now}
		d := pendingDelta{}
		err = s.batch(func(tx *bolt.Tx) error {
			clear(d)
			if err := putInline(tx, hash, rec, data); err != nil {
				return err
			}
			if err := s.enqueueNew(tx, d, hash, rec, nil); err != nil {
				return err
			}
			return logChange(tx, opPut, hash)
		})
		if err != nil {
			return "", 0, false, fmt.Errorf("cas: catalog: %w", err)
		}
		s.counts.apply(nil, &rec)
		d.apply()
		return hash, size, false, nil
	}
	// Blob first, record second: a crash in between leaves an orphan blob,
	// never a record without its blob.
	rec, _, err := s.importNew(nb, tmpName, size, now, true)
	if err != nil {
		return "", 0, false, err
	}
	rec.mtime = now
	d := pendingDelta{}
	err = s.batch(func(tx *bolt.Tx) error {
		clear(d)
		if err := putRecord(tx, hash, rec); err != nil {
			return err
		}
		if err := s.enqueueNew(tx, d, hash, rec, nil); err != nil {
			return err
		}
		return logChange(tx, opPut, hash)
	})
	if err != nil {
		s.dirty.Store(true)
		return "", 0, false, fmt.Errorf("cas: catalog: %w", err)
	}
	s.counts.apply(nil, &rec)
	d.apply()
	return hash, size, false, nil
}

// newBlob is the blob of a new object, staged for a backend.
type newBlob struct {
	dst        *storeBackend
	fallback   *storeBackend // where it goes when dst fails; nil: nowhere
	onFallback bool          // dst is the fallback: the target is unavailable
	src        string        // the file to import: the staged one or its gzip
	blob       Blob
	gz         string // the gzip file, removed by done
}

// prepareBlob picks the backend of a new object's blob, staged plain at tmp:
// the default backend, or its fallback while the default one is unavailable;
// and compresses it when that backend takes gzip and it pays off (synced
// with sync).
func (s *Store) prepareBlob(tmp, hash string, size int64, sync bool) (*newBlob, error) {
	nb := &newBlob{dst: s.backends[s.defaultLoc], src: tmp, blob: Blob{Hash: hash}}
	if nb.dst.fallback != locInline {
		nb.fallback = s.backends[nb.dst.fallback]
		if !nb.dst.available() {
			nb.dst, nb.fallback, nb.onFallback = nb.fallback, nil, true
		}
	}
	if s.Compress && !nb.dst.plainOnly() && !s.exists(hash) {
		f, err := os.Open(tmp)
		if err != nil {
			return nil, err
		}
		gz, err := s.compressFile(f, size, sync)
		goutils.CloseQuietly(f)
		if err != nil {
			return nil, fmt.Errorf("cas: compress: %w", err)
		}
		if gz != "" {
			nb.gz, nb.src, nb.blob.Gzip = gz, gz, true
		}
	}
	return nb, nil
}

// done removes the gzip file; a no-op after its import.
func (nb *newBlob) done() {
	if nb.gz != "" {
		_ = os.Remove(nb.gz)
	}
}

// importNew imports nb, a new object of size bytes staged plain at tmp, on
// its backend, or on the fallback when that fails for now (with min_free
// kept on both). It answers the object's record, but for its last-put time,
// and the backend; unsynced without sync (see FSBackend.importFile).
func (s *Store) importNew(nb *newBlob, tmp string, size int64, mtime time.Time, sync bool) (record, *storeBackend, error) {
	guarded := nb.fallback != nil || nb.onFallback
	rec, err := importNewTo(nb.dst, nb.src, nb.blob, size, mtime, sync, guarded)
	if err != nil && nb.fallback != nil && !errors.Is(err, ErrPermanent) {
		src, b := nb.src, nb.blob
		if b.Gzip && nb.fallback.plainOnly() {
			src, b = tmp, Blob{Hash: b.Hash}
		}
		nb.dst, nb.fallback, nb.onFallback = nb.fallback, nil, true
		rec, err = importNewTo(nb.dst, src, b, size, mtime, sync, true)
	}
	if err != nil {
		return record{}, nil, err
	}
	rec.fallback = nb.onFallback
	return rec, nb.dst, nil
}

// importNewTo imports src as blob b of a new object of size bytes on dst,
// keeping its min_free with checkSpace.
func importNewTo(dst *storeBackend, src string, b Blob, size int64, mtime time.Time, sync, checkSpace bool) (record, error) {
	rec := record{loc: dst.loc, gzip: b.Gzip, size: size, stored: size}
	if b.Gzip {
		fi, err := os.Stat(src)
		if err != nil {
			return record{}, err
		}
		rec.stored = fi.Size()
	}
	if checkSpace {
		if err := dst.checkSpace(rec.stored); err != nil {
			return record{}, err
		}
	}
	return rec, dst.importBlob(src, b, mtime, sync)
}

// exists reports whether the object is cataloged.
func (s *Store) exists(hash string) bool {
	_, found, err := s.record(hash)
	return found && err == nil
}

// touch sets the object's last-put time to now and reports whether it
// exists. The caller holds hash's lock.
func (s *Store) touch(hash string, now time.Time) (found bool, err error) {
	// A new object needs no write here: even an empty commit costs two fsyncs.
	if _, found, err = s.record(hash); err != nil || !found {
		return found, err
	}
	err = s.batch(func(tx *bolt.Tx) error {
		r, ok, err := getRecord(tx, hash)
		found = ok
		if err != nil || !ok {
			return err
		}
		r.mtime = now
		return putRecord(tx, hash, r)
	})
	return found, err
}

// Open returns the object's content (caller closes it) and its info, for
// streaming. A compressed object reads as its original bytes and size.
func (s *Store) Open(hash string) (io.ReadSeekCloser, ObjectInfo, error) {
	if !ValidHash(hash) {
		return nil, ObjectInfo{}, ErrNotFound
	}
	// The stored form can change between the lookup and the open (a
	// concurrent compression or delete): look again a few times.
	for attempt := 0; ; attempt++ {
		var rec record
		var found bool
		var data []byte
		err := s.db.View(func(tx *bolt.Tx) (err error) {
			if rec, found, err = getRecord(tx, hash); err != nil || !found {
				return err
			}
			if rec.loc == locInline {
				data = bytes.Clone(tx.Bucket(blobsBucket).Get(hashKey(hash)))
			}
			return nil
		})
		if err != nil {
			return nil, ObjectInfo{}, err
		}
		if !found {
			return nil, ObjectInfo{}, ErrNotFound
		}
		info := ObjectInfo{Size: rec.size, ModTime: rec.mtime, Gzip: rec.gzip}
		if rec.loc == locInline {
			if rec.gzip {
				if data, err = gunzip(data); err != nil {
					return nil, ObjectInfo{}, fmt.Errorf("cas: inline object %s: %w", hash, err)
				}
			}
			return bytesBlob{bytes.NewReader(data)}, info, nil
		}
		r, err := s.openBlob(hash, rec.loc, rec.gzip)
		if err == nil {
			return r, info, nil
		}
		// The primary copy failed: a mirror copy, when there is one.
		var copyErr error
		for _, c := range rec.copies {
			r, cerr := s.openBlob(hash, c.loc, c.gzip)
			if cerr == nil {
				return r, info, nil
			}
			if errors.Is(cerr, ErrUnavailable) {
				copyErr = cerr
			}
		}
		if errors.Is(err, ErrNotFound) {
			if attempt < 2 {
				continue
			}
			if copyErr != nil {
				return nil, ObjectInfo{}, copyErr // readable once that backend is back
			}
			return nil, ObjectInfo{}, fmt.Errorf("%w: %s", errBlobMissing, hash)
		}
		return nil, ObjectInfo{}, err
	}
}

// openBlob opens hash's blob on loc, decompressing a gzip one.
func (s *Store) openBlob(hash string, loc uint8, gz bool) (io.ReadSeekCloser, error) {
	back, err := s.backend(loc)
	if err != nil {
		return nil, err
	}
	r, bi, err := back.Open(Blob{Hash: hash, Gzip: gz})
	if err != nil || !gz {
		return r, err
	}
	zr, err := newGzipReader(r, bi.Size)
	if err != nil {
		_ = r.Close()
		return nil, err
	}
	return zr, nil
}

// Delete removes the object unless it was put at or after unusedBefore (a
// writer still needs it), together with its labels. It answers the object's
// size and whether it was removed; an absent object is ErrNotFound.
func (s *Store) Delete(hash string, unusedBefore time.Time) (size int64, deleted bool, err error) {
	if !ValidHash(hash) {
		return 0, false, ErrNotFound
	}
	defer s.lock(hash)()
	rec, found, err := s.record(hash)
	if err != nil {
		return 0, false, err
	}
	if !found {
		return 0, false, ErrNotFound
	}
	if !rec.mtime.Before(unusedBefore) {
		return rec.size, false, nil
	}
	// Record and labels first, blob second: a crash in between leaves an
	// orphan blob, never a record without its blob.
	d := pendingDelta{}
	err = s.batch(func(tx *bolt.Tx) error {
		clear(d)
		if err := s.dequeueAll(tx, d, hash); err != nil {
			return err
		}
		if err := s.putLabels(tx, hash, nil); err != nil {
			return err
		}
		if err := tx.Bucket(blobsBucket).Delete(hashKey(hash)); err != nil {
			return err
		}
		if err := tx.Bucket(objectsBucket).Delete(hashKey(hash)); err != nil {
			return err
		}
		return logChange(tx, opDelete, hash)
	})
	if err != nil {
		return 0, false, err
	}
	s.counts.apply(&rec, nil)
	d.apply()
	s.dropBlob(rec.loc, Blob{Hash: hash, Gzip: rec.gzip})
	for _, c := range rec.copies {
		s.dropBlob(c.loc, c.blob(hash))
	}
	return rec.size, true, nil
}
