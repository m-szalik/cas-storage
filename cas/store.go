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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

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
	backends   map[uint8]*storeBackend
	defaultLoc uint8 // where new objects go
	rules      []rule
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
	// db holds the catalog and the labels.
	db *bolt.DB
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
// (<root>/tmp), catalog and labels (<root>/store.db) under root. A store
// without a catalog yet (from an earlier version) gets one first, from the
// blobs. Close it to release its database.
func New(root string, blobs Backend) (*Store, error) {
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
	if err := s.openDB(root); err != nil {
		return nil, err
	}
	err := s.buildCatalog()
	if err == nil {
		err = s.importLabelFiles(filepath.Join(root, "labels"))
	}
	if err == nil {
		err = s.countObjects()
	}
	if err != nil {
		_ = s.db.Close()
		return nil, err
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
	inline := s.InlineMaxSize > 0 && size <= s.InlineMaxSize
	src, b := tmpName, Blob{Hash: hash}
	dst := s.backends[s.defaultLoc]
	if s.Compress && !inline && !dst.plainOnly() && !s.exists(hash) {
		gz, err := s.compressFile(tmp, size, true)
		if err != nil {
			_ = tmp.Close()
			return "", 0, false, fmt.Errorf("cas: compress: %w", err)
		}
		if gz != "" {
			defer func() { _ = os.Remove(gz) }() // no-op after a successful import
			src, b.Gzip = gz, true
		}
	}
	if err := tmp.Close(); err != nil {
		return "", 0, false, fmt.Errorf("cas: close temp: %w", err)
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
		err = s.batch(func(tx *bolt.Tx) error {
			if err := putInline(tx, hash, rec, data); err != nil {
				return err
			}
			return logChange(tx, opPut, hash)
		})
		if err != nil {
			return "", 0, false, fmt.Errorf("cas: catalog: %w", err)
		}
		s.counts.apply(nil, &rec)
		return hash, size, false, nil
	}
	rec := record{loc: dst.loc, gzip: b.Gzip, size: size, stored: size, mtime: now}
	if b.Gzip {
		fi, err := os.Stat(src)
		if err != nil {
			return "", 0, false, err
		}
		rec.stored = fi.Size()
	}
	// Blob first, record second: a crash in between leaves an orphan blob,
	// never a record without its blob.
	if err := dst.Import(src, b, now); err != nil {
		return "", 0, false, err
	}
	err = s.batch(func(tx *bolt.Tx) error {
		if err := putRecord(tx, hash, rec); err != nil {
			return err
		}
		return logChange(tx, opPut, hash)
	})
	if err != nil {
		s.dirty.Store(true)
		return "", 0, false, fmt.Errorf("cas: catalog: %w", err)
	}
	s.counts.apply(nil, &rec)
	return hash, size, false, nil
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
			rec, found, err = getRecord(tx, hash)
			if found && rec.loc == locInline {
				data = bytes.Clone(tx.Bucket(blobsBucket).Get(hashKey(hash)))
			}
			return err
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
		back, err := s.backend(rec.loc)
		if err != nil {
			return nil, ObjectInfo{}, err
		}
		r, bi, err := back.Open(Blob{Hash: hash, Gzip: rec.gzip})
		if errors.Is(err, ErrNotFound) {
			if attempt < 2 {
				continue
			}
			return nil, ObjectInfo{}, fmt.Errorf("%w: %s", errBlobMissing, hash)
		}
		if err != nil {
			return nil, ObjectInfo{}, err
		}
		if !rec.gzip {
			return r, info, nil
		}
		zr, err := newGzipReader(r, bi.Size)
		if err != nil {
			_ = r.Close()
			return nil, ObjectInfo{}, err
		}
		return zr, info, nil
	}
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
	err = s.batch(func(tx *bolt.Tx) error {
		if err := putLabels(tx, hash, nil); err != nil {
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
	if rec.loc == locInline {
		return rec.size, true, nil
	}
	back, err := s.backend(rec.loc)
	if err == nil {
		err = back.Remove(Blob{Hash: hash, Gzip: rec.gzip})
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		s.dirty.Store(true) // the next start collects it
	}
	return rec.size, true, nil
}
