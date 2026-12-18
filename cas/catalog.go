package cas

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/m-szalik/goutils"
	bolt "go.etcd.io/bbolt"
)

// The catalog is one record per object in the bbolt database <root>/store.db
// (shared with the labels). It is the source of truth for which objects
// exist, their size, last-put time and where their bytes are; a blob of the
// Backend without a record is an orphan (a crash between its import and its
// commit, or between a commit and its removal), never an object.
//
//	bucket "objects": <32-byte hash> -> record (see record.encode)
//	bucket "blobs":   <32-byte hash> -> stored bytes of an inline object
//	bucket "meta":    "catalog" -> format version, once the catalog is complete
//	                  "clean"   -> present while the store is closed cleanly
//	bucket "log":     the change log (see changelog.go)

const (
	dbFile         = "store.db"
	catalogVersion = 1
	recordLen      = 27
	// catalogBatch is the number of records one transaction adds while the
	// catalog of an existing store is built.
	catalogBatch = 10000
)

// Where an object's bytes are kept (record.loc).
const (
	locInline uint8 = 0 // bucket "blobs" (see inline.go)
	locLocal  uint8 = 1 // the Store's Backend
)

var (
	objectsBucket = []byte("objects")
	blobsBucket   = []byte("blobs")
	metaBucket    = []byte("meta")

	metaCatalog = []byte("catalog")
	metaClean   = []byte("clean")

	// errBlobMissing is a record whose blob is gone from its Backend: outside
	// damage, never a normal state. It is not ErrNotFound on purpose.
	errBlobMissing = errors.New("cas: blob of a cataloged object missing")
)

// record is an object's catalog entry.
type record struct {
	loc  uint8
	gzip bool // stored gzipped
	// fallback: written to the fallback of the backend it belongs on, which
	// was unavailable; its fallback replicator moves it there.
	fallback bool
	copies   []blobCopy // mirror copies on other backends (see copies.go)
	size     int64      // uncompressed length, what clients see
	stored   int64      // stored length
	mtime    time.Time
}

// encode lays r out as: version, loc, flags (bit 0 gzip, bit 1 fallback), size, stored,
// mtime (Unix nanoseconds), then per mirror copy: loc, flags (bit 0 gzip),
// stored; integers big endian. A record without copies is recordLen bytes,
// as before copies existed (an older version refuses a longer one).
func (r record) encode() []byte {
	b := make([]byte, recordLen, recordLen+len(r.copies)*copyLen)
	b[0] = catalogVersion
	b[1] = r.loc
	if r.gzip {
		b[2] |= 1
	}
	if r.fallback {
		b[2] |= 2
	}
	binary.BigEndian.PutUint64(b[3:], uint64(r.size))
	binary.BigEndian.PutUint64(b[11:], uint64(r.stored))
	binary.BigEndian.PutUint64(b[19:], uint64(r.mtime.UnixNano()))
	for _, c := range r.copies {
		flags := byte(0)
		if c.gzip {
			flags = 1
		}
		b = append(b, c.loc, flags)
		b = binary.BigEndian.AppendUint64(b, uint64(c.stored))
	}
	return b
}

func decodeRecord(b []byte) (record, error) {
	if len(b) < recordLen || (len(b)-recordLen)%copyLen != 0 || b[0] != catalogVersion {
		return record{}, fmt.Errorf("cas: bad catalog record (%d bytes)", len(b))
	}
	r := record{
		loc:      b[1],
		gzip:     b[2]&1 != 0,
		fallback: b[2]&2 != 0,
		size:     int64(binary.BigEndian.Uint64(b[3:])),
		stored:   int64(binary.BigEndian.Uint64(b[11:])),
		mtime:    time.Unix(0, int64(binary.BigEndian.Uint64(b[19:]))),
	}
	for p := b[recordLen:]; len(p) > 0; p = p[copyLen:] {
		r.copies = append(r.copies, blobCopy{loc: p[0], gzip: p[1]&1 != 0, stored: int64(binary.BigEndian.Uint64(p[2:]))})
	}
	return r, nil
}

// hashKey is the catalog key of a valid hash: its 32 raw bytes.
func hashKey(hash string) []byte {
	k, _ := hex.DecodeString(hash)
	return k
}

// getRecord answers hash's record and whether there is one.
func getRecord(tx *bolt.Tx, hash string) (record, bool, error) {
	v := tx.Bucket(objectsBucket).Get(hashKey(hash))
	if v == nil {
		return record{}, false, nil
	}
	r, err := decodeRecord(v)
	if err != nil {
		return record{}, false, fmt.Errorf("%w: %s", err, hash)
	}
	return r, true, nil
}

func putRecord(tx *bolt.Tx, hash string, r record) error {
	return tx.Bucket(objectsBucket).Put(hashKey(hash), r.encode())
}

// record answers hash's record and whether there is one.
func (s *Store) record(hash string) (r record, found bool, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		r, found, err = getRecord(tx, hash)
		return err
	})
	return r, found, err
}

// openDB opens (or creates) <root>/store.db, renaming the label database
// <root>/labels.db of earlier versions to it, and notes whether the store
// was closed cleanly last time.
func (s *Store) openDB(root string) error {
	path := filepath.Join(root, dbFile)
	if _, err := os.Stat(path); os.IsNotExist(err) {
		old := filepath.Join(root, labelsDBFile)
		if _, err := os.Stat(old); err == nil {
			if err := os.Rename(old, path); err != nil {
				return fmt.Errorf("cas: rename %s: %w", old, err)
			}
			if err := syncDir(root); err != nil {
				return fmt.Errorf("cas: sync %s: %w", root, err)
			}
		}
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{
		Timeout: 5 * time.Second,
		// Recommended for large databases: faster commits, the freelist is
		// rebuilt at open instead of written on every commit.
		FreelistType:   bolt.FreelistMapType,
		NoFreelistSync: true,
	})
	if err != nil {
		return fmt.Errorf("cas: open %s: %w", path, err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		// Before anything is written: a later version's database is refused.
		fresh := tx.Bucket(metaBucket) == nil
		if err := checkSchema(tx.Bucket(metaBucket)); err != nil {
			return err
		}
		for _, b := range [][]byte{labelsBucket, indexBucket, objectsBucket, blobsBucket, metaBucket} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		if err := initLog(tx); err != nil {
			return err
		}
		meta := tx.Bucket(metaBucket)
		if fresh {
			// Built by this version (also from the blobs of a store from
			// before the catalog): nothing to migrate.
			if err := putSchema(meta, latestSchema()); err != nil {
				return err
			}
		}
		s.wasClean = meta.Get(metaClean) != nil
		return meta.Delete(metaClean)
	})
	if err != nil {
		_ = db.Close()
		return fmt.Errorf("cas: open %s: %w", path, err)
	}
	// Concurrent writes share a commit (Batch); a lone write waits at most
	// this long for company (the default, 10ms, would add to every Put).
	db.MaxBatchDelay = time.Millisecond
	s.db = db
	s.opened.Store(true)
	return nil
}

// Close marks the store as closed cleanly, unless a blob may have been left
// behind meanwhile, and closes its database.
func (s *Store) Close() error {
	if s.db == nil {
		return nil
	}
	var err error
	if !s.dirty.Load() {
		err = s.update(func(tx *bolt.Tx) error {
			return tx.Bucket(metaBucket).Put(metaClean, []byte{1})
		})
	}
	return errors.Join(err, s.db.Close())
}

// buildCatalog adds a record for every blob of the Backend, once: for a store
// from before the catalog (or a new, empty one). Both forms of one object
// (a crash inside an earlier compression) keep the gzip one. It is safe to
// stop: the catalog counts as complete only after its last commit.
func (s *Store) buildCatalog(ctx context.Context, step func(string) *task) error {
	var done bool
	if err := s.db.View(func(tx *bolt.Tx) error {
		done = tx.Bucket(metaBucket).Get(metaCatalog) != nil
		return nil
	}); err != nil || done {
		return err
	}
	var k *task // a task only when there are blobs to catalog

	type entry struct {
		hash string
		rec  record
	}
	var batch []entry
	var plainDups []Blob // plain blobs that also have a gzip form
	log := slog.Default()
	start, lastLog := time.Now(), time.Now()
	var blobs int
	flush := func() error {
		err := s.update(func(tx *bolt.Tx) error {
			for _, e := range batch {
				old, found, err := getRecord(tx, e.hash)
				if err != nil {
					return err
				}
				if found {
					// One form is gzip, the other plain: the plain one goes.
					plainDups = append(plainDups, Blob{Hash: e.hash})
					if old.gzip {
						continue
					}
				}
				if err := putRecord(tx, e.hash, e.rec); err != nil {
					return err
				}
			}
			return nil
		})
		batch = batch[:0]
		return err
	}
	local := s.backends[locLocal].Backend
	err := local.Walk(ctx, func(b Blob, info BlobInfo) error {
		rec := record{loc: locLocal, gzip: b.Gzip, size: info.Size, stored: info.Size, mtime: info.ModTime}
		if b.Gzip {
			n, err := s.gzipBlobSize(b, info.Size)
			if err != nil {
				return fmt.Errorf("cas: size of %s: %w", b.Hash, err)
			}
			rec.size = n
		}
		batch = append(batch, entry{b.Hash, rec})
		if k == nil {
			k = step("build catalog")
		}
		k.update(func(st *TaskStatus) { st.Affected++; st.Bytes += info.Size })
		if blobs++; blobs == 1 {
			log.Info("building the catalog from the blobs")
		} else if time.Since(lastLog) >= 10*time.Second {
			log.Info("building the catalog", "blobs", blobs, "dur", time.Since(start).String())
			lastLog = time.Now()
		}
		if len(batch) == catalogBatch {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err == nil {
		err = s.update(func(tx *bolt.Tx) error {
			return tx.Bucket(metaBucket).Put(metaCatalog, []byte{catalogVersion})
		})
	}
	if err != nil {
		return fmt.Errorf("cas: build catalog: %w", err)
	}
	if blobs > 0 {
		log.Info("catalog built", "blobs", blobs, "dur", time.Since(start).String())
	}
	for _, b := range plainDups {
		_ = local.Remove(b)
	}
	// A freshly built catalog matches the Backend: nothing to collect.
	s.wasClean = true
	return nil
}

// gzipBlobSize reads the uncompressed length of the gzip blob b.
func (s *Store) gzipBlobSize(b Blob, stored int64) (int64, error) {
	r, _, err := s.backends[locLocal].Open(b)
	if err != nil {
		return 0, err
	}
	defer goutils.CloseQuietly(r)
	return gzipSize(r, stored)
}

// walkRecords calls fn for every record, in hash order, outside any
// transaction (fn may change the catalog), a page at a time. Records added
// or removed meanwhile may or may not be seen.
func (s *Store) walkRecords(ctx context.Context, fn func(hash string, r record) error) error {
	const pageSize = 1000
	type entry struct {
		key []byte
		rec record
	}
	var after []byte
	for {
		page := make([]entry, 0, pageSize)
		err := s.db.View(func(tx *bolt.Tx) error {
			c := tx.Bucket(objectsBucket).Cursor()
			k, v := c.First()
			if after != nil {
				k, v = c.Seek(after)
				if k != nil && bytes.Equal(k, after) {
					k, v = c.Next()
				}
			}
			for ; k != nil && len(page) < pageSize; k, v = c.Next() {
				r, err := decodeRecord(v)
				if err != nil {
					return fmt.Errorf("%w: %x", err, k)
				}
				page = append(page, entry{bytes.Clone(k), r})
			}
			return nil
		})
		if err != nil || len(page) == 0 {
			return err
		}
		for _, e := range page {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := fn(hex.EncodeToString(e.key), e.rec); err != nil {
				return err
			}
		}
		after = page[len(page)-1].key
	}
}

// CollectOrphans removes the blobs that have no record (left by a crash
// between a blob's import and its commit, or between a commit and the
// removal it was for). It walks every backend, so it runs only when the
// last run did not close the store cleanly.
func (s *Store) CollectOrphans(ctx context.Context, log *slog.Logger) error {
	if s.wasClean {
		return nil
	}
	s.collecting.Lock()
	defer s.collecting.Unlock()
	start := time.Now()
	k := s.tasks.start("collect-orphans", "", 0)
	var removed int
	var freed int64
	var err error
	for _, back := range s.sortedBackends() {
		err = errors.Join(err, back.Walk(ctx, func(b Blob, info BlobInfo) error {
			defer k.update(func(st *TaskStatus) { st.Items, st.Affected, st.Bytes = st.Items+1, int64(removed), freed })
			orphan, err := s.removeOrphan(back, b)
			if err != nil {
				log.Warn("collect orphan", "backend", back.Name, "hash", b.Hash, "gzip", b.Gzip, "err", err)
				return nil
			}
			if orphan {
				removed++
				freed += info.Size
			}
			return nil
		}))
		if ctx.Err() != nil {
			break
		}
	}
	log.Info("orphan blobs collected", "removed", removed, "freed_bytes", freed, "dur", time.Since(start).String())
	s.counts.mu.Lock()
	s.counts.orphanRun = time.Now()
	s.counts.orphansRemoved += int64(removed)
	s.counts.orphansFreed += freed
	s.counts.mu.Unlock()
	k.end(err)
	return err
}

// removeOrphan removes b from back when no record or mirror copy names it
// there, under its hash's lock (a Put or a move may be between its import
// and its commit), and reports whether it did.
func (s *Store) removeOrphan(back *storeBackend, b Blob) (bool, error) {
	defer s.lock(b.Hash)()
	rec, found, err := s.record(b.Hash)
	if err != nil {
		return false, err
	}
	if found && rec.loc == back.loc && rec.gzip == b.Gzip {
		return false, nil
	}
	if c, ok := copyAt(rec.copies, back.loc); found && ok && c.gzip == b.Gzip {
		return false, nil
	}
	if err := back.Remove(b); err != nil && !errors.Is(err, ErrNotFound) {
		return false, err
	}
	return true, nil
}
