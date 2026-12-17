package cas

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"os"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Objects up to Store.InlineMaxSize are kept inline: their bytes are a value
// in the catalog database (bucket "blobs") instead of a blob of their own,
// so a small object costs its size, not a whole file system block and an
// inode, and is stored in one transaction with its record.

// MaxInlineSize caps inline_max_size: larger values belong in blobs.
const MaxInlineSize = 1 << 20

// bytesBlob serves an inline object.
type bytesBlob struct{ *bytes.Reader }

func (bytesBlob) Close() error { return nil }

// putInline stores an inline object's bytes and record.
func putInline(tx *bolt.Tx, hash string, rec record, data []byte) error {
	if err := tx.Bucket(blobsBucket).Put(hashKey(hash), data); err != nil {
		return err
	}
	return putRecord(tx, hash, rec)
}

// inlineData reads the staged file at path and answers the bytes to keep
// inline: gzipped (gz) when Compress is on and it pays off.
func (s *Store) inlineData(path string) (data []byte, gz bool, err error) {
	data, err = os.ReadFile(path)
	if err != nil {
		return nil, false, err
	}
	if s.Compress {
		if z := gzipBytes(data); z != nil {
			return z, true, nil
		}
	}
	return data, false, nil
}

// gzipBytes compresses data when Put would compress it as a file: text of at
// least minCompressSize that shrinks by 10%; nil otherwise.
func gzipBytes(data []byte) []byte {
	if len(data) < minCompressSize || !compressible(data[:min(len(data), 512)]) {
		return nil
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(data) // a bytes.Buffer does not fail
	_ = zw.Close()
	if buf.Len() >= len(data)*9/10 {
		return nil
	}
	return buf.Bytes()
}

func gunzip(data []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(zr)
}

// metaInline is the InlineMaxSize MoveInline last applied (8 bytes).
var metaInline = []byte("inline_max_size")

// MoveInline moves the objects stored as blobs that belong inline (small
// enough for InlineMaxSize, no rule placing them on a backend) into the
// catalog database and removes their blobs, as the task "move-inline": for
// objects stored before inlining existed, or before the limit was raised.
// It runs only when InlineMaxSize differs from the limit it last applied
// (none recorded: once), in the background while the store serves; a lower
// limit needs nothing here, the mover moves the objects out (and the mover's
// scans also move objects in). It is safe to stop at any point (a crash
// leaves the blob as an orphan; the limit is recorded only once done).
func (s *Store) MoveInline(ctx context.Context, log *slog.Logger) error {
	var last int64
	var known bool
	if err := s.db.View(func(tx *bolt.Tx) error {
		if v := tx.Bucket(metaBucket).Get(metaInline); len(v) == 8 {
			last, known = int64(binary.BigEndian.Uint64(v)), true
		}
		return nil
	}); err != nil {
		return err
	}
	limit := s.InlineMaxSize
	if known && last == limit {
		return nil
	}
	if limit > 0 && (!known || limit > last) {
		if err := s.moveInlineAll(ctx, log, limit); err != nil {
			return err
		}
	}
	return s.update(func(tx *bolt.Tx) error {
		return tx.Bucket(metaBucket).Put(metaInline, binary.BigEndian.AppendUint64(nil, uint64(limit)))
	})
}

// moveInlineAll moves inline every blob-stored object up to limit that
// belongs there.
func (s *Store) moveInlineAll(ctx context.Context, log *slog.Logger, limit int64) (err error) {
	k := s.tasks.start("move-inline", "inline_max_size "+fmtBytes(limit), 0)
	defer func() { k.end(err) }()
	start := time.Now()
	var moved int
	var size int64
	err = s.walkRecords(ctx, func(hash string, rec record) error {
		k.update(func(st *TaskStatus) { st.Items++ })
		if rec.loc == locInline || rec.size > limit {
			return nil
		}
		ok, err := s.moveInline(ctx, hash)
		if err != nil {
			return err
		}
		if ok {
			moved++
			size += rec.stored
			k.update(func(st *TaskStatus) { st.Affected++; st.Bytes += rec.stored })
		}
		return nil
	})
	log.Info("small objects moved inline", "moved", moved, "bytes", size, "dur", time.Since(start).String())
	return err
}

// moveInline moves one blob-stored object inline when it belongs there,
// keeping its stored form and last-put time, and reports whether it did.
func (s *Store) moveInline(ctx context.Context, hash string) (bool, error) {
	p, err := s.misplaced(hash)
	rec := p.rec
	if err != nil || !p.found || p.to != locInline || rec.loc == locInline {
		return false, err
	}
	if err := s.moveObject(ctx, hash, rec, locInline, false); err != nil {
		return false, err
	}
	cur, _, err := s.record(hash)
	return err == nil && cur.loc == locInline, err
}

// compressInline gzips a plain inline object when that pays off and answers
// its new stored size, or 0 when it stays as it is.
func (s *Store) compressInline(hash string) (int64, error) {
	defer s.lock(hash)()
	var rec record
	var found bool
	var z []byte
	err := s.db.View(func(tx *bolt.Tx) (err error) {
		rec, found, err = getRecord(tx, hash)
		if found && rec.loc == locInline && !rec.gzip {
			z = gzipBytes(tx.Bucket(blobsBucket).Get(hashKey(hash)))
		}
		return err
	})
	if err != nil || z == nil {
		return 0, err
	}
	old := rec
	rec.gzip, rec.stored = true, int64(len(z))
	if err := s.batch(func(tx *bolt.Tx) error { return putInline(tx, hash, rec, z) }); err != nil {
		return 0, err
	}
	s.counts.apply(&old, &rec)
	return rec.stored, nil
}
