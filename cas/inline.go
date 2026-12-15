package cas

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/m-szalik/goutils"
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

// MoveInline moves the objects stored as blobs that are small enough to be
// kept inline (InlineMaxSize) into the catalog database and removes their
// blobs: for objects stored before inlining existed, or before the limit
// was raised. Nothing moves back out when the limit is lowered. It is safe to
// stop at any point (a crash leaves the blob as an orphan).
func (s *Store) MoveInline(ctx context.Context, log *slog.Logger) error {
	if s.InlineMaxSize <= 0 {
		return nil
	}
	start := time.Now()
	var moved int
	var size int64
	err := s.walkRecords(ctx, func(hash string, rec record) error {
		if rec.loc != locLocal || rec.size > s.InlineMaxSize {
			return nil
		}
		ok, err := s.moveInline(hash)
		if err != nil {
			return err
		}
		if ok {
			moved++
			size += rec.stored
			if moved%10000 == 0 {
				log.Info("moving small objects inline", "moved", moved, "bytes", size)
			}
		}
		return nil
	})
	log.Info("small objects moved inline", "moved", moved, "bytes", size, "dur", time.Since(start).String())
	return err
}

// moveInline moves one blob-stored object inline, keeping its stored form
// and last-put time, and reports whether it did.
func (s *Store) moveInline(hash string) (bool, error) {
	defer s.lock(hash)()
	rec, found, err := s.record(hash)
	if err != nil || !found || rec.loc != locLocal || rec.size > s.InlineMaxSize {
		return false, err
	}
	b := Blob{Hash: hash, Gzip: rec.gzip}
	r, _, err := s.blobs.Open(b)
	if err != nil {
		return false, err
	}
	data, err := io.ReadAll(r)
	goutils.CloseQuietly(r)
	if err != nil {
		return false, err
	}
	old := rec
	rec.loc, rec.stored = locInline, int64(len(data))
	if err := s.db.Batch(func(tx *bolt.Tx) error { return putInline(tx, hash, rec, data) }); err != nil {
		return false, err
	}
	s.counts.apply(&old, &rec)
	if err := s.blobs.Remove(b); err != nil && !errors.Is(err, ErrNotFound) {
		s.dirty.Store(true)
	}
	return true, nil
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
	if err := s.db.Batch(func(tx *bolt.Tx) error { return putInline(tx, hash, rec, z) }); err != nil {
		return 0, err
	}
	s.counts.apply(&old, &rec)
	return rec.stored, nil
}
