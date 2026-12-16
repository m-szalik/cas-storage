package cas

import (
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/m-szalik/goutils"
	bolt "go.etcd.io/bbolt"
)

// A compressed object is stored as its gzip blob (Blob.Gzip) in place of the
// plain one; its catalog record says which form it is in. The id is always
// the hash of the uncompressed bytes, so clients never see the difference.

const (
	// minCompressSize skips objects too small for gzip to pay off.
	minCompressSize = 1 << 10
	// maxCompressSize keeps the gzip trailer's 32-bit length exact.
	maxCompressSize = 1<<32 - 1
)

// compressible reports whether content starting with head is text, XML, HTML
// or JSON: the formats worth compressing (PDFs, archives and images are
// already compressed).
func compressible(head []byte) bool {
	return strings.HasPrefix(http.DetectContentType(head), "text/")
}

// compressFile gzips the size bytes of in into a new temp file and answers
// its name when the result is smaller than the original; "" means keep the
// content as it is. With sync the temp file is flushed to disk.
func (s *Store) compressFile(in io.ReadSeeker, size int64, sync bool) (string, error) {
	if size < minCompressSize || size > maxCompressSize {
		return "", nil
	}
	if _, err := in.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	head := make([]byte, 512)
	n, err := io.ReadFull(in, head)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", err
	}
	if !compressible(head[:n]) {
		return "", nil
	}
	if _, err := in.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	out, err := os.CreateTemp(s.tmpDir, "gz-*")
	if err != nil {
		return "", err
	}
	name := out.Name()
	ok := false
	defer func() {
		if !ok {
			_ = out.Close()
			_ = os.Remove(name)
		}
	}()
	zw := gzip.NewWriter(out)
	if _, err := io.Copy(zw, in); err != nil {
		return "", err
	}
	if err := zw.Close(); err != nil {
		return "", err
	}
	fi, err := out.Stat()
	if err != nil {
		return "", err
	}
	if fi.Size() >= size*9/10 {
		return "", nil
	}
	if sync {
		if err := out.Sync(); err != nil {
			return "", err
		}
	}
	if err := out.Close(); err != nil {
		return "", err
	}
	ok = true
	return name, nil
}

// CompressExisting gzips the plain objects already stored that Put would
// compress today. It is idempotent and safe to stop at any point: the gzip
// blob is imported and cataloged before the plain one is removed (a crash in
// between leaves the plain one as an orphan).
func (s *Store) CompressExisting(ctx context.Context, log *slog.Logger) (err error) {
	start := time.Now()
	s.counts.mu.Lock()
	total := s.counts.objects
	s.counts.mu.Unlock()
	k := s.tasks.start("compress-existing", "", total)
	var scanned, compressed int
	var before, after int64
	defer func() {
		k.update(func(st *TaskStatus) { st.Affected, st.Bytes = int64(compressed), before-after })
		k.end(err)
	}()
	err = s.walkRecords(ctx, func(hash string, rec record) error {
		k.update(func(st *TaskStatus) { st.Items, st.Affected, st.Bytes = st.Items+1, int64(compressed), before-after })
		if rec.gzip {
			return nil
		}
		scanned++
		if rec.loc == locInline {
			gz, err := s.compressInline(hash)
			if err != nil {
				log.Warn("compress object", "hash", hash, "err", err)
			} else if gz > 0 {
				compressed++
				before += rec.stored
				after += gz
			}
			return nil
		}
		back, err := s.backend(rec.loc)
		if err != nil || back.plainOnly() {
			return nil
		}
		tmp, err := s.compressBlob(back, Blob{Hash: hash}, rec.stored)
		if err != nil {
			log.Warn("compress object", "hash", hash, "err", err)
			return nil
		}
		if tmp == "" {
			return nil
		}
		defer func() { _ = os.Remove(tmp) }() // no-op after a successful import
		gz, err := s.swapToCompressed(hash, tmp)
		if err != nil {
			log.Warn("compress object", "hash", hash, "err", err)
			return nil
		}
		if gz > 0 {
			compressed++
			before += rec.stored
			after += gz
		}
		if scanned%50000 == 0 {
			log.Info("compressing existing objects", "scanned", scanned, "compressed", compressed, "saved_bytes", before-after)
		}
		return nil
	})
	log.Info("existing objects compressed", "scanned", scanned, "compressed", compressed,
		"bytes_before", before, "bytes_after", after, "saved_bytes", before-after, "dur", time.Since(start).String())
	return err
}

// compressBlob is compressFile on the plain blob b of back; "" also when b is
// gone.
func (s *Store) compressBlob(back *storeBackend, b Blob, size int64) (string, error) {
	if size < minCompressSize || size > maxCompressSize {
		return "", nil
	}
	r, _, err := back.Backend.Open(b)
	if errors.Is(err, ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	defer goutils.CloseQuietly(r)
	return s.compressFile(r, size, true)
}

// swapToCompressed replaces the plain blob of hash with the gzip file tmp,
// keeping its last-put time. It answers the compressed size, or 0 when the
// object is no longer stored plain.
func (s *Store) swapToCompressed(hash, tmp string) (int64, error) {
	defer s.lock(hash)()
	rec, found, err := s.record(hash)
	if err != nil || !found || rec.gzip || rec.loc == locInline {
		return 0, err
	}
	back, err := s.backend(rec.loc)
	if err != nil || back.plainOnly() {
		return 0, err
	}
	fi, err := os.Stat(tmp)
	if err != nil {
		return 0, err
	}
	if err := back.Backend.Import(tmp, Blob{Hash: hash, Gzip: true}, rec.mtime); err != nil {
		return 0, err
	}
	old := rec
	rec.gzip, rec.stored = true, fi.Size()
	if err := s.db.Batch(func(tx *bolt.Tx) error { return putRecord(tx, hash, rec) }); err != nil {
		s.dirty.Store(true) // the gzip blob is an orphan now
		return 0, err
	}
	s.counts.apply(&old, &rec)
	if err := back.Backend.Remove(Blob{Hash: hash}); err != nil && !errors.Is(err, ErrNotFound) {
		s.dirty.Store(true)
	}
	return rec.stored, nil
}

// gzipSize reads the uncompressed length from the gzip trailer (ISIZE) of
// the size bytes of r.
func gzipSize(r io.ReadSeeker, size int64) (int64, error) {
	var b [4]byte
	if size < 18 {
		return 0, errors.New("cas: gzip object too short")
	}
	if _, err := r.Seek(size-4, io.SeekStart); err != nil {
		return 0, err
	}
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint32(b[:])), nil
}

// gzipReader is an io.ReadSeekCloser over the uncompressed bytes of a gzip
// blob. Seeking only moves the offset; a read decompresses forward to it, or
// restarts from the beginning to go back (http.ServeContent seeks back once,
// after sniffing the first 512 bytes, which is cheap).
type gzipReader struct {
	f    io.ReadSeekCloser
	size int64
	off  int64 // requested offset
	pos  int64 // offset zr is at
	zr   *gzip.Reader
}

// newGzipReader reads the gzip blob f of stored length size.
func newGzipReader(f io.ReadSeekCloser, size int64) (*gzipReader, error) {
	n, err := gzipSize(f, size)
	if err != nil {
		return nil, err
	}
	return &gzipReader{f: f, size: n}, nil
}

func (g *gzipReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += g.off
	case io.SeekEnd:
		offset += g.size
	default:
		return 0, errors.New("cas: bad whence")
	}
	if offset < 0 {
		return 0, errors.New("cas: negative offset")
	}
	g.off = offset
	return offset, nil
}

func (g *gzipReader) Read(p []byte) (int, error) {
	if g.zr == nil || g.off < g.pos {
		if _, err := g.f.Seek(0, io.SeekStart); err != nil {
			return 0, err
		}
		if g.zr == nil {
			zr, err := gzip.NewReader(g.f)
			if err != nil {
				return 0, err
			}
			g.zr = zr
		} else if err := g.zr.Reset(g.f); err != nil {
			return 0, err
		}
		g.pos = 0
	}
	if g.off > g.pos {
		n, err := io.CopyN(io.Discard, g.zr, g.off-g.pos)
		g.pos += n
		if err != nil {
			return 0, err
		}
	}
	n, err := g.zr.Read(p)
	g.pos += int64(n)
	g.off = g.pos
	return n, err
}

func (g *gzipReader) Close() error { return g.f.Close() }
