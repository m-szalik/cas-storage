package cas

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestRecordRoundTrip(t *testing.T) {
	want := record{loc: locLocal, gzip: true, size: 1 << 40, stored: 12345, mtime: time.Unix(1700000000, 123456789)}
	b := want.encode()
	got, err := decodeRecord(b)
	if err != nil || !reflect.DeepEqual(got, want) || len(b) != recordLen {
		t.Fatalf("decode = %+v, %v (%d bytes); want %+v", got, err, len(b), want)
	}
	want.fallback = true
	want.copies = []blobCopy{{loc: 3, gzip: true, stored: 99}, {loc: 4, stored: 1 << 33}}
	b = want.encode()
	got, err = decodeRecord(b)
	if err != nil || !reflect.DeepEqual(got, want) || len(b) != recordLen+2*copyLen {
		t.Fatalf("decode with copies = %+v, %v (%d bytes); want %+v", got, err, len(b), want)
	}
	for _, bad := range [][]byte{{2}, append(b, 1), append([]byte{2}, b[1:]...)} {
		if _, err := decodeRecord(bad); err == nil {
			t.Fatalf("bad record %x decoded", bad)
		}
	}
}

// writeOldBlob puts content into <root>/objects the way earlier versions
// did (plain, or gzipped as <hash>.gz), with mtime, and answers its hash.
func writeOldBlob(t *testing.T, root string, content []byte, gz bool, mtime time.Time) string {
	t.Helper()
	sum := sha256.Sum256(content)
	hash := hex.EncodeToString(sum[:])
	p := filepath.Join(root, "objects", hash[0:2], hash[2:4], hash)
	data := content
	if gz {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write(content)
		_ = zw.Close()
		data, p = buf.Bytes(), p+gzSuffix
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	return hash
}

func TestCatalogBuiltFromAnExistingStore(t *testing.T) {
	root := t.TempDir()
	old := time.Now().Add(-72 * time.Hour).Truncate(time.Second)
	plain := writeOldBlob(t, root, pdfDoc, false, old)
	packed := writeOldBlob(t, root, xmlDoc, true, old)
	// Both forms of one object: a crash inside an old CompressExisting.
	both := writeOldBlob(t, root, variant(1), true, old)
	writeOldBlob(t, root, variant(1), false, old)

	s, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	for hash, want := range map[string][]byte{plain: pdfDoc, packed: xmlDoc, both: variant(1)} {
		got, size := readBack(t, s, hash)
		if !bytes.Equal(got, want) || size != int64(len(want)) {
			t.Fatalf("%s: read back %d bytes, size %d", hash, len(got), size)
		}
		if _, info, _ := s.Open(hash); !info.ModTime.Equal(old) {
			t.Fatalf("%s: mtime %v, want %v", hash, info.ModTime, old)
		}
	}
	if p, gz := onDisk(t, s, both); p || !gz {
		t.Fatalf("both forms after build: plain=%v gz=%v", p, gz)
	}
	// The last-put time came from the file, so Delete decides by it.
	if _, deleted, err := s.Delete(plain, old.Add(time.Second)); err != nil || !deleted {
		t.Fatalf("delete = %v, %v", deleted, err)
	}
	_ = s.Close()

	// Built once: a file appearing later is not an object.
	stray := writeOldBlob(t, root, []byte("stray"), false, old)
	s2, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close() }()
	if _, _, err := s2.Open(stray); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stray file served: %v", err)
	}
	if _, _, err := s2.Open(packed); err != nil {
		t.Fatalf("cataloged object after reopen: %v", err)
	}
}

func TestLabelsDBRenamedToStoreDB(t *testing.T) {
	root := t.TempDir()
	s, _ := Open(root)
	h, _, _, _ := s.Put(bytes.NewReader(xmlDoc))
	if err := s.SetLabel(h, "kind", "xml"); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	// An earlier version: labels.db, objects on disk, no catalog.
	if err := os.Rename(filepath.Join(root, dbFile), filepath.Join(root, labelsDBFile)); err != nil {
		t.Fatal(err)
	}

	s2, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close() }()
	if _, err := os.Stat(filepath.Join(root, labelsDBFile)); !os.IsNotExist(err) {
		t.Fatalf("labels.db still there: %v", err)
	}
	if m, err := s2.Labels(h); err != nil || m["kind"] != "xml" {
		t.Fatalf("labels after rename = %v, %v", m, err)
	}
	if got, _ := readBack(t, s2, h); !bytes.Equal(got, xmlDoc) {
		t.Fatal("object lost after rename")
	}
}

// A record whose blob is gone is damage, not an absent object: 500.
func TestMissingBlobIsAnError(t *testing.T) {
	s, _ := Open(t.TempDir())
	h, _, _, _ := s.Put(bytes.NewReader(pdfDoc))
	if err := os.Remove(objectPath(s, h)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Open(h); !errors.Is(err, errBlobMissing) || errors.Is(err, ErrNotFound) {
		t.Fatalf("Open = %v", err)
	}
	h2 := withTestKey(Handler(testAuth(s), slog.New(slog.DiscardHandler), false))
	if code, _ := call(t, h2, "GET", "/objects/"+h, ""); code != http.StatusInternalServerError {
		t.Fatalf("GET = %d", code)
	}
}

// crash closes the store's database without marking it clean.
func crash(t *testing.T, s *Store) {
	t.Helper()
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
}

// dropRecord removes hash's record, as a crash between a blob's import and
// its commit leaves it.
func dropRecord(t *testing.T, s *Store, hash string) {
	t.Helper()
	if err := s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(objectsBucket).Delete(hashKey(hash))
	}); err != nil {
		t.Fatal(err)
	}
}

func TestOrphansCollectedAfterACrash(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	root := t.TempDir()
	s, _ := Open(root)
	kept, _, _, _ := s.Put(bytes.NewReader(pdfDoc))
	orphan, _, _, _ := s.Put(bytes.NewReader(xmlDoc))
	dropRecord(t, s, orphan)
	_ = s.Close()

	// Closed cleanly: nothing is walked, the orphan stays.
	s, _ = Open(root)
	if err := s.CollectOrphans(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	if p, _ := onDisk(t, s, orphan); !p {
		t.Fatal("orphan collected after a clean close")
	}
	crash(t, s)

	s, _ = Open(root)
	defer func() { _ = s.Close() }()
	if err := s.CollectOrphans(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	if p, gz := onDisk(t, s, orphan); p || gz {
		t.Fatal("orphan kept")
	}
	if got, _ := readBack(t, s, kept); !bytes.Equal(got, pdfDoc) {
		t.Fatal("cataloged object lost")
	}
}

// A failed blob removal leaves the store dirty: not marked clean at Close.
func TestDirtyStoreNotMarkedClean(t *testing.T) {
	root := t.TempDir()
	s, _ := Open(root)
	s.dirty.Store(true)
	_ = s.Close()
	s, _ = Open(root)
	defer func() { _ = s.Close() }()
	if s.wasClean {
		t.Fatal("dirty store reopened as clean")
	}
}
