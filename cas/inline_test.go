package cas

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// inlineRow reports whether the catalog database holds hash's inline bytes.
func inlineRow(t *testing.T, s *Store, hash string) bool {
	t.Helper()
	var ok bool
	if err := s.db.View(func(tx *bolt.Tx) error {
		ok = tx.Bucket(blobsBucket).Get(hashKey(hash)) != nil
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return ok
}

func TestSmallObjectsInline(t *testing.T) {
	for _, compress := range []bool{false, true} {
		s, _ := Open(t.TempDir())
		s.InlineMaxSize = 16 << 10
		s.Compress = compress
		small := []byte(`{"kind":"notice"}`)
		for _, doc := range [][]byte{small, xmlDoc} { // xmlDoc: text, compressible
			hash, size, existed, err := s.Put(bytes.NewReader(doc))
			if err != nil || existed || size != int64(len(doc)) {
				t.Fatalf("put = %d, %v, %v", size, existed, err)
			}
			if p, gz := onDisk(t, s, hash); p || gz || !inlineRow(t, s, hash) {
				t.Fatalf("not inline: file plain=%v gz=%v", p, gz)
			}
			got, n := readBack(t, s, hash)
			if !bytes.Equal(got, doc) || n != int64(len(doc)) {
				t.Fatalf("read back %d bytes, size %d", len(got), n)
			}
			if _, info, _ := s.Open(hash); info.Gzip != (compress && len(doc) >= minCompressSize) {
				t.Fatalf("compress=%v: gzip=%v for %d bytes", compress, info.Gzip, len(doc))
			}
			if _, _, existed, _ := s.Put(bytes.NewReader(doc)); !existed {
				t.Fatal("re-put not deduplicated")
			}
			if err := s.SetLabel(hash, "k", "v"); err != nil {
				t.Fatal(err)
			}
			if _, deleted, err := s.Delete(hash, time.Now().Add(time.Hour)); err != nil || !deleted {
				t.Fatalf("delete = %v, %v", deleted, err)
			}
			if inlineRow(t, s, hash) || hasLabelRow(t, s, hash) {
				t.Fatal("inline bytes or labels left after delete")
			}
			if _, _, err := s.Open(hash); !errors.Is(err, ErrNotFound) {
				t.Fatalf("open after delete = %v", err)
			}
		}
		// Above the limit: a file, as before.
		big := bytes.Repeat([]byte{0x9c}, 20<<10)
		hash, _, _, err := s.Put(bytes.NewReader(big))
		if p, gz := onDisk(t, s, hash); err != nil || (!p && !gz) || inlineRow(t, s, hash) {
			t.Fatalf("large object not stored as a file: plain=%v gz=%v err=%v", p, gz, err)
		}
		_ = s.Close()
	}
}

// An inline object serves like a file: length, type, ranges.
func TestInlineObjectServesLikeFile(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	file, _ := Open(t.TempDir())
	inline, _ := Open(t.TempDir())
	inline.InlineMaxSize, inline.Compress = 16<<10, true
	hash, _, _, _ := file.Put(bytes.NewReader(xmlDoc))
	_, _, _, _ = inline.Put(bytes.NewReader(xmlDoc))
	for _, rng := range []string{"", "bytes=100-199", "bytes=-50"} {
		var codes [2]int
		var bodies [2]string
		for i, s := range []*Store{file, inline} {
			h := withTestKey(Handler(testAuth(s), log, false))
			headers := []string{}
			if rng != "" {
				headers = []string{"Range", rng}
			}
			codes[i], bodies[i] = call(t, h, http.MethodGet, "/objects/"+hash, "", headers...)
		}
		if codes[0] != codes[1] || bodies[0] != bodies[1] {
			t.Fatalf("range %q: file %d %d bytes, inline %d %d bytes", rng, codes[0], len(bodies[0]), codes[1], len(bodies[1]))
		}
	}
}

func TestMoveInline(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	s, _ := Open(t.TempDir())
	s.Compress = true
	old := time.Now().Add(-time.Hour).Truncate(time.Second)
	small, _, _, _ := s.Put(bytes.NewReader(xmlDoc)) // gzip file
	plain, _, _, _ := s.Put(bytes.NewReader([]byte("tiny")))
	big, _, _, _ := s.Put(bytes.NewReader(bytes.Repeat([]byte{0x9c}, 20<<10)))
	setPutTime(t, s, small, old)
	if err := s.SetLabel(small, "k", "v"); err != nil {
		t.Fatal(err)
	}

	s.InlineMaxSize = 16 << 10
	if err := s.MoveInline(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	for hash, want := range map[string]bool{small: true, plain: true, big: false} {
		p, gz := onDisk(t, s, hash)
		if inlineRow(t, s, hash) != want || (p || gz) == want {
			t.Fatalf("%s: inline=%v file=%v, want inline=%v", hash, inlineRow(t, s, hash), p || gz, want)
		}
	}
	if got, _ := readBack(t, s, small); !bytes.Equal(got, xmlDoc) {
		t.Fatal("moved object reads back different bytes")
	}
	if _, info, _ := s.Open(small); !info.ModTime.Equal(old) || !info.Gzip {
		t.Fatalf("moved object info %+v", info)
	}
	if m, _ := s.Labels(small); m["k"] != "v" {
		t.Fatal("labels lost")
	}
	// Plain inline objects get compressed by CompressExisting.
	s.InlineMaxSize = 0 // MoveInline is a no-op without a limit
	if err := s.MoveInline(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	doc := bytes.Repeat([]byte("plain text line\n"), 200)
	s.InlineMaxSize, s.Compress = 16<<10, false
	h, _, _, _ := s.Put(bytes.NewReader(doc))
	s.Compress = true
	if err := s.CompressExisting(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	if _, info, _ := s.Open(h); !info.Gzip {
		t.Fatal("inline object not compressed")
	}
	if got, _ := readBack(t, s, h); !bytes.Equal(got, doc) {
		t.Fatal("compressed inline object reads back different bytes")
	}
}

// After a move, the blob left by a crash is an orphan.
func TestMovedBlobIsAnOrphan(t *testing.T) {
	root := t.TempDir()
	s, _ := Open(root)
	h, _, _, _ := s.Put(bytes.NewReader([]byte("tiny")))
	s.InlineMaxSize = 16 << 10
	if _, err := s.moveInline(context.Background(), h); err != nil {
		t.Fatal(err)
	}
	writeOldBlob(t, root, []byte("tiny"), false, time.Now())
	crash(t, s)
	s, _ = Open(root)
	defer func() { _ = s.Close() }()
	if err := s.CollectOrphans(context.Background(), slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if p, _ := onDisk(t, s, h); p {
		t.Fatal("stale blob of an inline object kept")
	}
	if got, _ := readBack(t, s, h); string(got) != "tiny" {
		t.Fatalf("inline object = %q", got)
	}
}
