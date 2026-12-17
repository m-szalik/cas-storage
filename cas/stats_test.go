package cas

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestStatusCounts(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	root := t.TempDir()
	s, _ := Open(root)
	tiny, _, _, _ := s.Put(strings.NewReader("tiny")) // file, later inline
	doc, _, _, _ := s.Put(bytes.NewReader(xmlDoc))    // file, later gzipped
	big := bytes.Repeat([]byte{0x9c, 0x01}, 20<<10)   // file, stays plain
	_, _, _, _ = s.Put(bytes.NewReader(big))
	gone, _, _, _ := s.Put(strings.NewReader("to delete")) // deleted
	_ = s.SetLabel(tiny, "k", "v")
	_, _, _ = s.Delete(gone, time.Now().Add(time.Hour))
	_, _, _, _ = s.Put(strings.NewReader("tiny")) // a re-put changes nothing
	s.Compress = true
	if err := s.CompressExisting(context.Background(), log); err != nil {
		t.Fatal(err)
	}
	s.InlineMaxSize = 16
	if err := s.MoveInline(context.Background(), log); err != nil {
		t.Fatal(err)
	}

	st, err := s.Status("ns", true)
	if err != nil {
		t.Fatal(err)
	}
	o := st.Objects
	_, info, _ := s.Open(doc)
	if o.Count != 3 || o.Bytes != int64(4+len(xmlDoc)+len(big)) || o.Gzip != 1 || o.Labelled != 1 ||
		o.Inline != (Usage{1, 4}) || o.Files.Count != 2 || !info.Gzip ||
		o.StoredBytes != o.Inline.StoredBytes+o.Files.StoredBytes {
		t.Fatalf("objects %+v", o)
	}
	if st.ChangeLog.Entries != 6 || st.ChangeLog.Oldest == nil || st.DatabaseBytes == 0 ||
		!st.Settings.AllowDelete || st.Settings.InlineMaxSize != 16 || st.Namespace != "ns" {
		t.Fatalf("status %+v", st)
	}
	if st.Volume == nil || st.Volume.TotalBytes <= 0 {
		t.Fatalf("volume %+v", st.Volume)
	}
	_ = s.Close()

	// The counts built at start equal the ones kept along the way.
	s2, _ := Open(root)
	defer func() { _ = s2.Close() }()
	s2.InlineMaxSize, s2.Compress = 16, true
	st2, _ := s2.Status("ns", true)
	if st2.Objects != st.Objects {
		t.Fatalf("after reopen %+v, want %+v", st2.Objects, st.Objects)
	}
}

func TestStatusRoute(t *testing.T) {
	s, _ := Open(t.TempDir())
	_, _, _, _ = s.Put(strings.NewReader("one"))
	h := withTestKey(Handler(testAuth(s), slog.New(slog.DiscardHandler), false))
	code, body := call(t, h, http.MethodGet, "/status", "")
	var st Status
	if err := json.Unmarshal([]byte(body), &st); err != nil || code != http.StatusOK {
		t.Fatalf("status %d %s", code, body)
	}
	if st.Version == "" || st.Namespace.Objects.Count != 1 || st.Namespace.Settings.AllowDelete {
		t.Fatalf("status %+v", st)
	}
	h = withTestKey(Handler(testAuth(s, PermRead), slog.New(slog.DiscardHandler), false))
	if code, _ := call(t, h, http.MethodGet, "/status", ""); code != http.StatusForbidden {
		t.Fatalf("status without STATUS = %d", code)
	}
}

// The counted labelled objects and change-log entries agree with the keys
// of their buckets after every kind of change.
func TestStatusCountsMatchBuckets(t *testing.T) {
	ctx := context.Background()
	s, _ := Open(t.TempDir())
	check := func(when string) {
		t.Helper()
		st, err := s.Status("ns", true)
		if err != nil {
			t.Fatal(err)
		}
		var labelled, entries int64
		_ = s.db.View(func(tx *bolt.Tx) error {
			labelled = int64(tx.Bucket(labelsBucket).Stats().KeyN)
			entries = int64(tx.Bucket(logBucket).Stats().KeyN)
			return nil
		})
		if st.Objects.Labelled != labelled || st.ChangeLog.Entries != entries {
			t.Fatalf("%s: labelled %d, entries %d; buckets hold %d and %d",
				when, st.Objects.Labelled, st.ChangeLog.Entries, labelled, entries)
		}
	}
	check("empty")

	a, _, _, _ := s.Put(strings.NewReader("a"))
	b, _, _, _ := s.Put(strings.NewReader("b"))
	c, _, _, _ := s.Put(strings.NewReader("c"))
	_ = s.SetLabel(a, "k", "1")
	_ = s.SetLabel(a, "k", "2") // still one labelled object
	_ = s.SetLabel(b, "k", "1")
	_ = s.SetLabel(c, "k", "1")
	check("labels set")
	_ = s.DeleteLabel(b, "k")
	check("label removed")
	if _, deleted, err := s.Delete(c, time.Now().Add(time.Hour)); err != nil || !deleted {
		t.Fatalf("delete: %v %v", deleted, err)
	}
	check("labelled object deleted")

	// A transaction rolled back counts nothing.
	_ = s.update(func(tx *bolt.Tx) error {
		if err := s.putLabels(tx, b, map[string]string{"k": "x"}); err != nil {
			return err
		}
		if err := logChange(tx, opLabels, b); err != nil {
			return err
		}
		return errors.New("rolled back")
	})
	check("rolled back")

	full, _ := backupOf(t, s, "")
	dst, _ := Open(t.TempDir())
	if _, err := dst.RestoreWithLabels(ctx, bytes.NewReader(full), "", true, map[string]string{"batch": "7"}); err != nil {
		t.Fatal(err)
	}
	s = dst
	check("restored with labels")

	// Trimmed: the entries left are counted from the floor.
	if n, err := s.TrimLog(time.Now().Add(time.Hour)); err != nil || n == 0 {
		t.Fatalf("trim: %d %v", n, err)
	}
	check("trimmed")
	_ = s.SetLabel(a, "k", "3")
	check("changed after the trim")

	// Counted again at start, they agree too.
	s.counts = counts{}
	if err := s.countObjects(); err != nil {
		t.Fatal(err)
	}
	check("recounted")
}
