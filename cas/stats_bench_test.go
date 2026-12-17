package cas

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"testing"

	bolt "go.etcd.io/bbolt"
)

// BenchmarkStatus answers /status of a store with a long change log and
// many labelled objects, written straight into the catalog database.
func BenchmarkStatus(b *testing.B) {
	const logEntries, labelled = 1_000_000, 200_000
	s, err := Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	const batch = 50_000
	for done := 0; done < logEntries; done += batch {
		if err := s.db.Update(func(tx *bolt.Tx) error {
			for i := range min(batch, logEntries-done) {
				sum := sha256.Sum256([]byte(strconv.Itoa(done + i)))
				if err := logChange(tx, opPut, hex.EncodeToString(sum[:])); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	for done := 0; done < labelled; done += batch {
		if err := s.db.Update(func(tx *bolt.Tx) error {
			for i := range min(batch, labelled-done) {
				sum := sha256.Sum256([]byte(strconv.Itoa(done + i)))
				if err := tx.Bucket(labelsBucket).Put([]byte(hex.EncodeToString(sum[:])), []byte(`{"source":"scan"}`)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	s.counts = counts{} // counted as at start
	if err := s.countObjects(); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for b.Loop() {
		st, err := s.Status("bench", false)
		if err != nil {
			b.Fatal(err)
		}
		if st.ChangeLog.Entries != logEntries || st.Objects.Labelled != labelled {
			b.Fatalf("entries %d, labelled %d", st.ChangeLog.Entries, st.Objects.Labelled)
		}
	}
}
