package cas

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"time"

	bolt "go.etcd.io/bbolt"
)

// The change log lists every change of the namespace's content, in the
// order of their commits, for incremental backups:
//
//	bucket "log": <sequence, uint64 big endian> -> op | Unix nanoseconds (8) | hash (32)
//	meta "id":    random id of this database (a token of another one is refused)
//	meta "floor": highest sequence trimmed away (0: none)
//
// An entry is written in the same transaction as its change. A re-put of an
// existing object (only its last-put time changes) is not logged.

// LogRetention is how long change-log entries are kept; an incremental
// backup from an older token is refused.
const LogRetention = 90 * 24 * time.Hour

// Change-log operations.
const (
	opPut    byte = 1
	opDelete byte = 2
	opLabels byte = 3
)

const (
	logEntryLen = 1 + 8 + 32
	trimBatch   = 10000
)

var (
	logBucket = []byte("log")
	metaID    = []byte("id")
	metaFloor = []byte("floor")
)

func seqKey(seq uint64) []byte { return binary.BigEndian.AppendUint64(nil, seq) }

// logChange appends op on hash to the change log.
func logChange(tx *bolt.Tx, op byte, hash string) error {
	b := tx.Bucket(logBucket)
	seq, err := b.NextSequence()
	if err != nil {
		return err
	}
	v := make([]byte, 0, logEntryLen)
	v = append(v, op)
	v = binary.BigEndian.AppendUint64(v, uint64(time.Now().UnixNano()))
	v = append(v, hashKey(hash)...)
	return b.Put(seqKey(seq), v)
}

// logLen answers how many entries the change log holds: its keys are the
// sequence numbers from the floor (trimming removes them from the start) up
// to the bucket's sequence, without gaps (a rolled-back transaction rolls
// back its sequence too).
func logLen(tx *bolt.Tx) int64 {
	var floor uint64
	if v := tx.Bucket(metaBucket).Get(metaFloor); len(v) == 8 {
		floor = binary.BigEndian.Uint64(v)
	}
	return int64(tx.Bucket(logBucket).Sequence() - floor)
}

// logEntry decodes a change-log value; ok is false for a malformed one.
func logEntry(v []byte) (op byte, at time.Time, hash string, ok bool) {
	if len(v) != logEntryLen {
		return 0, time.Time{}, "", false
	}
	return v[0], time.Unix(0, int64(binary.BigEndian.Uint64(v[1:9]))), hex.EncodeToString(v[9:]), true
}

// initLog creates the change log and gives the database its id.
func initLog(tx *bolt.Tx) error {
	if _, err := tx.CreateBucketIfNotExists(logBucket); err != nil {
		return err
	}
	meta := tx.Bucket(metaBucket)
	if meta.Get(metaID) != nil {
		return nil
	}
	id := make([]byte, 8)
	if _, err := rand.Read(id); err != nil {
		return err
	}
	return meta.Put(metaID, []byte(hex.EncodeToString(id)))
}

// TrimLog removes the change-log entries written before before and answers
// how many. Incremental backups from a token older than the oldest entry
// kept are refused from then on (ErrTokenExpired).
func (s *Store) TrimLog(before time.Time) (int, error) {
	total := 0
	for {
		var keys [][]byte
		err := s.update(func(tx *bolt.Tx) error {
			keys = keys[:0]
			b := tx.Bucket(logBucket)
			c := b.Cursor()
			for k, v := c.First(); k != nil && len(keys) < trimBatch; k, v = c.Next() {
				if _, at, _, ok := logEntry(v); ok && !at.Before(before) {
					break
				}
				keys = append(keys, bytes.Clone(k))
			}
			if len(keys) == 0 {
				return nil
			}
			for _, k := range keys {
				if err := b.Delete(k); err != nil {
					return err
				}
			}
			return tx.Bucket(metaBucket).Put(metaFloor, keys[len(keys)-1])
		})
		total += len(keys)
		if err != nil || len(keys) < trimBatch {
			return total, err
		}
	}
}
