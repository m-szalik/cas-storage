package cas

import (
	"encoding/binary"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// An object may have copies besides its record's location: mirror copies on
// other backends (see mirror rules in backends.go). They are kept next to
// the record, which stays the object's primary location:
//
//	bucket "copies": <32-byte hash> -> version, then per copy: loc, flags
//	                 (bit 0 gzip), stored size (8 bytes, big endian)
//
// Copies are always files on a backend (never inline). A copy's blob
// without its entry is an orphan.

const (
	copiesVersion = 1
	copyLen       = 1 + 1 + 8
)

var copiesBucket = []byte("copies")

// blobCopy is a copy of an object on a backend.
type blobCopy struct {
	loc    uint8
	gzip   bool
	stored int64
}

func (c blobCopy) blob(hash string) Blob { return Blob{Hash: hash, Gzip: c.gzip} }

func encodeCopies(cs []blobCopy) []byte {
	b := make([]byte, 1, 1+len(cs)*copyLen)
	b[0] = copiesVersion
	for _, c := range cs {
		flags := byte(0)
		if c.gzip {
			flags = 1
		}
		b = append(b, c.loc, flags)
		b = binary.BigEndian.AppendUint64(b, uint64(c.stored))
	}
	return b
}

func decodeCopies(b []byte) ([]blobCopy, error) {
	if len(b) < 1 || b[0] != copiesVersion || (len(b)-1)%copyLen != 0 {
		return nil, fmt.Errorf("cas: bad copies entry (%d bytes)", len(b))
	}
	var cs []blobCopy
	for p := b[1:]; len(p) > 0; p = p[copyLen:] {
		cs = append(cs, blobCopy{loc: p[0], gzip: p[1]&1 != 0, stored: int64(binary.BigEndian.Uint64(p[2:]))})
	}
	return cs, nil
}

// getCopies answers hash's copies.
func getCopies(tx *bolt.Tx, hash string) ([]blobCopy, error) {
	v := tx.Bucket(copiesBucket).Get(hashKey(hash))
	if v == nil {
		return nil, nil
	}
	cs, err := decodeCopies(v)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, hash)
	}
	return cs, nil
}

// putCopies replaces hash's copies (none removes the entry).
func putCopies(tx *bolt.Tx, hash string, cs []blobCopy) error {
	if len(cs) == 0 {
		return tx.Bucket(copiesBucket).Delete(hashKey(hash))
	}
	return tx.Bucket(copiesBucket).Put(hashKey(hash), encodeCopies(cs))
}

// copies answers hash's copies.
func (s *Store) copies(hash string) (cs []blobCopy, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		cs, err = getCopies(tx, hash)
		return err
	})
	return cs, err
}

// copyAt answers the copy on loc of cs, if any.
func copyAt(cs []blobCopy, loc uint8) (blobCopy, bool) {
	for _, c := range cs {
		if c.loc == loc {
			return c, true
		}
	}
	return blobCopy{}, false
}

// withoutCopy answers cs without the copy on loc.
func withoutCopy(cs []blobCopy, loc uint8) []blobCopy {
	var out []blobCopy
	for _, c := range cs {
		if c.loc != loc {
			out = append(out, c)
		}
	}
	return out
}

// countCopies adds the copies of the catalog to the counts.
func (s *Store) countCopies() error {
	return s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(copiesBucket).ForEach(func(k, v []byte) error {
			cs, err := decodeCopies(v)
			if err != nil {
				return fmt.Errorf("%w: %x", err, k)
			}
			for _, c := range cs {
				s.counts.addCopy(c, 1)
			}
			return nil
		})
	})
}
