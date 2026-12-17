package cas

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	bolt "go.etcd.io/bbolt"
)

// Labels are a small key=value map per object, kept in the bbolt database
// <root>/store.db, next to the catalog:
//
//	bucket "labels": <hash> -> JSON map of the object's labels
//	bucket "index":  <key> 0x00 <value> 0x00 <hash> -> empty (for search)

// ErrInvalidLabel is returned for a malformed label key or value, too many
// labels on one object, or an empty search.
var ErrInvalidLabel = errors.New("invalid label")

const (
	maxLabels     = 64
	maxLabelValue = 256
	// labelsDBFile is the database of earlier versions, renamed to dbFile.
	labelsDBFile = "labels.db"
)

var (
	labelKeyRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]{0,62}$`)

	labelsBucket = []byte("labels")
	indexBucket  = []byte("index")
)

func validLabelKey(k string) bool { return labelKeyRe.MatchString(k) }

// validLabelValue also rejects NUL, the separator of the index keys.
func validLabelValue(v string) bool {
	return len(v) > 0 && len(v) <= maxLabelValue && utf8.ValidString(v) && !strings.ContainsRune(v, 0)
}

// CheckLabels reports whether m is a valid set of labels for one object.
func CheckLabels(m map[string]string) error {
	if len(m) > maxLabels {
		return fmt.Errorf("%w: more than %d labels", ErrInvalidLabel, maxLabels)
	}
	for k, v := range m {
		if !validLabelKey(k) {
			return fmt.Errorf("%w: key %q", ErrInvalidLabel, k)
		}
		if !validLabelValue(v) {
			return fmt.Errorf("%w: value of %q", ErrInvalidLabel, k)
		}
	}
	return nil
}

// indexKey is the index entry of hash's label k=v; indexPrefix(k, v) is its
// prefix, indexPrefix(k, "") the prefix of k with any value.
func indexKey(k, v, hash string) []byte { return append(indexPrefix(k, v), hash...) }

func indexPrefix(k, v string) []byte {
	b := append([]byte(k), 0)
	if v != "" {
		b = append(append(b, v...), 0)
	}
	return b
}

// importLabelFiles moves the labels of the file layout
// (<dir>/ab/cd/<hash>.json) into the database and removes those files and the
// directories they leave empty. Invalid files and those of absent objects are
// dropped; anything else in dir is left alone.
func (s *Store) importLabelFiles(dir string) error {
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return nil
	}
	var files, dirs []string
	err := s.update(func(tx *bolt.Tx) error {
		return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				dirs = append(dirs, p)
				return nil
			}
			hash, ok := strings.CutSuffix(d.Name(), ".json")
			if !ok || !ValidHash(hash) || p != filepath.Join(dir, hash[0:2], hash[2:4], d.Name()) {
				return nil
			}
			files = append(files, p)
			if _, found, err := getRecord(tx, hash); err != nil || !found {
				return err
			}
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			var m map[string]string
			if json.Unmarshal(b, &m) != nil || CheckLabels(m) != nil {
				return nil
			}
			return s.putLabels(tx, hash, m)
		})
	})
	if err != nil {
		return fmt.Errorf("import %s: %w", dir, err)
	}
	for _, f := range files {
		_ = os.Remove(f)
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		_ = os.Remove(dirs[i]) // only empty ones go
	}
	return nil
}

// getLabels answers hash's labels, never nil.
func getLabels(tx *bolt.Tx, hash string) (map[string]string, error) {
	m := map[string]string{}
	if b := tx.Bucket(labelsBucket).Get([]byte(hash)); b != nil {
		if err := json.Unmarshal(b, &m); err != nil {
			return nil, fmt.Errorf("cas: labels of %s: %w", hash, err)
		}
	}
	return m, nil
}

// putLabels replaces hash's labels and their index entries (none removes
// them), and counts the labelled objects once tx is committed.
func (s *Store) putLabels(tx *bolt.Tx, hash string, m map[string]string) error {
	old, err := getLabels(tx, hash)
	if err != nil {
		return err
	}
	if d := labelledDelta(len(old) > 0, len(m) > 0); d != 0 {
		tx.OnCommit(func() {
			s.counts.mu.Lock()
			s.counts.labelled += d
			s.counts.mu.Unlock()
		})
	}
	idx := tx.Bucket(indexBucket)
	for k, v := range old {
		if err := idx.Delete(indexKey(k, v, hash)); err != nil {
			return err
		}
	}
	if len(m) == 0 {
		return tx.Bucket(labelsBucket).Delete([]byte(hash))
	}
	for k, v := range m {
		if err := idx.Put(indexKey(k, v, hash), nil); err != nil {
			return err
		}
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return tx.Bucket(labelsBucket).Put([]byte(hash), b)
}

// labelledDelta is the change of the number of labelled objects when an
// object that had labels (or not) has them (or not).
func labelledDelta(had, has bool) int64 {
	switch {
	case has && !had:
		return 1
	case had && !has:
		return -1
	}
	return 0
}

// Labels answers the object's labels (empty when it has none).
func (s *Store) Labels(hash string) (m map[string]string, err error) {
	if !ValidHash(hash) || !s.exists(hash) {
		return nil, ErrNotFound
	}
	err = s.db.View(func(tx *bolt.Tx) error {
		m, err = getLabels(tx, hash)
		return err
	})
	return m, err
}

// SetLabel sets the object's label key to value.
func (s *Store) SetLabel(hash, key, value string) error {
	if !ValidHash(hash) {
		return ErrNotFound
	}
	if !validLabelKey(key) {
		return fmt.Errorf("%w: key %q", ErrInvalidLabel, key)
	}
	if !validLabelValue(value) {
		return fmt.Errorf("%w: value of %q", ErrInvalidLabel, key)
	}
	return s.updateLabels(hash, func(m map[string]string) bool {
		if old, ok := m[key]; ok && old == value {
			return false
		}
		m[key] = value
		return true
	})
}

// DeleteLabel removes the object's label key; a missing label is not an error.
func (s *Store) DeleteLabel(hash, key string) error {
	if !ValidHash(hash) {
		return ErrNotFound
	}
	if !validLabelKey(key) {
		return fmt.Errorf("%w: key %q", ErrInvalidLabel, key)
	}
	return s.updateLabels(hash, func(m map[string]string) bool {
		if _, ok := m[key]; !ok {
			return false
		}
		delete(m, key)
		return true
	})
}

// ReplaceLabels makes the object's labels exactly want (none removes them
// all), in one commit.
func (s *Store) ReplaceLabels(hash string, want map[string]string) error {
	if !ValidHash(hash) {
		return ErrNotFound
	}
	if err := CheckLabels(want); err != nil {
		return err
	}
	return s.updateLabels(hash, func(m map[string]string) bool {
		if maps.Equal(m, want) {
			return false
		}
		clear(m)
		maps.Copy(m, want)
		return true
	})
}

// updateLabels applies change to the labels of an existing object, under its
// lock (so it cannot race a Delete), and stores them when change reports a
// difference. Concurrent updates share one bbolt commit (Batch); change may
// run more than once, so it must only depend on the map it gets.
func (s *Store) updateLabels(hash string, change func(map[string]string) bool) error {
	defer s.lock(hash)()
	// Look first: no change needs no commit, and even an empty one costs two
	// fsyncs. The lock keeps the labels as seen until the Batch.
	var found, differs bool
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		if _, found, err = getRecord(tx, hash); err != nil || !found {
			return err
		}
		m, err := getLabels(tx, hash)
		if err != nil {
			return err
		}
		differs = change(m)
		return nil
	})
	switch {
	case err != nil:
		return err
	case !found:
		return ErrNotFound
	case !differs:
		return nil
	}
	changed := false
	err = s.batch(func(tx *bolt.Tx) error {
		changed = false
		m, err := getLabels(tx, hash)
		if err != nil {
			return err
		}
		if !change(m) {
			return nil
		}
		if err := CheckLabels(m); err != nil {
			return err
		}
		if err := s.putLabels(tx, hash, m); err != nil {
			return err
		}
		changed = true
		return logChange(tx, opLabels, hash)
	})
	if err == nil && changed {
		s.notifyLabels(hash) // its place may change
	}
	return err
}

// FindByLabels answers, sorted, the hashes of the objects that carry every
// selector key with its value; an empty value matches any value.
func (s *Store) FindByLabels(sel map[string]string) ([]string, error) {
	if len(sel) == 0 {
		return nil, fmt.Errorf("%w: no selector", ErrInvalidLabel)
	}
	for k, v := range sel {
		if !validLabelKey(k) {
			return nil, fmt.Errorf("%w: key %q", ErrInvalidLabel, k)
		}
		if v != "" && !validLabelValue(v) {
			return nil, fmt.Errorf("%w: value of %q", ErrInvalidLabel, k)
		}
	}
	var found map[string]int // hash -> number of selectors it matched
	err := s.db.View(func(tx *bolt.Tx) error {
		found = map[string]int{}
		c := tx.Bucket(indexBucket).Cursor()
		for k, v := range sel {
			prefix := indexPrefix(k, v)
			for ik, _ := c.Seek(prefix); ik != nil && bytes.HasPrefix(ik, prefix); ik, _ = c.Next() {
				// A key has one value per object, so each selector counts
				// a hash at most once.
				found[string(ik[len(ik)-64:])]++
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(found))
	for h, n := range found {
		if n == len(sel) {
			out = append(out, h)
		}
	}
	sort.Strings(out)
	return out, nil
}
