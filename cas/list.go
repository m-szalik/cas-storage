package cas

import (
	"bytes"
	"encoding/hex"
	"sort"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Listing limits.
const (
	DefaultListLimit = 1000
	MaxListLimit     = 10000
	// listScanMax bounds the records one page reads, so that a filter that
	// rarely matches does not walk the whole catalog in one request.
	listScanMax = 100000
)

// ListOptions select the objects of a page of List.
type ListOptions struct {
	Labels       map[string]string // every one must match; "" matches any value
	UnusedBefore time.Time         // only objects last put before it; zero: any
	After        string            // continue after this hash (ListPage.Next)
	Limit        int               // objects per page, at most MaxListLimit; 0: DefaultListLimit
}

// ObjectEntry is an object with its metadata.
type ObjectEntry struct {
	Hash       string            `json:"hash"`
	Size       int64             `json:"size"`              // uncompressed
	StoredSize int64             `json:"stored_size"`       // as stored
	Storage    string            `json:"storage"`           // inline (in the catalog database) or file
	Backend    string            `json:"backend,omitempty"` // of a file: the backend holding it
	Gzip       bool              `json:"gzip"`
	LastPut    time.Time         `json:"last_put"`
	Labels     map[string]string `json:"labels"`
	Mirrors    []string          `json:"mirrors,omitempty"`  // the backends keeping mirror copies
	Fallback   bool              `json:"fallback,omitempty"` // on a fallback backend, waiting for its own
}

// ListPage is a page of objects in hash order.
type ListPage struct {
	Objects []ObjectEntry `json:"objects"`
	// Next is the After of the next page; empty on the last one. A page may
	// hold fewer objects than its limit (or none) and still have a next.
	Next string `json:"next,omitempty"`
}

// List answers a page of the objects, with their metadata, in hash order.
func (s *Store) List(o ListOptions) (ListPage, error) {
	if o.Limit <= 0 {
		o.Limit = DefaultListLimit
	}
	o.Limit = min(o.Limit, MaxListLimit)
	page := ListPage{Objects: []ObjectEntry{}}
	var candidates []string // with labels: the hashes carrying them, after o.After
	if len(o.Labels) > 0 {
		hashes, err := s.FindByLabels(o.Labels)
		if err != nil {
			return page, err
		}
		i := sort.SearchStrings(hashes, o.After)
		if i < len(hashes) && hashes[i] == o.After {
			i++
		}
		candidates = hashes[i:]
	}
	err := s.db.View(func(tx *bolt.Tx) error {
		// add appends the object when it passes the filters and reports
		// whether the page is full.
		add := func(hash string, r record) (bool, error) {
			if !o.UnusedBefore.IsZero() && !r.mtime.Before(o.UnusedBefore) {
				return false, nil
			}
			labels, err := getLabels(tx, hash)
			if err != nil {
				return false, err
			}
			e := ObjectEntry{Hash: hash, Size: r.size, StoredSize: r.stored, Storage: "inline",
				Gzip: r.gzip, LastPut: r.mtime.UTC(), Labels: labels}
			if r.loc != locInline {
				e.Storage, e.Backend = "file", s.locName(r.loc)
			}
			cs, err := getCopies(tx, hash)
			if err != nil {
				return false, err
			}
			for _, c := range cs {
				e.Mirrors = append(e.Mirrors, s.locName(c.loc))
			}
			e.Fallback = r.fallback
			page.Objects = append(page.Objects, e)
			return len(page.Objects) == o.Limit, nil
		}

		if len(o.Labels) > 0 {
			for i, hash := range candidates {
				r, found, err := getRecord(tx, hash)
				if err != nil {
					return err
				}
				if !found {
					continue
				}
				full, err := add(hash, r)
				if err != nil {
					return err
				}
				if full && i < len(candidates)-1 {
					page.Next = hash
					return nil
				}
			}
			return nil
		}

		c := tx.Bucket(objectsBucket).Cursor()
		k, v := c.First()
		if o.After != "" {
			after := hashKey(o.After)
			if k, v = c.Seek(after); k != nil && bytes.Equal(k, after) {
				k, v = c.Next()
			}
		}
		last := ""
		for scanned := 0; k != nil; k, v = c.Next() {
			if scanned++; scanned > listScanMax {
				page.Next = last
				return nil
			}
			hash := hex.EncodeToString(k)
			last = hash
			r, err := decodeRecord(v)
			if err != nil {
				return err
			}
			full, err := add(hash, r)
			if err != nil {
				return err
			}
			if full {
				if nk, _ := c.Next(); nk != nil {
					page.Next = hash
				}
				return nil
			}
		}
		return nil
	})
	return page, err
}
