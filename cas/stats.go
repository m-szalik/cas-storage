package cas

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Version is the server's version, shown by /status and /metrics.
var Version = "dev"

// started is when the process started.
var started = time.Now()

// counts are a store's object counts: built by one catalog walk at start
// and updated with every committed change of a record.
type counts struct {
	mu                           sync.Mutex
	objects, bytes               int64 // all objects, uncompressed bytes
	inline, inlineStored         int64
	files, filesStored           int64
	gzip                         int64
	byLoc                        map[uint8]Usage // files by backend, copies included
	copies, copiesStored         int64           // mirror copies
	copiesAt                     map[uint8]Usage // mirror copies by backend
	fallback                     int64           // objects waiting on a fallback backend
	labelled                     int64           // objects with labels
	orphanRun                    time.Time
	orphansRemoved, orphansFreed int64
}

// apply moves the counts from old (nil: a new object) to new (nil: a
// deleted one).
func (c *counts) apply(old, new *record) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.add(old, -1)
	c.add(new, 1)
}

func (c *counts) add(r *record, sign int64) {
	if r == nil {
		return
	}
	c.objects += sign
	c.bytes += sign * r.size
	if r.loc == locInline {
		c.inline += sign
		c.inlineStored += sign * r.stored
	} else {
		c.files += sign
		c.filesStored += sign * r.stored
		if c.byLoc == nil {
			c.byLoc = map[uint8]Usage{}
		}
		u := c.byLoc[r.loc]
		u.Count += sign
		u.StoredBytes += sign * r.stored
		c.byLoc[r.loc] = u
	}
	if r.gzip {
		c.gzip += sign
	}
	if r.fallback {
		c.fallback += sign
	}
	for _, cp := range r.copies {
		c.addCopy(cp, sign)
	}
}

// addCopy counts a mirror copy (sign 1) or its removal (-1).
func (c *counts) addCopy(cp blobCopy, sign int64) {
	c.copies += sign
	c.copiesStored += sign * cp.stored
	if c.byLoc == nil {
		c.byLoc = map[uint8]Usage{}
	}
	u := c.byLoc[cp.loc]
	u.Count += sign
	u.StoredBytes += sign * cp.stored
	c.byLoc[cp.loc] = u
	if c.copiesAt == nil {
		c.copiesAt = map[uint8]Usage{}
	}
	u = c.copiesAt[cp.loc]
	u.Count += sign
	u.StoredBytes += sign * cp.stored
	c.copiesAt[cp.loc] = u
}

// countObjects builds the counts from the catalog.
func (s *Store) countObjects() error {
	if err := s.walkRecords(context.Background(), func(_ string, r record) error {
		s.counts.add(&r, 1)
		return nil
	}); err != nil {
		return err
	}
	return s.db.View(func(tx *bolt.Tx) error {
		n := int64(tx.Bucket(labelsBucket).Stats().KeyN)
		s.counts.mu.Lock()
		s.counts.labelled = n
		s.counts.mu.Unlock()
		return nil
	})
}

// NamespaceStatus is what /status tells about the key's namespace.
type NamespaceStatus struct {
	Namespace string `json:"namespace"`
	// State is "ready", or "starting" while the store is migrated and its
	// objects counted: then only DatabaseBytes, DatabaseFreeBytes, Settings
	// and Tasks are filled in.
	State   string `json:"state"`
	Objects struct {
		Count       int64 `json:"count"`
		Bytes       int64 `json:"bytes"`        // uncompressed
		StoredBytes int64 `json:"stored_bytes"` // as stored (gzip counted compressed)
		Inline      Usage `json:"inline"`       // kept in the catalog database
		Files       Usage `json:"files"`        // kept as blobs of the provider
		Gzip        int64 `json:"gzip"`
		Labelled    int64 `json:"labelled"`
		Mirrors     Usage `json:"mirrors"`  // mirror copies, besides the objects
		Fallback    int64 `json:"fallback"` // on a fallback backend, waiting for theirs
	} `json:"objects"`
	DatabaseBytes int64 `json:"database_bytes"`
	// DatabaseFreeBytes of DatabaseBytes are free pages, reused by later
	// writes (the file never shrinks; compacting it offline would).
	DatabaseFreeBytes int64 `json:"database_free_bytes"`
	ChangeLog         struct {
		Entries int64      `json:"entries"`
		Oldest  *time.Time `json:"oldest,omitempty"`
		Token   string     `json:"token"` // the token a full backup would answer now
	} `json:"change_log"`
	Orphans struct {
		LastRun    *time.Time `json:"last_run,omitempty"` // only after an unclean shutdown
		Removed    int64      `json:"removed"`
		FreedBytes int64      `json:"freed_bytes"`
	} `json:"orphans"`
	Volume   *Volume         `json:"volume,omitempty"` // nil where the platform cannot tell
	Backends []BackendStatus `json:"backends"`
	Settings Settings        `json:"settings"`
	Tasks    []TaskStatus    `json:"tasks"` // running, and the last finished run of each
}

// BackendStatus is a backend the namespace keeps object files on.
type BackendStatus struct {
	Name    string  `json:"name"`
	Type    string  `json:"type"`
	Default bool    `json:"default,omitempty"` // new objects go there
	Drain   bool    `json:"drain,omitempty"`   // being emptied
	Objects Usage   `json:"objects"`           // files there, mirror copies included
	Volume  *Volume `json:"volume,omitempty"`  // where the backend can tell
	MinFree int64   `json:"min_free,omitempty"`
	// Fallback is where new objects go while this backend cannot take them.
	Fallback string `json:"fallback,omitempty"`
	// Unavailable: a write failed lately, so new objects go to the fallback.
	Unavailable bool `json:"unavailable,omitempty"`
}

// Usage is a number of objects and the bytes they take as stored.
type Usage struct {
	Count       int64 `json:"count"`
	StoredBytes int64 `json:"stored_bytes"`
}

// Volume is the file system holding the namespace's root.
type Volume struct {
	TotalBytes int64 `json:"total_bytes"`
	FreeBytes  int64 `json:"free_bytes"` // available to the server
}

// Settings are the namespace's limits and switches.
type Settings struct {
	Compress      bool  `json:"compress"`
	AllowDelete   bool  `json:"allow_delete"`
	InlineMaxSize int64 `json:"inline_max_size"`
	MaxUploadSize int64 `json:"max_upload_size"`
}

// Status is the JSON answered by GET /status.
type Status struct {
	Version       string          `json:"version"`
	Started       time.Time       `json:"started"`
	UptimeSeconds int64           `json:"uptime_seconds"`
	Namespace     NamespaceStatus `json:"namespace"`
}

// Status answers the store's status; namespace and allowDelete come from
// the caller, which knows them.
func (s *Store) Status(namespace string, allowDelete bool) (NamespaceStatus, error) {
	var st NamespaceStatus
	st.Namespace, st.State = namespace, "ready"
	st.Settings = Settings{Compress: s.Compress, AllowDelete: allowDelete,
		InlineMaxSize: s.InlineMaxSize, MaxUploadSize: s.MaxUploadSize}
	if s.starting.Load() {
		st.State = "starting"
		st.Tasks = s.tasks.snapshot()
		if !s.opened.Load() { // being opened: the file's size
			if fi, err := os.Stat(filepath.Join(s.root, dbFile)); err == nil {
				st.DatabaseBytes = fi.Size()
			}
			return st, nil
		}
		st.DatabaseFreeBytes = int64(s.db.Stats().FreeAlloc)
		err := s.db.View(func(tx *bolt.Tx) error {
			st.DatabaseBytes = tx.Size()
			return nil
		})
		return st, err
	}
	st.DatabaseFreeBytes = int64(s.db.Stats().FreeAlloc)
	s.counts.mu.Lock()
	c := &s.counts
	st.Objects.Count, st.Objects.Bytes, st.Objects.Gzip = c.objects, c.bytes, c.gzip
	st.Objects.Inline = Usage{c.inline, c.inlineStored}
	st.Objects.Files = Usage{c.files, c.filesStored}
	st.Objects.StoredBytes = c.inlineStored + c.filesStored
	st.Objects.Mirrors = Usage{c.copies, c.copiesStored}
	st.Objects.Fallback = c.fallback
	st.Objects.Labelled = c.labelled
	if !c.orphanRun.IsZero() {
		t := c.orphanRun
		st.Orphans.LastRun = &t
	}
	st.Orphans.Removed, st.Orphans.FreedBytes = c.orphansRemoved, c.orphansFreed
	for _, b := range s.sortedBackends() {
		st.Backends = append(st.Backends, BackendStatus{Name: b.Name, Type: b.Type, Default: b.loc == s.defaultLoc,
			Drain: b.Drain, Objects: c.byLoc[b.loc], Fallback: b.Fallback, Unavailable: b.Fallback != "" && !b.available()})
	}
	s.counts.mu.Unlock()
	for i, b := range s.sortedBackends() {
		if vb, ok := b.Backend.(VolumeBackend); ok {
			if total, free, ok := vb.Volume(); ok {
				st.Backends[i].Volume = &Volume{TotalBytes: total, FreeBytes: free}
				st.Backends[i].MinFree = b.MinFree
			}
		}
	}

	err := s.db.View(func(tx *bolt.Tx) error {
		st.DatabaseBytes = tx.Size()
		log := tx.Bucket(logBucket)
		st.ChangeLog.Entries = logLen(tx)
		if _, v := log.Cursor().First(); v != nil {
			if _, at, _, ok := logEntry(v); ok {
				st.ChangeLog.Oldest = &at
			}
		}
		st.ChangeLog.Token = string(tx.Bucket(metaBucket).Get(metaID)) + "-" + strconv.FormatUint(log.Sequence(), 10)
		return nil
	})
	if total, free, ok := volumeOf(s.root); ok {
		st.Volume = &Volume{TotalBytes: total, FreeBytes: free}
	}
	st.Tasks = append(s.tasks.snapshot(), s.replicatorTasks()...)
	return st, err
}
