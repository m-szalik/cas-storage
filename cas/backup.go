package cas

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/m-szalik/goutils"
	bolt "go.etcd.io/bbolt"
)

// A backup is a tar stream of a namespace:
//
//	manifest.json        BackupManifest
//	objects/<hash>       content of an object (uncompressed)
//	labels/<hash>.json   the object's labels, {} for none
//	deleted.txt          incremental only: hashes deleted since the token, one per line
//
// A full backup holds every object with its labels; an incremental one the
// objects put, the labels changed and the objects deleted since the token of
// an earlier backup. Applied in order (full, then incrementals), they rebuild
// the namespace through the ordinary API. Objects put or deleted while a
// backup is written may or may not be in it; the next incremental has them.

// Backup token errors.
var (
	// ErrBadToken is a malformed token or one ahead of the store.
	ErrBadToken = errors.New("invalid backup token")
	// ErrTokenExpired is a token of another database, or older than the
	// change log kept: take a full backup.
	ErrTokenExpired = errors.New("backup token expired, take a full backup")
)

// BackupFormat is the version of the backup layout.
const BackupFormat = 1

// BackupManifest is manifest.json, the first entry of a backup.
type BackupManifest struct {
	Format    int       `json:"format"`
	Namespace string    `json:"namespace"`
	Kind      string    `json:"kind"` // "full" or "incremental"
	Since     string    `json:"since,omitempty"`
	Token     string    `json:"token"` // pass as since to the next incremental backup
	Created   time.Time `json:"created"`
	// Blobs is false when objects stored as blobs (not inline) were left out.
	Blobs bool `json:"blobs"`
	// Objects is about how many objects the backup holds, for the progress
	// of a restore; 0 when unknown (optional).
	Objects int64 `json:"objects,omitempty"`
}

// Backup is one backup about to be written.
type Backup struct {
	s     *Store
	full  bool
	since uint64
	token uint64
	id    string
	task  *task // while written
}

// NewBackup starts a full backup (since "") or an incremental one from the
// token of an earlier backup.
func (s *Store) NewBackup(since string) (*Backup, error) {
	b := &Backup{s: s, full: since == ""}
	var floor uint64
	err := s.db.View(func(tx *bolt.Tx) error {
		b.token = tx.Bucket(logBucket).Sequence()
		meta := tx.Bucket(metaBucket)
		b.id = string(meta.Get(metaID))
		if v := meta.Get(metaFloor); len(v) == 8 {
			floor = binary.BigEndian.Uint64(v)
		}
		return nil
	})
	if err != nil || b.full {
		return b, err
	}
	id, seq, ok := strings.Cut(since, "-")
	n, err := strconv.ParseUint(seq, 10, 64)
	switch {
	case !ok || err != nil:
		return nil, ErrBadToken
	case id != b.id || n < floor:
		return nil, ErrTokenExpired
	case n > b.token:
		return nil, ErrBadToken
	}
	b.since = n
	return b, nil
}

// Token is the token of this backup: the since of the next incremental one.
func (b *Backup) Token() string { return fmt.Sprintf("%s-%d", b.id, b.token) }

// WriteTo writes the backup of namespace to w as a tar stream; with blobs
// false, objects stored as blobs (not inline) are left out.
func (b *Backup) WriteTo(ctx context.Context, w io.Writer, namespace string, blobs bool) (err error) {
	m := BackupManifest{Format: BackupFormat, Namespace: namespace, Kind: "full",
		Token: b.Token(), Created: time.Now().UTC(), Blobs: blobs}
	detail, total := "full", int64(0)
	var put map[string]bool
	if b.full {
		b.s.counts.mu.Lock()
		total, m.Objects = b.s.counts.objects, b.s.counts.objects
		if !blobs {
			m.Objects = b.s.counts.inline
		}
		b.s.counts.mu.Unlock()
	} else {
		m.Kind, m.Since = "incremental", fmt.Sprintf("%s-%d", b.id, b.since)
		detail = "incremental since " + m.Since
		if put, err = b.changes(); err != nil {
			return err
		}
		for _, content := range put {
			if content {
				m.Objects++
			}
		}
	}
	if !blobs {
		detail += ", without blobs"
	}
	b.task = b.s.tasks.start("backup", detail, total)
	defer func() { b.task.end(err) }()
	tw := tar.NewWriter(taskWriter{w, b.task})
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	if err := writeTarFile(tw, "manifest.json", data, m.Created); err != nil {
		return err
	}
	if b.full {
		err = b.s.walkRecords(ctx, func(hash string, rec record) error {
			return b.writeObject(tw, hash, rec, true, blobs)
		})
	} else {
		err = b.writeChanges(ctx, tw, put, blobs)
	}
	if err != nil {
		return err
	}
	return tw.Close()
}

// changes answers the objects the change log lists after since: hash ->
// content to write (false: labels only).
func (b *Backup) changes() (map[string]bool, error) {
	put := map[string]bool{}
	from := b.since + 1
	for done := false; !done; {
		err := b.s.db.View(func(tx *bolt.Tx) error {
			c := tx.Bucket(logBucket).Cursor()
			n := 0
			for k, v := c.Seek(seqKey(from)); k != nil && n < trimBatch; k, v = c.Next() {
				seq := binary.BigEndian.Uint64(k)
				if seq > b.token {
					break
				}
				if op, _, hash, ok := logEntry(v); ok {
					put[hash] = put[hash] || op == opPut
				}
				from, n = seq+1, n+1
			}
			done = n < trimBatch
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return put, nil
}

// writeChanges writes the changes listed in put: the objects put and
// relabelled that still exist, then deleted.txt with the others.
func (b *Backup) writeChanges(ctx context.Context, tw *tar.Writer, put map[string]bool, blobs bool) error {
	hashes := make([]string, 0, len(put))
	for h := range put {
		hashes = append(hashes, h)
	}
	sort.Strings(hashes)
	var deleted []byte
	for _, h := range hashes {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, found, err := b.s.record(h)
		if err != nil {
			return err
		}
		if !found {
			deleted = append(append(deleted, h...), '\n')
			continue
		}
		if err := b.writeObject(tw, h, rec, put[h], blobs); err != nil {
			return err
		}
	}
	if len(deleted) == 0 {
		return nil
	}
	return writeTarFile(tw, "deleted.txt", deleted, time.Now())
}

// writeObject writes the object's content (when content, and it is inline or
// blobs is set) and its labels. An object deleted meanwhile is skipped.
func (b *Backup) writeObject(tw *tar.Writer, hash string, rec record, content, blobs bool) error {
	b.task.update(func(st *TaskStatus) { st.Items++ })
	if content && (blobs || rec.loc == locInline) {
		r, info, err := b.s.Open(hash)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		err = tw.WriteHeader(&tar.Header{Name: "objects/" + hash, Mode: 0o644, Size: info.Size, ModTime: info.ModTime})
		if err == nil {
			_, err = io.CopyN(tw, r, info.Size)
		}
		goutils.CloseQuietly(r)
		if err != nil {
			return fmt.Errorf("cas: backup %s: %w", hash, err)
		}
	}
	labels, err := b.s.Labels(hash)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(labels) == 0 && b.full {
		return nil // nothing to restore; an incremental one says {} to clear old ones
	}
	data, err := json.Marshal(labels)
	if err != nil {
		return err
	}
	return writeTarFile(tw, "labels/"+hash+".json", data, time.Now())
}

func writeTarFile(tw *tar.Writer, name string, data []byte, mtime time.Time) error {
	if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(data)), ModTime: mtime}); err != nil {
		return err
	}
	_, err := io.Copy(tw, bytes.NewReader(data))
	return err
}
