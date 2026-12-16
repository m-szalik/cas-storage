package cas

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/m-szalik/goutils"
	bolt "go.etcd.io/bbolt"
)

// The mover keeps every object where placement says it belongs: it scans the
// catalog at start and every scan interval, and moves the objects whose labels
// changed as they change. When a backend cannot take an object (short of
// space, unreachable) it pauses and tries again a while later.

// MovePauseRetry is how long the mover waits after a backend could not take
// an object.
var MovePauseRetry = 5 * time.Minute

// ErrNoSpace is answered when a backend lacks the space to take an object
// and keep its minimum free.
var ErrNoSpace = errors.New("not enough free space")

// ErrPermanent wraps a backend's refusal of one object that retrying will
// not change (e.g. too large for it): the mover skips that object.
var ErrPermanent = errors.New("refused")

// moveQueueLen bounds the label changes waiting for the mover; past it, the
// mover scans the whole catalog instead.
const moveQueueLen = 4096

// RateLimiter spreads byte transfers so that together they stay under a rate;
// shared by the stores of a server. A nil or zero-rate limiter does not limit.
type RateLimiter struct {
	mu   sync.Mutex
	rate float64 // bytes per second
	next time.Time
}

// NewRateLimiter limits to bytesPerSec (0: no limit).
func NewRateLimiter(bytesPerSec int64) *RateLimiter {
	return &RateLimiter{rate: float64(bytesPerSec)}
}

// wait blocks until n more bytes fit the rate.
func (l *RateLimiter) wait(ctx context.Context, n int) error {
	if l == nil || l.rate <= 0 || n <= 0 {
		return nil
	}
	l.mu.Lock()
	now := time.Now()
	if l.next.Before(now) {
		l.next = now
	}
	l.next = l.next.Add(time.Duration(float64(n) / l.rate * float64(time.Second)))
	d := l.next.Sub(now)
	l.mu.Unlock()
	if d < 10*time.Millisecond {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// limitedReader reads through a RateLimiter.
type limitedReader struct {
	ctx context.Context
	r   io.Reader
	l   *RateLimiter
}

func (lr limitedReader) Read(p []byte) (int, error) {
	n, err := lr.r.Read(p)
	if werr := lr.l.wait(lr.ctx, n); werr != nil {
		return n, werr
	}
	return n, err
}

// notifyLabels tells the mover that hash's labels changed.
func (s *Store) notifyLabels(hash string) {
	if len(s.rules) == 0 {
		return
	}
	select {
	case s.moveQ <- hash:
	default:
		s.moveRescan.Store(true)
	}
}

// RunMover keeps the objects on the backends placement says, until ctx is
// done: a full scan now and every interval (0: only now), and the objects
// whose labels change meanwhile.
func (s *Store) RunMover(ctx context.Context, log *slog.Logger, interval time.Duration) {
	var tick <-chan time.Time
	if interval > 0 {
		t := time.NewTicker(interval)
		defer t.Stop()
		tick = t.C
	}
	scan := true
	for {
		if scan || s.moveRescan.Swap(false) {
			scan = false
			if err := s.moveAll(ctx, log); err != nil && ctx.Err() == nil {
				log.Error("move objects", "err", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick:
			scan = true
		case h := <-s.moveQ:
			batch := map[string]bool{h: true}
			for more := true; more; {
				select {
				case h := <-s.moveQ:
					batch[h] = true
				default:
					more = false
				}
			}
			if err := s.moveChanged(ctx, log, batch); err != nil && ctx.Err() == nil {
				log.Error("move objects", "err", err)
			}
		}
	}
}

// moveAll moves every object that is not where it belongs, as a task.
func (s *Store) moveAll(ctx context.Context, log *slog.Logger) (err error) {
	s.counts.mu.Lock()
	total := s.counts.objects
	s.counts.mu.Unlock()
	k := s.tasks.start("move-objects", "full scan", total)
	defer func() { k.end(err) }()
	return s.walkRecords(ctx, func(hash string, rec record) error {
		k.update(func(st *TaskStatus) { st.Items++ })
		return s.moveIfMisplaced(ctx, log, k, hash)
	})
}

// moveChanged moves the objects of batch that are not where they belong.
func (s *Store) moveChanged(ctx context.Context, log *slog.Logger, batch map[string]bool) (err error) {
	k := s.tasks.start("move-objects", "label changes", int64(len(batch)))
	defer func() { k.end(err) }()
	for _, hash := range sortedKeys(batch) {
		if err := ctx.Err(); err != nil {
			return err
		}
		k.update(func(st *TaskStatus) { st.Items++ })
		if err := s.moveIfMisplaced(ctx, log, k, hash); err != nil {
			return err
		}
	}
	return nil
}

// moveIfMisplaced moves hash where it belongs. A backend that cannot take it
// pauses the task until it can (or ctx is done); an object that cannot be
// moved for good is skipped, counted as failed.
func (s *Store) moveIfMisplaced(ctx context.Context, log *slog.Logger, k *task, hash string) error {
	for {
		rec, to, err := s.misplaced(hash)
		if err != nil || to == rec.loc {
			return err
		}
		err = s.moveObject(ctx, hash, rec, to)
		switch {
		case err == nil:
			k.update(func(st *TaskStatus) {
				st.Affected++
				st.Bytes += rec.stored
				st.State, st.Error = "running", ""
			})
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, ErrPermanent), errors.Is(err, errBlobMissing):
			log.Warn("move object", "hash", hash, "from", s.locName(rec.loc), "to", s.locName(to), "err", err)
			k.update(func(st *TaskStatus) { st.Failed++ })
			return nil
		}
		log.Warn("move objects paused", "hash", hash, "to", s.locName(to), "err", err, "retry_in", MovePauseRetry.String())
		k.update(func(st *TaskStatus) {
			st.State, st.Error = "paused", fmt.Sprintf("%s: %v (retry at %s)", s.locName(to), err,
				time.Now().Add(MovePauseRetry).UTC().Format(time.RFC3339))
		})
		t := time.NewTimer(MovePauseRetry)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		k.update(func(st *TaskStatus) { st.State, st.Error = "running", "" })
	}
}

// misplaced answers hash's record and where it belongs (rec.loc when it is
// there, or when it is gone).
func (s *Store) misplaced(hash string) (rec record, to uint8, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		var found bool
		if rec, found, err = getRecord(tx, hash); err != nil || !found {
			to = rec.loc
			return err
		}
		labels, err := getLabels(tx, hash)
		if err != nil {
			return err
		}
		to = s.placement(rec.size, labels)
		return nil
	})
	return rec, to, err
}

// moveObject moves the object hash, as rec describes it, to loc to: it
// copies its stored bytes there (decompressed for a backend keeping plain
// blobs only), switches its record when it did not change meanwhile, then
// removes the old copy. A crash in between leaves an orphan, never an object
// without its bytes.
func (s *Store) moveObject(ctx context.Context, hash string, rec record, to uint8) error {
	src, err := s.openStored(hash, rec)
	if err != nil {
		return err
	}
	defer goutils.CloseQuietly(src)
	gz := rec.gzip
	var r io.Reader = src
	if to != locInline {
		dst, err := s.backend(to)
		if err != nil {
			return err
		}
		if gz && dst.plainOnly() {
			zr, err := gzip.NewReader(src)
			if err != nil {
				return fmt.Errorf("%w: %v", errBlobMissing, err)
			}
			r, gz = zr, false
		}
		r = limitedReader{ctx, r, s.limiter}
	}

	var data []byte // the inline bytes
	var tmp string  // the staged file
	stored := rec.stored
	if to == locInline {
		if data, err = io.ReadAll(r); err != nil {
			return err
		}
		stored = int64(len(data))
	} else {
		f, err := os.CreateTemp(s.tmpDir, "move-*")
		if err != nil {
			return err
		}
		tmp = f.Name()
		defer func() { _ = os.Remove(tmp) }() // no-op after a successful import
		n, err := io.Copy(f, r)
		if err == nil {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
		stored = n
		s.collecting.RLock()
		defer s.collecting.RUnlock()
		dst := s.backends[to]
		if vb, ok := dst.Backend.(VolumeBackend); ok && dst.MinFree > 0 {
			if _, free, ok := vb.Volume(); ok && free-stored < dst.MinFree {
				return fmt.Errorf("%w: %s free, %s wanted", ErrNoSpace, fmtBytes(free), fmtBytes(stored+dst.MinFree))
			}
		}
		if err := dst.Backend.Import(tmp, Blob{Hash: hash, Gzip: gz}, rec.mtime); err != nil {
			return err
		}
	}

	unlock := s.lock(hash)
	cur, found, err := s.record(hash)
	if err == nil && (!found || cur.loc != rec.loc || cur.gzip != rec.gzip) {
		err = errMoveRaced
	}
	if err == nil {
		next := cur
		next.loc, next.gzip, next.stored = to, gz, stored
		err = s.db.Batch(func(tx *bolt.Tx) error {
			if rec.loc == locInline {
				if err := tx.Bucket(blobsBucket).Delete(hashKey(hash)); err != nil {
					return err
				}
			}
			if to == locInline {
				return putInline(tx, hash, next, data)
			}
			return putRecord(tx, hash, next)
		})
		if err == nil {
			s.counts.apply(&cur, &next)
		}
	}
	unlock()
	if err != nil {
		if to != locInline {
			// The copy is not (or no longer) the object's: drop it.
			if rerr := s.backends[to].Backend.Remove(Blob{Hash: hash, Gzip: gz}); rerr != nil && !errors.Is(rerr, ErrNotFound) {
				s.dirty.Store(true)
			}
		}
		if errors.Is(err, errMoveRaced) {
			return nil // changed meanwhile; the next scan looks again
		}
		return err
	}
	if rec.loc != locInline {
		if err := s.backends[rec.loc].Backend.Remove(Blob{Hash: hash, Gzip: rec.gzip}); err != nil && !errors.Is(err, ErrNotFound) {
			s.dirty.Store(true) // the next start collects it
		}
	}
	return nil
}

// errMoveRaced: the object changed while it was being copied.
var errMoveRaced = errors.New("object changed meanwhile")

// openStored opens the object's stored bytes (gzip for a gzip object).
func (s *Store) openStored(hash string, rec record) (io.ReadCloser, error) {
	if rec.loc == locInline {
		var data []byte
		err := s.db.View(func(tx *bolt.Tx) error {
			data = bytes.Clone(tx.Bucket(blobsBucket).Get(hashKey(hash)))
			return nil
		})
		if err != nil {
			return nil, err
		}
		if data == nil {
			return nil, fmt.Errorf("%w: %s", errBlobMissing, hash)
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}
	b, err := s.backend(rec.loc)
	if err != nil {
		return nil, err
	}
	r, _, err := b.Backend.Open(Blob{Hash: hash, Gzip: rec.gzip})
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("%w: %s", errBlobMissing, hash)
	}
	return r, err
}

// fmtBytes formats n in IEC units.
func fmtBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}
