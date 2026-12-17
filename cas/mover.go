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
	"slices"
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
	if len(s.rules) > 0 || s.anyMirror {
		s.notifyMove(hash)
	}
}

// notifyMove tells the mover to look at hash.
func (s *Store) notifyMove(hash string) {
	select {
	case s.moveQ <- hash:
	default:
		s.moveRescan.Store(true)
	}
}

// RunMover keeps the objects on the backends placement says, until ctx is
// done: a full scan now and every interval (0: only now), and the objects
// whose labels change meanwhile; and runs the replicators, giving them the
// objects that lack a copy.
func (s *Store) RunMover(ctx context.Context, log *slog.Logger, interval time.Duration) {
	s.runReplicators(ctx, log)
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
	q := &enqueuer{s: s}
	err = s.walkRecords(ctx, func(hash string, rec record) error {
		k.update(func(st *TaskStatus) { st.Items++ })
		return s.moveIfMisplaced(ctx, log, k, q, hash)
	})
	if ferr := q.flush(); err == nil {
		err = ferr
	}
	return err
}

// enqueuer gathers the objects the mover finds for the replicators, to queue
// them in few commits.
type enqueuer struct {
	s    *Store
	reqs []enqueueReq
}

type enqueueReq struct {
	r      *replicator
	hash   string
	stored int64
}

// add queues hash for r, committed by the next flush (soon).
func (q *enqueuer) add(r *replicator, hash string, stored int64) error {
	q.reqs = append(q.reqs, enqueueReq{r, hash, stored})
	if len(q.reqs) >= catalogBatch {
		return q.flush()
	}
	return nil
}

func (q *enqueuer) flush() error {
	if len(q.reqs) == 0 {
		return nil
	}
	d := pendingDelta{}
	err := q.s.update(func(tx *bolt.Tx) error {
		for _, e := range q.reqs {
			if err := enqueue(tx, d, e.r, e.hash, e.stored); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	q.reqs = q.reqs[:0]
	d.apply()
	return nil
}

// moveChanged moves the objects of batch (relabelled) that are not where
// they belong.
func (s *Store) moveChanged(ctx context.Context, log *slog.Logger, batch map[string]bool) (err error) {
	k := s.tasks.start("move-objects", "label changes", int64(len(batch)))
	defer func() { k.end(err) }()
	q := &enqueuer{s: s}
	defer func() {
		if ferr := q.flush(); err == nil {
			err = ferr
		}
	}()
	for _, hash := range sortedKeys(batch) {
		if err := ctx.Err(); err != nil {
			return err
		}
		k.update(func(st *TaskStatus) { st.Items++ })
		if err := s.moveIfMisplaced(ctx, log, k, q, hash); err != nil {
			return err
		}
	}
	return nil
}

// moveIfMisplaced brings hash where it belongs, step by step (see
// reconcile). A backend that cannot take it pauses the task until it can (or
// ctx is done); an object that cannot be moved for good is skipped, counted
// as failed.
func (s *Store) moveIfMisplaced(ctx context.Context, log *slog.Logger, k *task, q *enqueuer, hash string) error {
	for steps := 0; ; {
		changed, bytes, to, from, err := s.reconcile(ctx, q, hash)
		switch {
		case err == nil && !changed, steps >= maxMoveSteps:
			return nil // where it belongs; or changing meanwhile, for the next scan
		case err == nil:
			steps++
			k.update(func(st *TaskStatus) {
				st.Affected++
				st.Bytes += bytes
				st.State, st.Error = "running", ""
			})
			continue
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, ErrPermanent), errors.Is(err, errBlobMissing):
			log.Warn("move object", "hash", hash, "from", s.locName(from), "to", s.locName(to), "err", err)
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

// place is where an object is and where it belongs.
type place struct {
	rec     record
	found   bool
	copies  []blobCopy
	labels  map[string]string
	to      uint8   // where its primary copy belongs
	mirrors []uint8 // the backends its mirror copies belong on
}

// misplaced answers where hash is and where it belongs.
func (s *Store) misplaced(hash string) (p place, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		if p.rec, p.found, err = getRecord(tx, hash); err != nil || !p.found {
			return err
		}
		p.copies = p.rec.copies
		if p.labels, err = getLabels(tx, hash); err != nil {
			return err
		}
		p.to, p.mirrors = s.placement(p.rec.size, p.labels)
		return nil
	})
	return p, err
}

// reconcile takes one step to bring hash where it belongs and reports
// whether it changed anything (false: it is where it belongs, or gone), the
// bytes it copied, and the locations of the step (for errors). In order:
// the primary copy goes where it belongs (an existing mirror copy there is
// promoted; the old primary stays as a mirror copy when one belongs there),
// the fallback mark goes, an unwanted mirror copy is removed. What is left to
// replicators goes to q: an object on a fallback with a fallback replicator,
// a missing mirror copy.
func (s *Store) reconcile(ctx context.Context, q *enqueuer, hash string) (changed bool, bytes int64, to, from uint8, err error) {
	p, err := s.misplaced(hash)
	if err != nil || !p.found {
		return false, 0, 0, 0, err
	}
	rec := p.rec
	if rec.fallback && rec.loc != p.to {
		if r := s.fallbackReplicator(rec.loc, p.to); r != nil {
			return false, 0, 0, 0, q.add(r, hash, rec.stored)
		}
	}
	keepOld := rec.loc != locInline && slices.Contains(p.mirrors, rec.loc)
	if rec.loc != p.to {
		if c, ok := copyAt(p.copies, p.to); ok {
			return true, 0, p.to, rec.loc, s.promote(hash, rec, c, keepOld)
		}
		return true, rec.stored, p.to, rec.loc, s.moveObject(ctx, hash, rec, p.to, keepOld)
	}
	if rec.fallback {
		return true, 0, rec.loc, rec.loc, s.clearFallback(hash, rec)
	}
	for _, c := range p.copies {
		if c.loc == rec.loc || !slices.Contains(p.mirrors, c.loc) {
			return true, 0, c.loc, c.loc, s.removeCopy(hash, c)
		}
	}
	for _, m := range p.mirrors {
		if _, ok := copyAt(p.copies, m); ok {
			continue
		}
		for _, r := range s.replicators {
			if r.target == m && r.wants(p.labels) {
				if err := q.add(r, hash, rec.stored); err != nil {
					return false, 0, 0, 0, err
				}
			}
		}
	}
	return false, 0, 0, 0, nil
}

// staged is a copy of an object's stored bytes, ready for a backend (a
// staged file) or inline (data).
type staged struct {
	gz     bool
	stored int64
	data   []byte // for inline
	tmp    string // the staged file
}

// remove removes the staged file; a no-op after its import.
func (st staged) remove() {
	if st.tmp != "" {
		_ = os.Remove(st.tmp)
	}
}

// stage copies the stored bytes of hash, as rec describes them (or of a
// mirror copy, when they cannot be read), for loc to (decompressed for a
// backend keeping plain blobs only), through the rate limit.
func (s *Store) stage(ctx context.Context, hash string, rec record, to uint8) (staged, error) {
	src, err := s.openStored(hash, rec)
	st := staged{gz: rec.gzip}
	if err != nil {
		for _, c := range rec.copies {
			if c.loc == to {
				continue
			}
			if r, cerr := s.openStored(hash, record{loc: c.loc, gzip: c.gzip}); cerr == nil {
				src, st.gz, err = r, c.gzip, nil
				break
			}
		}
		if err != nil {
			return staged{}, err
		}
	}
	defer goutils.CloseQuietly(src)
	var r io.Reader = src
	if to == locInline {
		if st.data, err = io.ReadAll(r); err != nil {
			return staged{}, err
		}
		st.stored = int64(len(st.data))
		return st, nil
	}
	dst, err := s.backend(to)
	if err != nil {
		return staged{}, err
	}
	if st.gz && dst.plainOnly() {
		zr, err := gzip.NewReader(src)
		if err != nil {
			return staged{}, fmt.Errorf("%w: %v", errBlobMissing, err)
		}
		r, st.gz = zr, false
	}
	r = limitedReader{ctx, r, s.limiter}
	f, err := os.CreateTemp(s.tmpDir, "move-*")
	if err != nil {
		return staged{}, err
	}
	st.tmp = f.Name()
	st.stored, err = io.Copy(f, r)
	if err == nil {
		err = s.syncStaged(f)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		st.remove()
		return staged{}, err
	}
	return st, nil
}

// importStaged imports st as hash's blob on loc to, unless that would go
// below its min_free.
func (s *Store) importStaged(hash string, st staged, to uint8, mtime time.Time) error {
	dst := s.backends[to]
	if err := dst.checkSpace(st.stored); err != nil {
		return err
	}
	return dst.Import(st.tmp, Blob{Hash: hash, Gzip: st.gz}, mtime)
}

// checkSpace answers ErrNoSpace when a backend keeping min_free free cannot
// take n more bytes.
func (b *storeBackend) checkSpace(n int64) error {
	if vb, ok := b.Backend.(VolumeBackend); ok && b.MinFree > 0 {
		if _, free, ok := vb.Volume(); ok && free-n < b.MinFree {
			err := fmt.Errorf("%w: %s free, %s wanted", ErrNoSpace, fmtBytes(free), fmtBytes(n+b.MinFree))
			b.noteWrite(err)
			return err
		}
	}
	return nil
}

// dropBlob removes a blob that is not (or no longer) the object's; a
// failure leaves it to the next start's orphan collection.
func (s *Store) dropBlob(loc uint8, b Blob) {
	if loc == locInline {
		return
	}
	back, err := s.backend(loc)
	if err == nil {
		err = back.Remove(b)
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		s.dirty.Store(true) // the next start collects it
	}
}

// moveObject moves the object hash, as rec describes it, to loc to: it
// copies its stored bytes there, switches its record when it did not change
// meanwhile, then removes the old copy, or keeps it as a mirror copy with
// keepOld. A crash in between leaves an orphan, never an object without its
// bytes.
func (s *Store) moveObject(ctx context.Context, hash string, rec record, to uint8, keepOld bool) error {
	st, err := s.stage(ctx, hash, rec, to)
	if err != nil {
		return err
	}
	defer st.remove()
	gz, stored, data := st.gz, st.stored, st.data
	if to != locInline {
		// The new blob is no orphan until its record is switched.
		s.collecting.RLock()
		defer s.collecting.RUnlock()
		if err := s.importStaged(hash, st, to, rec.mtime); err != nil {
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
		next.loc, next.gzip, next.stored, next.fallback = to, gz, stored, false
		next.copies = withoutCopy(cur.copies, to)
		if keepOld {
			next.copies = append(next.copies, blobCopy{loc: cur.loc, gzip: cur.gzip, stored: cur.stored})
		}
		err = s.batch(func(tx *bolt.Tx) error {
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
			s.dropBlob(to, Blob{Hash: hash, Gzip: gz}) // the copy is not the object's
		}
		if errors.Is(err, errMoveRaced) {
			return nil // changed meanwhile; the next scan looks again
		}
		return err
	}
	if !keepOld {
		s.dropBlob(rec.loc, Blob{Hash: hash, Gzip: rec.gzip})
	}
	// A mirror copy on to (replaced by the new primary) is gone too, unless
	// it is the very blob.
	if c, ok := copyAt(cur.copies, to); ok && c.gzip != gz {
		s.dropBlob(to, c.blob(hash))
	}
	return nil
}

// promote makes the mirror copy c the object's primary copy; the old primary
// stays as a mirror copy with keepOld, else it is removed.
func (s *Store) promote(hash string, rec record, c blobCopy, keepOld bool) error {
	unlock := s.lock(hash)
	cur, found, err := s.record(hash)
	if err == nil && (!found || cur.loc != rec.loc || cur.gzip != rec.gzip) {
		err = errMoveRaced
	}
	if have, ok := copyAt(cur.copies, c.loc); err == nil && (!ok || have != c) {
		err = errMoveRaced
	}
	next := cur
	if err == nil {
		next.loc, next.gzip, next.stored, next.fallback = c.loc, c.gzip, c.stored, false
		next.copies = withoutCopy(cur.copies, c.loc)
		if keepOld {
			next.copies = append(next.copies, blobCopy{loc: cur.loc, gzip: cur.gzip, stored: cur.stored})
		}
		err = s.batch(func(tx *bolt.Tx) error {
			if cur.loc == locInline {
				if err := tx.Bucket(blobsBucket).Delete(hashKey(hash)); err != nil {
					return err
				}
			}
			return putRecord(tx, hash, next)
		})
	}
	if err == nil {
		s.counts.apply(&cur, &next)
	}
	unlock()
	if errors.Is(err, errMoveRaced) {
		return nil
	}
	if err == nil && !keepOld {
		s.dropBlob(cur.loc, Blob{Hash: hash, Gzip: cur.gzip})
	}
	return err
}

// clearFallback removes the fallback mark of an object that is where it
// belongs.
func (s *Store) clearFallback(hash string, rec record) error {
	defer s.lock(hash)()
	var old, next record
	changed := false
	err := s.batch(func(tx *bolt.Tx) error {
		cur, found, err := getRecord(tx, hash)
		if err != nil || !found || !cur.fallback || cur.loc != rec.loc {
			changed = false
			return err
		}
		old, next, changed = cur, cur, true
		next.fallback = false
		return putRecord(tx, hash, next)
	})
	if err == nil && changed {
		s.counts.apply(&old, &next)
	}
	return err
}

// addCopy adds a mirror copy of hash, as rec describes it, on loc to.
func (s *Store) addCopy(ctx context.Context, hash string, rec record, to uint8) error {
	st, err := s.stage(ctx, hash, rec, to)
	if err != nil {
		return err
	}
	defer st.remove()
	s.collecting.RLock() // the new blob is no orphan until it is cataloged
	defer s.collecting.RUnlock()
	if err := s.importStaged(hash, st, to, rec.mtime); err != nil {
		return err
	}
	c := blobCopy{loc: to, gzip: st.gz, stored: st.stored}
	unlock := s.lock(hash)
	added, ours := false, false // ours: the blob is the object's anyway
	var cur, next record
	err = s.batch(func(tx *bolt.Tx) error {
		added, ours = false, false
		var found bool
		var err error
		if cur, found, err = getRecord(tx, hash); err != nil || !found {
			return err // gone meanwhile
		}
		if cur.loc == to {
			ours = cur.gzip == c.gzip // moved there meanwhile
			return nil
		}
		if have, ok := copyAt(cur.copies, to); ok {
			ours = have.gzip == c.gzip
			return nil
		}
		next = cur
		next.copies = append(slices.Clone(cur.copies), c)
		added = true
		return putRecord(tx, hash, next)
	})
	if err == nil && added {
		s.counts.apply(&cur, &next)
	}
	unlock()
	if !added && !ours {
		s.dropBlob(to, c.blob(hash))
	}
	return err
}

// removeCopy removes the mirror copy c of hash.
func (s *Store) removeCopy(hash string, c blobCopy) error {
	unlock := s.lock(hash)
	var cur, next record
	removed := false
	err := s.batch(func(tx *bolt.Tx) error {
		removed = false
		var found bool
		var err error
		if cur, found, err = getRecord(tx, hash); err != nil || !found {
			return err
		}
		if _, ok := copyAt(cur.copies, c.loc); !ok {
			return nil
		}
		next = cur
		next.copies = withoutCopy(cur.copies, c.loc)
		removed = true
		return putRecord(tx, hash, next)
	})
	if err == nil && removed {
		s.counts.apply(&cur, &next)
	}
	unlock()
	if err == nil && removed && (cur.loc != c.loc || cur.gzip != c.gzip) {
		s.dropBlob(c.loc, c.blob(hash))
	}
	return err
}

// maxMoveSteps bounds the steps one object takes in a pass (each changes
// it; more mean it is being changed meanwhile).
const maxMoveSteps = 64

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
	r, _, err := b.Open(Blob{Hash: hash, Gzip: rec.gzip})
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
