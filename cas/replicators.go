package cas

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

// A replicator keeps the objects of a kind where they should also be:
//
//   - a mirror replicator (configured) keeps a copy of the objects its labels
//     match on its target backend (see copies.go);
//   - a fallback replicator (one per backend with a fallback) moves the
//     objects written to the fallback, while that backend could not take
//     them, where they belong.
//
// Each has a queue of pending objects in store.db, filled in the commit that
// makes the work (a Put, a Restore) or by the mover (label changes, its full
// scans), and a worker draining it oldest first:
//
//	bucket "pending" / <replicator name> / "h": <32-byte hash> -> queued (Unix ns), stored size, generation
//	                                     / "t": queued (Unix ns) + <32-byte hash> -> empty
//
// The generation grows when an object is queued again while pending, so the
// worker keeps the entry when it changed while being worked on.

// Replicator configures a mirror replicator: the objects carrying every label
// of Labels (an empty value matches any value; none: all objects) get a copy
// on the backend Target.
type Replicator struct {
	Name   string
	Labels map[string]string
	Target string
}

const (
	kindMirror   = "mirror"
	kindFallback = "fallback"
)

// Replication states.
const (
	replInSync  = "in_sync"
	replWorking = "working"
	replFailing = "failing"
)

// pendingBatch is how many pending objects a replicator takes at a time (and
// removes from its queue in one commit).
const pendingBatch = 256

var (
	pendingBucket = []byte("pending")
	pendingByHash = []byte("h")
	pendingByTime = []byte("t")
)

// replicator is a replicator of a store.
type replicator struct {
	name   string
	kind   string
	labels map[string]string // mirror: the objects it copies
	target uint8
	source uint8 // fallback: the fallback backend
	wake   chan struct{}

	mu                    sync.Mutex
	started               time.Time
	pending, pendingBytes int64
	processed             int64 // objects taken from the queue since start
	copied, copiedBytes   int64 // copies made (fallback: objects moved)
	removed, failed       int64
	failingSince, retryAt time.Time
	failures              int // failed rounds in a row
	lastSuccess           time.Time
	lastErr               string
}

// ReplicateRetryMin is how long a replicator waits after its first failure;
// each further failure in a row doubles the wait, up to MovePauseRetry.
var ReplicateRetryMin = 10 * time.Second

// retryDelay answers the wait after failures failed rounds in a row.
func retryDelay(failures int) time.Duration {
	d := ReplicateRetryMin
	for i := 1; i < failures && d < MovePauseRetry; i++ {
		d *= 2
	}
	return min(d, MovePauseRetry)
}

// fail records a failed round and answers the wait before the next one.
func (r *replicator) fail(err error) time.Duration {
	now := time.Now().UTC()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failingSince.IsZero() {
		r.failingSince = now
	}
	r.failures++
	d := retryDelay(r.failures)
	r.retryAt, r.lastErr = now.Add(d), err.Error()
	return d
}

// fallbackName names the fallback replicator of backend.
func fallbackName(backend string) string { return kindFallback + ":" + backend }

// wants reports whether the mirror replicator copies an object with labels.
func (r *replicator) wants(labels map[string]string) bool {
	return r.kind == kindMirror && matchLabels(labels, r.labels)
}

// notify wakes the worker.
func (r *replicator) notify() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// setReplicators makes the store's replicators: the configured mirror ones and
// a fallback one per backend with a fallback; it drops the queues of
// replicators no longer configured and counts the pending objects of the
// others. byName are the store's backends.
func (s *Store) setReplicators(specs []Replicator, byName map[string]*storeBackend) error {
	var list []*replicator
	names := map[string]bool{}
	for i, sp := range specs {
		if !namespaceRe.MatchString(sp.Name) {
			return fmt.Errorf("cas: replicator #%d: invalid name %q", i+1, sp.Name)
		}
		if names[sp.Name] {
			return fmt.Errorf("cas: replicator %s: configured twice", sp.Name)
		}
		names[sp.Name] = true
		b, ok := byName[sp.Target]
		switch {
		case sp.Target == "":
			return fmt.Errorf("cas: replicator %s: target required", sp.Name)
		case !ok:
			return fmt.Errorf("cas: replicator %s: target %q is not configured", sp.Name, sp.Target)
		case b.Drain:
			return fmt.Errorf("cas: replicator %s: target %q is drained", sp.Name, sp.Target)
		}
		for k, v := range sp.Labels {
			if !validLabelKey(k) || (v != "" && !validLabelValue(v)) {
				return fmt.Errorf("cas: replicator %s: invalid label %q", sp.Name, k)
			}
		}
		list = append(list, &replicator{name: sp.Name, kind: kindMirror, labels: sp.Labels, target: b.loc})
	}
	for _, b := range byName {
		if b.fallback != locInline {
			list = append(list, &replicator{name: fallbackName(b.Name), kind: kindFallback, target: b.loc, source: b.fallback})
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].name < list[j].name })
	now := time.Now().UTC()
	err := s.update(func(tx *bolt.Tx) error {
		root, err := tx.CreateBucketIfNotExists(pendingBucket)
		if err != nil {
			return err
		}
		var gone [][]byte
		err = root.ForEachBucket(func(k []byte) error {
			if !slices.ContainsFunc(list, func(r *replicator) bool { return r.name == string(k) }) {
				gone = append(gone, k)
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, k := range gone {
			if err := root.DeleteBucket(k); err != nil {
				return err
			}
		}
		for _, r := range list {
			r.started, r.wake = now, make(chan struct{}, 1)
			rb, err := root.CreateBucketIfNotExists([]byte(r.name))
			if err != nil {
				return err
			}
			h, err := rb.CreateBucketIfNotExists(pendingByHash)
			if err != nil {
				return err
			}
			if _, err := rb.CreateBucketIfNotExists(pendingByTime); err != nil {
				return err
			}
			r.pending, r.pendingBytes = 0, 0
			err = h.ForEach(func(_, v []byte) error {
				r.pending++
				r.pendingBytes += int64(binary.BigEndian.Uint64(v[8:16]))
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("cas: replicators: %w", err)
	}
	s.replicators = list
	s.anyMirror = slices.ContainsFunc(list, func(r *replicator) bool { return r.kind == kindMirror })
	return nil
}

// fallbackReplicator answers the fallback replicator moving an object on the
// fallback from where it belongs, to: the one of to, else any of from; nil
// when none (the mover moves it then).
func (s *Store) fallbackReplicator(from, to uint8) *replicator {
	var any *replicator
	for _, r := range s.replicators {
		if r.kind != kindFallback || r.source != from {
			continue
		}
		if r.target == to {
			return r
		}
		if any == nil {
			any = r
		}
	}
	return any
}

// pendingDelta is how a commit changed the queues, applied once it is done.
type pendingDelta map[*replicator][2]int64 // objects, bytes

func (d pendingDelta) add(r *replicator, n, bytes int64) {
	v := d[r]
	d[r] = [2]int64{v[0] + n, v[1] + bytes}
}

// apply counts the changes and wakes the replicators with new work.
func (d pendingDelta) apply() {
	for r, v := range d {
		r.mu.Lock()
		r.pending += v[0]
		r.pendingBytes += v[1]
		r.mu.Unlock()
		if v[0] > 0 {
			r.notify()
		}
	}
}

// pendingBuckets answers r's queue in tx.
func pendingBuckets(tx *bolt.Tx, r *replicator) (h, t *bolt.Bucket) {
	rb := tx.Bucket(pendingBucket).Bucket([]byte(r.name))
	if rb == nil {
		return nil, nil
	}
	return rb.Bucket(pendingByHash), rb.Bucket(pendingByTime)
}

// enqueue queues hash for r (again, when it is pending already).
func enqueue(tx *bolt.Tx, d pendingDelta, r *replicator, hash string, stored int64) error {
	h, t := pendingBuckets(tx, r)
	if h == nil {
		return nil
	}
	key := hashKey(hash)
	if v := h.Get(key); v != nil {
		nv := binary.BigEndian.AppendUint32(append([]byte(nil), v[:16]...), binary.BigEndian.Uint32(v[16:])+1)
		return h.Put(key, nv)
	}
	now := uint64(time.Now().UnixNano())
	v := binary.BigEndian.AppendUint64(nil, now)
	v = binary.BigEndian.AppendUint64(v, uint64(stored))
	v = binary.BigEndian.AppendUint32(v, 0)
	if err := h.Put(key, v); err != nil {
		return err
	}
	if err := t.Put(append(binary.BigEndian.AppendUint64(nil, now), key...), nil); err != nil {
		return err
	}
	d.add(r, 1, stored)
	return nil
}

// dequeue removes hash from r's queue; with gen >= 0 only when it was not
// queued again since its generation was gen.
func dequeue(tx *bolt.Tx, d pendingDelta, r *replicator, hash string, gen int64) error {
	h, t := pendingBuckets(tx, r)
	if h == nil {
		return nil
	}
	key := hashKey(hash)
	v := h.Get(key)
	if v == nil || (gen >= 0 && int64(binary.BigEndian.Uint32(v[16:])) != gen) {
		return nil
	}
	if err := t.Delete(append(append([]byte(nil), v[:8]...), key...)); err != nil {
		return err
	}
	d.add(r, -1, -int64(binary.BigEndian.Uint64(v[8:16])))
	return h.Delete(key)
}

// enqueueNew queues a new object, as rec describes it, for the replicators it
// needs: the mirror ones its labels match (but the one targeting where it
// is), the fallback one when it is on a fallback.
func (s *Store) enqueueNew(tx *bolt.Tx, d pendingDelta, hash string, rec record, labels map[string]string) error {
	for _, r := range s.replicators {
		if r.kind == kindMirror && r.target != rec.loc && r.wants(labels) {
			if err := enqueue(tx, d, r, hash, rec.stored); err != nil {
				return err
			}
		}
	}
	if rec.fallback {
		if r := s.fallbackReplicator(rec.loc, s.defaultLoc); r != nil {
			return enqueue(tx, d, r, hash, rec.stored)
		}
	}
	return nil
}

// dequeueAll removes hash from every queue.
func (s *Store) dequeueAll(tx *bolt.Tx, d pendingDelta, hash string) error {
	for _, r := range s.replicators {
		if err := dequeue(tx, d, r, hash, -1); err != nil {
			return err
		}
	}
	return nil
}

// queued is an entry of a replicator's queue.
type queued struct {
	hash string
	gen  int64
}

// oldestPending answers up to n of r's oldest pending objects.
func (s *Store) oldestPending(r *replicator, n int) (out []queued, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		h, t := pendingBuckets(tx, r)
		if h == nil {
			return nil
		}
		c := t.Cursor()
		for k, _ := c.First(); k != nil && len(out) < n; k, _ = c.Next() {
			key := k[8:]
			if v := h.Get(key); v != nil {
				out = append(out, queued{fmt.Sprintf("%x", key), int64(binary.BigEndian.Uint32(v[16:]))})
			}
		}
		return nil
	})
	return out, err
}

// lag answers how long r's oldest pending object waits (0: none).
func (s *Store) lag(r *replicator) time.Duration {
	var oldest int64
	_ = s.db.View(func(tx *bolt.Tx) error {
		if _, t := pendingBuckets(tx, r); t != nil {
			if k, _ := t.Cursor().First(); k != nil {
				oldest = int64(binary.BigEndian.Uint64(k[:8]))
			}
		}
		return nil
	})
	if oldest == 0 {
		return 0
	}
	return max(0, time.Since(time.Unix(0, oldest)))
}

// runReplicators runs the store's replicators until ctx is done.
func (s *Store) runReplicators(ctx context.Context, log *slog.Logger) {
	for _, r := range s.replicators {
		go s.runReplicator(ctx, log.With("replicator", r.name), r)
	}
}

// runReplicator drains r's queue whenever it gets work, until ctx is done; a
// backend that cannot take an object makes it fail until a retry succeeds,
// ReplicateRetryMin later, then twice as long each time, up to
// MovePauseRetry.
func (s *Store) runReplicator(ctx context.Context, log *slog.Logger, r *replicator) {
	for {
		err := s.replicate(ctx, log, r)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			r.mu.Lock()
			delay := time.Until(r.retryAt)
			r.mu.Unlock()
			log.Warn("replication failing", "target", s.locName(r.target), "err", err, "retry_in", delay.Round(time.Second).String())
			t := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		}
	}
}

// replicate works on r's pending objects, oldest first, until none is left
// or a backend cannot take one for now (answered as the error, which makes r
// failing until a later round succeeds).
func (s *Store) replicate(ctx context.Context, log *slog.Logger, r *replicator) error {
	err := s.replicateQueue(ctx, log, r)
	if err != nil && ctx.Err() == nil {
		r.fail(err)
	}
	return err
}

func (s *Store) replicateQueue(ctx context.Context, log *slog.Logger, r *replicator) error {
	for {
		batch, err := s.oldestPending(r, pendingBatch)
		if err != nil || len(batch) == 0 {
			return err
		}
		var done []queued
		var failure error
		for _, q := range batch {
			if err := ctx.Err(); err != nil {
				failure = err
				break
			}
			copied, bytes, removed, err := s.replicateOne(ctx, r, q.hash)
			if err != nil && !errors.Is(err, ErrPermanent) && !errors.Is(err, errBlobMissing) {
				failure = err
				break
			}
			now := time.Now().UTC()
			r.mu.Lock()
			r.processed++
			if err != nil {
				r.failed++
			} else {
				r.copied += copied
				r.copiedBytes += bytes
				r.removed += removed
				r.lastSuccess, r.failingSince, r.retryAt, r.lastErr = now, time.Time{}, time.Time{}, ""
				r.failures = 0
			}
			r.mu.Unlock()
			if err != nil {
				log.Warn("replicate object", "hash", q.hash, "target", s.locName(r.target), "err", err)
			}
			done = append(done, q)
		}
		if len(done) > 0 {
			d := pendingDelta{}
			err := s.batch(func(tx *bolt.Tx) error {
				clear(d)
				for _, q := range done {
					if err := dequeue(tx, d, r, q.hash, q.gen); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				return err
			}
			d.apply()
		}
		if failure != nil {
			return failure
		}
	}
}

// replicateOne does r's work on hash and answers the copies it made (and
// their bytes) and removed.
func (s *Store) replicateOne(ctx context.Context, r *replicator, hash string) (copied, bytes, removed int64, err error) {
	if r.kind == kindFallback {
		return s.replicateFallback(ctx, hash)
	}
	var rec record
	var found bool
	var labels map[string]string
	err = s.db.View(func(tx *bolt.Tx) error {
		if rec, found, err = getRecord(tx, hash); err != nil || !found {
			return err
		}
		labels, err = getLabels(tx, hash)
		return err
	})
	if err != nil || !found {
		return 0, 0, 0, err
	}
	wanted := s.copyWanted(r.target, rec.loc, labels)
	c, have := copyAt(rec.copies, r.target)
	switch {
	case wanted && !have:
		if err := s.addCopy(ctx, hash, rec, r.target); err != nil {
			return 0, 0, 0, err
		}
		return 1, rec.stored, 0, nil
	case !wanted && have:
		return 0, 0, 1, s.removeCopy(hash, c)
	}
	return 0, 0, 0, nil
}

// copyWanted reports whether an object on primary with labels wants a copy on
// loc.
func (s *Store) copyWanted(loc, primary uint8, labels map[string]string) bool {
	if loc == primary || s.backends[loc] == nil || s.backends[loc].Drain {
		return false
	}
	for _, r := range s.replicators {
		if r.target == loc && r.wants(labels) {
			return true
		}
	}
	return false
}

// replicateFallback moves hash, when it is on a fallback, where it belongs.
func (s *Store) replicateFallback(ctx context.Context, hash string) (moved, bytes, removed int64, err error) {
	for range maxMoveSteps {
		p, err := s.misplaced(hash)
		if err != nil || !p.found || !p.rec.fallback {
			return moved, bytes, 0, err
		}
		rec := p.rec
		keepOld := rec.loc != locInline && slices.Contains(p.mirrors, rec.loc)
		switch c, ok := copyAt(p.copies, p.to); {
		case rec.loc == p.to:
			err = s.clearFallback(hash, rec)
		case ok:
			err = s.promote(hash, rec, c, keepOld)
		default:
			err = s.moveObject(ctx, hash, rec, p.to, keepOld)
			if err == nil {
				moved, bytes = 1, rec.stored
			}
		}
		if err != nil {
			return 0, 0, 0, err
		}
	}
	return moved, bytes, 0, nil
}

// ReplicationStatus is the state of a replicator, in its task.
type ReplicationStatus struct {
	Replicator string            `json:"replicator"`
	Kind       string            `json:"kind"`             // mirror or fallback
	Source     string            `json:"source,omitempty"` // fallback: the fallback backend
	Target     string            `json:"target"`
	Labels     map[string]string `json:"labels,omitempty"` // mirror: the objects it copies (none: all)
	Copies     *Usage            `json:"copies,omitempty"` // mirror: the copies on the target
	Pending    Usage             `json:"pending"`          // objects waiting, and their stored bytes
	LagSeconds float64           `json:"lag_seconds"`      // how long the oldest pending object waits
	Copied     Usage             `json:"copied"`           // since start (fallback: objects moved)
	Removed    int64             `json:"removed"`          // copies removed since start
	Failed     int64             `json:"failed"`           // objects skipped after an error since start
	// FailingSince: the target has not taken an object since then; the task's
	// error tells why, RetryAt when it is tried again.
	FailingSince *time.Time `json:"failing_since,omitempty"`
	RetryAt      *time.Time `json:"retry_at,omitempty"`
	LastSuccess  *time.Time `json:"last_success,omitempty"`
}

// replicatorTasks answers the tasks of the replicators.
func (s *Store) replicatorTasks() []TaskStatus {
	s.counts.mu.Lock()
	copiesAt := maps.Clone(s.counts.copiesAt)
	s.counts.mu.Unlock()
	var out []TaskStatus
	for _, r := range s.replicators {
		lag := s.lag(r)
		r.mu.Lock()
		rs := &ReplicationStatus{Replicator: r.name, Kind: r.kind, Target: s.locName(r.target), Labels: r.labels,
			Pending: Usage{r.pending, r.pendingBytes}, LagSeconds: lag.Seconds(),
			Copied: Usage{r.copied, r.copiedBytes}, Removed: r.removed, Failed: r.failed,
			FailingSince: timePtr(r.failingSince), RetryAt: timePtr(r.retryAt), LastSuccess: timePtr(r.lastSuccess)}
		if r.kind == kindFallback {
			rs.Source = s.locName(r.source)
		} else {
			u := copiesAt[r.target]
			rs.Copies = &u
		}
		st := TaskStatus{Name: "replicator", State: replInSync, Detail: r.name, Started: r.started,
			Items: r.processed, Affected: r.copied, Bytes: r.copiedBytes, Failed: r.failed, Replication: rs}
		switch {
		case !r.failingSince.IsZero():
			st.State, st.Error = replFailing, r.lastErr
		case r.pending > 0:
			st.State = replWorking
		}
		r.mu.Unlock()
		out = append(out, st)
	}
	return out
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}
