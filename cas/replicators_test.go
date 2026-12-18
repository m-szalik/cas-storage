package cas

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// replStore opens a store with the backends of specs, default local, and
// the replicators repls.
func replStore(t *testing.T, specs []BackendSpec, repls ...Replicator) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "ns"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetBackends(specs, "", nil, repls); err != nil {
		t.Fatal(err)
	}
	return s
}

func putLabelled(t *testing.T, s *Store, data string, labels map[string]string) string {
	t.Helper()
	h, _, _, err := s.Put(strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if len(labels) > 0 {
		if err := s.ReplaceLabels(h, labels); err != nil {
			t.Fatal(err)
		}
	}
	return h
}

// A target that does not take copies makes its replicator fail (since when,
// why, next retry) and leaves the others working; it recovers by itself.
func TestReplicatorTargetDown(t *testing.T) {
	f, s3 := newFakeS3(t)
	disk := newMemBackend()
	s := replStore(t, []BackendSpec{{Name: "s3", Type: "s3", Backend: s3}, {Name: "disk", Type: "mem", Backend: disk}},
		Replicator{Name: "offsite", Target: "s3"}, Replicator{Name: "onsite", Target: "disk"})
	f.failPut = true
	h1 := putLabelled(t, s, "first", nil)
	h2 := putLabelled(t, s, "second", nil)

	start := time.Now()
	if err := replicateAll(t, s, "offsite"); err == nil {
		t.Fatal("replication to a target that is down succeeded")
	}
	k := replicatorTask(t, s, "offsite")
	r := k.Replication
	if k.State != replFailing || !strings.Contains(k.Error, "SlowDown") || r.Pending.Count != 2 || r.Copied.Count != 0 {
		t.Fatalf("failing replicator = %+v %+v", k, r)
	}
	since := *r.FailingSince
	if since.Before(start.Add(-time.Second)) || r.RetryAt.Sub(since) != ReplicateRetryMin {
		t.Fatalf("failing since %v, retry at %v", since, r.RetryAt)
	}
	// Failing again keeps when it started and waits twice as long.
	time.Sleep(10 * time.Millisecond)
	_ = replicateAll(t, s, "offsite")
	if r := replicatorTask(t, s, "offsite").Replication; !r.FailingSince.Equal(since) || !r.RetryAt.After(since.Add(2*ReplicateRetryMin)) {
		t.Fatalf("second failure: since %v (was %v), retry at %v", r.FailingSince, since, r.RetryAt)
	}

	// The other replicator and the mover are not held up.
	if err := replicateAll(t, s, "onsite"); err != nil {
		t.Fatal(err)
	}
	if k := replicatorTask(t, s, "onsite"); k.State != replInSync || k.Replication.Copied.Count != 2 {
		t.Fatalf("other replicator = %+v %+v", k, k.Replication)
	}
	if err := s.moveAll(context.Background(), slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if mv := taskOf(s, "move-objects"); len(mv) != 1 || mv[0].State != "done" {
		t.Fatalf("move-objects = %+v", mv)
	}

	f.failPut = false
	if err := replicateAll(t, s, "offsite"); err != nil {
		t.Fatal(err)
	}
	k = replicatorTask(t, s, "offsite")
	if r := k.Replication; k.State != replInSync || k.Error != "" || r.FailingSince != nil || r.RetryAt != nil ||
		r.Copied.Count != 2 || r.Copies.Count != 2 || r.LastSuccess == nil {
		t.Fatalf("recovered replicator = %+v %+v", k, r)
	}
	for _, h := range []string{h1, h2} {
		if _, err := s3.Stat(Blob{Hash: h}); err != nil {
			t.Fatalf("copy of %s on s3: %v", h, err)
		}
	}

	// A success starts the waits over.
	f.failPut = true
	putLabelled(t, s, "third", nil)
	_ = replicateAll(t, s, "offsite")
	if r := replicatorTask(t, s, "offsite").Replication; r.RetryAt.Sub(*r.FailingSince) != ReplicateRetryMin {
		t.Fatalf("failing after a success: since %v, retry at %v", r.FailingSince, r.RetryAt)
	}
}

// The worker checks the labels when it copies: an object whose labels stop
// matching while its target is down is dropped from the queue, not copied,
// once the target is back; labelled again, it is copied.
func TestReplicatorLabelRemovedWhileTargetDown(t *testing.T) {
	ctx, log := context.Background(), slog.New(slog.DiscardHandler)
	f, s3 := newFakeS3(t)
	s := replStore(t, []BackendSpec{{Name: "s3", Type: "s3", Backend: s3}},
		Replicator{Name: "videos", Labels: map[string]string{"kind": "video"}, Target: "s3"})
	f.failPut = true
	h := putLabelled(t, s, "a video", map[string]string{"kind": "video"})
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if err := replicateAll(t, s, "videos"); err == nil {
		t.Fatal("replication to a target that is down succeeded")
	}
	_ = s.DeleteLabel(h, "kind")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if p := replicatorTask(t, s, "videos").Replication.Pending.Count; p != 1 {
		t.Fatalf("pending %d after the label was removed, want 1 (still queued)", p)
	}

	f.failPut = false
	if err := replicateAll(t, s, "videos"); err != nil {
		t.Fatal(err)
	}
	r := replicatorTask(t, s, "videos").Replication
	if _, err := s3.Stat(Blob{Hash: h}); err == nil || r.Pending.Count != 0 || r.Copied.Count != 0 ||
		r.Copies.Count != 0 || len(recordOf(t, s, h).copies) != 0 {
		t.Fatalf("object no longer matching copied: %+v, copies %+v", r, recordOf(t, s, h).copies)
	}

	_ = s.SetLabel(h, "kind", "video")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if err := replicateAll(t, s, "videos"); err != nil {
		t.Fatal(err)
	}
	if _, err := s3.Stat(Blob{Hash: h}); err != nil {
		t.Fatalf("object labelled again not copied: %v", err)
	}
}

// Each failure in a row doubles the wait, up to MovePauseRetry.
func TestReplicatorRetryDelay(t *testing.T) {
	want := []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second,
		160 * time.Second, 5 * time.Minute, 5 * time.Minute}
	for i, w := range want {
		if d := retryDelay(i + 1); d != w {
			t.Errorf("after %d failures: %v, want %v", i+1, d, w)
		}
	}
	if d := retryDelay(1000); d != MovePauseRetry {
		t.Errorf("after 1000 failures: %v", d)
	}
}

// The worker retries a failing target by itself.
func TestReplicatorRetries(t *testing.T) {
	old := MovePauseRetry
	MovePauseRetry = 50 * time.Millisecond
	t.Cleanup(func() { MovePauseRetry = old })
	f, s3 := newFakeS3(t)
	s := replStore(t, []BackendSpec{{Name: "s3", Type: "s3", Backend: s3}}, Replicator{Name: "offsite", Target: "s3"})
	f.mu.Lock()
	f.failPut = true
	f.mu.Unlock()
	h := putLabelled(t, s, "retried", nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.RunMover(ctx, slog.New(slog.DiscardHandler), 0)
	waitState(t, s, "offsite", replFailing)
	f.mu.Lock()
	f.failPut = false
	f.mu.Unlock()
	waitState(t, s, "offsite", replInSync)
	if _, err := s3.Stat(Blob{Hash: h}); err != nil {
		t.Fatalf("copy after the retry: %v", err)
	}
}

func waitState(t *testing.T, s *Store, name, state string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		k := replicatorTask(t, s, name)
		if k.State == state {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("replicator %s is %s (%s), want %s", name, k.State, k.Error, state)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Replicators sharing a target share one copy; it stays while one of them
// still wants it.
func TestReplicatorsSharedTarget(t *testing.T) {
	ctx, log := context.Background(), slog.New(slog.DiscardHandler)
	arch := newMemBackend()
	s := replStore(t, []BackendSpec{{Name: "arch", Type: "mem", Backend: arch}},
		Replicator{Name: "videos", Labels: map[string]string{"kind": "video"}, Target: "arch"},
		Replicator{Name: "public", Labels: map[string]string{"pub": ""}, Target: "arch"})
	h := putLabelled(t, s, "a public video", map[string]string{"kind": "video", "pub": "yes"})
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"videos", "public"} {
		if p := replicatorTask(t, s, name).Replication.Pending.Count; p != 1 {
			t.Fatalf("%s pending %d, want 1", name, p)
		}
	}
	if err := replicateAll(t, s, "videos"); err != nil {
		t.Fatal(err)
	}
	if err := replicateAll(t, s, "public"); err != nil {
		t.Fatal(err)
	}
	if v, p := replicatorTask(t, s, "videos").Replication, replicatorTask(t, s, "public").Replication; v.Copied.Count+p.Copied.Count != 1 ||
		v.Copies.Count != 1 || len(recordOf(t, s, h).copies) != 1 {
		t.Fatalf("videos %+v, public %+v, copies %+v", v, p, recordOf(t, s, h).copies)
	}

	_ = s.DeleteLabel(h, "kind")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Stat(Blob{Hash: h}); err != nil {
		t.Fatalf("copy still wanted by public removed: %v", err)
	}
	_ = s.DeleteLabel(h, "pub")
	if err := s.moveAll(ctx, log); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Stat(Blob{Hash: h}); err == nil || len(recordOf(t, s, h).copies) != 0 {
		t.Fatal("copy wanted by no replicator kept")
	}
}

// refusingBackend refuses every blob for good.
type refusingBackend struct{ *memBackend }

func (refusingBackend) Import(string, Blob, time.Time) error {
	return fmt.Errorf("%w: too large", ErrPermanent)
}

// An object the target refuses for good is skipped (counted as failed), not
// retried, and does not make the replicator fail.
func TestReplicatorPermanentRefusal(t *testing.T) {
	s := replStore(t, []BackendSpec{{Name: "picky", Type: "mem", Backend: refusingBackend{newMemBackend()}}},
		Replicator{Name: "picky", Target: "picky"})
	putLabelled(t, s, "refused", nil)
	if err := replicateAll(t, s, "picky"); err != nil {
		t.Fatal(err)
	}
	if k := replicatorTask(t, s, "picky"); k.State != replInSync || k.Failed != 1 || k.Replication.Failed != 1 ||
		k.Replication.Pending.Count != 0 || k.Replication.Copied.Count != 0 {
		t.Fatalf("replicator after a refusal = %+v %+v", k, k.Replication)
	}
}

// The queue: oldest first, its lag, and an object queued again while being
// worked on stays queued.
func TestReplicatorQueue(t *testing.T) {
	s := replStore(t, []BackendSpec{{Name: "m", Type: "mem", Backend: newMemBackend()}}, Replicator{Name: "all", Target: "m"})
	r := replicatorOf(s, "all")
	var hashes []string
	for i := range 3 {
		hashes = append(hashes, putLabelled(t, s, fmt.Sprintf("queued %d", i), nil))
		time.Sleep(20 * time.Millisecond)
	}
	got, err := s.oldestPending(r, 10)
	if err != nil || len(got) != 3 {
		t.Fatalf("oldestPending = %+v, %v", got, err)
	}
	for i, q := range got {
		if q.hash != hashes[i] || q.gen != 0 {
			t.Fatalf("queue[%d] = %+v, want %s first in, first out", i, q, hashes[i])
		}
	}
	if lag := s.lag(r); lag < 40*time.Millisecond {
		t.Fatalf("lag %v, the oldest waits longer", lag)
	}

	// Queued again (generation 1) while the worker holds generation 0.
	d := pendingDelta{}
	err = s.update(func(tx *bolt.Tx) error { return enqueue(tx, d, r, hashes[0], 1) })
	if err != nil {
		t.Fatal(err)
	}
	d.apply()
	err = s.update(func(tx *bolt.Tx) error { return dequeue(tx, d, r, hashes[0], got[0].gen) })
	if err != nil {
		t.Fatal(err)
	}
	d.apply()
	again, _ := s.oldestPending(r, 10)
	if len(again) != 3 || again[0].hash != hashes[0] || again[0].gen != 1 || r.pending != 3 {
		t.Fatalf("after a stale dequeue: %+v, pending %d", again, r.pending)
	}
	// The oldest stays oldest: queuing again does not reset its wait.
	if lag := s.lag(r); lag < 40*time.Millisecond {
		t.Fatalf("lag %v after queuing again", lag)
	}
	if err := replicateAll(t, s, "all"); err != nil {
		t.Fatal(err)
	}
	if left, _ := s.oldestPending(r, 10); len(left) != 0 || r.pending != 0 || r.pendingBytes != 0 || s.lag(r) != 0 {
		t.Fatalf("left %+v, pending %d (%d bytes)", left, r.pending, r.pendingBytes)
	}
}

// A copy is made from another copy when the object's own copy cannot be
// read.
func TestReplicatorCopiesFromCopy(t *testing.T) {
	m1, m2 := newMemBackend(), newMemBackend()
	s := replStore(t, []BackendSpec{{Name: "m1", Type: "mem", Backend: m1}, {Name: "m2", Type: "mem", Backend: m2}},
		Replicator{Name: "first", Target: "m1"}, Replicator{Name: "second", Target: "m2"})
	s.Compress = true
	h, _, _, err := s.Put(bytes.NewReader(xmlDoc))
	if err != nil {
		t.Fatal(err)
	}
	if err := replicateAll(t, s, "first"); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(s.backends[locLocal].Backend.(*FSBackend).path(Blob{Hash: h, Gzip: true})); err != nil {
		t.Fatal(err)
	}
	if err := replicateAll(t, s, "second"); err != nil {
		t.Fatal(err)
	}
	r, _, err := m2.Open(Blob{Hash: h, Gzip: true})
	if err != nil {
		t.Fatalf("copy from the copy: %v", err)
	}
	_ = r.Close()
	if !bytes.Equal(content(t, s, h), xmlDoc) {
		t.Fatal("content read from the copies differs")
	}
}

// A restored object is queued for the replicators its restored labels match,
// in the restore's commit.
func TestReplicatorRestore(t *testing.T) {
	s := replStore(t, []BackendSpec{{Name: "m", Type: "mem", Backend: newMemBackend()}},
		Replicator{Name: "videos", Labels: map[string]string{"kind": "video"}, Target: "m"},
		Replicator{Name: "all", Target: "m"})
	video, other := "a restored video", "restored, no labels"
	hv, ho := sha256Hex(video), sha256Hex(other)
	tarball := archive("manifest.json", `{"format":1,"kind":"full"}`, "objects/"+hv, video, "labels/"+hv+".json", `{"kind":"video"}`,
		"objects/"+ho, other)
	if _, err := s.Restore(context.Background(), bytes.NewReader(tarball), "", false); err != nil {
		t.Fatal(err)
	}
	if v, a := replicatorTask(t, s, "videos").Replication.Pending.Count, replicatorTask(t, s, "all").Replication.Pending.Count; v != 1 || a != 2 {
		t.Fatalf("pending videos %d, all %d; want 1, 2", v, a)
	}
}

// Stopping the worker (shutdown) leaves the queue for the next start.
func TestReplicatorStopKeepsQueue(t *testing.T) {
	_, s3 := newFakeS3(t)
	s := replStore(t, []BackendSpec{{Name: "s3", Type: "s3", Backend: s3}}, Replicator{Name: "offsite", Target: "s3"})
	putLabelled(t, s, "kept for later", nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.replicate(ctx, slog.New(slog.DiscardHandler), replicatorOf(s, "offsite")); !errors.Is(err, context.Canceled) {
		t.Fatalf("replicate after shutdown = %v", err)
	}
	if k := replicatorTask(t, s, "offsite"); k.State != replWorking || k.Replication.Pending.Count != 1 || k.Replication.FailingSince != nil {
		t.Fatalf("after shutdown = %+v %+v", k, k.Replication)
	}
}
