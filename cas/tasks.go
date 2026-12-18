package cas

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"
)

// TaskStatus is a background task of a store (compress-existing,
// collect-orphans, move-objects), a backup being written or a restore. A store keeps its running
// tasks and, of each name with none running, the last finished run, in
// memory.
type TaskStatus struct {
	Name     string     `json:"name"`
	State    string     `json:"state"` // running, paused, done, failed or cancelled
	Detail   string     `json:"detail,omitempty"`
	Started  time.Time  `json:"started"`
	Finished *time.Time `json:"finished,omitempty"`
	Items    int64      `json:"items"`            // objects processed (backup: written, restore: read)
	Total    int64      `json:"total,omitempty"`  // objects to process, when known
	Affected int64      `json:"affected"`         // objects compressed, removed, moved or (restore) new
	Bytes    int64      `json:"bytes"`            // bytes saved, freed, sent, moved or received; open: the database's size
	Failed   int64      `json:"failed,omitempty"` // objects skipped after an error
	Error    string     `json:"error,omitempty"`  // also why a task is paused or failing
	// Replication is the state of a replicator (task replicator, always
	// listed; states in_sync, working, failing).
	Replication *ReplicationStatus `json:"replication,omitempty"`
}

// tasks are the tasks of a store.
type tasks struct {
	mu   sync.Mutex
	list []*TaskStatus
}

// task is the handle a running task reports through.
type task struct {
	t  *tasks
	st *TaskStatus
}

// start adds a running task, in place of the finished runs of its name.
func (t *tasks) start(name, detail string, total int64) *task {
	st := &TaskStatus{Name: name, State: "running", Detail: detail, Started: time.Now().UTC(), Total: total}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.drop(name, nil)
	t.list = append(t.list, st)
	return &task{t, st}
}

// drop removes the finished runs of name except keep.
func (t *tasks) drop(name string, keep *TaskStatus) {
	var list []*TaskStatus
	for _, st := range t.list {
		if st == keep || st.Finished == nil || st.Name != name {
			list = append(list, st)
		}
	}
	t.list = list
}

// update changes the task's counters.
func (k *task) update(fn func(st *TaskStatus)) {
	k.t.mu.Lock()
	fn(k.st)
	k.t.mu.Unlock()
}

// end marks the task finished and drops the earlier finished runs of its
// name.
func (k *task) end(err error) {
	k.t.mu.Lock()
	defer k.t.mu.Unlock()
	now := time.Now().UTC()
	k.st.Finished = &now
	switch {
	case err == nil:
		k.st.State = "done"
	case errors.Is(err, context.Canceled):
		k.st.State = "cancelled"
	default:
		k.st.State, k.st.Error = "failed", err.Error()
	}
	k.t.drop(k.st.Name, k.st)
}

// snapshot answers a copy of the tasks, in the order they started.
func (t *tasks) snapshot() []TaskStatus {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]TaskStatus, len(t.list))
	for i, st := range t.list {
		out[i] = *st
	}
	return out
}

// taskWriter counts the bytes written through it as the task's.
type taskWriter struct {
	w io.Writer
	k *task
}

func (tw taskWriter) Write(p []byte) (int, error) {
	n, err := tw.w.Write(p)
	tw.k.update(func(st *TaskStatus) { st.Bytes += int64(n) })
	return n, err
}
