package cas

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
)

// taskOf answers the tasks of s named name.
func taskOf(s *Store, name string) []TaskStatus {
	var out []TaskStatus
	for _, t := range s.tasks.snapshot() {
		if t.Name == name {
			out = append(out, t)
		}
	}
	return out
}

func TestTasks(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	s, _ := Open(t.TempDir())
	defer func() { _ = s.Close() }()
	_, _, _, _ = s.Put(bytes.NewReader(xmlDoc))
	_, _, _, _ = s.Put(strings.NewReader("plain"))
	s.Compress = true
	for range 2 { // a second run replaces the first
		if err := s.CompressExisting(context.Background(), log); err != nil {
			t.Fatal(err)
		}
	}
	c := taskOf(s, "compress-existing")
	if len(c) != 1 || c[0].State != "done" || c[0].Items != 2 || c[0].Total != 2 || c[0].Finished == nil {
		t.Fatalf("compress-existing = %+v", c)
	}

	b, _ := s.NewBackup("")
	if err := b.WriteTo(context.Background(), io.Discard, "ns", true); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b, _ = s.NewBackup("")
	_ = b.WriteTo(ctx, io.Discard, "ns", false)
	bk := taskOf(s, "backup")
	if len(bk) != 1 || bk[0].State != "cancelled" || bk[0].Detail != "full, without blobs" {
		t.Fatalf("backup tasks = %+v", bk)
	}

	// A running task shows in the status and the metrics with its progress.
	k := s.tasks.start("backup", "full", 4)
	k.update(func(st *TaskStatus) { st.Items = 1 })
	st, _ := s.Status("ns", false)
	if n := len(st.Tasks); n != 2 || st.Tasks[1].State != "running" { // the cancelled backup replaced
		t.Fatalf("status tasks = %+v", st.Tasks)
	}
	var out strings.Builder
	(&Auth{Namespaces: map[string]*Store{"ns": s}}).WriteMetrics(&out, "")
	for _, want := range []string{
		`cas_tasks_running{namespace="ns",task="backup"} 1`,
		`cas_tasks_running{namespace="ns",task="compress-existing"} 0`,
		`cas_task_progress_ratio{namespace="ns",task="backup"} 0.25`,
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("metrics lack %q:\n%s", want, out.String())
		}
	}
	k.end(nil)
	if bk := taskOf(s, "backup"); len(bk) != 1 || bk[0].State != "done" {
		t.Fatalf("backup tasks after end = %+v", bk)
	}
}
