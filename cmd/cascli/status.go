package main

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/m-szalik/cas-storage/cas"
)

// printStatus writes st as aligned "name  value" lines.
func printStatus(w io.Writer, url string, st cas.Status) error {
	ns := st.Namespace
	o := ns.Objects
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	line := func(name, format string, args ...any) {
		_, _ = fmt.Fprintf(tw, "%s\t"+format+"\n", append([]any{name}, args...)...)
	}
	line("server", "%s (version %s, up %s)", url, st.Version, (time.Duration(st.UptimeSeconds) * time.Second).String())
	line("namespace", "%s", ns.Namespace)
	if ns.State == "starting" {
		line("state", "starting (migrating and counting its objects; only the status is served)")
		line("database", "%s", databaseLine(ns))
		return printTasks(tw, line, st)
	}
	line("objects", "%d (%s), stored %s", o.Count, humanBytes(o.Bytes), humanBytes(o.StoredBytes))
	line("  inline", "%d (%s)", o.Inline.Count, humanBytes(o.Inline.StoredBytes))
	line("  files", "%d (%s)", o.Files.Count, humanBytes(o.Files.StoredBytes))
	line("  gzip", "%d", o.Gzip)
	line("  labelled", "%d", o.Labelled)
	if o.Mirrors.Count > 0 {
		line("  mirror copies", "%d (%s)", o.Mirrors.Count, humanBytes(o.Mirrors.StoredBytes))
	}
	if o.Fallback > 0 {
		line("  on fallback", "%d", o.Fallback)
	}
	line("database", "%s", databaseLine(ns))
	if ns.ChangeLog.Oldest != nil {
		line("change log", "%d entries since %s", ns.ChangeLog.Entries, ns.ChangeLog.Oldest.UTC().Format(time.RFC3339))
	} else {
		line("change log", "empty")
	}
	if ns.Orphans.LastRun != nil {
		line("orphans", "collected %s: %d removed (%s)", ns.Orphans.LastRun.UTC().Format(time.RFC3339),
			ns.Orphans.Removed, humanBytes(ns.Orphans.FreedBytes))
	} else {
		line("orphans", "not collected since start (clean shutdown)")
	}
	if v := ns.Volume; v != nil {
		line("volume", "%s free of %s", humanBytes(v.FreeBytes), humanBytes(v.TotalBytes))
	}
	for i, b := range ns.Backends {
		name := ""
		if i == 0 {
			name = "backends"
		}
		s := fmt.Sprintf("%-10s %-4s %d files (%s)", b.Name, b.Type, b.Objects.Count, humanBytes(b.Objects.StoredBytes))
		if v := b.Volume; v != nil {
			s += fmt.Sprintf(", %s free of %s", humanBytes(v.FreeBytes), humanBytes(v.TotalBytes))
			if b.MinFree > 0 {
				s += fmt.Sprintf(" (min %s)", humanBytes(b.MinFree))
			}
		}
		if b.Default {
			s += ", default"
		}
		if b.Drain {
			s += ", draining"
		}
		if b.Fallback != "" {
			s += ", fallback " + b.Fallback
		}
		if b.Unavailable {
			s += ", unavailable"
		}
		line(name, "%s", s)
	}
	set := ns.Settings
	line("settings", "compress=%v allow_delete=%v inline_max_size=%s max_upload_size=%s",
		set.Compress, set.AllowDelete, humanBytes(set.InlineMaxSize), humanBytes(set.MaxUploadSize))
	return printTasks(tw, line, st)
}

// printTasks ends the status with its tasks.
func printTasks(tw *tabwriter.Writer, line func(name, format string, args ...any), st cas.Status) error {
	serverNow := st.Started.Add(time.Duration(st.UptimeSeconds) * time.Second) // no clock skew
	name := "tasks"
	if len(st.Namespace.Tasks) == 0 {
		line(name, "none since start")
	}
	for _, t := range st.Namespace.Tasks {
		line(name, "%s", taskLine(t, serverNow))
		name = ""
	}
	return tw.Flush()
}

// databaseLine describes the size of the catalog database and its free
// pages (reused by later writes; the file never shrinks).
func databaseLine(ns cas.NamespaceStatus) string {
	s := humanBytes(ns.DatabaseBytes)
	if ns.DatabaseBytes > 0 && ns.DatabaseFreeBytes > 0 {
		s += fmt.Sprintf(", %s free (%d%%)", humanBytes(ns.DatabaseFreeBytes), ns.DatabaseFreeBytes*100/ns.DatabaseBytes)
	}
	return s
}

// taskLine describes a task: name, state, progress and time.
func taskLine(t cas.TaskStatus, now time.Time) string {
	s := fmt.Sprintf("%-17s  %-9s  ", t.Name, t.State)
	if r := t.Replication; r != nil {
		return s + replicatorLine(r, t.Error)
	}
	switch {
	case t.Name == "open":
		s += humanBytes(t.Bytes) // the database's size
	case t.Name == "migrate":
		// Items/Total: migrations; Affected, Bytes: objects done by the step.
		if t.Total > 0 {
			s += fmt.Sprintf("%d/%d migrations, ", t.Items, t.Total)
		}
		s += fmt.Sprintf("%d objects (%s)", t.Affected, humanBytes(t.Bytes))
	case t.Total > 0:
		s += fmt.Sprintf("%d/%d objects (%d%%)", t.Items, t.Total, min(100, t.Items*100/t.Total))
	default:
		s += fmt.Sprintf("%d objects", t.Items)
	}
	switch t.Name {
	case "open", "migrate":
	case "move-inline":
		s += fmt.Sprintf(", %d moved inline (%s)", t.Affected, humanBytes(t.Bytes))
	case "compress-existing":
		s += fmt.Sprintf(", %d compressed, saved %s", t.Affected, humanBytes(t.Bytes))
	case "collect-orphans":
		s += fmt.Sprintf(", %d removed, freed %s", t.Affected, humanBytes(t.Bytes))
	case "move-objects":
		s += fmt.Sprintf(", %d moved (%s)", t.Affected, humanBytes(t.Bytes))
	case "restore":
		s += fmt.Sprintf(", %d new, %s received", t.Affected, humanBytes(t.Bytes))
	default:
		s += ", " + humanBytes(t.Bytes) + " sent"
	}
	if t.Detail != "" {
		s += ", " + t.Detail
	}
	if t.Finished != nil {
		s += fmt.Sprintf(", took %s, finished %s", t.Finished.Sub(t.Started).Round(time.Second), t.Finished.UTC().Format(time.RFC3339))
	} else {
		s += fmt.Sprintf(", for %s", now.Sub(t.Started).Round(time.Second))
	}
	if t.Failed > 0 {
		s += fmt.Sprintf(", %d failed", t.Failed)
	}
	if t.Error != "" {
		s += ": " + t.Error
	}
	return s
}

// replicatorLine describes a replicator's state, with err, why it fails.
func replicatorLine(r *cas.ReplicationStatus, err string) string {
	s := r.Replicator + ": "
	if r.Kind == "fallback" {
		s += r.Source + " -> " + r.Target
	} else {
		s += "-> " + r.Target
		if len(r.Labels) > 0 {
			labels := make([]string, 0, len(r.Labels))
			for _, k := range sortedKeys(r.Labels) {
				labels = append(labels, k+"="+r.Labels[k])
			}
			s += " (" + strings.Join(labels, ",") + ")"
		}
	}
	s += fmt.Sprintf(", %d pending (%s)", r.Pending.Count, humanBytes(r.Pending.StoredBytes))
	if r.Pending.Count > 0 {
		s += fmt.Sprintf(", lag %s", (time.Duration(r.LagSeconds) * time.Second).String())
	}
	verb := "copied"
	if r.Kind == "fallback" {
		verb = "moved"
	}
	s += fmt.Sprintf(", %d %s (%s)", r.Copied.Count, verb, humanBytes(r.Copied.StoredBytes))
	if r.Removed > 0 {
		s += fmt.Sprintf(", %d removed", r.Removed)
	}
	if r.Copies != nil {
		s += fmt.Sprintf(", %d copies (%s)", r.Copies.Count, humanBytes(r.Copies.StoredBytes))
	}
	if r.Failed > 0 {
		s += fmt.Sprintf(", %d failed", r.Failed)
	}
	if r.FailingSince != nil {
		s += ", failing since " + r.FailingSince.UTC().Format(time.RFC3339)
		if r.RetryAt != nil {
			s += " (retry at " + r.RetryAt.UTC().Format(time.RFC3339) + ")"
		}
		if err != "" {
			s += ": " + err
		}
	}
	return s
}

// humanBytes formats n in IEC units (KiB, MiB, ...).
func humanBytes(n int64) string {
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
