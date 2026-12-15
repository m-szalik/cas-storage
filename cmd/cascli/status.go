package main

import (
	"fmt"
	"io"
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
	line("objects", "%d (%s), stored %s", o.Count, humanBytes(o.Bytes), humanBytes(o.StoredBytes))
	line("  inline", "%d (%s)", o.Inline.Count, humanBytes(o.Inline.StoredBytes))
	line("  files", "%d (%s)", o.Files.Count, humanBytes(o.Files.StoredBytes))
	line("  gzip", "%d", o.Gzip)
	line("  labelled", "%d", o.Labelled)
	line("database", "%s", humanBytes(ns.DatabaseBytes))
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
	set := ns.Settings
	line("settings", "compress=%v allow_delete=%v inline_max_size=%s max_upload_size=%s",
		set.Compress, set.AllowDelete, humanBytes(set.InlineMaxSize), humanBytes(set.MaxUploadSize))
	return tw.Flush()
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
