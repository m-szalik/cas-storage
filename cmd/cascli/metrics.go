package main

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
)

// sample is one line of the Prometheus text format.
type sample struct {
	name   string
	labels map[string]string
	value  float64
}

// parseMetrics reads the samples of the Prometheus text format, skipping
// comments and lines it cannot read.
func parseMetrics(text string) []sample {
	var out []sample
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		s := sample{labels: map[string]string{}}
		rest := line
		if i := strings.IndexAny(line, "{ "); i >= 0 && line[i] == '{' {
			s.name = line[:i]
			var ok bool
			if rest, ok = parsePromLabels(line[i+1:], s.labels); !ok {
				continue
			}
		} else if i >= 0 {
			s.name, rest = line[:i], line[i:]
		}
		v, err := strconv.ParseFloat(strings.Fields(rest + " x")[0], 64)
		if err != nil {
			continue
		}
		s.value = v
		out = append(out, s)
	}
	return out
}

// parsePromLabels reads `k="v",...}` into m and answers what follows.
func parsePromLabels(s string, m map[string]string) (string, bool) {
	for {
		s = strings.TrimLeft(s, " ,")
		if strings.HasPrefix(s, "}") {
			return s[1:], true
		}
		eq := strings.Index(s, `="`)
		if eq < 0 {
			return "", false
		}
		key := s[:eq]
		s = s[eq+2:]
		var b strings.Builder
		for {
			if s == "" {
				return "", false
			}
			c := s[0]
			s = s[1:]
			if c == '"' {
				break
			}
			if c == '\\' && s != "" {
				c, s = s[0], s[1:]
				if c == 'n' {
					c = '\n'
				}
			}
			b.WriteByte(c)
		}
		m[key] = b.String()
	}
}

// lat is a duration histogram, or the sum of several.
type lat struct {
	count, sum float64
	buckets    map[float64]float64 // le -> cumulative count
}

// add adds a _count, _sum or _bucket sample of a histogram named name.
func (l *lat) add(name string, s sample) {
	switch {
	case strings.HasSuffix(name, "_count"):
		l.count += s.value
	case strings.HasSuffix(name, "_sum"):
		l.sum += s.value
	default:
		if le, err := strconv.ParseFloat(s.labels["le"], 64); err == nil {
			l.buckets[le] += s.value
		}
	}
}

// avgP95 answers the average and the upper bound of the 95th percentile.
func (l *lat) avgP95() (string, string) {
	if l == nil || l.count == 0 {
		return "-", "-"
	}
	return time.Duration(l.sum / l.count * float64(time.Second)).Round(time.Microsecond).String(), p95(l.buckets, l.count)
}

// backendSummary sums a backend's metrics.
type backendSummary struct {
	typ                                  string
	ops, errors, read, written           float64
	fsyncs, requests, failed, sent, recv float64
	opLat, fsyncLat                      *lat
}

// printMetricsSummary writes the request metrics as tables: totals, counts
// by route, method and code, and latency by route; then the backends and
// the catalog database.
func printMetricsSummary(w io.Writer, text string) error {
	type reqKey struct{ route, method, code string }
	reqs := map[reqKey]float64{}
	lats := map[string]*lat{}
	backends := map[string]*backendSummary{}
	type replKey struct{ ns, name string }
	repls := map[replKey]map[string]float64{} // metric (without cas_replicator_) -> value
	replTargets := map[replKey]string{}
	db := &lat{buckets: map[float64]float64{}}
	var inFlight, maxMinute, maxEver, in, out float64
	for _, s := range parseMetrics(text) {
		var b *backendSummary
		if strings.HasPrefix(s.name, "cas_backend_") && s.labels["backend"] != "" && s.labels["type"] != "" {
			b = backends[s.labels["backend"]]
			if b == nil {
				b = &backendSummary{typ: s.labels["type"], opLat: &lat{buckets: map[float64]float64{}}, fsyncLat: &lat{buckets: map[float64]float64{}}}
				backends[s.labels["backend"]] = b
			}
		}
		switch base := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(s.name, "_bucket"), "_count"), "_sum"); {
		case b != nil && s.name == "cas_backend_operations_total":
			b.ops += s.value
			if s.labels["result"] == "error" {
				b.errors += s.value
			}
		case b != nil && base == "cas_backend_operation_duration_seconds":
			b.opLat.add(s.name, s)
		case b != nil && s.name == "cas_backend_read_bytes_total":
			b.read += s.value
		case b != nil && s.name == "cas_backend_written_bytes_total":
			b.written += s.value
		case b != nil && s.name == "cas_backend_fsyncs_total":
			b.fsyncs += s.value
		case b != nil && base == "cas_backend_fsync_duration_seconds":
			b.fsyncLat.add(s.name, s)
		case b != nil && s.name == "cas_backend_http_requests_total":
			b.requests += s.value
			if code := s.labels["code"]; code == "error" || code >= "500" {
				b.failed += s.value
			}
		case b != nil && s.name == "cas_backend_network_sent_bytes_total":
			b.sent += s.value
		case b != nil && s.name == "cas_backend_network_received_bytes_total":
			b.recv += s.value
		case base == "cas_db_commit_duration_seconds":
			db.add(s.name, s)
		}
		if strings.HasPrefix(s.name, "cas_replicator_") && s.labels["replicator"] != "" {
			k := replKey{s.labels["namespace"], s.labels["replicator"]}
			if repls[k] == nil {
				repls[k] = map[string]float64{}
			}
			repls[k][strings.TrimPrefix(s.name, "cas_replicator_")] = s.value
			replTargets[k] = s.labels["target"]
		}
		switch s.name {
		case "cas_http_requests_in_flight":
			inFlight = s.value
		case "cas_http_requests_in_flight_max_1m":
			maxMinute = s.value
		case "cas_http_requests_in_flight_max":
			maxEver = s.value
		case "cas_http_request_bytes_total":
			in += s.value
		case "cas_http_response_bytes_total":
			out += s.value
		case "cas_http_requests_total":
			reqs[reqKey{s.labels["route"], s.labels["method"], s.labels["code"]}] += s.value
		case "cas_http_request_duration_seconds_count", "cas_http_request_duration_seconds_sum", "cas_http_request_duration_seconds_bucket":
			route := s.labels["route"]
			l := lats[route]
			if l == nil {
				l = &lat{buckets: map[float64]float64{}}
				lats[route] = l
			}
			l.add(s.name, s)
		}
	}

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintf(tw, "in flight\t%.0f (max %.0f in the last minute, %.0f since start)\nreceived\t%s\nsent\t%s\n\n",
		inFlight, maxMinute, maxEver, humanBytes(int64(in)), humanBytes(int64(out)))
	keys := make([]reqKey, 0, len(reqs))
	for k := range reqs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		return a.route+" "+a.method+" "+a.code < b.route+" "+b.method+" "+b.code
	})
	_, _ = fmt.Fprintln(tw, "ROUTE\tMETHOD\tCODE\tCOUNT")
	for _, k := range keys {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%.0f\n", k.route, k.method, k.code, reqs[k])
	}
	_, _ = fmt.Fprintln(tw, "\nROUTE\tREQUESTS\tAVG\tP95 <=")
	routes := make([]string, 0, len(lats))
	for r := range lats {
		routes = append(routes, r)
	}
	sort.Strings(routes)
	for _, r := range routes {
		l := lats[r]
		if l.count == 0 {
			continue
		}
		avg, p := l.avgP95()
		_, _ = fmt.Fprintf(tw, "%s\t%.0f\t%s\t%s\n", r, l.count, avg, p)
	}
	if len(backends) > 0 {
		_, _ = fmt.Fprintln(tw, "\nBACKEND\tTYPE\tOPS\tERRORS\tAVG\tP95 <=\tREAD\tWRITTEN\tFSYNCS\tFSYNC AVG\tREQUESTS\tFAILED\tSENT\tRECEIVED")
		names := make([]string, 0, len(backends))
		for n := range backends {
			names = append(names, n)
		}
		sort.Strings(names)
		for _, n := range names {
			b := backends[n]
			avg, p := b.opLat.avgP95()
			fsyncs, fsyncAvg := "-", "-"
			if b.typ == "fs" {
				fsyncs = fmt.Sprintf("%.0f", b.fsyncs)
				fsyncAvg, _ = b.fsyncLat.avgP95()
			}
			requests, failed, sent, recv := "-", "-", "-", "-"
			if b.typ != "fs" {
				requests, failed = fmt.Sprintf("%.0f", b.requests), fmt.Sprintf("%.0f", b.failed)
				sent, recv = humanBytes(int64(b.sent)), humanBytes(int64(b.recv))
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%.0f\t%.0f\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", n, b.typ, b.ops, b.errors, avg, p,
				humanBytes(int64(b.read)), humanBytes(int64(b.written)), fsyncs, fsyncAvg, requests, failed, sent, recv)
		}
	}
	if len(repls) > 0 {
		_, _ = fmt.Fprintln(tw, "\nNAMESPACE\tREPLICATOR\tTARGET\tSTATE\tPENDING\tPENDING BYTES\tLAG\tCOPIED\tCOPIED BYTES\tREMOVED\tFAILED")
		keys := make([]replKey, 0, len(repls))
		for k := range repls {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			return keys[i].ns+" "+keys[i].name < keys[j].ns+" "+keys[j].name
		})
		for _, k := range keys {
			m := repls[k]
			state := "failing"
			switch {
			case m["up"] == 0:
			case m["pending_objects"] > 0:
				state = "working"
			default:
				state = "in_sync"
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%.0f\t%s\t%s\t%.0f\t%s\t%.0f\t%.0f\n", k.ns, k.name, replTargets[k], state,
				m["pending_objects"], humanBytes(int64(m["pending_bytes"])), (time.Duration(m["lag_seconds"]) * time.Second).String(),
				m["copied_total"], humanBytes(int64(m["copied_bytes_total"])), m["removed_total"], m["failures_total"])
		}
	}
	if db.count > 0 {
		avg, p := db.avgP95()
		_, _ = fmt.Fprintf(tw, "\nDATABASE\tCOMMITS\tAVG\tP95 <=\ncatalog\t%.0f\t%s\t%s\n", db.count, avg, p)
	}
	return tw.Flush()
}

// p95 answers the upper bound of the histogram bucket holding the 95th
// percentile.
func p95(buckets map[float64]float64, count float64) string {
	les := make([]float64, 0, len(buckets))
	for le := range buckets {
		les = append(les, le)
	}
	sort.Float64s(les)
	for _, le := range les {
		if buckets[le] >= 0.95*count {
			if math.IsInf(le, 1) {
				return "+Inf"
			}
			return time.Duration(le * float64(time.Second)).String()
		}
	}
	return "-"
}
