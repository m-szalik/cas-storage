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

// printMetricsSummary writes the request metrics as tables: totals, counts
// by route, method and code, and latency by route.
func printMetricsSummary(w io.Writer, text string) error {
	type reqKey struct{ route, method, code string }
	type lat struct {
		count, sum float64
		buckets    map[float64]float64 // le -> cumulative count
	}
	reqs := map[reqKey]float64{}
	lats := map[string]*lat{}
	var inFlight, maxMinute, maxEver, in, out float64
	for _, s := range parseMetrics(text) {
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
			switch s.name {
			case "cas_http_request_duration_seconds_count":
				l.count = s.value
			case "cas_http_request_duration_seconds_sum":
				l.sum = s.value
			default:
				le, err := strconv.ParseFloat(s.labels["le"], 64)
				if err == nil {
					l.buckets[le] = s.value
				}
			}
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
		avg := time.Duration(l.sum / l.count * float64(time.Second))
		_, _ = fmt.Fprintf(tw, "%s\t%.0f\t%s\t%s\n", r, l.count, avg.Round(time.Microsecond), p95(l.buckets, l.count))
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
