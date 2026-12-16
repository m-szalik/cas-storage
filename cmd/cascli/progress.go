package main

import (
	"fmt"
	"io"
	"os"
	"time"
)

// progress reports on one terminal line how much was read through it.
type progress struct {
	r           io.Reader
	w           io.Writer
	n           int64
	start, last time.Time
}

// showProgress answers r reporting its progress on w when w is a terminal,
// and the function that ends the report; otherwise r and a no-op.
func showProgress(w io.Writer, r io.Reader) (io.Reader, func()) {
	if !isTerminal(w) {
		return r, func() {}
	}
	now := time.Now()
	p := &progress{r: r, w: w, start: now, last: now} // the first report after a while
	return p, func() {
		p.print()
		_, _ = fmt.Fprintln(p.w)
	}
}

func (p *progress) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.n += int64(n)
	if time.Since(p.last) >= 500*time.Millisecond {
		p.print()
	}
	return n, err
}

func (p *progress) print() {
	elapsed := time.Since(p.start)
	rate := float64(p.n) / max(elapsed.Seconds(), 0.001)
	_, _ = fmt.Fprintf(p.w, "\r%s, %s/s, %s\033[K", humanBytes(p.n), humanBytes(int64(rate)), elapsed.Round(time.Second))
	p.last = time.Now()
}

// isTerminal reports whether w is a terminal.
func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}
