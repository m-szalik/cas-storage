package cas

import (
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestList(t *testing.T) {
	s, _ := Open(t.TempDir())
	defer func() { _ = s.Close() }()
	s.InlineMaxSize = 16
	var all []string
	for i := range 7 {
		h, _, _, _ := s.Put(strings.NewReader(fmt.Sprintf("object %d %s", i, strings.Repeat("x", i*4))))
		all = append(all, h)
		if i%2 == 0 {
			_ = s.SetLabel(h, "even", "yes")
		}
	}
	slices.Sort(all)

	// list pages through every object with o.
	list := func(o ListOptions) (hashes []string, entries []ObjectEntry) {
		t.Helper()
		for {
			page, err := s.List(o)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range page.Objects {
				hashes = append(hashes, e.Hash)
				entries = append(entries, e)
			}
			if page.Next == "" {
				return hashes, entries
			}
			o.After = page.Next
		}
	}
	if got, _ := list(ListOptions{Limit: 2}); !slices.Equal(got, all) {
		t.Fatalf("list = %v, want %v", got, all)
	}
	got, entries := list(ListOptions{Labels: map[string]string{"even": ""}, Limit: 3})
	if len(got) != 4 || !slices.IsSorted(got) {
		t.Fatalf("list even = %v", got)
	}
	var inline, file bool
	for _, e := range entries {
		inline = inline || e.Storage == "inline"
		file = file || (e.Storage == "file" && e.Backend == LocalBackend)
		if e.Labels["even"] != "yes" || e.Size == 0 || e.StoredSize == 0 || e.LastPut.IsZero() {
			t.Fatalf("entry = %+v", e)
		}
	}
	if !inline || !file {
		t.Fatalf("entries are not both inline and file: %+v", entries)
	}
	if got, _ := list(ListOptions{UnusedBefore: time.Now().Add(-time.Hour)}); len(got) != 0 {
		t.Fatalf("unused before an hour ago = %v", got)
	}
	if got, _ := list(ListOptions{UnusedBefore: time.Now().Add(time.Hour), After: all[4]}); !slices.Equal(got, all[5:]) {
		t.Fatalf("after %s = %v", all[4], got)
	}
	if _, err := s.List(ListOptions{Labels: map[string]string{"bad key": ""}}); err == nil {
		t.Fatal("invalid label listed")
	}

	h := withTestKey(Handler(testAuth(s), slog.New(slog.DiscardHandler), false))
	for query, want := range map[string]int{
		"/list?limit=1":                    http.StatusOK,
		"/list?limit=0":                    http.StatusBadRequest,
		"/list?limit=10001":                http.StatusBadRequest,
		"/list?after=nothash":              http.StatusBadRequest,
		"/list?unused_before=yesterday":    http.StatusBadRequest,
		"/list?label=k=v&label=k=w":        http.StatusBadRequest,
		"/list?label=even&after=" + all[0]: http.StatusOK,
	} {
		if code, body := call(t, h, http.MethodGet, query, ""); code != want {
			t.Errorf("%s = %d %s, want %d", query, code, body, want)
		}
	}
}
