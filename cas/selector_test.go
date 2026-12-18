package cas

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestMatchLabels(t *testing.T) {
	video := map[string]string{"kind": "video", "tier": "hot"}
	for _, c := range []struct {
		sel  map[string]string
		want bool
	}{
		{map[string]string{"kind": "video"}, true},
		{map[string]string{"kind": "image"}, false},
		{map[string]string{"kind": ""}, true},
		{map[string]string{"year": ""}, false},
		{map[string]string{"!tier": "hot"}, false},
		{map[string]string{"!tier": "cold"}, true}, // another value
		{map[string]string{"!year": "2020"}, true}, // no such label
		{map[string]string{"!tier": ""}, false},
		{map[string]string{"!year": ""}, true},
		{map[string]string{"kind": "video", "!tier": "cold"}, true},
		{map[string]string{"kind": "video", "!tier": "hot"}, false},
		{map[string]string{"tier": "", "!tier": "hot"}, false},
		{map[string]string{"tier": "", "!tier": "cold"}, true},
	} {
		if got := matchLabels(video, c.sel); got != c.want {
			t.Errorf("matchLabels(%v) = %v, want %v", c.sel, got, c.want)
		}
	}
	if !matchLabels(nil, map[string]string{"!tier": ""}) || matchLabels(nil, map[string]string{"tier": ""}) {
		t.Error("an object without labels")
	}
}

// A rule or a replicator may negate a label ("!key"); keys are checked
// without the "!".
func TestNegatedSelectors(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "ns"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	specs := []BackendSpec{
		{Name: "archive", Type: "mem", Backend: newMemBackend()},
		{Name: "cold", Type: "mem", Backend: newMemBackend()},
		{Name: "remote", Type: "mem", Backend: newMemBackend()},
	}
	for _, bad := range []string{"!", "!!tier", "!-tier", "tier!"} {
		err := s.SetBackends(specs, "", []Rule{{Labels: map[string]string{bad: "x"}, Backend: "archive"}}, nil)
		if err == nil || !strings.Contains(err.Error(), "rule #1: invalid label") {
			t.Errorf("rule %q: %v", bad, err)
		}
		err = s.SetBackends(specs, "", nil, []Replicator{{Name: "r", Labels: map[string]string{bad: ""}, Target: "remote"}})
		if err == nil || !strings.Contains(err.Error(), "replicator r: invalid label") {
			t.Errorf("replicator %q: %v", bad, err)
		}
	}

	var rules []Rule // as the configuration gives them
	if err := yaml.Unmarshal([]byte(`
- labels: {kind: video, "!tier": hot}
  backend: archive
- labels: {"!keep": ""}
  backend: cold
`), &rules); err != nil {
		t.Fatal(err)
	}
	if err := s.SetBackends(specs, "", rules, []Replicator{
		{Name: "offsite", Labels: map[string]string{"!private": "yes"}, Target: "remote"},
	}); err != nil {
		t.Fatal(err)
	}
	s.InlineMaxSize = 64
	for _, c := range []struct {
		labels  map[string]string
		primary string
		mirrors []string
	}{
		{map[string]string{"kind": "video"}, "archive", []string{"remote"}},
		{map[string]string{"kind": "video", "tier": "cold"}, "archive", []string{"remote"}},
		{map[string]string{"kind": "video", "tier": "hot"}, "cold", []string{"remote"}},
		{map[string]string{"kind": "video", "tier": "hot", "keep": "1"}, "inline", []string{"remote"}},
		{map[string]string{"keep": "1", "private": "no"}, "inline", []string{"remote"}},
		{map[string]string{"keep": "1", "private": "yes"}, "inline", nil},
		{nil, "cold", []string{"remote"}},
	} {
		primary, mirrors := s.placement(10, c.labels)
		var names []string
		for _, m := range mirrors {
			names = append(names, s.locName(m))
		}
		if s.locName(primary) != c.primary || !slices.Equal(names, c.mirrors) {
			t.Errorf("placement of %v = %s %v, want %s %v", c.labels, s.locName(primary), names, c.primary, c.mirrors)
		}
	}
}
