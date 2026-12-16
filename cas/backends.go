package cas

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	bolt "go.etcd.io/bbolt"
)

// A store keeps the files of its objects on backends: "local" (<root>/objects,
// always there) and the ones of the configuration. A catalog record names its
// backend by loc: locInline for an object inside the catalog database,
// locLocal for "local", and an id kept in the database (meta "backends") for
// the others, so renaming or reordering them in the configuration does not
// lose objects. Rules place objects by their labels; the mover (mover.go)
// moves the ones that are not where they belong.

// LocalBackend is the name of the backend every store has: <root>/objects.
const LocalBackend = "local"

// DefaultMinFree is the space a file system backend keeps free by default:
// objects moved there wait (the mover pauses) rather than fill it.
const DefaultMinFree = 1 << 30

var metaBackends = []byte("backends")

// BackendSpec is a backend a store may keep object files on.
type BackendSpec struct {
	Name    string
	Type    string // fs, s3, cas
	Backend Backend
	// Drain: no object is placed there; the mover empties it.
	Drain bool
	// MinFree is the space to keep free, for a backend that can tell its
	// free space (VolumeBackend).
	MinFree int64
}

// Rule places the objects carrying every label of Labels (an empty value
// matches any value) on the backend Backend.
type Rule struct {
	Labels  map[string]string
	Backend string
}

// VolumeBackend is a Backend that can tell the size and free space of its
// volume.
type VolumeBackend interface {
	Volume() (total, free int64, ok bool)
}

// PlainBackend is a Backend that keeps plain blobs only (another
// content-addressed store, which names a blob by the hash of its bytes).
type PlainBackend interface {
	PlainOnly() bool
}

// storeBackend is a backend of a store.
type storeBackend struct {
	BackendSpec
	loc uint8
	m   *backendMetrics
}

// newStoreBackend answers the backend of spec at loc, with its metrics.
func newStoreBackend(spec BackendSpec, loc uint8) *storeBackend {
	b := &storeBackend{BackendSpec: spec, loc: loc, m: newBackendMetrics()}
	if mb, ok := spec.Backend.(meteredBackend); ok {
		mb.setMetrics(b.m)
	}
	return b
}

// plainOnly reports whether b keeps plain blobs only.
func (b *storeBackend) plainOnly() bool {
	p, ok := b.Backend.(PlainBackend)
	return ok && p.PlainOnly()
}

// rule is a Rule with its backend resolved.
type rule struct {
	labels map[string]string
	loc    uint8
}

// SetBackends gives the store its backends besides "local", the one new
// objects go to (defaultName, "" for local) and the placement rules. Call it
// once, after New and before the store is used. It fails when an object is
// on a backend no longer configured.
func (s *Store) SetBackends(specs []BackendSpec, defaultName string, rules []Rule) error {
	ids := map[string]uint8{}
	err := s.update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		if v := meta.Get(metaBackends); v != nil {
			if err := json.Unmarshal(v, &ids); err != nil {
				return fmt.Errorf("cas: backend ids: %w", err)
			}
		}
		used := map[uint8]bool{locInline: true, locLocal: true}
		for _, id := range ids {
			used[id] = true
		}
		changed := false
		for _, sp := range specs {
			if _, ok := ids[sp.Name]; ok {
				continue
			}
			id := uint8(locLocal + 1)
			for used[id] {
				if id == 255 {
					return errors.New("cas: too many backends")
				}
				id++
			}
			ids[sp.Name], used[id], changed = id, true, true
		}
		if !changed {
			return nil
		}
		v, err := json.Marshal(ids)
		if err != nil {
			return err
		}
		return meta.Put(metaBackends, v)
	})
	if err != nil {
		return err
	}

	byName := map[string]*storeBackend{LocalBackend: s.backends[locLocal]}
	for _, sp := range specs {
		if sp.Name == LocalBackend {
			return fmt.Errorf("cas: backend name %q is reserved", LocalBackend)
		}
		b := newStoreBackend(sp, ids[sp.Name])
		s.backends[b.loc] = b
		byName[sp.Name] = b
	}
	// Objects on a backend that is gone from the configuration would be lost.
	s.counts.mu.Lock()
	for name, id := range ids {
		if s.backends[id] == nil && s.counts.byLoc[id].Count > 0 {
			s.counts.mu.Unlock()
			return fmt.Errorf("cas: backend %s holds %d objects but is not configured (keep it, with drain: true, until it is empty)",
				name, s.counts.byLoc[id].Count)
		}
	}
	s.counts.mu.Unlock()

	if defaultName == "" {
		defaultName = LocalBackend
	}
	def, ok := byName[defaultName]
	if !ok {
		return fmt.Errorf("cas: default backend %q is not configured", defaultName)
	}
	if def.Drain {
		return fmt.Errorf("cas: default backend %q is drained", defaultName)
	}
	s.defaultLoc = def.loc
	s.rules = nil
	for i, r := range rules {
		b, ok := byName[r.Backend]
		if !ok {
			return fmt.Errorf("cas: rule #%d: backend %q is not configured", i+1, r.Backend)
		}
		if len(r.Labels) == 0 {
			return fmt.Errorf("cas: rule #%d: no labels", i+1)
		}
		for k, v := range r.Labels {
			if !validLabelKey(k) || (v != "" && !validLabelValue(v)) {
				return fmt.Errorf("cas: rule #%d: invalid label %q", i+1, k)
			}
		}
		s.rules = append(s.rules, rule{labels: r.Labels, loc: b.loc})
	}
	return nil
}

// backend answers the backend of loc (not locInline).
func (s *Store) backend(loc uint8) (*storeBackend, error) {
	b := s.backends[loc]
	if b == nil {
		return nil, fmt.Errorf("cas: no backend #%d", loc)
	}
	return b, nil
}

// placement answers where an object belongs: the backend of the first rule
// its labels match (a drained one does not count), else inline when it is
// small enough, else the default backend.
func (s *Store) placement(size int64, labels map[string]string) uint8 {
	for _, r := range s.rules {
		if !s.backends[r.loc].Drain && matchLabels(labels, r.labels) {
			return r.loc
		}
	}
	if s.InlineMaxSize > 0 && size <= s.InlineMaxSize {
		return locInline
	}
	return s.defaultLoc
}

// matchLabels reports whether labels carry every selector (an empty value
// matches any value).
func matchLabels(labels, sel map[string]string) bool {
	for k, v := range sel {
		got, ok := labels[k]
		if !ok || (v != "" && got != v) {
			return false
		}
	}
	return true
}

// locName names loc for status and logs.
func (s *Store) locName(loc uint8) string {
	if loc == locInline {
		return "inline"
	}
	if b := s.backends[loc]; b != nil {
		return b.Name
	}
	return fmt.Sprintf("#%d", loc)
}

// sortedBackends answers the store's backends, local first, then by name.
func (s *Store) sortedBackends() []*storeBackend {
	out := make([]*storeBackend, 0, len(s.backends))
	for _, b := range s.backends {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool {
		if (out[i].loc == locLocal) != (out[j].loc == locLocal) {
			return out[i].loc == locLocal
		}
		return out[i].Name < out[j].Name
	})
	return out
}
