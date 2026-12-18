package cas

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

// Permission is what an API key may do in its namespace.
type Permission string

// Permissions a key can be granted.
const (
	PermRead    Permission = "READ"    // GET/HEAD objects, read labels, search
	PermCreate  Permission = "CREATE"  // PUT objects
	PermDelete  Permission = "DELETE"  // DELETE objects
	PermLabel   Permission = "LABEL"   // set and delete labels
	PermBackup  Permission = "BACKUP"  // read full and incremental backups
	PermStatus  Permission = "STATUS"  // read the namespace's status and metrics
	PermRestore Permission = "RESTORE" // apply a backup (POST /restore)
)

const minKeyLen = 16

var namespaceRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// Config is the YAML configuration: the namespaces and the API keys.
type Config struct {
	// MaxUploadSize caps a PUT /objects body; unset means
	// DefaultMaxUploadSize, 0 no limit.
	MaxUploadSize *ByteSize `yaml:"max_upload_size"`
	// InlineMaxSize: objects up to this size are kept in the catalog
	// database instead of a file; unset means DefaultInlineMaxSize, 0 none.
	InlineMaxSize *ByteSize `yaml:"inline_max_size"`
	// Backends the namespaces may keep object files on, besides "local"
	// (<namespace root>/objects); each namespace in a place of its own.
	Backends map[string]BackendConfig `yaml:"backends"`
	// DefaultBackend is where new objects go; empty means "local".
	DefaultBackend string                     `yaml:"default_backend"`
	Mover          MoverConfig                `yaml:"mover"`
	Namespaces     map[string]NamespaceConfig `yaml:"namespaces"`
	Keys           []KeyConfig                `yaml:"keys"`
}

// BackendConfig describes a backend.
type BackendConfig struct {
	Type string `yaml:"type"` // fs, s3, cas
	// Path (fs) is a directory, e.g. a volume on another disk; namespace ns
	// keeps its files in <path>/<ns>.
	Path string `yaml:"path"`
	// MinFree (fs) is the space to keep free; unset means 1GiB. The mover
	// pauses rather than go below it.
	MinFree *ByteSize `yaml:"min_free"`
	// Drain: no object goes there any more; the mover moves them away.
	Drain bool `yaml:"drain"`
	// Fallback is the backend new objects go to while this one cannot take
	// them; the mover moves them here once it can.
	Fallback string `yaml:"fallback"`

	// S3 (AWS, MinIO, Ceph...): namespace ns keeps its blobs under
	// <prefix><ns>/ in Bucket. The keys come from environment variables.
	Endpoint     string `yaml:"endpoint"` // default https://s3.<region>.amazonaws.com
	Region       string `yaml:"region"`   // default us-east-1
	Bucket       string `yaml:"bucket"`
	Prefix       string `yaml:"prefix"`
	PathStyle    bool   `yaml:"path_style"` // bucket in the path (MinIO, Ceph)
	AccessKeyEnv string `yaml:"access_key_env"`
	SecretKeyEnv string `yaml:"secret_key_env"`

	// cas (another cas-storage server): its URL and the environment variable
	// with an API key of its namespace (READ, CREATE, DELETE; the server must
	// allow deletes). That namespace serves only Namespace, the one local
	// namespace that may use this backend.
	URL                   string `yaml:"url"`
	APIKeyEnv             string `yaml:"api_key_env"`
	Namespace             string `yaml:"namespace"`
	CAFile                string `yaml:"ca_file"`
	InsecureSkipTLSVerify bool   `yaml:"insecure_skip_tls_verify"`
}

// s3Base answers the S3 prefix, ending with "/" unless empty.
func (bc BackendConfig) s3Base() string {
	if bc.Prefix != "" && !strings.HasSuffix(bc.Prefix, "/") {
		return bc.Prefix + "/"
	}
	return bc.Prefix
}

// s3Prefix answers the key prefix of namespace ns on an S3 backend.
func (bc BackendConfig) s3Prefix(ns string) string { return bc.s3Base() + ns + "/" }

// MoverConfig tunes the background moving of objects between backends.
type MoverConfig struct {
	// RateLimit caps the bytes the mover copies per second, all namespaces
	// together; unset means 50MiB, 0 no limit.
	RateLimit *ByteSize `yaml:"rate_limit"`
	// ScanInterval is how often the whole catalog is checked; unset means
	// 24h, 0 only at start.
	ScanInterval *time.Duration `yaml:"scan_interval"`
}

// RuleConfig places the objects carrying every given label (an empty value
// matches any value; a key "!k" matches the objects without the label k, or
// with another value than the one given) on a backend.
type RuleConfig struct {
	Labels  map[string]string `yaml:"labels"`
	Backend string            `yaml:"backend"`
}

// Mover defaults.
const (
	DefaultMoveRateLimit    = 50 << 20
	DefaultMoveScanInterval = 24 * time.Hour
)

// NamespaceConfig describes one namespace (a fully separate store).
type NamespaceConfig struct {
	// Path is the store root; empty means <STORAGE_DIR>/<namespace>.
	Path string `yaml:"path"`
	// MaxUploadSize overrides Config.MaxUploadSize for this namespace.
	MaxUploadSize *ByteSize `yaml:"max_upload_size"`
	// InlineMaxSize overrides Config.InlineMaxSize for this namespace.
	InlineMaxSize *ByteSize `yaml:"inline_max_size"`
	// Backend overrides Config.DefaultBackend for this namespace.
	Backend string `yaml:"backend"`
	// Rules place objects by their labels; the first that matches wins.
	// Objects no rule places stay inline when small enough, else go to the
	// default backend.
	Rules []RuleConfig `yaml:"rules"`
	// Replicators keep a copy of the objects their labels match on their
	// target backend.
	Replicators []ReplicatorConfig `yaml:"replicators"`
}

// ReplicatorConfig is a mirror replicator: the objects carrying every label
// of Labels (an empty value matches any value; "!k" negates as in RuleConfig;
// none: all) get a copy on the backend Target.
type ReplicatorConfig struct {
	Name   string            `yaml:"name"`
	Labels map[string]string `yaml:"labels"`
	Target string            `yaml:"target"`
}

// KeyConfig is one API key, bound to exactly one namespace.
type KeyConfig struct {
	Key         string       `yaml:"key"`
	Namespace   string       `yaml:"namespace"`
	Permissions []Permission `yaml:"permissions"`
}

// Auth resolves API keys to their namespace store and permissions. The zero
// value knows no key, so it denies every request.
type Auth struct {
	// Namespaces holds the open store of every configured namespace.
	Namespaces map[string]*Store
	// MoveScanInterval is how often the mover checks every object (0: only
	// at start); see Store.RunMover.
	MoveScanInterval time.Duration
	keys             map[[sha256.Size]byte]*access
	// prepare finishes a namespace once its store is prepared (Prepare).
	prepare map[string]func() error

	metricsOnce sync.Once
	reqMetrics  *requestMetrics
}

// access is what one API key grants.
type access struct {
	sum       [sha256.Size]byte
	namespace string
	store     *Store
	perms     map[Permission]bool
}

// LoadConfig reads the YAML file at path and opens its namespaces (see
// Config.Open). A missing file returns an error matching fs.ErrNotExist.
func LoadConfig(path, storageDir string, compress bool) (*Auth, error) {
	cfg, err := ReadConfig(path)
	if err != nil {
		return nil, err
	}
	auth, err := cfg.Open(storageDir, compress)
	if err != nil {
		return nil, fmt.Errorf("cas: config %s: %w", path, err)
	}
	return auth, nil
}

// ReadConfig reads the configuration file at path (unknown keys are errors).
func ReadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return Config{}, fmt.Errorf("cas: config %s: %w", path, err)
	}
	if err := noLocalTags(&doc); err != nil {
		return Config{}, fmt.Errorf("cas: config %s: %w", path, err)
	}
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("cas: config %s: %w", path, err)
	}
	return cfg, nil
}

// noLocalTags refuses a YAML tag of its own (!name) anywhere in n: the
// configuration has none, and an unquoted negated label key ({!tier: hot})
// would be read as one, silently giving another selector ({hot: ""}).
func noLocalTags(n *yaml.Node) error {
	if strings.HasPrefix(n.Tag, "!") && !strings.HasPrefix(n.Tag, "!!") {
		return fmt.Errorf("line %d: %s is a YAML tag; quote a label key beginning with ! (\"!key\": value)", n.Line, n.Tag)
	}
	for _, c := range n.Content {
		if err := noLocalTags(c); err != nil {
			return err
		}
	}
	return nil
}

// Open validates the configuration and opens one Store per namespace,
// defaulting a namespace's path to <storageDir>/<name>, ready to serve:
// OpenDeferred, then Prepare.
func (c Config) Open(storageDir string, compress bool) (*Auth, error) {
	auth, err := c.OpenDeferred(storageDir, compress)
	if err != nil {
		return nil, err
	}
	if err := auth.Prepare(context.Background(), slog.Default(), nil); err != nil {
		_ = auth.Close()
		return nil, err
	}
	return auth, nil
}

// OpenDeferred validates the configuration and sets up every namespace,
// quickly, without opening its database; the stores are not ready to serve
// (only their status, with what is being done) until Prepare has opened,
// migrated and counted them.
func (c Config) OpenDeferred(storageDir string, compress bool) (*Auth, error) {
	paths := map[string]string{} // cleaned absolute path -> namespace
	roots := map[string]string{} // namespace -> root
	maxUpload := DefaultMaxUploadSize
	if c.MaxUploadSize != nil {
		maxUpload = *c.MaxUploadSize
	}
	inlineMax := DefaultInlineMaxSize
	if c.InlineMaxSize != nil {
		inlineMax = *c.InlineMaxSize
	}
	if inlineMax > MaxInlineSize {
		return nil, fmt.Errorf("inline_max_size above %d bytes", MaxInlineSize)
	}
	for name, ns := range c.Namespaces {
		if !namespaceRe.MatchString(name) {
			return nil, fmt.Errorf("invalid namespace name %q", name)
		}
		if ns.InlineMaxSize != nil && *ns.InlineMaxSize > MaxInlineSize {
			return nil, fmt.Errorf("namespace %s: inline_max_size above %d bytes", name, MaxInlineSize)
		}
		p := ns.Path
		if p == "" {
			p = filepath.Join(storageDir, name)
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			return nil, fmt.Errorf("namespace %s: path %q: %w", name, p, err)
		}
		if other, ok := paths[abs]; ok {
			return nil, fmt.Errorf("namespaces %s and %s share the path %s", other, name, abs)
		}
		paths[abs] = name
		roots[name] = abs
	}

	// A store owns these entries of its root; another namespace may not sit
	// there.
	for abs, name := range paths {
		for _, reserved := range []string{"objects", "tmp", "labels", labelsDBFile, dbFile} {
			if other, ok := paths[filepath.Join(abs, reserved)]; ok {
				return nil, fmt.Errorf("namespace %s: path inside namespace %s (%s)", other, name, reserved)
			}
		}
	}

	for name, bc := range c.Backends {
		if name == LocalBackend || !namespaceRe.MatchString(name) {
			return nil, fmt.Errorf("invalid backend name %q", name)
		}
		switch bc.Type {
		case "fs":
			if bc.Path == "" {
				return nil, fmt.Errorf("backend %s: path required", name)
			}
			abs, err := filepath.Abs(bc.Path)
			if err != nil {
				return nil, fmt.Errorf("backend %s: path %q: %w", name, bc.Path, err)
			}
			// A backend walks its directory for orphans: it may not hold a
			// namespace's root or another backend, nor sit inside one.
			for ns := range roots {
				dir := filepath.Join(abs, ns)
				for other, root := range roots {
					if within(dir, root) || within(root, dir) {
						return nil, fmt.Errorf("backend %s: %s overlaps namespace %s (%s)", name, dir, other, root)
					}
				}
			}
			for other, oc := range c.Backends {
				if oabs, _ := filepath.Abs(oc.Path); other != name && oc.Type == "fs" && (within(abs, oabs) || within(oabs, abs)) {
					return nil, fmt.Errorf("backends %s and %s overlap", name, other)
				}
			}
		case "s3":
			if bc.Bucket == "" || bc.AccessKeyEnv == "" || bc.SecretKeyEnv == "" {
				return nil, fmt.Errorf("backend %s: bucket, access_key_env and secret_key_env required", name)
			}
			for _, env := range []string{bc.AccessKeyEnv, bc.SecretKeyEnv} {
				if os.Getenv(env) == "" {
					return nil, fmt.Errorf("backend %s: environment variable %s is not set", name, env)
				}
			}
			// A backend walks its prefix for orphans: two may not share keys.
			for other, oc := range c.Backends {
				if other != name && oc.Type == "s3" && oc.Endpoint == bc.Endpoint && oc.Bucket == bc.Bucket &&
					(strings.HasPrefix(oc.s3Base(), bc.s3Base()) || strings.HasPrefix(bc.s3Base(), oc.s3Base())) {
					return nil, fmt.Errorf("backends %s and %s overlap in bucket %s", name, other, bc.Bucket)
				}
			}
		case "cas":
			if bc.URL == "" || bc.APIKeyEnv == "" {
				return nil, fmt.Errorf("backend %s: url and api_key_env required", name)
			}
			if os.Getenv(bc.APIKeyEnv) == "" {
				return nil, fmt.Errorf("backend %s: environment variable %s is not set", name, bc.APIKeyEnv)
			}
			if _, ok := roots[bc.Namespace]; !ok {
				return nil, fmt.Errorf("backend %s: namespace %q (the one using it) is not configured", name, bc.Namespace)
			}
		default:
			return nil, fmt.Errorf("backend %s: unknown type %q", name, bc.Type)
		}
	}
	for name, bc := range c.Backends {
		if bc.Fallback == "" {
			continue
		}
		fb, ok := c.Backends[bc.Fallback]
		switch {
		case bc.Fallback == name:
			return nil, fmt.Errorf("backend %s: fallback to itself", name)
		case bc.Fallback != LocalBackend && !ok:
			return nil, fmt.Errorf("backend %s: fallback %q is not configured", name, bc.Fallback)
		case ok && fb.Drain:
			return nil, fmt.Errorf("backend %s: fallback %q is drained", name, bc.Fallback)
		}
	}
	if c.DefaultBackend != "" && c.DefaultBackend != LocalBackend {
		if _, ok := c.Backends[c.DefaultBackend]; !ok {
			return nil, fmt.Errorf("default_backend %q is not configured", c.DefaultBackend)
		}
	}
	limit := int64(DefaultMoveRateLimit)
	if c.Mover.RateLimit != nil {
		limit = int64(*c.Mover.RateLimit)
	}
	limiter := NewRateLimiter(limit)

	auth := &Auth{Namespaces: map[string]*Store{}, keys: map[[sha256.Size]byte]*access{},
		prepare:          map[string]func() error{},
		MoveScanInterval: DefaultMoveScanInterval}
	if c.Mover.ScanInterval != nil {
		auth.MoveScanInterval = *c.Mover.ScanInterval
	}
	for i, k := range c.Keys {
		if len(k.Key) < minKeyLen {
			return nil, fmt.Errorf("key #%d: shorter than %d characters", i+1, minKeyLen)
		}
		if _, ok := roots[k.Namespace]; !ok {
			return nil, fmt.Errorf("key #%d: unknown namespace %q", i+1, k.Namespace)
		}
		if len(k.Permissions) == 0 {
			return nil, fmt.Errorf("key #%d: no permissions", i+1)
		}
		a := &access{sum: sha256.Sum256([]byte(k.Key)), namespace: k.Namespace, perms: map[Permission]bool{}}
		for _, p := range k.Permissions {
			switch p {
			case PermRead, PermCreate, PermDelete, PermLabel, PermBackup, PermStatus, PermRestore:
				a.perms[p] = true
			default:
				return nil, fmt.Errorf("key #%d: unknown permission %q", i+1, p)
			}
		}
		if _, dup := auth.keys[a.sum]; dup {
			return nil, fmt.Errorf("key #%d: duplicate key", i+1)
		}
		auth.keys[a.sum] = a
	}

	for name, root := range roots {
		blobs, err := NewFSBackend(filepath.Join(root, "objects"))
		if err != nil {
			_ = auth.Close()
			return nil, fmt.Errorf("namespace %s: %w", name, err)
		}
		s, err := newStore(root, blobs)
		if err != nil {
			_ = auth.Close()
			return nil, fmt.Errorf("namespace %s: %w", name, err)
		}
		s.starting.Store(true)
		s.Compress = compress
		s.MaxUploadSize = int64(maxUpload)
		ns := c.Namespaces[name]
		if ns.MaxUploadSize != nil {
			s.MaxUploadSize = int64(*ns.MaxUploadSize)
		}
		s.InlineMaxSize = int64(inlineMax)
		if ns.InlineMaxSize != nil {
			s.InlineMaxSize = int64(*ns.InlineMaxSize)
		}
		s.limiter = limiter
		auth.Namespaces[name] = s
		auth.prepare[name] = func() error { return c.setBackends(s, name, ns) }
	}
	for _, a := range auth.keys {
		a.store = auth.Namespaces[a.namespace]
	}
	return auth, nil
}

// setBackends gives the store of namespace name its backends and rules.
func (c Config) setBackends(s *Store, name string, ns NamespaceConfig) error {
	var specs []BackendSpec
	for bname, bc := range c.Backends {
		if bc.Type == "cas" && bc.Namespace != name {
			continue // a remote namespace serves one namespace only
		}
		sp := BackendSpec{Name: bname, Type: bc.Type, Drain: bc.Drain, Fallback: bc.Fallback}
		switch bc.Type {
		case "fs":
			fsb, err := NewFSBackend(filepath.Join(bc.Path, name))
			if err != nil {
				return fmt.Errorf("backend %s: %w", bname, err)
			}
			sp.Backend, sp.MinFree = fsb, DefaultMinFree
			if bc.MinFree != nil {
				sp.MinFree = int64(*bc.MinFree)
			}
		case "s3":
			s3b, err := NewS3Backend(S3Config{Endpoint: bc.Endpoint, Region: bc.Region, Bucket: bc.Bucket,
				Prefix: bc.s3Prefix(name), PathStyle: bc.PathStyle,
				AccessKey: os.Getenv(bc.AccessKeyEnv), SecretKey: os.Getenv(bc.SecretKeyEnv)})
			if err != nil {
				return fmt.Errorf("backend %s: %w", bname, err)
			}
			sp.Backend = s3b
		case "cas":
			tlsCfg, err := backendTLS(bc.CAFile, bc.InsecureSkipTLSVerify)
			if err != nil {
				return fmt.Errorf("backend %s: %w", bname, err)
			}
			cb, err := NewCASBackend(CASConfig{URL: bc.URL, APIKey: os.Getenv(bc.APIKeyEnv), TLS: tlsCfg})
			if err != nil {
				return fmt.Errorf("backend %s: %w", bname, err)
			}
			sp.Backend = cb
		}
		specs = append(specs, sp)
	}
	def := c.DefaultBackend
	if ns.Backend != "" {
		def = ns.Backend
	}
	rules := make([]Rule, len(ns.Rules))
	for i, r := range ns.Rules {
		rules[i] = Rule(r)
	}
	repls := make([]Replicator, len(ns.Replicators))
	for i, r := range ns.Replicators {
		repls[i] = Replicator(r)
	}
	return s.SetBackends(specs, def, rules, repls)
}

// backendTLS answers the TLS config of a remote backend: the CA file's
// certificates trusted (nil: the system's), or no verification.
func backendTLS(caFile string, insecure bool) (*tls.Config, error) {
	if caFile == "" && !insecure {
		return nil, nil
	}
	cfg := &tls.Config{InsecureSkipVerify: insecure} // #nosec G402 -- asked for, e.g. a port-forward
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no certificate in %s", caFile)
		}
		cfg.RootCAs = pool
	}
	return cfg, nil
}

// within reports whether path is dir or inside it.
func within(path, dir string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// Prepare makes every namespace ready to serve, all at once: opens its
// database (refusing one written by a later version), runs the migrations
// and conversions it needs, counts its objects and
// gives it its backends. ready (when not nil) is called for each namespace
// as it becomes ready. It answers once all are done, with the errors of
// those that failed.
func (a *Auth) Prepare(ctx context.Context, log *slog.Logger, ready func(name string, s *Store)) error {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	for name, s := range a.Namespaces {
		setBackends := a.prepare[name]
		if setBackends == nil {
			continue // prepared already
		}
		wg.Go(func() {
			err := s.prepare(ctx, log.With("namespace", name))
			if err == nil {
				err = setBackends()
			}
			if err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("namespace %s: %w", name, err))
				mu.Unlock()
				return
			}
			s.starting.Store(false)
			if ready != nil {
				ready(name, s)
			}
		})
	}
	wg.Wait()
	clear(a.prepare)
	return errors.Join(errs...)
}

// Close closes the stores of all namespaces.
func (a *Auth) Close() error {
	var errs []error
	for _, s := range a.Namespaces {
		errs = append(errs, s.Close())
	}
	return errors.Join(errs...)
}

// KeyCount is the number of configured API keys.
func (a *Auth) KeyCount() int { return len(a.keys) }

// lookup returns what key grants, or nil for an unknown key.
func (a *Auth) lookup(key string) *access {
	sum := sha256.Sum256([]byte(key))
	acc := a.keys[sum]
	if acc == nil || subtle.ConstantTimeCompare(acc.sum[:], sum[:]) != 1 {
		return nil
	}
	return acc
}
