package cas

import (
	"bytes"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/m-szalik/goutils"
	bolt "go.etcd.io/bbolt"
	"gopkg.in/yaml.v3"
)

// InfoFile is the file every backend of a namespace keeps in its directory
// (or S3 prefix), for a person who finds the files there: whose they are and
// what they are for. The local backend keeps it next to store.db. A cas
// backend keeps none: it stores objects only.
const InfoFile = "info.txt"

const infoHeader = `# This is storage of cas-storage (Content-Addressable Storage),
# https://github.com/m-szalik/cas-storage
#
# Objects are files named by the SHA-256 of their content, cataloged in the
# database of the server. Do not add, change or remove files here.
`

// backendInfo is the content of InfoFile, after infoHeader.
type backendInfo struct {
	Software   string    `yaml:"software"`
	Version    string    `yaml:"version"`
	Instance   string    `yaml:"instance"`
	Namespace  string    `yaml:"namespace"`
	DatabaseID string    `yaml:"database_id"`
	Backend    string    `yaml:"backend"`
	Type       string    `yaml:"type"`
	Roles      []string  `yaml:"roles"`
	Written    time.Time `yaml:"written"`
}

// infoWriter is a backend that keeps InfoFile.
type infoWriter interface {
	WriteInfo(data []byte) error
}

// WriteInfo writes InfoFile of every backend, over the one there: for
// namespace on the instance (the host name). A backend it cannot write to
// gets a warning in log; WriteInfo goes on with the next one.
func (s *Store) WriteInfo(namespace, instance string, log *slog.Logger) {
	var id string
	_ = s.db.View(func(tx *bolt.Tx) error {
		id = string(tx.Bucket(metaBucket).Get(metaID))
		return nil
	})
	for _, loc := range slices.Sorted(maps.Keys(s.backends)) {
		back := s.backends[loc]
		w, ok := back.Backend.(infoWriter)
		if loc == locLocal {
			w, ok = infoDir(s.root), true
		}
		if !ok {
			continue
		}
		var buf bytes.Buffer
		buf.WriteString(infoHeader + "\n")
		enc := yaml.NewEncoder(&buf)
		enc.SetIndent(2)
		err := enc.Encode(backendInfo{
			Software: "cas-storage", Version: Version, Instance: instance, Namespace: namespace,
			DatabaseID: id, Backend: back.Name, Type: back.Type, Roles: s.roles(back), Written: time.Now().UTC().Truncate(time.Second),
		})
		if err == nil {
			err = w.WriteInfo(buf.Bytes())
		}
		if err != nil {
			log.Warn("write "+InfoFile, "backend", back.Name, "err", err)
		}
	}
}

// roles answers what back is for in the store.
func (s *Store) roles(back *storeBackend) []string {
	roles := []string{}
	if back.loc == s.defaultLoc {
		roles = append(roles, "default")
	}
	for _, r := range s.rules {
		if r.loc == back.loc {
			roles = append(roles, "rule "+fmtLabels(r.labels))
		}
	}
	for _, loc := range slices.Sorted(maps.Keys(s.backends)) {
		if b := s.backends[loc]; b.fallback == back.loc && b.fallback != locInline {
			roles = append(roles, "fallback of "+b.Name)
		}
	}
	for _, r := range s.replicators {
		if r.kind == kindMirror && r.target == back.loc {
			roles = append(roles, "mirror of replicator "+r.name)
		}
	}
	if back.Drain {
		roles = append(roles, "drain")
	}
	return roles
}

// fmtLabels writes labels as k=v,k2 in key order (a key alone: any value).
func fmtLabels(labels map[string]string) string {
	parts := make([]string, 0, len(labels))
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		if v := labels[k]; v != "" {
			k += "=" + v
		}
		parts = append(parts, k)
	}
	return strings.Join(parts, ",")
}

// infoDir writes InfoFile in a directory.
type infoDir string

func (d infoDir) WriteInfo(data []byte) error {
	f, err := os.CreateTemp(string(d), InfoFile+".*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(f.Name(), 0o644)
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(string(d), InfoFile))
}

func (f *FSBackend) WriteInfo(data []byte) error { return infoDir(f.dir).WriteInfo(data) }

func (s *S3Backend) WriteInfo(data []byte) error {
	h := http.Header{"Content-Type": {"text/plain; charset=utf-8"}}
	resp, err := s.do(http.MethodPut, s.cfg.Prefix+InfoFile, nil, bytes.NewReader(data), int64(len(data)), h)
	if err != nil {
		return fmt.Errorf("cas: s3 put: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return s3Error("put "+InfoFile, resp)
	}
	goutils.CloseQuietly(resp.Body)
	return nil
}
