package cas

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Migrations change the on-disk format of store.db from one version of it,
// its schema, to the next. Each one lives in its own file,
// migrate_NNN_<name>.go, and appends itself to migrations in init. The
// schema of a database is the number of the last migration applied to it
// (meta key "schema"; none: 0, every version up to 0.5.0 and the first one
// with migrations). At start a store runs the migrations past its schema, in
// order, then serves; a database of a later schema than this version knows
// (a downgrade) is refused before anything is written.
//
// Before the first migration of a start, store.db is copied to
// store.db.pre-<schema>: the way back to the previous version. The copies go
// at the next start that has nothing to migrate.

// migration converts store.db from schema n-1 to schema n.
type migration struct {
	n    uint32
	name string
	// run does the conversion, in as many transactions as it needs. It must
	// be safe to run again from its start after a crash or an error: the
	// schema becomes n only after it returns nil. It may report its progress
	// in k's Affected and Bytes (Items counts the migrations done).
	run func(ctx context.Context, s *Store, k *task) error
}

// migrations are the steps, migrations[i].n == i+1.
var migrations []migration

// latestSchema is the schema this version writes.
func latestSchema() uint32 { return uint32(len(migrations)) }

var metaSchema = []byte("schema")

// preCopyPrefix starts the names of the copies of store.db taken before
// migrating.
const preCopyPrefix = dbFile + ".pre-"

func schemaOf(meta *bolt.Bucket) uint32 {
	if v := meta.Get(metaSchema); len(v) == 4 {
		return binary.BigEndian.Uint32(v)
	}
	return 0
}

func putSchema(meta *bolt.Bucket, n uint32) error {
	return meta.Put(metaSchema, binary.BigEndian.AppendUint32(nil, n))
}

// checkSchema refuses a database of a later schema than this version knows.
// meta is nil for a new database.
func checkSchema(meta *bolt.Bucket) error {
	if meta == nil {
		return nil
	}
	if n := schemaOf(meta); n > latestSchema() {
		return fmt.Errorf("cas: store.db is at schema %d, this version knows schema %d at most: "+
			"it was written by a later version (downgrade is not supported)", n, latestSchema())
	}
	return nil
}

// prepare makes an opened store ready to serve: it runs the migrations its
// database needs and the conversions from versions before the catalog
// (building the catalog from the blobs, importing label files), shown as
// the task "migrate", then counts the objects.
func (s *Store) prepare(ctx context.Context, log *slog.Logger) (err error) {
	var k *task
	step := func(detail string) *task {
		if k == nil {
			k = s.tasks.start("migrate", detail, 0)
		} else {
			k.update(func(st *TaskStatus) { st.Detail = detail })
		}
		return k
	}
	defer func() {
		if k != nil {
			k.end(err)
		}
	}()
	if !s.opened.Load() {
		if err := s.open(log); err != nil {
			return err
		}
	}
	migrated, err := s.migrate(ctx, log, step)
	if err != nil {
		return err
	}
	if err := s.buildCatalog(ctx, step); err != nil {
		return err
	}
	labels := filepath.Join(s.root, "labels")
	if _, err := os.Stat(labels); err == nil {
		step("import label files")
		if err := s.importLabelFiles(labels); err != nil {
			return err
		}
	}
	if err := s.countObjects(); err != nil {
		return err
	}
	if !migrated {
		s.removePreCopies(log)
	}
	return nil
}

// open opens the store's database, shown as the task "open": bbolt reads
// all of it to find its free pages, which takes long on a slow disk.
func (s *Store) open(log *slog.Logger) error {
	path := filepath.Join(s.root, dbFile)
	var size int64
	if fi, err := os.Stat(path); err == nil {
		size = fi.Size()
	}
	log.Info("opening the database", "path", path, "bytes", size)
	start := time.Now()
	k := s.tasks.start("open", dbFile, 0)
	k.update(func(st *TaskStatus) { st.Bytes = size })
	err := s.openDB(s.root)
	if fi, statErr := os.Stat(path); err == nil && statErr == nil {
		k.update(func(st *TaskStatus) { st.Bytes = fi.Size() }) // a new one has a size now
	}
	k.end(err)
	if err != nil {
		return err
	}
	log.Info("database open", "dur", time.Since(start).String())
	return nil
}

// migrate runs the migrations past the database's schema, one after the
// other, after copying store.db, and reports whether there were any. step
// shows what runs (in the task it answers).
func (s *Store) migrate(ctx context.Context, log *slog.Logger, step func(string) *task) (bool, error) {
	var from uint32
	if err := s.db.View(func(tx *bolt.Tx) error {
		from = schemaOf(tx.Bucket(metaBucket))
		return nil
	}); err != nil {
		return false, err
	}
	latest := latestSchema()
	if from >= latest {
		return false, nil
	}
	log.Info("migrating store.db", "from_schema", from, "to_schema", latest)
	k := step(fmt.Sprintf("copy store.db to %s%d", preCopyPrefix, from))
	k.update(func(st *TaskStatus) { st.Total = int64(latest - from) })
	if err := s.copyDB(fmt.Sprintf("%s%d", preCopyPrefix, from)); err != nil {
		return true, fmt.Errorf("cas: copy store.db before migrating: %w", err)
	}
	for _, m := range migrations[from:] {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		start := time.Now()
		step(fmt.Sprintf("%d/%d: %s", m.n, latest, m.name))
		if err := m.run(ctx, s, k); err != nil {
			return true, fmt.Errorf("cas: migration %d (%s): %w", m.n, m.name, err)
		}
		if err := s.update(func(tx *bolt.Tx) error { return putSchema(tx.Bucket(metaBucket), m.n) }); err != nil {
			return true, fmt.Errorf("cas: migration %d (%s): %w", m.n, m.name, err)
		}
		k.update(func(st *TaskStatus) { st.Items++ })
		log.Info("migration done", "schema", m.n, "name", m.name, "dur", time.Since(start).String())
	}
	return true, nil
}

// copyDB writes a consistent copy of store.db, durably, to name in the
// store's root; an existing copy is kept (it is older, from a start that
// failed to finish its migrations).
func (s *Store) copyDB(name string) error {
	path := filepath.Join(s.root, name)
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	err = s.db.View(func(tx *bolt.Tx) error {
		_, err := tx.WriteTo(f)
		return err
	})
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err == nil {
		err = syncDir(s.root)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

// removePreCopies removes the copies of store.db taken before earlier
// migrations.
func (s *Store) removePreCopies(log *slog.Logger) {
	copies, _ := filepath.Glob(filepath.Join(s.root, preCopyPrefix+"*"))
	for _, p := range copies {
		if err := os.Remove(p); err != nil {
			log.Warn("remove copy of store.db", "path", p, "err", err)
		} else {
			log.Info("copy of store.db from before the migration removed", "path", p)
		}
	}
}
