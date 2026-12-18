# Changelog

All notable changes to `cas-storage`, `cascli`, the Go client package and the
Helm chart are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Negation in the labels of rules and replicators: `"!key": value` matches
  the objects without that label (no `key`, or another value), `"!key": ""`
  those without the label `key`; a rule may have negated labels only. The key
  has to be quoted: a config with an unquoted one (a YAML tag) is refused.

### Changed

- The server listens before the databases open: each namespace opens its
  `store.db` while it starts (the task `open` in `/status`, logs `opening the
  database` and `database open` with its duration), all namespaces side by
  side. Opening reads all of a database, which took minutes for a large one
  on a slow disk with no port open and no log meanwhile. A database of a
  later version now stops the server once it listens, as a failed migration
  does.
- Helm chart: the timing of the probes is set in `probes` (`startup`,
  `readiness`, `liveness`).

## [0.7.0] - 2026-12-17

### Added

- `cascli restore -l key=value` (repeatable), `POST /restore?label=key=value`,
  `client.RestoreLabels`: labels added to every object of the backup, over the
  same keys of its own (those of the backup, or those it has when the backup
  lists none). An older server ignores the parameter. `client.Restore` takes
  options (`...RestoreOption`), `cas.Store.RestoreWithLabels`.
- `info.txt` in every backend of a namespace (its directory, its S3 prefix;
  the local one next to `store.db`), written at each start: YAML with the
  software, version, instance (host name), namespace, database id, backend,
  its roles and the time, under a comment saying what the files are.

### Changed

- `GET /status` answers in constant time: `objects.labelled` is counted at
  start and kept up to date, `change_log.entries` comes from the log's
  sequence, instead of reading every page of both in the catalog with each
  request (on 5 million entries: about 40 ms down to 30 µs).
- Helm chart: `icon` is the project logo.

## [0.6.0] - 2026-12-17

### Added

- Migrations: a version that changes the format of `store.db` brings
  numbered migrations; the database records the last one applied (`meta`
  key `schema`), and at start every later one runs, in order, after a copy
  of `store.db` to `store.db.pre-<schema>` (removed at the next start with
  nothing to migrate). A database of a later schema (a downgrade) is refused
  before anything is written. No migration yet: databases of 0.5.0 are at
  schema 0.
- `/status` and `cascli status`: the state of the namespace (`ready`,
  `starting`), the free pages of `store.db` (`database_free_bytes`; the file
  never shrinks). Metrics `cas_namespace_ready`, `cas_database_free_bytes`.
- Metrics per backend: operations by result and their duration, bytes read
  and written (`cas_backend_operations_total`,
  `cas_backend_operation_duration_seconds`, `cas_backend_read_bytes_total`,
  `cas_backend_written_bytes_total`); fsyncs of file-system backends
  (`cas_backend_fsyncs_total`, `cas_backend_fsync_duration_seconds`); HTTP
  requests and network traffic of `s3` and `cas` backends
  (`cas_backend_http_requests_total`,
  `cas_backend_http_request_duration_seconds`,
  `cas_backend_network_sent_bytes_total`,
  `cas_backend_network_received_bytes_total`). Commits of the catalog
  database: `cas_db_commits_total`, `cas_db_commit_duration_seconds`.
- `cascli metrics` shows a table of the backends and one of the database.
- `cascli put` takes several files (`cascli put *.pdf`); they go over one
  connection, and it prints a `<hash>  <file>` line each.
- Replicators: `replicators` of a namespace (`name`, optional `labels`,
  `target`) keep a copy of the objects they match on their target backend
  (inline ones included, as files); reads use a copy when the object's own
  copy fails. An object's copies are listed in its catalog record.
- Fallback: `fallback` of a backend names where new objects go while it
  cannot take them (errors, `min_free`; 30 s circuit breaker); its replicator
  `fallback:<backend>` moves them to the backend when it is back.
- Each replicator has a persistent queue (bucket `pending`) and its own
  worker; `/status` and `cascli status` always list it as a task
  `replicator` with its state (`in_sync`, `working`, `failing` with since
  when, why and next retry: after 10 s, doubling up to 5 minutes), pending
  objects, lag and work done. Metrics `cas_replicator_*` per replicator, a
  REPLICATOR table in `cascli metrics`.
- `/status` and `cascli status`: mirror copies, objects on a fallback, a
  backend's fallback and whether it is unavailable; list entries carry
  `mirrors` and `fallback`. Metrics `cas_mirror_copies`,
  `cas_mirror_stored_bytes`, `cas_fallback_objects`.

### Changed

- The server listens at once; each namespace gets ready (migrations, the
  catalog built for a store from before it, label files imported, objects
  counted) in the background, shown as the task `migrate`, answering `503`
  with `Retry-After: 10` (but `/status`, `/metrics`) until then. A namespace
  that fails to get ready still stops the server.
- Objects moved inline after `inline_max_size` grew: in the background, as
  the task `move-inline`, and only when the value changed since it last ran
  (it was before the server listened, at every start).
- `GET` and `HEAD /objects/{hash}` answer `503` with `Retry-After: 30`
  (instead of `500`) while the `s3` or `cas` backend holding the object, and
  every copy of it, does not answer (network, timeout, `429`, `5xx`).
  `PUT /objects` and `POST /restore` answer the same while the backend new
  objects go to does not answer and has no `fallback` (or it fails too).
- `cas_backend_objects` counts mirror copies too.
- Downgrade: a record without mirror copies keeps the 0.5.0 format, so an
  older version opens a database without copies (it ignores the fallback
  mark; its mover still moves those objects to the default backend). Once an
  object has copies, an older version refuses to start (`bad catalog
  record`) instead of losing them. The queues of the replicators (bucket
  `pending` of `store.db`) are ignored by it.

### Fixed

- Remote backends (`s3`, `cas`) keep up to 64 idle connections instead of
  Go's default 2: concurrent requests (uploads, the mover, replicators)
  opened a new connection, with its TLS handshake, for about every third
  request.
- The Go client (so `cascli`) and the `cas` backend read the rest of an
  error answer (such as the `404` of a missing object) before closing it:
  built with Go 1.25, as the released binaries and images are, they opened a
  new connection for each such answer.
- Container image build: the Dockerfile uses buildkit's built-in frontend
  instead of pulling `docker/dockerfile` (a `429` from `mirror.gcr.io` failed
  the 0.5.0 image build until it was re-run).

## [0.5.0] - 2026-12-16

### Added

- `POST /restore` applies a backup on the server (new permission `RESTORE`):
  the whole archive is read, its files are flushed with one `syncfs` and
  everything is cataloged in a few large commits, instead of an fsync per
  object. Its progress is the task `restore` in `/status` and
  `cascli status`. A restore that fails or is cancelled before the commits
  leaves nothing behind; sending the backup again is safe.
- `manifest.json` of a backup has an optional `objects` field (about how many
  objects it holds), the total of a restore's progress. `cascli pack` sets it.

### Changed

- **Breaking:** `cascli restore` and `client.Restore` send the backup to
  `POST /restore` instead of applying it through the object and label API,
  so the key needs `RESTORE` and the server must be of this version.
  `client.RestoreWorkers`, `client.RestoreResult` (now `cas.RestoreResult`,
  with `New`) and `cascli restore --workers` are gone.

- **Breaking:** an object is stored with `PUT /objects` instead of
  `POST /objects` (storing the same content twice creates no new object, so
  the operation is idempotent). `POST /objects` is gone (`405`). The Go client,
  `cascli` and the `cas` backend send `PUT`, so they need a server of this
  version.

## [0.4.1] - 2026-12-16

### Fixed

- Container image build: buildkit, the Dockerfile frontend and the Go base
  image are pulled from `mirror.gcr.io`, since Docker Hub refused CI pulls
  (429). The 0.4.0 image and Helm chart were not published because of it;
  0.4.1 has the same code.

## [0.4.0] - 2026-12-16

### Added

- `PUT /objects/{hash}/labels` replaces all labels of an object in one request
  and one commit (permission `LABEL`, body limited to 64 KiB, `{}` removes all
  labels). Client: `ReplaceLabels`.
- `cascli pack <file|dir>... -o seed.tar` builds a full backup archive from
  files on disk without a server; `<file>.labels.json` provides labels.
  `cascli restore` loads it into the key's namespace.
- The backup archive format is documented in the README.
- Metrics `cas_http_requests_in_flight_max_1m` and `cas_http_requests_in_flight_max`
  with the peak number of concurrent requests (last minute and since start).

### Changed

- `cascli restore` sets an object's labels with one request (falls back to one
  request per label on servers without the new route).
- `cascli restore` applies several entries at once (`--workers`, default 4;
  Go client: `client.RestoreWorkers`, default 1), which is much faster for many
  small objects.
- Putting a new object and a label update that changes nothing skip an empty
  database commit (two fsyncs each), which speeds up uploads and restores.
- Chart publishing to ghcr is retried on failure.

## [0.3.0] - 2026-12-16

### Added

- Multiple storage backends with label-based placement rules, draining of a
  backend and a background mover that relocates objects to match the rules.
- S3 backend.
- Remote `cas-storage` backend (store objects on another cas-storage server).
- `GET /list` and object listing in `cascli find`, with label and last-put
  filters and paging.
- Helm chart: extra PVCs for backend volumes.

### Changed

- `cascli find` and `GET /list` show the backend holding each stored file.
- Background tasks keep one run per task.

## [0.2.0] - 2026-12-16

### Added

- `cascli backup` and `cascli restore` can work on a directory (`--dir`).
- Backup progress is shown in `cascli`.
- `GET /status` and `cascli status` list running tasks.
- `task install` installs `cascli` with bash completion.

## [0.1.0] - 2026-12-15

### Added

- Object catalog kept in `store.db`; small objects are stored inline in the
  catalog database.
- Full and incremental backups with a change log, and a backup task.
- `GET /status` and `cascli status`.
- Prometheus metrics at `GET /metrics` (optional `METRICS_ADDR` listener) and
  `cascli metrics`.
- `cascli` contexts with TLS options.
- Container images are built on every push to `master`.

### Changed

- Orphan blobs left by an unclean shutdown are collected at start.
- First start after an upgrade builds the catalog before listening. The Helm
  chart adds a startup probe allowing 15 minutes for it and sets
  `fsGroupChangePolicy: OnRootMismatch` to avoid a recursive chown.

## [0.0.1] - 2026-11-18

### Added

- Content-addressed file store over HTTP, extracted from an internal storage
  service.
- API keys, namespaces and object labels.
- Configurable upload size limit.
- Labels stored in bbolt; directories are synced after creating objects and
  labels.
- `cascli` command line client, OpenAPI descriptor, Dockerfile.
- Helm chart.
- Release workflows: images and chart published to ghcr, `cascli` and
  `cas-storage` archives attached to the GitHub Release.
- MIT license.

[Unreleased]: https://github.com/m-szalik/cas-storage/compare/v0.7.0...HEAD
[0.7.0]: https://github.com/m-szalik/cas-storage/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/m-szalik/cas-storage/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/m-szalik/cas-storage/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/m-szalik/cas-storage/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/m-szalik/cas-storage/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/m-szalik/cas-storage/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/m-szalik/cas-storage/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/m-szalik/cas-storage/compare/v0.0.1...v0.1.0
[0.0.1]: https://github.com/m-szalik/cas-storage/releases/tag/v0.0.1
