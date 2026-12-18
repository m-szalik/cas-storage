<p align="center"><img src="docs/logo.svg" alt="cas-storage logo" width="128"></p>

# CAS: Content-Addressable Storage

[![publish](https://github.com/m-szalik/cas-storage/actions/workflows/publish.yml/badge.svg?branch=master)](https://github.com/m-szalik/cas-storage/actions/workflows/publish.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/m-szalik/cas-storage/badges/coverage.json)](https://github.com/m-szalik/cas-storage/actions/workflows/publish.yml?query=branch%3Amaster)
[![Release](https://img.shields.io/github/v/release/m-szalik/cas-storage)](https://github.com/m-szalik/cas-storage/releases/latest)
[![Go](https://img.shields.io/github/go-mod/go-version/m-szalik/cas-storage)](go.mod)
[![Go Reference](https://pkg.go.dev/badge/github.com/m-szalik/cas-storage/client.svg)](https://pkg.go.dev/github.com/m-szalik/cas-storage/client)
[![Image](https://img.shields.io/badge/image-ghcr.io-2496ED?logo=docker&logoColor=white)](https://github.com/m-szalik/cas-storage/pkgs/container/cas-storage)
[![Helm chart](https://img.shields.io/badge/helm%20chart-ghcr.io-0F1689?logo=helm&logoColor=white)](https://github.com/m-szalik/cas-storage/pkgs/container/charts%2Fcas-storage)
[![License](https://img.shields.io/github/license/m-szalik/cas-storage)](LICENSE)

A small, immutable, content-addressed file store over HTTP. The id of an
object is the SHA-256 of its content, so storing the same bytes twice keeps
one copy. Objects live in a local directory (e.g. a Kubernetes volume), split
into namespaces reached with API keys; apart from simple `key=value` labels,
the metadata about what an object means belongs to the caller.

## Install

Each of these takes the latest release. The server needs a config with at
least one API key (see [Configuration](#configuration)); the commands make one
with a random key in `$KEY`.

### Server in Docker

```sh
mkdir -p cas-storage/data && cd cas-storage
KEY=$(openssl rand -hex 24)
cat > config.yaml <<EOF
namespaces:
  docs: {}
keys:
  - key: "$KEY"
    namespace: docs
    permissions: [READ, CREATE, LABEL, STATUS]
EOF
docker run -d --name cas-storage -p 8080:8080 --user "$(id -u):$(id -g)" \
  -v "$PWD/config.yaml:/etc/cas-storage/config.yaml:ro" -v "$PWD/data:/data" \
  ghcr.io/m-szalik/cas-storage:latest
```

### Server on Kubernetes (Helm)

```sh
KEY=$(openssl rand -hex 24)
cat > my-values.yaml <<EOF
config:
  namespaces:
    docs: {}
  keys:
    - key: "$KEY"
      namespace: docs
      permissions: [READ, CREATE, LABEL, STATUS]
EOF
helm upgrade --install cas-storage oci://ghcr.io/m-szalik/charts/cas-storage \
  -n storage --create-namespace -f my-values.yaml
kubectl -n storage port-forward svc/cas-storage 8080:8080 &
```

See [Helm chart](#helm-chart) for persistence, backends and the other values.

### Server binary (Linux)

```sh
VER=$(curl -fsSLI -o /dev/null -w '%{url_effective}' https://github.com/m-szalik/cas-storage/releases/latest | sed 's|.*/v||')
ARCH=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
curl -fsSL "https://github.com/m-szalik/cas-storage/releases/download/v$VER/cas-storage_${VER}_linux_${ARCH}.tar.gz" \
  | tar -xzO "cas-storage_${VER}_linux_${ARCH}/cas-storage" > /tmp/cas-storage
sudo install /tmp/cas-storage /usr/local/bin/
STORAGE_CONFIG=config.yaml STORAGE_DIR=data cas-storage   # config.yaml as in Docker above
```

### `cascli` (Linux, macOS)

```sh
VER=$(curl -fsSLI -o /dev/null -w '%{url_effective}' https://github.com/m-szalik/cas-storage/releases/latest | sed 's|.*/v||')
OS=$(uname -s | tr '[:upper:]' '[:lower:]'); ARCH=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
mkdir -p ~/.local/bin
curl -fsSL "https://github.com/m-szalik/cas-storage/releases/download/v$VER/cascli_${VER}_${OS}_${ARCH}.tar.gz" \
  | tar -xzO "cascli_${VER}_${OS}_${ARCH}/cascli" > ~/.local/bin/cascli && chmod +x ~/.local/bin/cascli
cascli --version
```

On Windows, take `cascli_<version>_windows_amd64.zip` from the
[latest release](https://github.com/m-szalik/cas-storage/releases/latest), or
`go install github.com/m-szalik/cas-storage/cmd/cascli@latest`. Every archive
is listed with its SHA-256 in the release's `sha256sums.txt`.

### First steps

```sh
echo "$KEY" | cascli config set-context local --url http://localhost:8080 --api-key-stdin
cascli config use-context local
echo "hello" | cascli put -
cascli status
```

## API

The full description is the OpenAPI 3.1 document
[`api/openapi.yaml`](api/openapi.yaml); a test keeps it in line with the
routes.

Every request except `GET /healthz` needs an API key, sent as
`X-API-Key: <key>` or `Authorization: Bearer <key>`. A key belongs to one
namespace and carries permissions (see [Configuration](#configuration));
a missing or unknown key gets `401` (with `WWW-Authenticate: Bearer`), a key
without the route's permission gets `403`. While the key's namespace starts
(see [Start, upgrades and migrations](#start-upgrades-and-migrations)) every
route but `/status` and `/metrics` answers `503` with `Retry-After: 10`. All
other responses are as before; every route works on the key's namespace
only.

| Method | Path | Permission | Result |
|---|---|---|---|
| `PUT` | `/objects` | `CREATE` | stores the request body; `201` new / `200` already present; JSON `{"hash","size","existed"}`, `Location: /objects/<hash>`; `413` over the namespace's `max_upload_size`; `503` with `Retry-After: 30` while the backend new objects go to does not answer and has no `fallback` |
| `GET` | `/objects/{hash}` | `READ` | streams the object (Range and conditional requests supported); `404` if absent; `503` with `Retry-After: 30` while the backend holding it (and every copy) does not answer |
| `HEAD` | `/objects/{hash}` | `READ` | existence and size; `503` as `GET` |
| `DELETE` | `/objects/{hash}?unused_before=<RFC 3339>` | `DELETE` | only with `STORAGE_ALLOW_DELETE=true`: removes the object (and its labels) unless it was put at or after that time; `200 {"size","deleted"}`, `404` if absent |
| `GET` | `/objects/{hash}/labels` | `READ` | `200 {"key":"value",...}` (`{}` when none); `404` if absent |
| `PUT` | `/objects/{hash}/labels` | `LABEL` | replaces all the labels with the JSON body `{"key":"value",...}` (`{}` removes them) in one commit; `204`; `404` if absent |
| `PUT` | `/objects/{hash}/labels/{key}` | `LABEL` | sets the label; the body is the value (raw text); `204`; `404` if absent |
| `DELETE` | `/objects/{hash}/labels/{key}` | `LABEL` | removes the label; `204` (also when it was not set); `404` if absent |
| `GET` | `/objects?label=k=v&label=k2` | `READ` | `200 {"hashes":[...]}`, sorted: objects carrying every given label (`label=k` matches any value); at least one `label` required |
| `GET` | `/list?label=..&unused_before=..&after=<hash>&limit=1000` | `READ` | `200 {"objects":[...],"next":"<hash>"}`: a page of objects in hash order with their metadata (size, stored size, inline or file and its backend, gzip, last put, labels), all or filtered by labels and last put; pass `next` as `after` (absent on the last page); `limit` 1–10000 |
| `GET` | `/backup?since=<token>&blobs=false` | `BACKUP` | tar stream of the namespace: full, or incremental since the token of an earlier backup (see [Backup](#backup)); `X-Backup-Token` is the next `since`; `410` for a token too old |
| `POST` | `/restore?prev=<token>&label=k=v` | `RESTORE` | applies a backup (the tar body, no size limit) to the namespace, syncing once, `label` (repeatable) added to every object (see [Backup](#backup)); `200 {"manifest","objects","new","labels","deleted"}` when durable; `400` not a valid backup, `409` refused (a chain not following `prev`, deletions on a server not allowing them, labels of an absent object, too many labels with the added ones, a restore running); `503` as `PUT /objects` |
| `GET` | `/status` | `STATUS` | JSON: version, uptime and the namespace's object counts and bytes (inline and as files), database size and free pages, change log, last orphan collection, volume, settings, tasks (background compression, orphan collection, backups and restores: running ones with their progress, and the last finished run of each) |
| `GET` | `/metrics` | `STATUS` | Prometheus text: the namespace's and the instance-wide metrics (all namespaces without a key on `METRICS_ADDR`) |
| `GET` | `/healthz` | none | liveness |

Labels: key `^[A-Za-z0-9][A-Za-z0-9._/-]{0,62}$` (may contain `/`), value
1–256 bytes of UTF-8 without NUL, at most 64 labels per object. A bad key, value or
selector gets `400`. Labels are only stored and searched; they do not change
the object.

```sh
H='X-API-Key: dev-key-0123456789abcdef'
curl -s -H "$H" -T report.pdf http://localhost:8080/objects
curl -s -H "$H" -o report.pdf http://localhost:8080/objects/<hash>
curl -s -H "$H" -X PUT --data-raw pdf http://localhost:8080/objects/<hash>/labels/kind
curl -s -H "$H" 'http://localhost:8080/objects?label=kind=pdf'
```

## How it stores

Each namespace is a separate store under its own directory (`<root>`, by
default `<STORAGE_DIR>/<namespace>`); namespaces share nothing, so the same
content put in two namespaces is stored twice.

The blobs go through storage providers (`cas.Backend`: import, open, stat,
remove, walk). Every namespace has the backend `local` (`<root>/objects`)
and may use the ones of the config (see [Backends](#backends)); hashing,
deduplication, compression, the catalog, labels and locking sit above them in
`cas.Store`, so a provider only has to store bytes. Uploads are staged and the
catalog and labels kept under `<root>` whatever the provider.

1. The body is streamed to `<root>/tmp` while its SHA-256 is computed, then synced.
2. An object up to `inline_max_size` (default 16 KiB) is kept inline: its
   bytes go into the catalog database together with its record, so it costs
   its size instead of a whole file system block (4 KiB) and an inode.
3. A larger one is renamed atomically to `<root>/objects/ab/cd/<hash>` (two
   levels of 2-hex shards), then cataloged.
4. The catalog, in the bbolt database `<root>/store.db`, holds one record per
   object: where its bytes are, its size, whether it is gzipped and when it
   was last put. It is the source of truth: an object exists when it has a
   record. A blob is imported before its record is committed and removed only
   after its record is gone, so a crash can leave an orphan blob behind, never
   a record without its blob.
5. A put of an object that already exists only refreshes its last-put time.
   `DELETE` compares `unused_before` with that time, so a caller that re-puts
   an object protects it from a concurrent prune.
6. Leftovers in `tmp/` are removed at start. After an unclean shutdown (or a
   failed blob removal) the blobs without a record are removed in the
   background at start.
7. Labels live in the same database: a bucket of the labels by hash and an
   index bucket (`key\0value\0hash`) that the search scans by prefix.
   Concurrent changes share one commit.

### Start, upgrades and migrations

The server listens at once. Each namespace then gets ready on its own, all
of them side by side: its database `store.db` is opened, migrated (below)
and its objects are counted. Opening reads all of the database (bbolt
rebuilds its list of free pages), which takes minutes for a large one on a
slow disk; it is shown as the task `open`, with the logs `opening the
database` and `database open` (its duration). Until it is ready a namespace
answers `GET /status` (`"state": "starting"`, with the tasks `open` and
`migrate` and their progress; `database_bytes` is the file's size while it
opens) and `GET /metrics` (`cas_namespace_ready` 0), and `503` with
`Retry-After: 10` to everything else. A namespace that fails to get ready
stops the server (the error is logged); `/healthz` answers as soon as the
server listens.

1. Migrations: when a version changes the format of `store.db`, it brings a
   numbered migration. The database records the number of the last one
   applied (its schema, `meta` key `schema`; versions up to 0.5.0: none, 0).
   At start every migration past it runs, in order (from version 3 to
   version 10: those of 4 to 10), shown as the task `migrate` (`2/5: <name>`).
   A version that changes nothing runs nothing. A new database starts at the
   latest schema.
2. Before the first migration of a start, `store.db` is copied to
   `<root>/store.db.pre-<schema>`: the way back to the previous version
   (writes since are not in it). The copies are removed at the next start
   with nothing to migrate.
3. A database of a later schema than the version knows (a downgrade) is
   refused at start, before anything is written to it.
4. From a version without the catalog: the database of earlier versions,
   `<root>/labels.db`, is renamed to `<root>/store.db` and the catalog is
   built from the files in `<root>/objects` (size and last-put time from each
   file); label files of the even earlier `<root>/labels/ab/cd/<hash>.json`
   layout are imported and removed. Both show as the task `migrate`.
5. When `inline_max_size` changed since the last start (or was never
   recorded), the objects small enough to be kept inline move into the
   database, in the background while the namespace serves (task
   `move-inline`). When it shrinks, the mover moves the larger ones out to
   the default backend.
6. The status shows the size of `store.db` and how much of it is free pages
   (`database_free_bytes`, metric `cas_database_free_bytes`): bbolt reuses
   free pages but never shrinks the file. To get the space back, stop the
   server and compact it offline (`bbolt compact -o store.db.new store.db`,
   then move it in place).

### Backup

`GET /backup` streams a tar archive of the key's namespace:

1. `manifest.json`: format, namespace, kind (`full` or `incremental`), `since`,
   `token`, creation time, `blobs`, and optionally `objects` (about how many).
2. `objects/<hash>`: each object's content (uncompressed).
3. `labels/<hash>.json`: each object's labels (`{}` in an incremental backup
   when all were removed).
4. `deleted.txt` (incremental only): the hashes deleted since `since`.

See [Backup format](#backup-format) for the exact layout.

A full backup holds every object; an incremental one (`?since=<token>`) what
was put, relabelled or deleted since the backup with that token. It reads the
change log, a bucket of `store.db` written in the same transaction as each
change and kept for 90 days (trimmed at start and daily); an older token, or
one of another database, gets `410`: take a full backup. `blobs=false` leaves
out the content of objects stored as files. The client keeps the tokens.

`POST /restore` (`cascli restore`, `client.Restore`) applies a backup into
any namespace: a full one, then its incrementals in order (with `prev`, the
token of the backup applied before, it refuses an incremental backup that
does not follow it). The server reads the whole archive first: it writes the
objects' files without a sync each, then flushes each file system once
(`syncfs`; file by file on other platforms than Linux) and catalogs
everything in a few large commits (up to 10 000 objects each). That is much
faster than one `PUT /objects` per object, which syncs each one. Restored
objects get the time of the restore as their last-put time; an object
already stored only gets that, so the same backup can be applied again.
`deleted.txt` is applied last. While it runs, the task `restore` of
`/status` (`cascli status`) shows the objects read (of the manifest's
`objects`, when it tells), the new ones and the bytes received; the answer
comes when everything is durable. A restore that fails, or is cancelled by
closing the connection, before the commits leaves nothing behind (its files
are removed); one failing during them keeps what was committed. Either way,
sending the backup again completes it. One restore runs at a time in a
namespace.

`label=key=value` (repeatable; `cascli restore -l key=value`,
`client.RestoreLabels`) adds labels to every object of the backup, not to
those of `deleted.txt`, e.g. to mark where a batch came from. They are set over
the same keys of the object's labels: those of the backup (`{}` included), or,
when the backup lists none for the object, the ones it has on the server. An
object that would get more than 64 labels fails the restore: with the labels
of the backup before anything is written (`400`), with those on the server
during the commits (`409`; what was committed stays). Servers before 0.7.0
ignore the parameter.

`cascli backup --dir <dir>` keeps the tokens itself: each run adds the next
backup to a chain, `<dir>/<UTC time>/0000-full.tar`, `0001-inc.tar`, ...
(the token to continue from is read from the last file). A new chain with a
full backup starts with `--full`, with no chain yet, or when the server no
longer has the changes since the last backup (`410`). A run with no changes
keeps no file. After a full backup only the newest `--keep` chains stay
(default 2, the new one included). `cascli restore --dir <dir>` applies the
whole newest chain. Two runs on one directory at once are not guarded
against.

On a terminal, `cascli backup` shows its progress (bytes, rate, time) on
stderr; `cascli status` lists the backups being written, with the objects
and bytes sent so far, and the restores running, with the objects and bytes
received.

#### Backup format

A backup is a plain (uncompressed) tar archive (ustar, PAX or GNU); any tool
that writes one can make a backup, e.g. to feed a server with existing
files. Entry names are exact: no `./` prefix, no directory entries. Entries,
in this order:

1. `manifest.json`, first and once: a JSON object.

   | Field | Type | Meaning |
   |---|---|---|
   | `format` | number | `1`; restore refuses any other |
   | `kind` | string | `full` or `incremental` |
   | `namespace` | string | where it was taken; informational (restore goes into the key's namespace), may be `""` |
   | `token` | string | pass as `since` for the next incremental backup; `""` when none can follow (e.g. `cascli pack`) |
   | `since` | string | incremental only: the token it continues; restore checks it against the previous backup's `token` |
   | `created` | string | RFC 3339 time; informational |
   | `blobs` | bool | `false` when objects stored as files were left out (`blobs=false`); informational |
   | `objects` | number | optional: about how many objects the backup holds; the total of the restore's progress |

2. `objects/<hash>`: an object's content, uncompressed. `<hash>` is the
   lowercase hex SHA-256 of the content (64 characters); restore checks it
   and fails at the first mismatch. Mode and time of the entry are ignored.
3. `labels/<hash>.json`: the labels of an object, a JSON object of strings,
   e.g. `{"kind":"pdf","lang":"en"}`; restore makes the object's labels
   exactly these (`{}` removes them all). It must come after its object's
   `objects/<hash>` entry (or the object must already be on the server), so
   write each object's labels right after it. A full backup leaves out
   objects without labels. Label rules: at most 64 per object; a key is 1–63
   characters of `A-Z a-z 0-9 . _ / -`, starting with a letter or digit; a
   value is 1–256 bytes of UTF-8 without NUL.
4. `deleted.txt`, incremental only: the hashes to delete, one per line (needs
   a server allowing deletes; absent ones are skipped).

Any other entry (directories included) makes restore fail. A failed restore
can be run again.

With GNU tar, from a directory laid out as above (objects before labels,
directories left out):

```sh
cd seed && { echo manifest.json; find objects labels -type f; } | tar -cf ../seed.tar --no-recursion -T -
```

`cascli pack <file|dir>... -o seed.tar` builds a full backup from files on
disk, without a server: every regular file is an object (identical files one
object; symbolic links inside directories are skipped), and
`<file>.labels.json`, a JSON object of strings next to a file, holds its
labels (the labels files themselves are not packed; one without its file is
an error, as are conflicting labels of identical files). `cascli restore
seed.tar` then loads it into the key's namespace. Its token is `""`, so no
incremental backup continues it.

### Compression

With `STORAGE_COMPRESS=true`, text objects (plain text, HTML, XML, JSON;
1 KiB–4 GiB) are kept gzipped as `<hash>.gz` when that saves at least 10%.
The hash is still that of the uncompressed bytes and reads return them
unchanged. Objects already on disk are compressed in the background at start.
A Range read of a compressed object decompresses from its beginning.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `STORAGE_CONFIG` | `/etc/cas-storage/config.yaml` | namespaces and API keys (YAML) |
| `STORAGE_DIR` | `/data` | parent of the namespace directories |
| `LISTEN_ADDR` | `:8080` | HTTP address |
| `STORAGE_ALLOW_DELETE` | `false` | enable `DELETE /objects/{hash}` |
| `STORAGE_COMPRESS` | `false` | gzip text objects |
| `METRICS_ADDR` | empty (off) | address serving `GET /metrics` of every namespace without a key, for Prometheus (e.g. `:9090`; keep it inside the cluster) |

The config file:

```yaml
max_upload_size: 500MB      # optional, the default; 0 = no limit
inline_max_size: 16KiB      # optional, the default; 0 = every object is a file
namespaces:
  docs:
    path: /data/docs        # optional, default <STORAGE_DIR>/docs
    max_upload_size: 2GiB   # optional, overrides the global limit
    inline_max_size: 64KiB  # optional, overrides the global limit
  images: {}
keys:
  - key: "a-long-random-secret-1"
    namespace: docs
    permissions: [READ, CREATE, DELETE, LABEL]
  - key: "a-long-random-secret-2"
    namespace: images
    permissions: [READ]
```

1. Namespace names match `^[a-z0-9][a-z0-9_-]{0,62}$`; two namespaces may not
   share a path.
2. Keys are unique, at least 16 characters, name an existing namespace and at
   least one of `READ`, `CREATE`, `DELETE`, `LABEL`, `BACKUP`, `RESTORE`, `STATUS`.
3. A malformed or invalid file stops the start. A missing file, or one with no
   keys, is logged as a warning and every request gets `401`.
4. Keys are never logged; the request log names the namespace.
5. `max_upload_size` caps a `PUT /objects` body (`413` above it), globally
   and per namespace. It is a number of bytes or a size with a unit: `B`,
   `KB`, `MB`, `GB`, `TB` (powers of 1000) or `KiB`, `MiB`, `GiB`, `TiB`
   (powers of 1024). Default `500MB`; `0` means no limit.
6. `inline_max_size`: objects up to this size are kept in the catalog
   database instead of files, globally and per namespace. Same units, at most
   `1MiB`. Default `16KiB`; `0` keeps every object as a file. A change moves
   the objects in or out of the database, in the background (see
   [Start, upgrades and migrations](#start-upgrades-and-migrations)).

### Backends

Object files may live on several backends, e.g. volumes on different disks;
rules move objects between them by their labels, in the background.
Replicators keep copies of objects on more backends, and a backend can have
a fallback that takes new objects while it is unavailable.

```yaml
backends:
  archive: {type: fs, path: /mnt/archive}               # files of namespace ns in /mnt/archive/ns
  old:     {type: fs, path: /mnt/old, drain: true}      # being emptied
  cold:                                                 # S3, MinIO, Ceph: keys <prefix>/<ns>/ab/cd/<hash>
    type: s3
    endpoint: https://minio.example:9000                # default https://s3.<region>.amazonaws.com
    region: us-east-1                                   # default
    bucket: cas
    prefix: prod
    path_style: true                                    # bucket in the path (MinIO, Ceph)
    access_key_env: S3_ACCESS_KEY                       # names of environment variables
    secret_key_env: S3_SECRET_KEY
    fallback: local                                     # new objects go there while cold is unavailable
  remote:                                               # another cas-storage server
    type: cas
    url: https://cas2.example:8080
    api_key_env: REMOTE_CAS_KEY                         # READ, CREATE, DELETE there; deletes allowed there
    namespace: docs                                     # the one local namespace using it
    # ca_file: /etc/cas2/ca.pem                         # or insecure_skip_tls_verify: true
default_backend: local      # where new objects go (default local: <root>/objects)
mover:
  rate_limit: 50MiB         # bytes per second the mover copies, all namespaces (default; 0 = no limit)
  scan_interval: 24h        # full check of every object (default; 0 = only at start)
namespaces:
  docs:
    backend: archive        # optional, overrides default_backend
    rules:                  # where objects belong; the first that matches wins
      - labels: {tier: archive}           # every label must match
        backend: archive
      - labels: {kind: video, year: ""}   # "" = any value
        backend: archive
      - labels: {kind: image, "!keep": ""}  # "!" = not: no label keep
        backend: cold
    replicators:            # extra copies; every one that matches works
      - name: offsite
        target: remote
        labels: {"!private": "yes"}       # all but private=yes (no labels: all)
      - name: videos
        labels: {kind: video}
        target: cold
```

The labels of a rule or a replicator all have to match: `key: value` the
label with that value, `key: ""` the label with any value, `"!key": value`
no such label (none `key`, or another value), `"!key": ""` no label `key`.
Quote a key beginning with `!`: unquoted, YAML reads it as a tag. The server
refuses such a config, but in Helm values it silently becomes another label
(`{!tier: hot}` gives `{hot: null}`, any object labelled `hot`).

1. Where an object belongs: the backend of the first rule its labels match,
   else inline (in `store.db`) when it is up to `inline_max_size`, else the
   default backend. That holds for objects of every kind: an inline object a
   rule matches goes out to that backend, and comes back inline when no rule
   matches any more (so does a file up to `inline_max_size`, and an inline
   object above it goes to the default backend).
2. New objects go inline or to the default backend; the mover moves them
   later. It checks every object at start and every `scan_interval`, and an
   object as soon as its labels change. Its runs show in `cascli status` as
   the task `move-objects` (objects checked, moved, bytes).
3. A move copies the stored bytes (through `rate_limit`), switches the record,
   then removes the old copy; reads keep working meanwhile, and a crash leaves
   at most an orphan, removed at the next start.
4. A file system backend keeps `min_free` free (default `1GiB`): when an object
   would not fit, the mover pauses (state `paused`, with the reason, in
   `cascli status`) and tries again 5 minutes later. Any other failure to
   write to a backend pauses it too; an object whose bytes are gone is
   skipped (`failed`).
5. `drain: true`: nothing is placed there any more and the mover moves its
   objects where they belong. A backend still holding objects cannot be
   removed from the config (the start fails, naming it); a drained, empty one
   can. The default backend cannot be drained.
6. Backends get an id in `store.db`, so renaming one means moving its objects
   (drain the old name); reordering does not matter. A backend may not
   overlap a namespace's root or another backend.
7. S3: requests are signed with Signature V4 (no SDK); one PUT per object,
   so an object above 5 GiB cannot go to S3 (the mover skips it, counted as
   `failed`). A blob's last-put time is kept in its metadata. Reads use
   `Range` requests, so `Range` reads of an object on S3 fetch only what they
   need. Two S3 backends may not overlap in one bucket.
8. `cas`: the objects go through the other server's API, plain (that server
   names an object by the hash of its bytes; it may compress them itself).
   Its namespace must serve this backend only: the orphan collection removes
   what has no record here. It must allow deletes, or objects cannot move off
   it. Only the `namespace` given uses it.
9. Keys (S3, cas) come from environment variables; in Helm, set them with
   `extraEnv` from a Secret (`valueFrom.secretKeyRef`).
10. `cascli status` shows the files, bytes and free space per backend; the
   metrics `cas_backend_objects`, `cas_backend_stored_bytes` and
   `cas_backend_volume_bytes` too.
11. How each backend works (labels `namespace`, `backend`, `type`; background
   work and requests together), in `/metrics` and as tables in
   `cascli metrics`:

   | Metric | Backends | Meaning |
   |---|---|---|
   | `cas_backend_operations_total{op,result}` | all | `import` (write), `open` (read), `stat`, `remove`, `walk`; `result` `ok`, `not_found`, `error` |
   | `cas_backend_operation_duration_seconds{op}` | all | histogram; `open` until the content can be read |
   | `cas_backend_written_bytes_total`, `cas_backend_read_bytes_total` | all | bytes imported (as stored) and read from blobs (also the 512 bytes a `GET` reads to tell the content type) |
   | `cas_backend_fsyncs_total`, `cas_backend_fsync_duration_seconds` | `fs` | fsyncs of files and directories; `local` also counts those of the staged uploads (`<root>/tmp`, the same volume) |
   | `cas_backend_http_requests_total{method,code}`, `cas_backend_http_request_duration_seconds{method}` | `s3`, `cas` | requests by status code (`error`: no answer: network, TLS, timeout), time to the response headers |
   | `cas_backend_network_sent_bytes_total`, `cas_backend_network_received_bytes_total` | `s3`, `cas` | request and response body bytes |
   | `cas_db_commits_total`, `cas_db_commit_duration_seconds` | catalog database | commits of `store.db` (inline objects included), each with its fsyncs, from the first change to the end |
12. Replicators: each keeps a copy of the objects its `labels` match (none:
   every object) on its `target` backend, besides where the object belongs
   (a target that is where the object belongs needs no copy). An object
   matching several replicators gets a copy on each target, one per backend.
   Inline objects are copied too, as files. Names: `a-z`, `0-9`, `_`, `-`;
   the target may not be drained.
13. Each replicator has its own queue of pending objects in `store.db`
   (bucket `pending`, kept across restarts) and its own worker, so a target
   that is down holds up only its replicator. New objects are queued in the
   commit that stores them; label changes and the mover's full scans queue
   the objects that lack a copy, and the mover removes copies no longer
   wanted. The worker takes the oldest first (through `rate_limit`); a
   target that cannot take a copy makes it `failing` and it retries 5
   minutes later. It checks the object's labels when it copies, not when the
   object was queued: an object whose labels no longer match (e.g. a label
   removed while the target was down) leaves the queue without a copy, and
   gets one when labelled again. Reads use the object's own copy, and a copy only when that
   fails. When a rule moves an object onto a target, the copy becomes its
   own; a backend holding copies cannot be removed from the config, like one
   holding objects.
14. Fallback: `fallback` of a backend names the backend new objects (`PUT
   /objects`, `POST /restore`) go to while it fails to take them: any error
   but a refusal of that object (network, TLS, timeout, `5xx`, `min_free`).
   After a failure new objects skip it for 30 seconds. Without a fallback
   (or when the fallback fails too) a write to an `s3` or `cas` backend that
   does not answer gets `503` with `Retry-After: 30`. Each backend with a
   fallback has a replicator `fallback:<backend>` that moves those objects
   where they belong once the backend takes objects again. When the fallback
   is also a replicator's target, the object stays there as its copy. The
   fallback may not be the backend itself or a drained one.
15. `cascli status` lists every replicator as a task `replicator`, from
   start, with its state: `in_sync` (nothing pending), `working`, `failing`
   (since when, why, next retry: 10 s after the first failure, twice as long
   after each further one, at most 5 minutes; a success starts over); and its
   pending objects and bytes, lag (how
   long the oldest pending object waits), copies made and removed since
   start, and (mirror) the copies on its target. `/status` has the same under
   `tasks[].replication`. It also shows the objects waiting on a fallback,
   and per backend its fallback and whether it is `unavailable`. `cascli
   find` shows an object's storage as `cold+archive` (on `cold`, copied to
   `archive`), with `!` while it is on a fallback.
16. Metrics per replicator (labels `namespace`, `replicator`, `kind` `mirror`
   or `fallback`, `target`), also as a table in `cascli metrics`:
   `cas_replicator_up` (0 while failing), `cas_replicator_pending_objects`,
   `cas_replicator_pending_bytes`, `cas_replicator_lag_seconds`,
   `cas_replicator_copied_total`, `cas_replicator_copied_bytes_total`,
   `cas_replicator_removed_total`, `cas_replicator_failures_total`,
   `cas_replicator_last_success_timestamp_seconds`, `cas_replicator_copies`
   (mirror). Totals: `cas_mirror_copies`, `cas_mirror_stored_bytes`,
   `cas_fallback_objects`; `cas_backend_objects` counts the copies on a
   backend too.
17. `info.txt`: at every start, once the namespace is ready, each backend
   gets (over the old one) a file telling whoever finds its files what they
   are: `<STORAGE_DIR>/<ns>/info.txt` (local, next to `store.db`),
   `<path>/<ns>/info.txt` (`fs`), `<prefix>/<ns>/info.txt` (`s3`); a `cas`
   backend gets none (it holds objects only). It is YAML under a comment
   asking not to touch the files: `software`, `version`, `instance` (the
   host name, the pod in Kubernetes), `namespace`, `database_id` (of
   `store.db`), `backend`, `type`, `roles` (`default`, `rule <labels>`,
   `fallback of <backend>`, `mirror of replicator <name>`, `drain`),
   `written`. A backend it cannot write to is logged as a warning. The
   orphan collection and the catalog ignore it, as any name not a hash.

Objects stored before namespaces existed sit in `<STORAGE_DIR>/objects`; to
keep serving them, give one namespace `path: <STORAGE_DIR>`. A namespace path
may not be another namespace's `objects`, `tmp`, `labels`, `labels.db` or `store.db`.

## Go client

```go
import "github.com/m-szalik/cas-storage/client"

c := client.New("http://cas-storage:8080", client.WithAPIKey(key)) // + client.WithTLSConfig(cfg)
hash, err := c.PutObject(ctx, data)       // or PutStream(ctx, r)
body, err := c.GetObject(ctx, hash)       // or OpenObject(ctx, hash) to stream
ok, err := c.HeadObject(ctx, hash)
size, deleted, err := c.DeleteObject(ctx, hash, time.Now().Add(-24*time.Hour))

err = c.SetLabel(ctx, hash, "kind", "pdf")
labels, err := c.Labels(ctx, hash)        // map[kind:pdf]
err = c.DeleteLabel(ctx, hash, "kind")
err = c.ReplaceLabels(ctx, hash, map[string]string{"kind": "pdf"}) // exactly these, one request
hashes, err := c.FindByLabels(ctx, map[string]string{"kind": "pdf", "source": ""}) // "" = any value
page, err := c.ListObjects(ctx, cas.ListOptions{Labels: map[string]string{"kind": "pdf"}}) // + page.Next as After

st, err := c.Status(ctx)                    // needs STATUS
text, err := c.Metrics(ctx)                 // Prometheus text, needs STATUS
tar, token, err := c.Backup(ctx, "", true)  // full; pass token as since for the next, incremental one
res, err := c.Restore(ctx, tar, "")       // applied by the server (RESTORE); previous token, or "" (refuses a broken chain)
```

## CLI

`cascli` (a binary from the GitHub Releases, `go install
github.com/m-szalik/cas-storage/cmd/cascli@latest`, `task build` →
`bin/cascli`, or `task install` → `~/.local/bin/cascli` with bash completion)
wraps the Go client. Completion for other shells: `cascli completion
zsh|fish|powershell`. The server and the key come from a context
of the config file, like a kubeconfig, or from the environment; the key is
never a flag, so it stays out of the shell history.

```sh
# Contexts live in $CASCLI_CONFIG (default ~/.config/cascli/config.yaml, mode 0600).
cascli config set-context prod --url https://cas.example.com --api-key-env CAS_PROD_KEY
cascli config set-context ops  --url https://cas.example.com --api-key-command "pass show cas/ops"
echo "$KEY" | cascli config set-context local --url https://localhost:8443 \
    --api-key-stdin --insecure-skip-tls-verify          # e.g. through kubectl port-forward
cascli config set-context prod --certificate-authority ca.pem   # change one field
cascli config get-contexts                              # * marks the current one
cascli config use-context prod
cascli config current-context | view | delete-context <name>

cascli --context local status                           # one command on another context
```

The server and key come from `--context`, else from `CAS_URL` (default
`http://localhost:8080`) and `CAS_API_KEY`, else from the current context. A
key stored in the file (`--api-key-stdin`) is refused when the file is
readable by others.

```sh
hash=$(cascli put report.pdf -l kind=pdf -l year=2026)   # or: cascli put - < file
cascli put *.pdf -l kind=pdf               # "<hash>  <file>" lines, one connection for all
cascli get "$hash" -o report.pdf          # stdout without -o
cascli exists "$hash"                     # exit 0 present, 1 absent
cascli labels "$hash"                     # key=value lines
cascli label set "$hash" lang=en src=ted
cascli label delete "$hash" src
cascli find                               # every object with its metadata (table)
cascli find kind=pdf year                 # those with both labels; a bare key matches any value
cascli find --unused-before 720h -q       # hashes of objects not put for 30 days
cascli find --json | jq .                 # JSON lines
cascli delete "$hash" --unused-before 24h # or an RFC 3339 time

token=$(cascli backup -o full.tar)                         # prints the token
token=$(cascli backup --since "$token" -o inc-1.tar)       # incremental
cascli restore full.tar inc-1.tar                          # into the key's namespace (needs RESTORE)
cascli backup --dir /backups/docs                          # next backup of the chain (cron)
cascli backup --dir /backups/docs --full --keep 3          # new chain, keep 3
cascli restore --dir /backups/docs                         # whole newest chain
cascli restore -l source=old-dms -l batch=7 full.tar       # plus these labels on every object
cascli pack ./docs -o seed.tar                             # backup from files (+ <file>.labels.json), no server
cascli restore seed.tar                                    # feed the server with it
cascli status                                              # or --json; includes running tasks
cascli metrics                                             # tables (requests, backends, database); --raw: Prometheus text
```

Errors exit with 2 (and `exists` with 1 for an absent object).

## Development

`task` lists the tasks: `test`, `lint`, `build`, `run` (uses
`config.example.yaml`, namespace `dev`), `image`, `deploy NS=<namespace>`
(applies `deploy/kubernetes.yaml`, which carries the config as a Secret
mounted at `/etc/cas-storage`; replace its placeholder keys), `helm:lint`,
`helm:template [VALUES=<file>]`, `helm:install NS=<namespace> [VALUES=<file>]`,
`backup OUT=<file> [SINCE=<token>]` (with `CAS_URL` and `CAS_API_KEY` set).

The Helm chart sets `fsGroupChangePolicy: OnRootMismatch` (no recursive chown
of every object at start) and a startup probe on `/healthz`, which answers
as soon as the server listens (the databases open and migrate after that, see
[Start, upgrades and migrations](#start-upgrades-and-migrations)).

## Helm chart

`deploy/helm/cas-storage` deploys the same single-replica setup (Recreate, one
PVC kept on uninstall, non-root, read-only root file system):

```yaml
# my-values.yaml
image:
  repository: registry.example/cas-storage
  tag: v1.2.3
allowDelete: false
compress: true
config:                       # rendered into a Secret as config.yaml
  max_upload_size: 500MB
  namespaces:
    docs: {}
  keys:
    - key: "a-long-random-secret"
      namespace: docs
      permissions: [READ, CREATE, DELETE, LABEL]
# existingSecret: cas-storage-config   # or: a Secret with config.yaml, keeps keys out of values
persistence:
  size: 50Gi
  storageClass: ""
```

Backends on other disks: each entry of `backendVolumes` is a PVC (kept on
uninstall), or an `existingClaim`, mounted at `/mnt/<name>`; name it in the
config:

```yaml
backendVolumes:
  - name: archive
    size: 500Gi
    storageClass: hdd
config:
  backends:
    archive: {type: fs, path: /mnt/archive}
  namespaces:
    docs:
      rules: [{labels: {tier: archive}, backend: archive}]
```

```sh
helm upgrade --install cas-storage oci://ghcr.io/m-szalik/charts/cas-storage --version 1.2.3 \
  -n storage --create-namespace -f my-values.yaml
# or from the working tree: helm upgrade --install cas-storage deploy/helm/cas-storage ...
```

A change to `config` restarts the pod (config checksum annotation); with
`existingSecret`, restart it yourself after editing the Secret. See
`values.yaml` for resources, scheduling, extra environment variables and the
timing of the probes (`probes`).

## Publishing

`.github/workflows/publish.yml` runs the tests and `helm lint`, then:

1. On a push to `master`: image `ghcr.io/m-szalik/cas-storage` tagged `master` and
   `sha-<short>`.
2. On a tag `v1.2.3`: image tagged `1.2.3`, `1.2` and `latest`, and chart
   `1.2.3` (appVersion `1.2.3`, so it runs that image) pushed to
   `oci://ghcr.io/m-szalik/charts/cas-storage`.

`.github/workflows/release.yml` runs on the same tags: `task dist` builds
`cascli` (linux, darwin, windows) and `cas-storage` (linux), amd64 and arm64,
and attaches the archives and `sha256sums.txt` to the GitHub Release of the tag
(created with generated notes when missing).

Images are built for `linux/amd64` and `linux/arm64` (cross-compiled, no
emulation). Only `GITHUB_TOKEN` is used; new GHCR packages are private until
made public in the package settings.

## Limits

One replica on one volume (no HA), static API keys only (no TLS: terminate it
in front), no encryption at rest, no listing beyond the label search, no
scrubbing of stored hashes.

## License

MIT, see [LICENSE](LICENSE).
