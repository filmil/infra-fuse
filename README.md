[![Test](https://github.com/filmil/infra-fuse/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/filmil/infra-fuse/actions/workflows/test.yml)
[![Tag and Release](https://github.com/filmil/infra-fuse/actions/workflows/tag-and-release.yml/badge.svg)](https://github.com/filmil/infra-fuse/releases)
[![Publish to Bazel Registry](https://github.com/filmil/infra-fuse/actions/workflows/publish.yml/badge.svg)](https://github.com/filmil/infra-fuse/actions/workflows/publish.yml)

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/logo/infra-fuse-logo-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/logo/infra-fuse-logo-light.png">
    <img alt="infra-fuse vintage typewriter logo" src="docs/logo/infra-fuse-logo-light.png" width="220">
  </picture>
</p>

# infra-fuse

`infra-fuse` is a repository of useful infrastructure FUSE daemons written in Go and built hermetically with Bazel.

## Available programs

| Program | Bazel target | Purpose | XDG config location |
| --- | --- | --- | --- |
| `gdrive-fuse` | `//cmd/gdrive-fuse` | Multi-account Google Drive FUSE daemon compatible with `google-drive-ocamlfuse` | `$XDG_CONFIG_HOME/gdfuse/` |
| `sftp-fuse` | `//cmd/sftp-fuse` | Multi-host resilient SFTP FUSE daemon that survives Wi-Fi and VPN drops | `$XDG_CONFIG_HOME/infra-fuse/sftp/` |
| `dropbox-fuse` | `//cmd/dropbox-fuse` | Multi-account fortified Dropbox FUSE daemon sharing the swappable cache subsystem | `$XDG_CONFIG_HOME/infra-fuse/dropbox/` |
| `cloud-fuse` | `//cmd/cloud-fuse` | Multi-profile S3, Cloudflare R2, MinIO, and GCS object-storage FUSE daemon | `$XDG_CONFIG_HOME/infra-fuse/cloud/` |
| `backup-fuse` | `//cmd/backup-fuse` | Read-only restic and borg backup repository FUSE daemon with backup health monitoring | `$XDG_CONFIG_HOME/infra-fuse/backup/` |
| `webdav-fuse` | `//cmd/webdav-fuse` | Multi-endpoint fortified WebDAV FUSE daemon with Basic and Bearer authentication | `$XDG_CONFIG_HOME/infra-fuse/webdav/` |

## Architecture

Each daemon separates kernel mount ownership from request serving, using the supervision model developed in `filmil/upspin` (`upspinfs`).
On Linux (`-supervise`, enabled by default), the binary splits into two processes:

```
Linux Kernel (VFS / FUSE)
  /dev/fuse                 /sys/fs/fuse/connections/<minor>
    ^   |                         | (waiting / abort)
    |   | fd 3 (inherited)        v
+-------------------------------------------------------------+
| Supervisor Process (gdrive-fuse -supervise=true)            |
|  - Calls fuse.Mount() once and runs FUSE_INIT               |
|  - Holds /dev/fuse (fd 3) and memfd journal (fd 4) open     |
|  - Spawns serving child with Pdeathsig=SIGKILL              |
|  - Watches liveness via out-of-process memory probes        |
+----------------------------+--------------------------------+
                             | ExtraFiles: fd 3, fd 4
                             v
+-------------------------------------------------------------+
| Serving Child Process (gdrive-fuse -supervise=false)        |
|  - Adopts /dev/fuse via fuse.Adopt() without FUSE_INIT      |
|  - Replays memfd journal and restores FUSE node/handle IDs  |
|  - Aborts up to 65536 lost requests with EIO (AbortLost)    |
|  - Flushes restored dirty writes to Google Drive            |
+-------------------------------------------------------------+
```

When the serving child crashes or stops answering probes for `-hang_timeout` (default 1 minute) while kernel requests wait, the supervisor replaces the child without unmounting.
Open files, kernel node IDs, and unsaved local cache writes survive the restart through the in-memory `memfd` journal (`pkg/journal`).

### Common logging options

Every daemon accepts the full set of standard `glog` flags and common debugging flags from `pkg/logging` (using either `-flag` or `--flag` syntax):

- `-logtostderr`: write logs directly to standard error (enabled by default).
- `-alsologtostderr`: write logs to standard error in addition to log files.
- `-stderrthreshold`: set the minimum severity sent to standard error (`INFO`, `WARNING`, `ERROR`, or `FATAL`).
- `-v` and `-vmodule`: set global or per-file `glog` verbosity levels (for example `-v=2` or `-vmodule=session=2`).
- `-log_backtrace_at`, `-log_link`, and `-logbuflevel`: standard `glog` backtrace, symlink, and buffering controls.
- `-verbose` and `-debug`: enable operational info logs (`V(1)`) or debug logs (`V(2)`), copying `INFO` logs to standard error.
- `-log_dir` and `-log_to`: write log files to a specific directory or file destination.
- `-d`: enable raw FUSE protocol request logging.

## `gdrive-fuse`

`gdrive-fuse` mounts one or more Google Drive accounts under a single root mount point (for example `~/g`) over Google Drive API v3 and stays compatible with existing `google-drive-ocamlfuse` profiles.

### Multi-account mount layout

Mounting `gdrive-fuse` at `~/g` exposes:

- `~/g/<account>/`: one subdirectory per Google Drive account (for example `~/g/filmil@gmail.com/` and `~/g/work@example.com/`).
  Set `[mount] mount_subdir` in any account config to rename its subdirectory (for example to mount two different `root_folder` paths from the same Google Drive account side by side).
  Each account subdirectory contains its Drive files plus `<account>/.Trash/`, `<account>/.shared/`, and `<account>/lost+found/`.
- `~/g/.status/`: read-only live status files generated from memory without network calls:
  - `.status/daemon`: daemon version, PID, uptime, mode, mount point, and kernel FUSE control session path (`fuse_control_path`).
  - `.status/accounts`: tab-separated summary of state, cache usage, upload queue depth, and last sync time per account.
  - `.status/<account>`: detailed key-value metrics and last error for one account.
- `~/g/README.md`: read-only guide explaining the mount point layout and mounted accounts.
- `~/g/AGENTS.md`: read-only instructions explaining to AI coding agents how to navigate and use the mount point efficiently.

### Config, state, and auth reuse

- Places configuration, state, and cache files in XDG Base Directory locations by default:
  - Multi-account mount config (optional): `$XDG_CONFIG_HOME/gdfuse/config.toml` (or any file passed via `-config`)
  - Per-account config: `$XDG_CONFIG_HOME/gdfuse/<label>/config` (defaults to `~/.config/gdfuse/<label>/config`)
  - State: `$XDG_DATA_HOME/gdfuse/<label>/state` (defaults to `~/.local/share/gdfuse/<label>/state`)
  - Cache: `$XDG_CACHE_HOME/gdfuse/<label>/` (defaults to `~/.cache/gdfuse/<label>/`)
- Supports defining multiple accounts inside a single TOML mount file using `[accounts.<label>]` tables with shared top-level defaults and optional per-account `config_path` references.
- Automatically detects and reuses existing legacy `~/.gdfuse/<label>/config` and `state` files (as well as `-o gdfroot=<dir>` and `data_directory` / `cache_directory` overrides).
- Reads and writes `google-drive-ocamlfuse` 0.9.x TOML v1 configuration files (`config_version = 1` with `[auth]`, `[mount]`, `[docs]`, `[cache]`, `[io]`, `[network]`, `[async]`, and `[logging]` sections).
- Reads legacy `key=value` config files and migrates them safely with a `.bak` backup.
- Supports all `google-drive-ocamlfuse` authentication methods: desktop OAuth2 loopback authorization, `-headless`, `-device`, Google service accounts (`-serviceaccountpath`, `-serviceaccountuser`), and the GAE proxy authorization and token refresh flow.
- Supports a generic external token helper command via `[auth] token_helper` or `-token_helper` (for example `gcloud auth print-access-token`), reading either a plain-text bearer token or a JSON token object from stdout while passing `INFRA_FUSE_ACCOUNT` in the environment.

### Multi-tier caching

- **Swappable metadata cache backends**: selectable via `[cache] metadata_cache_backend` in config or `-cache_backend` on the command line (visible in `.status/<account>`):
  - `sqlite` (default): serves `getattr` and `readdir` hits from O(1) in-memory maps when `metadata_memory_cache = true`, flushing only changed and deleted rows incrementally to SQLite (`cache.db`) in WAL mode.
  - `snapshot`: serves hits from the same O(1) in-memory maps and persists through an atomic CRC32-verified binary snapshot (`cache.snap`) plus an append-only framed WAL (`cache.wal`) for fast `-supervise` restarts without SQLite.
  - `sqlite-lru`: keeps metadata authoritatively in SQLite (`cache.db`) with a bounded in-memory LRU cache (`metadata_cache_lru_entries` or `-cache_lru_entries`, default 10000) to bound RAM on very large Drives.
- **Incremental Drive changes sync**: polls `changes.list` after `metadata_cache_time` seconds so unchanged folders stay cached without full directory re-listings.
- **LRU disk content cache**: stores downloaded files in `cache_directory`, verifies existing files by MD5 checksum to skip redundant downloads, and evicts oldest `Synchronized` files when `max_cache_size_mb` is exceeded.
- **Streaming memory buffer pool**: streams files larger than `large_file_threshold_mb` via HTTP `Range` requests with concurrent read-ahead prefetching (`read_ahead_buffers`) and optional buffered writes (`write_buffers`).
- **Background workers**: supports `async_upload_queue` with bounded concurrency and `background_folder_fetching`.

### Usage

Mount all profiles configured under `~/.gdfuse/` at `~/g`:

```sh
gdrive-fuse -o allow_other ~/g
```

Mount specific accounts by repeating `-label` or passing a comma-separated list:

```sh
gdrive-fuse -o allow_other -label "filmil@gmail.com" -label "work@example.com" ~/g
```

Authorize a new profile without mounting:

```sh
gdrive-fuse -label "user@gmail.com" -id "<client-id>" -secret "<client-secret>"
```

## `sftp-fuse`

`sftp-fuse` mounts one or more SSH hosts under a single root mount point (for example `~/m/<host>/`).
Unlike `sshfs`, it runs under `pkg/supervise` and `pkg/journal` with SSH keepalive probes and automatic reconnection.
When Wi-Fi or VPN links drop, stalled connections tear down and reconnect without breaking the mount point.

### Multi-host mount layout

Mounting `sftp-fuse` at `~/m` exposes:

- `~/m/<host>/`: remote filesystem for each configured SSH host rooted at its `remote_path`.
  Set `mount_subdir` under `[hosts.<name>]` to override the subdirectory name (for example to mount two different `remote_path` directories from the same SSH host).
- `~/m/.status/`: read-only live status files generated without blocking on unreachable hosts:
  - `.status/daemon`: daemon version, PID, uptime, mode, mount point, and `fuse_control_path`.
  - `.status/hosts`: tab-separated summary of address, state, latency, reconnects, cache entries, and last error per host.
  - `.status/<host>`: detailed connection, latency, keepalive failure, and cache metrics for one host.
- `~/m/README.md`: read-only guide explaining the mount layout and configured hosts.
- `~/m/AGENTS.md`: read-only instructions for AI coding agents working across mounted remote hosts.

### Configuration and usage

`sftp-fuse` discovers every `.toml` file under `$XDG_CONFIG_HOME/infra-fuse/sftp/` (default `~/.config/infra-fuse/sftp/`) and resolves host aliases from `~/.ssh/config` (including `Include` directives).
When `config.toml` is present, `sftp-fuse` loads it first for shared defaults and merges additional `*.toml` files in alphabetical order.
You can also pass `-config` multiple times, use comma-separated paths, or pass a directory path to merge separate host configuration files.
Authentication tries `SSH_AUTH_SOCK` first, then configured `identity_files` and standard `~/.ssh/id_*` keys.
Before mounting, `sftp-fuse` verifies SSH login and `remote_path` access for every configured host and refuses to start if login fails (pass `-skip_login_check` to bypass this check).

Mount hosts directly from `~/.ssh/config`:

```sh
sftp-fuse -host devbox -host prod1 ~/m
```

Or mount hosts defined across multiple configuration files:

```sh
sftp-fuse -config ~/.config/infra-fuse/sftp/work.toml -config ~/.config/infra-fuse/sftp/lab.toml ~/m
```

Or define hosts and defaults in `~/.config/infra-fuse/sftp/config.toml`:

```toml
attr_cache_ttl = "5s"
dir_cache_ttl = "5s"
keepalive_interval = "15s"
strict_host_key_checking = "yes"

[ssh]
allowlist = ["prod1"]

[hosts.devbox]
remote_path = "/data"
read_only = false
```

```sh
sftp-fuse ~/m
```

## `dropbox-fuse`

`dropbox-fuse` mounts one or more Dropbox accounts under a single root mount point (for example `~/d/<account>/`).
It uses the same `pkg/supervise` and `pkg/journal` crash-recovery fortification and shares the swappable metadata cache (`sqlite`, `snapshot`, `sqlite-lru`), LRU disk content cache, and streaming `MemoryBuffers` with `gdrive-fuse`.

### Configuration and usage

`dropbox-fuse` uses its own XDG Base Directory paths:

- Config: `$XDG_CONFIG_HOME/infra-fuse/dropbox/*.toml` (default `~/.config/infra-fuse/dropbox/`)
- Data: `$XDG_DATA_HOME/infra-fuse/dropbox/<account>/`
- Cache: `$XDG_CACHE_HOME/infra-fuse/dropbox/<subdir>/`

Each account supports `token_helper`, OAuth2 `refresh_token` + `app_key`, or `access_token`, as well as `root_path` and `mount_subdir`.

```toml
metadata_cache_backend = "snapshot"

[accounts.personal]
token_helper = "pass show dropbox/personal-token"
mount_subdir = "personal"
```

```sh
dropbox-fuse ~/d
```

## `cloud-fuse`

`cloud-fuse` mounts multiple S3-compatible (AWS S3, Cloudflare R2, MinIO) and Google Cloud Storage profiles under one mount point (`~/cloud/<profile>/<bucket>/`).
It shares the swappable metadata cache (`sqlite`, `snapshot`, `sqlite-lru`), bounded LRU disk read cache, streaming `MemoryBuffers` with HTTP Range read-ahead, and `pkg/supervise` + `pkg/journal` fortification.

### Configuration and usage

`cloud-fuse` discovers `*.toml` files under `$XDG_CONFIG_HOME/infra-fuse/cloud/` (default `~/.config/infra-fuse/cloud/`).
Each profile supports read-only mode, `mount_subdir`, bounded write-back cache limits (`max_writeback_cache_mb`), and automatic S3 multipart uploads.

```toml
[profiles.r2]
provider = "r2"
endpoint = "https://<account-id>.r2.cloudflarestorage.com"
access_key_id = "<key-id>"
secret_access_key_file = "~/.secrets/r2-secret"
buckets = ["assets"]

[profiles.gcp]
provider = "gcs"
project_id = "my-gcp-project"
token_helper = "gcloud auth print-access-token"
```

```sh
cloud-fuse ~/cloud
```

## `backup-fuse`

`backup-fuse` mounts one or more `restic` and `borg` backup repositories read-only under a single root mount point (for example `~/backups/<repo>/snapshots/`).
It exposes backup freshness, snapshot counts, and periodic integrity check results in `.status/` while caching decrypted file contents locally with bounded LRU disk eviction.

### Configuration and usage

`backup-fuse` reads repository definitions from `$XDG_CONFIG_HOME/infra-fuse/backup/*.toml` (default `~/.config/infra-fuse/backup/`).
Plaintext passphrases are forbidden in configuration files; supply `password_file` or `password_command` instead.
Set `mount_subdir` under `[repos.<name>]` to customize the mount directory name and `expose_latest = true` (default) to expose `<repo>/latest` pointing to `snapshots/<newest>`.

```toml
max_cache_size_mb = 512
refresh_interval_sec = 300
check_interval_sec = 86400

[repos.laptop]
format = "restic"
repository = "/srv/backups/restic/laptop"
password_file = "~/.config/infra-fuse/backup/laptop.pass"

[repos.nas]
format = "borg"
repository = "ssh://backup@nas/pool/borg"
password_command = "pass show backup/nas"
```

```sh
backup-fuse ~/backups
```

## `webdav-fuse`

`webdav-fuse` mounts one or more RFC 4918 WebDAV endpoints under a single root mount point (for example `~/w/<mount>/`).
It uses `pkg/supervise`, `pkg/journal`, `pkg/logging`, and the shared swappable cache subsystem (`sqlite`, `snapshot`, `sqlite-lru`) with bounded LRU disk eviction and streaming `MemoryBuffers`.

### Configuration and usage

`webdav-fuse` discovers `*.toml` files in `$XDG_CONFIG_HOME/infra-fuse/webdav/` (default `~/.config/infra-fuse/webdav/`) and caches content under `$XDG_CACHE_HOME/infra-fuse/webdav/<subdir>/`.
Authentication supports HTTP Basic credentials via `password_file` or `password_command`, or HTTP Bearer tokens via `token_helper`.

```toml
[mounts.nextcloud]
url = "https://cloud.example.com/remote.php/dav/files/alice"
username = "alice"
password_file = "~/.secrets/nextcloud-app-password"
mount_subdir = "nextcloud"
```

```sh
webdav-fuse ~/w
```

## Building and testing

Every build tool comes from `MODULE.bazel`.
Do not invoke a host `go` binary or host C compiler.

```sh
bazel build //...
bazel test //...
bazel test --@rules_go//go/config:race //pkg/... //internal/... //cmd/...
bazel --ignore_all_rc_files mod graph --registry=https://bcr.bazel.build
cd integration && bazel test --registry=https://bcr.bazel.build //...
```

Build the daemon binaries directly:

```sh
bazel build -c opt //cmd/gdrive-fuse //cmd/sftp-fuse //cmd/dropbox-fuse //cmd/cloud-fuse //cmd/backup-fuse //cmd/webdav-fuse
```

Build the IEEEtran PDF user and operator manual:

```sh
bazel build -c opt --config=release //docs/manual:infra-fuse-manual
```

Release builds publish `infra-fuse-manual.pdf` alongside the binary archives in each GitHub Release.

## Registry notice

> None of the modules published here are published with any sort of guarantee
> whatsoever. Use at your own risk.
>
> See the overall description at the [project page][pp].
>
> [pp]: https://hdlfactory.com/post/2025/09/29/getting-ready-for-the-brave-new-bazel-modules-world/
