# apt-madmax

A caching proxy for package repositories (APT, YUM/DNF) that speeds up package downloads by pulling **chunks of the same file from several mirrors at the same time**.

Written in Go (standard library plus [`github.com/ulikunitz/xz`](https://github.com/ulikunitz/xz) for `.xz` indexes).

## Goals

1. Written in Go
2. Register multiple mirrors (APT servers) per repository
3. Cache downloaded packages (`.deb`, `.udeb`, `.ddeb`, `.rpm`)
4. Accelerate downloads by requesting many chunks from many mirrors in parallel (HTTP `Range`)
5. Serve the cached result as a proxy

## How it works

```
client (apt / dnf) ──> apt-madmax ──┬─> mirror A  (chunks 0, 3, 6, ...)
                         │          ├─> mirror B  (chunks 1, 4, 7, ...)
                         │          └─> mirror C  (chunks 2, 5, 8, ...)
                         └─ cache/
```

- **Indexes** (`InRelease`, `Release`, `Packages*`, `repomd.xml`, ...) are passed through from the first mirror that answers, so every index comes from one consistent snapshot. They are not cached.
- **Checksums**: while `Packages` / `Packages.gz` / `Packages.xz` (also via `by-hash`) for APT, or `primary.xml(.gz|.xz)` for YUM, pass through, the proxy records the expected SHA256 of every package.
- **Packages**:
  1. Cache hit → served from disk (client `Range` requests work).
  2. Cache miss → `HEAD` to all mirrors in parallel. Mirrors that don't have the file, report a different size (out of sync) or don't support `Range` are left out of the split.
  3. Files of at least `min_split_size` are split into `chunk_size` pieces and put on a shared queue. Each mirror runs `workers_per_mirror` workers that take chunks from the queue, so faster mirrors naturally take more chunks.
  4. Each chunk must come back as `206` with the expected `Content-Range` and length within `chunk_timeout_ms`. A mirror that fails is disabled for that file and the chunk is retried on another mirror (up to `max_chunk_attempts`).
  5. **Sequential serving**: the client is served chunk 0, 1, 2, ... in order, and a chunk is only sent once it is completely downloaded. If the next chunk is late by `hedge_after_ms`, the same chunk is also requested from another mirror and whichever arrives first is used (avoids head-of-line blocking by a slow mirror).
  6. Small files, or files no mirror can serve with `Range`, are streamed from a single mirror instead.
  7. When the download completes, the file is checked against the recorded SHA256. Only a verified file is moved from `*.part` into the cache; a mismatch is discarded. (The client already verifies the package itself, so a streamed bad file is still rejected by apt/dnf.)
- Concurrent requests for the same file share one download.
- A package that no mirror has is answered with `404`; `HEAD` on a cache miss is answered from the mirrors without downloading the file.

## Build / install

Requires Go 1.22 or newer.

```sh
go install github.com/gnh1201/apt-madmax@latest   # installs to $(go env GOPATH)/bin
# or from a checkout
go build -o apt-madmax .
go test ./...
```

## Configuration

Copy `config.example.json` to `config.json` and edit it.

| Key | Default | Meaning |
| --- | --- | --- |
| `listen` | `:3142` | Listen address |
| `cache_dir` | `./cache` | Cache directory |
| `chunk_size` | `1048576` (1 MiB) | Chunk size for split downloads |
| `min_split_size` | `4194304` (4 MiB) | Files smaller than this are not split |
| `workers_per_mirror` | `2` | Parallel chunk requests per mirror |
| `hedge_after_ms` | `2000` | Re-request a late chunk from another mirror after this delay |
| `max_chunk_attempts` | `3` | Attempts per chunk before the download fails |
| `chunk_timeout_ms` | `60000` | A chunk request taking longer than this fails and is retried on another mirror |
| `require_checksum` | `false` | Only cache packages whose SHA256 is known from an index |
| `max_cache_mb` | `0` (unlimited) | Cache size limit in MiB. When exceeded, the least recently used packages are removed after each new download |
| `repos` | | Map of repository name → list of mirror base URLs (first one is preferred for indexes) |

Each repository is served under `/<name>/`, e.g. `http://<server>:3142/ubuntu/`.

```sh
./apt-madmax -config config.json
```

Quick check (with the `debian` repo from `config.example.json`):

```sh
curl -I http://localhost:3142/debian/dists/bookworm/InRelease
```

### systemd (optional)

```ini
# /etc/systemd/system/apt-madmax.service
[Unit]
Description=apt-madmax multi-mirror package cache
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/apt-madmax -config /etc/apt-madmax/config.json
WorkingDirectory=/var/cache/apt-madmax
DynamicUser=yes
CacheDirectory=apt-madmax
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

With `"cache_dir": "/var/cache/apt-madmax"` in the config, then `systemctl enable --now apt-madmax`.

## Client setup

### APT

`/etc/apt/sources.list` (or a `.sources` file):

```
deb http://<server>:3142/ubuntu noble main restricted universe multiverse
deb http://<server>:3142/ubuntu noble-updates main restricted universe multiverse
```

Use the proxy as the mirror URL as above (path-based, `/<repo>/...`); it is not meant to be set as `Acquire::http::Proxy`. No extra APT options are needed: checksums are learned from the `.xz` / `.gz` indexes APT normally downloads.

For Debian (`debian.sources` style):

```
Types: deb
URIs: http://<server>:3142/debian
Suites: bookworm bookworm-updates
Components: main
Signed-By: /usr/share/keyrings/debian-archive-keyring.gpg
```

### YUM / DNF

Point `baseurl` at the proxy, e.g. `baseurl=http://<server>:3142/rocky/9/BaseOS/x86_64/os/` with a `rocky` repo in the config.

## Limitations / TODO

- `zstd` / `bz2` compressed indexes are passed through but not parsed (no checksum learned).
- Checksums are kept in memory. After a restart, the first request for each `Packages` / `primary.xml` index is sent to the mirror without `If-Modified-Since` / `If-None-Match` / `Range`, so the full index is fetched (one-time extra traffic) and the checksums are learned again even if apt already has a current copy.
- Flat APT repositories (no `dists/`) are not handled for checksum learning.
- Cache eviction is LRU by file mtime (a cache hit refreshes it) and runs only when `max_cache_mb` is set.
- The HTTP server uses `ReadHeaderTimeout` 10s, `ReadTimeout` 30s and `IdleTimeout` 120s. There is no `WriteTimeout`, so large packages can stream to slow clients; put it behind a reverse proxy if you expose it to the internet.
- Index files are not cached (no offline mode).
