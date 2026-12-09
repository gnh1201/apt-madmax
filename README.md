# apt-madmax

A caching proxy for package repositories (APT, YUM/DNF) that speeds up package downloads by pulling **chunks of the same file from several mirrors at the same time**.

Written in Go, standard library only.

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
- **Checksums**: while `Packages` / `Packages.gz` (APT) or `primary.xml` / `primary.xml.gz` (YUM) pass through, the proxy records the expected SHA256 of every package.
- **Packages**:
  1. Cache hit → served from disk (client `Range` requests work).
  2. Cache miss → `HEAD` to all mirrors in parallel. Mirrors that don't have the file, report a different size (out of sync) or don't support `Range` are left out of the split.
  3. Files of at least `min_split_size` are split into `chunk_size` pieces and put on a shared queue. Each mirror runs `workers_per_mirror` workers that take chunks from the queue, so faster mirrors naturally take more chunks.
  4. Each chunk must come back as `206` with the expected `Content-Range` and length. A mirror that fails is disabled for that file and the chunk is retried on another mirror (up to `max_chunk_attempts`).
  5. **Sequential serving**: the client is served chunk 0, 1, 2, ... in order, and a chunk is only sent once it is completely downloaded. If the next chunk is late by `hedge_after_ms`, the same chunk is also requested from another mirror and whichever arrives first is used (avoids head-of-line blocking by a slow mirror).
  6. Small files, or files no mirror can serve with `Range`, are streamed from a single mirror instead.
  7. When the download completes, the file is checked against the recorded SHA256. Only a verified file is moved from `*.part` into the cache; a mismatch is discarded. (The client already verifies the package itself, so a streamed bad file is still rejected by apt/dnf.)
- Concurrent requests for the same file share one download.

## Build

```sh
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
| `require_checksum` | `false` | Only cache packages whose SHA256 is known from an index |
| `repos` | | Map of repository name → list of mirror base URLs (first one is preferred for indexes) |

Each repository is served under `/<name>/`, e.g. `http://<server>:3142/ubuntu/`.

```sh
./apt-madmax -config config.json
```

## Client setup

### APT

`/etc/apt/sources.list` (or a `.sources` file):

```
deb http://<server>:3142/ubuntu noble main restricted universe multiverse
deb http://<server>:3142/ubuntu noble-updates main restricted universe multiverse
```

Checksums are only learned from plain or gzip indexes for now. APT usually prefers `.xz`, so to enable verification ask it for `.gz`:

```
# /etc/apt/apt.conf.d/99madmax
Acquire::CompressionTypes::Order:: "gz";
```

### YUM / DNF

Point `baseurl` at the proxy, e.g. `baseurl=http://<server>:3142/rocky/9/BaseOS/x86_64/os/` with a `rocky` repo in the config.

## Limitations / TODO

- `xz` / `zstd` / `bz2` compressed indexes are passed through but not parsed (no checksum learned).
- Checksums are kept in memory; after a restart they are learned again on the next `apt update`.
- Flat APT repositories (no `dists/`) are not handled for checksum learning.
- No cache eviction yet.
- Index files are not cached (no offline mode).
