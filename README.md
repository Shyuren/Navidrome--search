<div align="center">

# Sonara

**A lightweight multilingual search and album-merging proxy for Navidrome & OpenSubsonic.**

[![Release](https://img.shields.io/github/v/release/Shyuren/sonara?style=flat-square&color=0f172a)](https://github.com/Shyuren/sonara/releases)
[![Rust](https://img.shields.io/badge/Rust-1.90%2B-ea580c?style=flat-square&logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![Runtime](https://img.shields.io/badge/Runtime-Single%20Binary%20%C2%B7%20Zero%20Python-15803d?style=flat-square)](#single-binary-linux--systemd)
[![Protocol](https://img.shields.io/badge/Protocol-OpenSubsonic%20%26%20Navidrome-1d4ed8?style=flat-square)](#architecture)

**English** · [简体中文](./README.zh-CN.md)

[Features](#features) · [Architecture](#architecture) · [Quick Start](#quick-start) · [Album Merging](#album-merging--pagination) · [Advanced Configuration](#advanced-configuration)

</div>

---

## Overview

**Sonara** sits transparently between your music clients and an existing Navidrome server. It upgrades search for CJK, pinyin, Japanese aliases, and anime/soundtrack titles, and automatically reunites fragmented albums and multi-disc sets into clean, complete album entries—without modifying your audio files, tags, or Navidrome database.

Your existing music apps (Symfonium, StreamMusic, Feishin, Amperfy, etc.) keep the exact same server URL, user accounts, playlists, and playback behavior.

## Features

- **Multilingual & Alias-Aware Search**
  Search naturally using Simplified or Traditional Chinese, full or initial pinyin, Japanese romaji/kana aliases, or work titles. With an optional work catalog imported, searching an anime or film title surfaces its theme songs and soundtracks even when the song title itself does not mention the work.
- **Precision Split-Album & Multi-Disc Merging**
  Automatically consolidates albums fragmented by inconsistent track tags, multi-disc naming, or folder-level metadata splits, restoring proper disc and track ordering while keeping every original album ID valid.
- **Single Static-Style Binary, Low Footprint**
  Written in Rust with zero Python or OpenSSL runtime dependencies. In real-world production on a **458,000-track** library, Sonara runs at **~250 MiB** steady-state RSS (actual usage scales with library size).
- **Non-Intrusive & Instant Rollback**
  Authentication, permissions, cover art, scrobbling, and audio streaming remain handled directly by Navidrome. You can enable or bypass Sonara at any time simply by changing one upstream line in your reverse proxy.

### What Changes for Listeners

| Scenario | Without Sonara | With Sonara |
| --- | --- | --- |
| Pinyin lookup (`zhoujielun`) | Often misses `周杰倫` / `周杰伦` | Matches both Simplified and Traditional entries |
| Simplified / Traditional mix | Inconsistent hits across scripts | Unified cross-script recall |
| Anime / film title search | Only matches literal track tags | Surfaces related themes and soundtracks (with Work-KB) |
| Fragmented albums & box sets | One release split across 10–30 cards | Merged into a single complete album with ordered discs |

## Architecture

```mermaid
flowchart LR
    C["Music Clients<br/>(OpenSubsonic / Web)"] -->|HTTPS| P["Reverse Proxy<br/>(Caddy / Nginx)"]
    P -->|127.0.0.1:4534| S["Sonara<br/>Search & Album Index"]
    S -->|"Search / Album Lists<br/>(Enhanced & Merged)"| P
    S -->|"Auth / Stream / Covers / Write APIs<br/>(Transparent Pass-Through)"| N["Navidrome<br/>(:4533)"]
    N -.->|"Background Sync<br/>(Native API or Read-Only DB)"| S
```

Sonara maintains an incremental local index alongside Navidrome. Search and album-listing requests are served and enhanced through this index, while login, playback, favorites, playlists, and library management pass straight through to Navidrome.

## Quick Start

### Option 1: Docker Compose (Recommended)

Prerequisites: Docker Compose installed and a running Navidrome instance. Run the commands below from the repository root.

#### 1. Configure environment variables

```sh
cp .env.example .env
chmod 600 .env
```

Edit `.env` (refer to [`.env.example`](./.env.example)) and set the required fields:

| Variable | Description |
| --- | --- |
| `NAVIDROME_URL` | Direct address of Navidrome reachable from the container (e.g., Docker service name on a shared network, or `http://host.docker.internal:4533`). |
| `NAVIDROME_SYNC_USER` / `NAVIDROME_SYNC_PASS` | A dedicated non-admin Navidrome account with read access only to the libraries you want indexed. |
| `SONARA_SERVER_VERSION` | Exact `serverVersion` returned by a signed-in Subsonic `ping` response from your Navidrome server (not the Subsonic API `version`). |

Add `SONARA_SERVER_VERSION` under `services.sonara.environment` in [`docker-compose.yml`](./docker-compose.yml) (aligned with `NAVIDROME_URL`):

```yaml
SONARA_SERVER_VERSION: "${SONARA_SERVER_VERSION:-}"
```

> [!IMPORTANT]
> Docker Compose only forwards variables explicitly declared under `environment`. If `SONARA_SERVER_VERSION` is omitted or mismatched, Subsonic search requests may fall back to Navidrome's built-in search.

#### 2. Build and start Sonara

```sh
docker compose up -d --build
curl -fsS http://127.0.0.1:4534/readyz
```

> [!TIP]
> The initial full library sync may take several minutes on large libraries. Monitor progress with `docker compose logs -f sonara` and keep your existing reverse proxy pointed at Navidrome until `/readyz` returns HTTP `200`.

#### 3. Switch reverse proxy traffic

Update your reverse proxy upstream to `127.0.0.1:4534` (see [Reverse Proxy](#reverse-proxy)) and reload. Your music clients require no reconfiguration.

---

### Option 2: Single Binary (Linux + systemd)

Requires **Rust 1.90.0** on Linux. When upgrading an existing installation, keep your current `/etc/sonara/sonara.env` and skip copying the example file.

```sh
(cd rust && cargo +1.90.0 build --release --locked --bin sonara)
sudo install -m 0755 rust/target/release/sonara /usr/local/bin/sonara
sudo install -d -m 0755 /etc/sonara
sudo install -m 0600 deploy/systemd/sonara.env.example /etc/sonara/sonara.env
sudo install -m 0644 deploy/systemd/sonara.service /etc/systemd/system/sonara.service
sudoedit /etc/sonara/sonara.env
```

Fill in the same connection settings as above (on the same host, `NAVIDROME_URL` is typically `http://127.0.0.1:4533`), then enable and start the service:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now sonara
curl -fsS http://127.0.0.1:4534/readyz
```

Follow initial indexing with `journalctl -u sonara -f` until `/readyz` responds `200`.

## Reverse Proxy

Keep your existing domain and TLS setup, and forward traffic to `127.0.0.1:4534`:

- **Caddy**: Start from [`deploy/Caddyfile.example`](./deploy/Caddyfile.example) and replace the example hostname with your own.
- **Nginx**: Include the location blocks from [`deploy/nginx.conf.example`](./deploy/nginx.conf.example) inside your existing HTTPS `server` block.

> [!IMPORTANT]
> - Always point `NAVIDROME_URL` directly at Navidrome—never at the public domain proxied through Sonara, or requests will loop.
> - Keep port `4534` bound to `127.0.0.1` only.
> - Keep the proxy rules that return HTTP `404` for public requests to `/statusz` and `/metrics`.

## Album Merging & Pagination

Sonara applies strict, precision-first guardrails so fragmented releases are unified without falsely combining unrelated albums:

- **Same-Title & Multi-Disc Consolidation**: Merges split copies of the same album and multi-disc sets into one representative album while preserving disc/track order, MusicBrainz ID isolation, and generic-title protections (such as `Greatest Hits` across different artists).
- **Leaf-Directory Merging (Native API Sync)**: When synced via Navidrome's Native API (`/api/song`), Sonara uses real relative folder paths to reunite differently titled tracks belonging to the same single-release album directory (e.g., DJ mixes or mis-tagged bonus tracks). Library roots, artist roots, generic directories, and flat singles folders are strictly excluded. Local SQLite sync retains same-title and multi-disc merging without folder-based grouping.
- **Edition Safety**: Trailing standalone `(Explicit)` / `[Explicit]` markers can merge within the same release when tracks complement one another, while distinct Clean vs. Explicit editions remain separate.
- **Consistent Pagination & ID Compatibility**: On ordered `getAlbumList2` views, each merged album occupies one slot; Sonara automatically fetches additional upstream entries to fill the requested page size and keeps offsets consistent without duplicate items across pages. Opening an album via any of its original Navidrome IDs continues to resolve the full merged release.

## Advanced Configuration

<details>
<summary><strong>Local Read-Only SQLite Sync (Same-Host Deployment)</strong></summary>

When Sonara and Navidrome run on the same host, you can index directly from Navidrome's SQLite database in read-only mode without creating a sync account:

1. Set `NAVIDROME_DB_DIR` to the directory containing `navidrome.db`, `navidrome.db-wal`, and `navidrome.db-shm`.
2. In [`docker-compose.yml`](./docker-compose.yml), uncomment the read-only database mount and `SONARA_DB_PATH` lines, and ensure container UID `10001` has read permissions on all three files.
3. For systemd deployments, set `SONARA_DB_PATH` directly to `navidrome.db` and grant the service user read access to the directory and WAL/SHM files.
4. Keep `NAVIDROME_URL` configured for authentication, playback, and cover pass-through.

</details>

<details>
<summary><strong>Work-KB Catalog Import (Search by Anime / Film Title)</strong></summary>

To enable searching tracks by anime, game, or film titles:

1. Obtain a Work-KB archive and its SHA-256 digest from the publisher, then import it:

   ```sh
   export WORK_KB_SHA256="<expected-sha256>"
   ./scripts/import-work-kb.sh ./work-kb-v3.tar.gz "$WORK_KB_SHA256" ./work-kb
   ```

2. Uncomment the `/work-kb:ro` mount and `SONARA_WORK_KB_DIR` in [`docker-compose.yml`](./docker-compose.yml).
3. To bind your local library tracks to the catalog, set `SONARA_REBIND_DIR=/data/rebind` in `.env`, start Sonara and wait for `/readyz`, then run the offline binder (processes up to 256 tracks per run; repeat as needed):

   ```sh
   docker compose --profile rebind run --rm sonara-rebind
   ```

   Sonara automatically detects and hot-loads completed binding batches.

</details>

<details>
<summary><strong>Common Environment Variables</strong></summary>

See [`.env.example`](./.env.example) for the complete list. When using Docker Compose, add any additional variable explicitly under `services.sonara.environment`.

| Variable | Default | Purpose |
| --- | --- | --- |
| `SONARA_LISTEN_ADDR` | `127.0.0.1:4534` | Bind address and port |
| `SONARA_POLL_SECONDS` | `300` | Incremental sync interval in seconds |
| `SONARA_STATE_DIR` | `./sonara-state` | Local index and state directory |
| `SONARA_LIBRARY_IDS` | *(all accessible)* | Restrict indexing to specific Navidrome library IDs |
| `SONARA_CUSTOM_ALIASES_PATH` | *(unset)* | Optional custom alias dictionary JSON |
| `SONARA_LOG_LEVEL` | `info` | Logging verbosity (`error`, `warn`, `info`, `debug`) |
| `SONARA_SEARCH_LOG_PATH` | *(unset)* | Opt-in sanitized search query JSONL file; blank disables the worker and all file creation |
| `SONARA_SEARCH_LOG_MAX_BYTES` | `5242880` | Rotation threshold in bytes, minimum `65536`; keeps one `.1` backup |

Search logging covers `search`, `search2`, and `search3` (GET/POST, including `.view`). Empty and quoted-empty queries are skipped. Only timestamp, endpoint, sanitized user/client/query, HTTP status, enhancement flag, result counts, and duration are written; credentials, headers, URLs and client addresses are excluded. User/client fields are limited to 64 characters and queries to 256, with control characters removed. The bounded 512-entry queue drops records under load; in-flight and queued response copies are capped at 32 MiB. Parsing and disk writes run on a dedicated worker. Compressed, malformed, incomplete or larger-than-4-MiB responses have zero result counts, without changing the response. Disk errors disable writing for that process; restart after fixing the path. Files follow the process umask, flush after each line, and drain at graceful shutdown within the shutdown timeout. Rotation appends `.1` to the full filename and bounds storage to roughly twice the threshold plus one line per file. Compose deployments must explicitly pass both variables and mount a writable log directory.

</details>

<details>
<summary><strong>Upgrading from 2.x</strong></summary>

1. Keep your existing 2.x configuration and state directory intact for instant rollback.
2. Point `SONARA_STATE_DIR` to a fresh empty directory while reusing your upstream URL, sync credentials, and custom alias files.
3. Start Sonara 3.x and wait for `http://127.0.0.1:4534/readyz` to return `200` before switching your reverse proxy upstream.

</details>
