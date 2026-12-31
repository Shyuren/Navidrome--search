English | [简体中文](./README.zh-CN.md)

# Sonara 3.4.0

Sonara is an ultralight search proxy that sits between your music apps and Navidrome. It helps you find songs by Chinese title, pinyin, simplified or traditional characters, Japanese aliases, or the name of an anime, and brings scattered album tracks back onto one card. With Navidrome and a reverse proxy already running, setup takes about three minutes and your apps keep the same server address and login.

- **Search the way you remember the music.** Type `zhoujielun` for 周杰倫. With a soundtrack catalog and matched tracks, you can also look up a show when you can't remember the song title.
- **Browse whole albums.** Sonara groups split releases and multi-disc sets, then puts tracks in disc and track order.
- **Run one small binary.** The server needs no Python runtime. On a library of 458,000 tracks, it used about 241 MiB of memory after startup. Usage varies by library.
- **Keep your library intact.** Navidrome still handles sign-in, permissions and streaming. Sonara leaves your files, tags and database alone.

## Docker Compose in three steps

Start in the repository root with Docker Compose installed and Navidrome running. Allow extra time to build the image and index your library.

### 1. Connect to Navidrome

```sh
cp .env.example .env
chmod 600 .env
```

Open `.env` and fill in these settings from [the example](./.env.example).

| Setting | What to enter |
| --- | --- |
| `NAVIDROME_URL` | The direct address of Navidrome as seen from the container. Use the service name on a shared Docker network, or `http://host.docker.internal:4533` if Navidrome listens on a reachable host interface. |
| `NAVIDROME_SYNC_USER`, `NAVIDROME_SYNC_PASS` | A non-admin account with read access to just the libraries you want to index. |
| `SONARA_SERVER_VERSION` | For standard Navidrome, copy the exact `serverVersion` from a signed-in Subsonic `ping` response. This is the server's version, separate from the Subsonic protocol version. |

In [docker-compose.yml](./docker-compose.yml), add this line under `services.sonara.environment`, aligned with `NAVIDROME_URL`.

```yaml
SONARA_SERVER_VERSION: "${SONARA_SERVER_VERSION:-}"
```

Compose only passes the settings listed in the service. If the version is missing or doesn't match, Subsonic searches can fall back to Navidrome.

### 2. Start Sonara

```sh
docker compose up -d --build
curl -fsS http://127.0.0.1:4534/readyz
```

The first sync can take a while. Follow it with `docker compose logs -f sonara` and retry the readiness check until it succeeds. Leave your existing proxy in place while you wait.

### 3. Point your existing site at Sonara

Use the [reverse proxy instructions below](#reverse-proxy). Open your usual music app and search for a familiar artist. You can switch back at any time by pointing the proxy directly at Navidrome again.

## Single binary on Linux

For a first install with systemd, run these commands from the repository root with Rust 1.90.0 installed. If you're upgrading, keep your existing environment file and skip the line that installs the example.

```sh
(cd rust && cargo +1.90.0 build --release --locked --bin sonara)
sudo install -m 0755 rust/target/release/sonara /usr/local/bin/sonara
sudo install -d -m 0755 /etc/sonara
sudo install -m 0600 deploy/systemd/sonara.env.example /etc/sonara/sonara.env
sudo install -m 0644 deploy/systemd/sonara.service /etc/systemd/system/sonara.service
sudoedit /etc/sonara/sonara.env
```

Fill in the same settings as in step 1. On the same host, the direct URL is usually `http://127.0.0.1:4533`. Save the file, then run the following commands.

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now sonara
curl -fsS http://127.0.0.1:4534/readyz
```

If the first sync is still running, follow `journalctl -u sonara -f` and retry the last command before switching traffic.

## Reverse proxy

Keep your existing HTTPS address. Use the [Caddy site example](./deploy/Caddyfile.example) with your own hostname, or put the [Nginx locations](./deploy/nginx.conf.example) in your existing TLS server block. Both forward to `127.0.0.1:4534`. Validate and reload the proxy configuration.

Keep `NAVIDROME_URL` pointed directly at Navidrome to avoid a loop. Keep the rules that return 404 for public requests to `/statusz` and `/metrics`. When updating an existing site, keep your current access controls and header filters. Leave port 4534 accessible only from the host.

## How albums are grouped

Sonara can reunite differently titled tracks in the same album folder when the release details agree. Only Native API sync uses folder paths from Navidrome’s `/api/song` endpoint to group tracks by their immediate parent folder. Local SQLite sync keeps same-title and multi-disc grouping without using folder paths. Generic folders, the library root and folders full of unrelated singles can't link albums. A separate `(Explicit)` or `[Explicit]` at the end of a title can be matched to the plain title. Clean and Explicit editions stay separate.

On ordered `getAlbumList2` pages, a grouped album counts once. Sonara fetches more entries to fill the page and applies the offset to the albums you see. You can still open an album with any of its original IDs.

## Advanced settings

For Compose, add any extra variables to the service's `environment` and mount the files it needs. Use paths inside the container. See [all common settings](./.env.example).

### Read a local database

If both services share a machine, you can skip the sync account. Set `NAVIDROME_DB_DIR` to the directory containing `navidrome.db`, `navidrome.db-wal` and `navidrome.db-shm`. Uncomment the read-only directory mount and `SONARA_DB_PATH` in Compose. Give container user 10001 read access. For a standalone service, set `SONARA_DB_PATH` to the database file and grant the service access to all three files. Keep the direct URL for streaming and sign-in.

### Find music by show or film

Get a catalog archive and its SHA-256 checksum from the publisher. Set `WORK_KB_SHA256` in your shell to that checksum, then import the archive.

```sh
./scripts/import-work-kb.sh ./work-kb-v3.tar.gz "$WORK_KB_SHA256" ./work-kb
```

Under the `sonara` service in Compose, uncomment the `/work-kb:ro` mount and `SONARA_WORK_KB_DIR`. To match local tracks, set `SONARA_REBIND_DIR=/data/rebind` in `.env`, run `docker compose up -d` and wait for the index to be ready. Run the offline matcher once per batch of up to 256 tracks. Sonara picks up the results automatically.

```sh
docker compose --profile rebind run --rm sonara-rebind
```

### Upgrading from 2.x

Keep the old configuration and index for rollback. Start with an empty `SONARA_STATE_DIR`, reuse your upstream settings and custom aliases, and wait for `/readyz` to succeed before switching the proxy.
