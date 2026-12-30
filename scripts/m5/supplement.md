# Offline supplements and delta bundles

Use a sealed Work-KB, sealed bindings, and an exported local base-document
library. Every output path must be fresh. These commands never fetch metadata
or update the source databases. Run Python with the existing host interpreter:

```bash
/opt/nd-search-beta/venv/bin/python -B scripts/m5/apply_supplement.py index-library \
  --source /offline/export --output /offline/library-index.db
/opt/nd-search-beta/venv/bin/python -B scripts/m5/apply_supplement.py apply \
  --kb /offline/snapshot/SHA/work_kb.db --bindings /offline/old-bindings.db \
  --library-data /offline/library-index.db --patch /offline/supplement.yaml \
  --output /offline/supplement-result --source-instance source --library 1
```

Index preparation is a one-time streaming pass over the export, including joins
to artist and album Docs. Repeated supplements use indexed title, performer,
album and song selectors. Plain JSON/JSONL and exported SQLite are also accepted
directly, with a streaming scan to select affected documents. Only the selected
subset is matched. Existing bindings are queried for dependencies; candidate
databases are copied with filesystem reflinks when available, otherwise streamed.
Copying, version migration and SHA-256 calculation still cost time proportional
to the snapshot size. The sub-second regression gate covers small fixtures;
production latency must be measured against the actual sealed exports.

## Patch format

JSON or a restricted dependency-free YAML subset is accepted. Block mappings,
block sequences, quoted strings and JSON flow arrays/objects work. Quote items
in flow arrays. Anchors, tags, merge keys, multiline scalars, inline comments,
duplicate keys and ambiguous implicit booleans are rejected. Limits: 1 MiB per
file, 500 rows per section, 64 artists/aliases per row, and at most 5,000 affected
songs by default (`--max-affected`, hard maximum 10,000).

```yaml
schema: nd-search-supplement/v1
add_recordings:
  - wid: tmdb:tv:21732
    title: trust you
    artists: ["mb:artist:4dbe211d-c208-41e3-9810-ab17149412e0"]
    relation: ed
    aliases: ["相信你"]
add_aliases:
  - pid: anisongdb:artist:159
    aliases: ["彩虹乐队"]
  - wid: tmdb:tv:21732
    aliases: ["高达00"]
bind_songs:
  - song_id: local-song-id
    wid: tmdb:tv:21732
    relation: ed
  - title: Exact local title
    artist: Exact local artist
    action: remove
bind_albums:
  - album: "A wakening of the Trailblazor OST"
    corrected_album: "A wakening of the Trailblazer OST"
    wid: tmdb:movie:37048
```

All referenced works and people must exist. Artists may be person IDs or unique
existing names. New recordings accept an optional public `rid`; otherwise it is
derived deterministically. Recording titles may collide and remain subject to
the existing artist/disambiguation rules. Person/work alias collisions with
other entities fail closed. A newly declared RID may be used by `bind_songs` in
the same patch.

Song selectors use `song_id`, or exact `title` with `artist` and/or `album`.
Album selectors use `album_id` and/or exact `album`; `corrected_album` explicitly
permits either supplied spelling. There is no fuzzy album guessing. Explicit
selectors must each match at least one local song. Optional `rid` pins a song's
recording; `wid` adds a curated work relation (default `other`, albums `ost`).
`action: remove` with no target removes the entire binding; with `wid` and an
optional relation it removes matching work edges; with the current `rid` it
clears that recording and its derived edges. Album operations precede song
operations, and rows within each section apply in order.

## Local input and safety

Accepted exports contain the existing twelve-field canonical base Doc, either
directly or as `{"doc": Doc, "song": SongFields}`. The wrapper can supply exact
artist/album and recording evidence absent from a song Doc. Directory input
finds JSON/JSONL beneath `shards/base` when present. JSON files contain an array,
a single record, or `{"rows": [...]}`; JSONL contains one record per line.
SQLite exports require exactly one recognized table: `base_documents(raw)`,
`spool(raw)`, or `docs(data)`. A `shadow.db` is usable only if it contains these
exported canonical documents; a catalog-only shadow cannot reconstruct an exact
base digest and is rejected. Live WAL/SHM/journal inputs are rejected, including
empty sidecars. SQLite inputs use `mode=ro&immutable=1`, with no write locks.

The base documents must match the old binding's projection digest. Missing
documents for existing dependent bindings, unknown entities, malformed patches,
unsafe outputs, duplicate song versions and excessive affected subsets fail
before publishing. Source checksums remain unchanged. Sources and outputs must
not overlap; production Sonara/nd-search output paths and output symlinks are
rejected. Use an isolated offline directory for all generated data.

## Output contract

The result contains `CURRENT`, a content-addressed `SHA/work_kb.db`,
`bindings.db`, `delta/000001-<bundle_id>.json` (and subsequent packets), and
`diff.json`. Files are sealed read-only and the
complete result directory is published by rename. Public patches derive a new
KB version from the parent version and validated patch; private-only bindings
keep the parent version. Version migration changes keys without rematching
unaffected songs. Other instance/library rows remain untouched at their prior
versions. Use the output snapshot and bindings together for the selected scope.

Manual binding recipes are private rows in `supplement_binding`. Read this
optional full candidate DB with `app.m5_kb.delta.SupplementBindings`, which
reprojects and validates those recipes. The original `Bindings` reader retains
its fail-closed KB-only behavior. Sequential supplements retain manual recipes
and existing valid album evidence. The hashed core build/matcher modules are
unchanged, preserving compatibility with existing snapshot rules fingerprints.

Each file in `delta/` is an `nd-search-delta-rebind/v1` packet matching Rust
`publish/hot.rs` at `daf3f69a`:

```json
{
  "schema": "nd-search-delta-rebind/v1",
  "bundle_id": "sha256-of-canonical-body-without-bundle_id-or-bindings_sha256",
  "kb_version": "candidate-version",
  "source_instance": "source",
  "library": "1",
  "bindings_sha256": "sha256-of-canonical-full-packet-without-bindings_sha256",
  "entries": [{
    "song_id": "local-song-id",
    "projection": "sha256-of-canonical-twelve-field-base-Doc",
    "rid": null,
    "works": [],
    "credits": []
  }]
}
```

The five-key identity combines envelope `source_instance`, `library`, and
`kb_version` with entry `song_id` and the scalar base `projection` digest.
Works contain exactly `work_id`, `relation`, `confidence`; credits contain
exactly `person_id`, `role`, `confidence`, derived from private binding slots.
Display names, aliases, media and source fields are reconstructed by Rust from
the matching KB. Optional watermarks are `base_generation` and
`base_visible_seq`; `generation` is not a recognized packet field.

The checksum covers the complete packet including `bundle_id`, excluding only
`bindings_sha256`. All wire strings are NFC. JSON uses recursively sorted keys,
compact separators, UTF-8, and `ensure_ascii=False`; Rust sorts the parsed JSON
without doing additional Unicode normalization. The SQLite file hash is not
part of this checksum.

Entries are ordered by song ID and include changes to base projection, RID,
works, credits or credit slots. Removal entries contain the
base digest, `rid: null` and `remove: true`. Standalone diff removals use
the old base digest with the candidate KB version. Statistics, match reasons,
and a KB version change alone do not emit an entry. `diff.json` reports added,
modified, deleted, changed, affected work IDs and elapsed milliseconds; supplement
reports also include affected/rematched counts. Diff compares one instance and
library, rejecting duplicate binding projections or versions.

Every packet independently recomputes its ID and checksum and contains at most
512 entries and 960 KiB including the final newline (Rust accepts at most
1 MiB). Splitting uses serialized UTF-8 bytes, not character counts. An
individual entry that cannot fit fails before the output is published. Zero
changes leave `delta/` empty; no zero-entry packet is written.

`diff.json` lists the ordered `delta_files`, `delta_packets`,
`required_kb_version`, `requires_local_reprojection`, and `next_action`.
When public changes create a new KB version, first switch locally to that exact
KB version through zero-WAN reprojection. Only then deliver its matching delta
packets. Private-only patches keep the current version. Confirm the runtime's
active KB version before delivering any packets. These tools only produce
offline results and do not deliver to a running service.

For delivery, atomically rename only the JSON packet files listed under
`delta/`, in filename order, into `SONARA_REBIND_DIR/delta/`. Stage files on the
destination filesystem before the rename when needed. Keep `diff.json`,
`CURRENT`, databases and every other non-delta file outside that directory.

## Large rebinds

Both existing workers accept `--diff-from` and `--emit-delta-bundle` together:

```bash
/opt/nd-search-beta/venv/bin/python -B scripts/m5/offline_rebind_worker.py \
  /offline/export /offline/snapshot /offline/old.db /offline/new.db \
  --local-library --source-instance source --library 1 \
  --diff-from /offline/old.db --emit-delta-bundle /offline/delta
```

The normal Rust task-shard mode also accepts this flag pair and infers the
instance and single library from the pinned shard. `rebuild_m7_kb.py build-kb`
accepts the pair plus `--source-instance`, `--library` and optional
`--bindings-output` (default `OUTPUT/bindings.db`). It rebuilds from its local
caches, rebinds the exported `--parts`, and emits the diff. Full local rebinds
intentionally recompute the selected scope; use supplements to retain manual
overrides. A standalone `apply_supplement.py diff` command accepts the same pair,
`--bindings`, `--source-instance`, `--library` and `--kb-version`.

Run the locked offline acceptance entry:

```bash
~/.pipeline/bin/verify-locked.sh /opt/nd-search-beta/venv/bin/python -B \
  scripts/m5/verify_incremental_supplement.py
```

The entry runs all pytest tests in `scripts/m5/`, then compiles the Python files
into a temporary directory even if tests fail. It preserves the pytest failure
exit status. `test_delta_contract.py` independently checks the Rust packet
contract, NFC checksum, both splitting limits, empty output and KB prerequisite.
The unchanged historical `test_incremental_supplement.py` still expects a root
`bundle.json`, a SQLite-file checksum, a nested projection identity, full display
references and empty packets. Those assertions contradict this consumer
contract; the complete suite remains blocked until their owner authorizes a
test migration. The verifier includes them without skips or expected failures.
