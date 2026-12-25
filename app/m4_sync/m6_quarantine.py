"""Unified 3+5 quarantine gate for full, incremental and manifest checks.

The beta source binds two secret-keyword songs and one blank artist by local
owner-scoped SHA-256 digests and marks only those physical rows ``missing``.
Five additional native ``D`` states are produced by the isolation projection.
This module keeps the exact binding, two-pass symmetry, count gates and
pre-batch/pre-publish zero-leak checks in one place so full scans, deltas,
rechecks and manifests cannot drift apart.

Nothing here reads credentials, logs row titles/names/IDs, or writes state.
Only counters and sanitized reason codes leave this module in errors.
"""

from __future__ import annotations

import hashlib
import re
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, replace

from app.m4_edge.wire import has_credentials

from app.sync_sources import NavidromeApiSyncSource

from .docs import KINDS
from .isolation import CONTROL, PRIVATE_TITLE

EXPECTED_DECISION = "A_modified_offline_only"
EXPECTED_LIBRARY = 1
MANUAL_SONG_COUNT = 2
MANUAL_ARTIST_COUNT = 1
MANUAL_TOTAL = MANUAL_SONG_COUNT + MANUAL_ARTIST_COUNT
NATIVE_D_MAX = 5
TOTAL_QUARANTINE_MAX = MANUAL_TOTAL + NATIVE_D_MAX
PUBLIC_STATES = frozenset({"C", "S", "V"})
HIDDEN_STATES = frozenset({"D", "P"})
ALLOWED_STATES = PUBLIC_STATES | HIDDEN_STATES
SECRET_KW_RE = re.compile(
    r"(?:^|[^a-z0-9_])secret['\"]?\s*:\s*['\"]?[^\s'\"&;]",
    re.ASCII | re.IGNORECASE,
)
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_KIND_INDEX = {kind: index for index, kind in enumerate(KINDS)}


class QuarantineError(RuntimeError):
    """Sanitized quarantine refusal. ``reason`` never contains row content."""

    def __init__(self, reason: str):
        self.reason = str(reason)
        super().__init__(self.reason)


class QuarantineFrozen(QuarantineError):
    """Identity, library scope or proof drift requires operator reconciliation."""


class QuarantineLeak(QuarantineError):
    """A quarantined row or an edge to one reached a public projection."""


def sha256_text(text: str) -> str:
    return hashlib.sha256(str(text).encode("utf-8")).hexdigest()


def id_digest(api_key: str, kind: str, ident: str, library: int = EXPECTED_LIBRARY) -> str:
    if kind not in KINDS:
        raise QuarantineError("kind")
    if type(library) is not int or library < 1:
        raise QuarantineError("library")
    return sha256_text(f"{api_key}|{library}|{kind}|{ident}")


def full_digest(
    api_key: str,
    kind: str,
    ident: str,
    raw: str,
    library: int = EXPECTED_LIBRARY,
) -> str:
    if kind not in KINDS or not isinstance(raw, str):
        raise QuarantineError("digest_input")
    if type(library) is not int or library < 1:
        raise QuarantineError("library")
    return sha256_text(f"{api_key}|{library}|{kind}|{ident}|{raw}")


def _hex(value) -> bool:
    return isinstance(value, str) and bool(_HEX64.fullmatch(value))


def _check_count(value, *, name):
    if type(value) is not int or value < 0:
        raise QuarantineError("binding_" + name)
    return value


# 仅解析并保留不可逆的 id_digest 与 full_digest，绝不把明文标题或原始 ID 带进内存
def _binding_entries(entries, *, kind: str, expected_count: int) -> tuple[dict, ...]:
    if not isinstance(entries, (list, tuple)) or len(entries) != expected_count:
        raise QuarantineError(f"binding_{kind}_count")
    result = []
    seen = set()
    for item in entries:
        if not isinstance(item, Mapping):
            raise QuarantineError("binding_entry")
        ident_digest = item.get("id_digest")
        content_digest = item.get("full_digest")
        if not _hex(ident_digest) or not _hex(content_digest):
            raise QuarantineError("binding_digest")
        if ident_digest in seen:
            raise QuarantineError("binding_duplicate")
        seen.add(ident_digest)
        # Retain only the two opaque digests; never carry raw titles or IDs.
        result.append({"id_digest": ident_digest, "full_digest": content_digest})
    return tuple(result)


@dataclass(frozen=True)
class QuarantineBinding:
    """Opaque 2+1 manual binding and optional physical/visible expectations."""

    decision: str
    source_key: str
    library_id: int
    songs: tuple[dict, ...]
    artists: tuple[dict, ...]
    expected_physical: Mapping[str, int]
    expected_visible: Mapping[str, int] | None = None

    @classmethod
    def from_dict(cls, data, *, expected_decision: str = EXPECTED_DECISION) -> QuarantineBinding:
        if not isinstance(data, Mapping):
            raise QuarantineError("binding")
        decision = data.get("decision")
        if not isinstance(decision, str) or decision != expected_decision:
            raise QuarantineError("binding_decision")
        source_key = data.get("source_key")
        if not isinstance(source_key, str) or not source_key:
            raise QuarantineError("binding_source_key")
        if data.get("library_id") != EXPECTED_LIBRARY or type(data.get("library_id")) is not int:
            raise QuarantineError("binding_library")
        songs = _binding_entries(data.get("songs"), kind="songs", expected_count=MANUAL_SONG_COUNT)
        artists = _binding_entries(
            data.get("artists"), kind="artists", expected_count=MANUAL_ARTIST_COUNT
        )
        if {item["id_digest"] for item in songs} & {item["id_digest"] for item in artists}:
            raise QuarantineError("binding_duplicate")
        raw_physical = data.get("expected_physical")
        if not isinstance(raw_physical, Mapping):
            raise QuarantineError("binding_expected_physical")
        physical = {}
        for kind in KINDS:
            physical[kind] = _check_count(raw_physical.get(kind), name="physical")
        if set(raw_physical) != set(KINDS):
            raise QuarantineError("binding_physical_kinds")
        raw_visible = data.get("expected_visible")
        visible = None
        if raw_visible is not None:
            if not isinstance(raw_visible, Mapping) or set(raw_visible) != set(KINDS):
                raise QuarantineError("binding_expected_visible")
            visible = {kind: _check_count(raw_visible.get(kind), name="visible") for kind in KINDS}
        return cls(
            decision=decision,
            source_key=source_key,
            library_id=EXPECTED_LIBRARY,
            songs=songs,
            artists=artists,
            expected_physical=physical,
            expected_visible=visible,
        )

    @classmethod
    def load(cls, path, *, expected_decision: str = EXPECTED_DECISION) -> QuarantineBinding:
        import json
        from pathlib import Path

        target = Path(path)
        if target.is_symlink() or not target.is_file():
            raise QuarantineError("binding_file")
        try:
            data = json.loads(target.read_text(encoding="utf-8"))
        except (OSError, ValueError, UnicodeError):
            raise QuarantineError("binding_json") from None
        return cls.from_dict(data, expected_decision=expected_decision)

    @property
    def api_key(self) -> str:
        return self.source_key

    @property
    def manual_total(self) -> int:
        return len(self.songs) + len(self.artists)


def load_binding(path, **kwargs) -> QuarantineBinding:
    return QuarantineBinding.load(path, **kwargs)


def _record_raw(kind: str, record) -> str:
    return record.title if kind == "song" else record.name


def _record_ident(kind: str, record) -> str:
    return getattr(record, kind + "_id")


def _state_key(item) -> tuple[int, str, str, str]:
    if not isinstance(item, (tuple, list)) or len(item) != 4:
        raise QuarantineError("state_shape")
    library, kind, ident, state = item
    if type(library) is not int:
        raise QuarantineFrozen("state_library")
    if kind not in KINDS or not isinstance(ident, str) or not ident:
        raise QuarantineError("state_row")
    if not isinstance(state, str) or state not in ALLOWED_STATES:
        raise QuarantineError("state_unknown")
    return library, kind, ident, state


def validate_states(states, *, library: int = EXPECTED_LIBRARY) -> dict:
    """Validate projected isolation states and return sanitized summaries.

    Native ``D`` (and private ``P``) keys are hidden. At most five native ``D``
    entities are permitted. Any non-scope library freezes the gate.
    """
    state_counts: Counter[str] = Counter()
    by_kind_state: Counter[str] = Counter()
    hidden: set[tuple[int, str, str]] = set()
    d_keys: set[tuple[int, str, str]] = set()
    seen = set()
    for item in states or ():
        lib, kind, ident, state = _state_key(item)
        if (lib, kind, ident) in seen:
            raise QuarantineFrozen("duplicate")
        seen.add((lib, kind, ident))
        if lib != library:
            raise QuarantineFrozen("state_library")
        state_counts[state] += 1
        by_kind_state[f"{kind}:{state}"] += 1
        if state in HIDDEN_STATES:
            hidden.add((lib, kind, ident))
        if state == "D":
            d_keys.add((lib, kind, ident))
    if len(d_keys) != state_counts.get("D", 0) or len(d_keys) > NATIVE_D_MAX:
        raise QuarantineError("native_d_count")
    if len(hidden) > NATIVE_D_MAX + MANUAL_TOTAL:
        raise QuarantineError("quarantine_count")
    return {
        "state_counts": dict(state_counts),
        "by_kind_state": dict(by_kind_state),
        "hidden_keys": hidden,
        "native_d_keys": d_keys,
        "native_quarantined_total": len(d_keys),
    }


class QuarantineGate:
    """Quarantine policy bound to one source/owner/library scope."""

    def __init__(
        self,
        binding: QuarantineBinding | Mapping | None = None,
        *,
        api_key: str | None = None,
        source_key: str | None = None,
        journal_identity=None,
        owner_fingerprint: str | None = None,
        instance: str | None = None,
        canonical_url: str | None = None,
        user: str | None = None,
        library: int = EXPECTED_LIBRARY,
        expected_decision: str = EXPECTED_DECISION,
        partial: bool = True,
    ):
        if isinstance(binding, Mapping):
            binding = QuarantineBinding.from_dict(binding, expected_decision=expected_decision)
        if not isinstance(binding, QuarantineBinding):
            raise QuarantineError("binding")
        if type(library) is not int or library != EXPECTED_LIBRARY or binding.library_id != library:
            raise QuarantineFrozen("library")
        self.binding = binding
        # In the beta binding source_key is the API key used by the digest
        # formulas. A caller can additionally bind it to persisted identity.
        self.api_key = binding.source_key
        if api_key is not None and api_key != self.api_key:
            raise QuarantineFrozen("api_key")
        self.source_key = source_key
        self.journal_identity = journal_identity
        self.owner_fingerprint = owner_fingerprint
        self.instance = instance
        self.canonical_url = canonical_url.rstrip("/") if isinstance(canonical_url, str) else None
        self.user = user
        self.library = library
        self.partial = partial
        self.song_map = {item["id_digest"]: item["full_digest"] for item in binding.songs}
        self.artist_map = {item["id_digest"]: item["full_digest"] for item in binding.artists}
        if len(self.song_map) != MANUAL_SONG_COUNT or len(self.artist_map) != MANUAL_ARTIST_COUNT:
            raise QuarantineFrozen("manual_count")
        self.manual_id_digests = frozenset(self.song_map) | frozenset(self.artist_map)
        self.pass_reports: list[dict] = []
        self._active: dict | None = None
        self.native_d_keys: set[tuple[int, str, str]] = set()
        self.hidden_keys: set[tuple[int, str, str]] = set()
        self.observed_manifest: dict = {}

    # ------------------------------------------------------------- identity
    @property
    def manual_total(self) -> int:
        return self.binding.manual_total

    def verify_identity(
        self,
        *,
        owner_fingerprint: str | None = None,
        source_key: str | None = None,
        instance: str | None = None,
        canonical_url: str | None = None,
        user: str | None = None,
        libraries=None,
    ) -> None:
        if owner_fingerprint is not None and self.owner_fingerprint is not None:
            if owner_fingerprint != self.owner_fingerprint:
                raise QuarantineFrozen("owner")
        if source_key is not None and self.source_key is not None:
            if source_key != self.source_key:
                raise QuarantineFrozen("source_key")
        if instance is not None and self.instance is not None and instance != self.instance:
            raise QuarantineFrozen("instance")
        if (
            canonical_url is not None
            and self.canonical_url is not None
            and canonical_url.rstrip("/") != self.canonical_url
        ):
            raise QuarantineFrozen("canonical_url")
        if user is not None and self.user is not None and user != self.user:
            raise QuarantineFrozen("user")
        if libraries is not None:
            try:
                scoped = {value if type(value) is int else None for value in libraries}
            except (TypeError, ValueError):
                raise QuarantineFrozen("library") from None
            if scoped != {self.library}:
                raise QuarantineFrozen("cross_library")

    def verify_owner(self, identity):
        from .owner import owner_fingerprint

        journal = self.journal_identity if self.journal_identity is not None else identity
        if (
            not self.instance
            or identity.source_key != self.api_key
            or journal.source_key != (self.source_key or self.api_key)
            or owner_fingerprint(journal, self.instance) != self.owner_fingerprint
        ):
            raise QuarantineFrozen("owner")

    def api_proof(self, proof):
        """Unbind a persisted journal manifest for the API scanner only."""
        key = proof.get("source_key")
        if key != self.api_key and (
            key != self.source_key or not key or proof.get("api_source_key") != self.api_key
        ):
            raise QuarantineFrozen("source_key")
        if proof.get("api_source_key", self.api_key) != self.api_key:
            raise QuarantineFrozen("source_key")
        result = dict(proof, source_key=self.api_key)
        result.pop("api_source_key", None)
        return result

    def verify_proof(self, proof, *, source_key=None, baseline=True) -> None:
        if not isinstance(proof, Mapping):
            raise QuarantineFrozen("proof")
        api_key = proof.get("api_source_key")
        if api_key is not None and api_key != self.api_key:
            raise QuarantineFrozen("source_key")
        proof_key = proof.get("source_key")
        if source_key and self.source_key and source_key != self.source_key:
            raise QuarantineFrozen("source_key")
        if proof_key != self.api_key and (
            not proof_key or proof_key != (self.source_key or source_key) or api_key != self.api_key
        ):
            raise QuarantineFrozen("source_key")
        libraries = proof.get("libraries")
        if libraries is None or not isinstance(libraries, (list, tuple)) or not libraries:
            raise QuarantineFrozen("libraries")
        self.verify_identity(libraries=libraries)
        observed = proof.get("observed_libraries")
        self.verify_identity(libraries=observed or [])
        counts = proof.get("authoritative_counts")
        if counts is not None:
            expected = self.binding.expected_physical
            actual = {}
            for kind in KINDS:
                value = counts.get(kind)
                if value is not None and (type(value) is not int or value < 0):
                    raise QuarantineFrozen("counts")
                actual[kind] = value
            for kind, value in actual.items():
                if baseline and value is not None and value != expected[kind]:
                    raise QuarantineError("authoritative_count")
        return None

    # ---------------------------------------------------------------- passes
    def begin_pass(self, *, full: bool = True) -> None:
        self._active = {
            "full": bool(full),
            "hits": {"song": set(), "artist": set()},
            "native_missing": {"song": 0, "album": 0, "artist": 0},
            "dropped_song_edges": 0,
            "dropped_artist_edges": 0,
            "completed": False,
        }

    def abort_pass(self) -> None:
        self._active = None

    def _context(self) -> dict:
        if self._active is None:
            self.begin_pass(full=not self.partial)
        return self._active

    # 命中手工绑定后须复核全文摘要与形态特征，再仅改标 missing=True 以保物理计数并退出公开图
    def _mark_record(self, kind: str, record):
        if not (kind == "artist" and record.library_id is None) and (
            type(record.library_id) is not int or record.library_id != self.library
        ):
            raise QuarantineFrozen("cross_library")
        ident = _record_ident(kind, record)
        ident_digest = id_digest(self.api_key, kind, ident, self.library)
        table = self.song_map if kind == "song" else self.artist_map if kind == "artist" else {}
        if ident_digest not in table:
            if getattr(record, "missing", False):
                self._context()["native_missing"][kind] += 1
            return record, False
        library = getattr(record, "library_id", None)
        if kind == "song":
            if library != self.library:
                raise QuarantineFrozen("bound_library")
        elif library not in (None, self.library):
            raise QuarantineFrozen("bound_library")
        if getattr(record, "missing", False):
            raise QuarantineError("manual_already_missing")
        raw = _record_raw(kind, record)
        if (
            not isinstance(raw, str)
            or full_digest(self.api_key, kind, ident, raw, self.library) != table[ident_digest]
        ):
            raise QuarantineError("digest_drift")
        if kind == "song":
            if (
                len(raw.encode("utf-8")) != 21
                or not has_credentials(raw)
                or CONTROL.search(raw)
                or PRIVATE_TITLE.fullmatch(raw)
                or not SECRET_KW_RE.search(raw)
            ):
                raise QuarantineError("song_shape")
        else:
            if raw.strip() or len(raw.encode("utf-8")) != 1:
                raise QuarantineError("artist_shape")
        hits = self._context()["hits"][kind]
        if ident_digest in hits:
            raise QuarantineFrozen("duplicate")
        hits.add(ident_digest)
        return replace(record, missing=True), True

    def _mark_edge(self, edge) -> bool:
        """Return True to keep the edge, False to drop it as quarantined."""
        context = self._context()
        if type(edge.library_id) is not int or edge.library_id != self.library:
            raise QuarantineFrozen("cross_library")
        if not context["full"] and (
            (self.library, edge.entity_kind, edge.entity_id) in self.hidden_keys
            or (self.library, "artist", edge.artist_id) in self.hidden_keys
        ):
            return False
        artist_digest = id_digest(self.api_key, "artist", edge.artist_id, self.library)
        if artist_digest in self.artist_map:
            if edge.library_id != self.library:
                raise QuarantineFrozen("bound_edge_library")
            context["dropped_artist_edges"] += 1
            return False
        entity_kind = getattr(edge, "entity_kind", None)
        if entity_kind in ("song", "artist", "album"):
            ident_digest = id_digest(self.api_key, entity_kind, edge.entity_id, self.library)
            table = (
                self.song_map
                if entity_kind == "song"
                else self.artist_map
                if entity_kind == "artist"
                else {}
            )
            if ident_digest in table:
                if edge.library_id != self.library:
                    raise QuarantineFrozen("bound_edge_library")
                if entity_kind == "song":
                    context["dropped_song_edges"] += 1
                else:
                    context["dropped_artist_edges"] += 1
                return False
        return True

    def filter_batch(self, batch, *, full: bool | None = None):
        """Mark bound entities missing and prune their edges in one batch."""
        from app.sync_sources import SyncBatch

        context = self._context()
        if full is None:
            full = context["full"]
        if full:
            context["full"] = True
        new_songs = []
        for song in batch.songs:
            marked, _hit = self._mark_record("song", song)
            new_songs.append(marked)
        new_albums = []
        for album in batch.albums:
            self._mark_record("album", album)
            new_albums.append(album)
        new_artists = []
        for artist in batch.artists:
            marked, _hit = self._mark_record("artist", artist)
            new_artists.append(marked)
        new_edges = []
        for edge in batch.artist_edges:
            if self._mark_edge(edge):
                new_edges.append(edge)
        if getattr(batch, "complete", False):
            context["completed"] = True
        return SyncBatch(
            songs=tuple(new_songs),
            albums=tuple(new_albums),
            artists=tuple(new_artists),
            artist_edges=tuple(new_edges),
            checkpoint=dict(getattr(batch, "checkpoint", {}) or {}),
            complete=getattr(batch, "complete", False),
        )

    # Compatibility with BetaQuarantineSyncSource-style helpers.
    def filter_records(self, records, edges=()):
        """Partial/incremental filtering without demanding all 3 hits."""
        self._context()
        out_records = []
        for record in records:
            kind = (
                "song"
                if hasattr(record, "song_id")
                else "album"
                if hasattr(record, "album_id")
                else "artist"
            )
            marked, _hit = self._mark_record(kind, record)
            out_records.append(marked)
        out_edges = [edge for edge in edges if self._mark_edge(edge)]
        return tuple(out_records), tuple(out_edges)

    def end_pass(self, *, completed: bool, full: bool | None = None) -> dict:
        context = self._active
        if context is None:
            raise QuarantineError("pass_state")
        if full is None:
            full = context["full"]
        try:
            if full:
                if not completed or not context["completed"]:
                    raise QuarantineError("incomplete_scan")
                hits_songs = set(context["hits"]["song"])
                hits_artists = set(context["hits"]["artist"])
                if hits_songs != set(self.song_map) or hits_artists != set(self.artist_map):
                    raise QuarantineError("manual_hit_mismatch")
            report = {
                "missing_songs": len(context["hits"]["song"]),
                "missing_artists": len(context["hits"]["artist"]),
                "native_missing_by_kind": dict(context["native_missing"]),
                "native_missing_total": sum(context["native_missing"].values()),
                "dropped_song_edges": context["dropped_song_edges"],
                "dropped_artist_edges": context["dropped_artist_edges"],
            }
            if full:
                self.pass_reports.append(report)
            return report
        finally:
            self._active = None

    def verify_two_pass(self) -> dict:
        if len(self.pass_reports) != 2 or self.pass_reports[0] != self.pass_reports[1]:
            raise QuarantineError("pass_symmetry")
        return dict(self.pass_reports[-1])

    @property
    def latest_report(self) -> dict | None:
        return dict(self.pass_reports[-1]) if self.pass_reports else None

    # ------------------------------------------------------------ validation
    def _doc_key_leak(self, kind, ident, library) -> bool:
        digest = id_digest(self.api_key, kind, ident, self.library)
        table = self.song_map if kind == "song" else self.artist_map if kind == "artist" else {}
        if digest in table:
            return True
        if (library, kind, ident) in self.native_d_keys:
            return True
        for hidden in getattr(self, "hidden_keys", ()):
            if hidden == (library, kind, ident):
                return True
        return False

    # 发往 Rust 批次或整代发布前的最后一道零泄露闸门，逐行核查实体自身及全部出边目标
    def check_public_rows(self, rows, *, hidden=(), library: int = EXPECTED_LIBRARY) -> dict:
        """Pre-batch/pre-publish zero-leak check for public Doc rows."""
        hidden_set = set(hidden) | set(self.native_d_keys)
        checked = 0
        leaks = 0
        residual = 0
        for row in rows:
            if not isinstance(row, Mapping):
                raise QuarantineError("row_shape")
            key = row.get("key")
            if not isinstance(key, Mapping) or key.get("kind") not in KINDS:
                raise QuarantineError("row_key")
            row_library = row.get("library")
            if type(row_library) not in (str, int) or str(row_library) != "1":
                raise QuarantineFrozen("row_library")
            row_library = int(row_library)
            if row_library != self.library:
                raise QuarantineFrozen("cross_library")
            kind, ident = key["kind"], key.get("id")
            if not isinstance(ident, str) or not ident:
                raise QuarantineError("row_id")
            if (row_library, kind, ident) in hidden_set or self._doc_key_leak(
                kind, ident, row_library
            ):
                leaks += 1
                raise QuarantineLeak("entity_leak")
            for edge in row.get("edges", ()) or ():
                if not isinstance(edge, Mapping):
                    raise QuarantineError("edge_shape")
                target = edge.get("to")
                if not isinstance(target, Mapping) or target.get("kind") not in KINDS:
                    raise QuarantineError("edge_target")
                tkind, tid = target["kind"], target.get("id")
                if not isinstance(tid, str) or not tid:
                    raise QuarantineError("edge_target")
                if (row_library, tkind, tid) in hidden_set or self._doc_key_leak(
                    tkind, tid, row_library
                ):
                    residual += 1
                    raise QuarantineLeak("edge_leak")
            checked += 1
        return {"rows": checked, "leaks": leaks, "residual_edges": residual}

    def update_from_manifest(self, data, *, binding=None) -> dict:
        return validate_full_manifest(
            data,
            gate=self,
            binding=binding or self.binding,
            pass_reports=self.pass_reports,
        )


# Public alias matching the contract name.
Quarantine = QuarantineGate


class QuarantineSyncSource(NavidromeApiSyncSource):
    """Wrap an M3 source with the unified 3+5 quarantine gate."""

    def __init__(self, source, gate: QuarantineGate, *, full_requires_symmetry=True):
        self.source = source
        self.gate = gate
        self.quarantine_gate = gate
        self.full_requires_symmetry = full_requires_symmetry

    def __getattr__(self, name):
        return getattr(self.source, name)

    @property
    def pass_reports(self):
        return self.gate.pass_reports

    @property
    def verified_names(self):
        return getattr(self.source, "verified_names", ())

    def delta_identity(self):
        return self.source.delta_identity()

    def source_proof(self):
        return dict(self._proof)

    async def probe_identity(self):
        identity, capabilities = await self.source.probe_identity()
        self.authorized_libraries = self.source.authorized_libraries
        self.gate.verify_identity(libraries=self.authorized_libraries, user=identity.navidrome_user)
        self.gate.verify_owner(identity)
        if (
            not self.gate.instance
            or not self.gate.user
            or not self.gate.canonical_url
            or self.source.delta_identity()[1]["canonical_url"] != self.gate.canonical_url
            or identity.source_key != self.gate.api_key
        ):
            raise QuarantineFrozen("source_key")
        return identity, capabilities

    async def refresh_proof(self, **kwargs):
        self.gate.pass_reports.clear()
        proof = await super().refresh_proof(**kwargs)
        self.gate.verify_proof(proof)
        if proof["authoritative_counts"] != self.gate.binding.expected_physical:
            raise QuarantineFrozen("authoritative_count")
        return proof

    # 全量拉取时同步跑本地投影，核对原生 D 集合恰为 5 项且前后不变，异常即中止当前 pass
    async def iter_full_batches(self, *args, expected_totals=None, **kwargs):
        from .isolation import Projection

        projection = Projection(self.gate.api_key, self.verified_names)
        self.gate.begin_pass(full=True)
        completed = False
        try:
            async for batch in self.source.iter_full_batches(
                *args, expected_totals=expected_totals, **kwargs
            ):
                if getattr(batch, "complete", False):
                    completed = True
                filtered = self.gate.filter_batch(batch, full=True)
                for kind in KINDS:
                    for record in getattr(filtered, kind + "s"):
                        if not record.missing:
                            projection.record(kind, record)
                yield filtered
            if not completed:
                raise QuarantineError("incomplete_scan")
            native = {key for key, state in projection.states.items() if state == "D"}
            if (
                len(native) != NATIVE_D_MAX
                or projection.hidden != native
                or self.gate.native_d_keys
                and native != self.gate.native_d_keys
            ):
                raise QuarantineFrozen("native_d_drift")
            self.gate.native_d_keys = native
            self.gate.hidden_keys = native.copy()
            self.gate.end_pass(completed=True, full=True)
            if self.full_requires_symmetry and expected_totals is not None:
                self.gate.verify_two_pass()
        except BaseException:
            self.gate.abort_pass()
            raise

    def iter_full_batches_sync(self, *args, expected_totals=None, **kwargs):
        raise TypeError("iter_full_batches is asynchronous")

    async def iter_delta_batches(self, checkpoint, deadline, *, clock, sleep, **kwargs):
        self.gate.begin_pass(full=False)
        try:
            async for batch in self.source.iter_delta_batches(
                checkpoint, deadline, clock=clock, sleep=sleep, **kwargs
            ):
                yield self.gate.filter_batch(batch, full=False)
        finally:
            context = self.gate._active
            if context is not None:
                self.gate.end_pass(completed=bool(context.get("completed")), full=False)


# 闭环校验全量清单：物理数、原生 missing、手工 3 项、原生 5 项与实发可见计数必须严丝合缝
def validate_manifest(
    data,
    *,
    gate: QuarantineGate | None = None,
    binding: QuarantineBinding | Mapping | None = None,
    pass_reports=None,
    source_key: str | None = None,
    require_two_pass: bool = True,
) -> dict:
    """Validate a full-scan manifest against the frozen 3+5 quarantine set."""
    if not isinstance(data, Mapping):
        raise QuarantineError("manifest")
    if gate is None:
        if isinstance(binding, QuarantineBinding):
            gate = QuarantineGate(binding)
        elif isinstance(binding, Mapping):
            gate = QuarantineGate(binding)
        else:
            raise QuarantineError("binding")
    binding = binding if isinstance(binding, QuarantineBinding) else gate.binding
    reports = list(gate.pass_reports if pass_reports is None else pass_reports)
    if require_two_pass:
        if len(reports) != 2 or reports[0] != reports[1]:
            raise QuarantineError("pass_symmetry")
    elif len(reports) < 1:
        raise QuarantineError("pass_report")
    report = reports[-1]
    if report.get("missing_songs") != MANUAL_SONG_COUNT:
        raise QuarantineError("manual_song_count")
    if report.get("missing_artists") != MANUAL_ARTIST_COUNT:
        raise QuarantineError("manual_artist_count")
    native_by_kind = dict(report.get("native_missing_by_kind") or {})
    for kind in KINDS:
        value = native_by_kind.get(kind, 0)
        if type(value) is not int or value < 0:
            raise QuarantineError("native_missing")
    native_total = report.get("native_missing_total")
    if type(native_total) is not int or native_total != sum(
        native_by_kind.get(k, 0) for k in KINDS
    ):
        raise QuarantineError("native_missing_total")

    proof = data.get("proof")
    if not isinstance(proof, Mapping):
        raise QuarantineError("proof")
    api_key = gate.api_key
    data_api_key = data.get("api_source_key")
    if data_api_key is not None and data_api_key != api_key:
        raise QuarantineFrozen("source_key")
    data_source_key = data.get("source_key")
    proof_key = proof.get("source_key")
    if data_source_key != proof_key or data_api_key != proof.get("api_source_key"):
        raise QuarantineFrozen("source_key")
    gate.verify_proof(proof, source_key=source_key)

    auth_counts = dict(proof.get("authoritative_counts") or {})
    expected_physical = binding.expected_physical
    for kind in KINDS:
        if auth_counts.get(kind) != expected_physical[kind]:
            raise QuarantineError("authoritative_count")
    physical = dict(data.get("physical") or {})
    for kind in KINDS:
        if physical.get(kind) != expected_physical[kind]:
            raise QuarantineError("physical_count")
    if physical.get("missing") != native_total + MANUAL_TOTAL:
        raise QuarantineError("physical_missing")

    states = validate_states(data.get("states") or (), library=gate.library)
    if len(states["native_d_keys"]) != NATIVE_D_MAX or states["state_counts"].get("P"):
        raise QuarantineFrozen("native_d_count")
    if gate.native_d_keys and gate.native_d_keys != states["native_d_keys"]:
        raise QuarantineFrozen("native_d_drift")

    summary = {
        "libraries": [gate.library],
        "physical": {k: physical.get(k) for k in KINDS},
        "authoritative_counts": {k: auth_counts.get(k) for k in KINDS},
        "native_missing_by_kind": native_by_kind,
        "native_missing_total": native_total,
        "isolation_state_counts": states["state_counts"],
        "isolation_by_kind_state": states["by_kind_state"],
        "native_quarantined_total": states["native_quarantined_total"],
        "manual_missing_total": MANUAL_TOTAL,
        "total_quarantined": states["native_quarantined_total"] + MANUAL_TOTAL,
        "edge_count": len(data.get("edges", ()) or ()),
        "hidden_keys": states["hidden_keys"],
        "native_d_keys": states["native_d_keys"],
    }
    if data.get("counts") is not None:
        summary["visible_counts"] = validate_visible_counts(
            data["counts"],
            physical=physical,
            native_missing_by_kind=native_by_kind,
            by_kind_state=states["by_kind_state"],
            binding=binding,
        )
    gate.native_d_keys = set(states["native_d_keys"])
    gate.hidden_keys = set(states["hidden_keys"])
    gate.observed_manifest = summary
    return summary


def validate_full_manifest(data, **kwargs) -> dict:
    return validate_manifest(data, **kwargs)


def validate_visible_counts(
    counts,
    physical=None,
    native_missing_by_kind=None,
    by_kind_state=None,
    *,
    binding: QuarantineBinding | None = None,
    **kwargs,
) -> list[int]:
    if physical is None:
        physical = kwargs.pop("physical", None)
    if native_missing_by_kind is None:
        native_missing_by_kind = kwargs.pop("native_missing_by_kind", None)
    if by_kind_state is None:
        by_kind_state = kwargs.pop("by_kind_state", None)
    if kwargs:
        raise TypeError("unexpected keyword argument")
    if physical is None or native_missing_by_kind is None or by_kind_state is None:
        raise TypeError("physical, native_missing_by_kind and by_kind_state are required")
    if isinstance(counts, Mapping):
        values = [counts.get(kind) for kind in KINDS]
    else:
        try:
            values = list(counts)
        except TypeError:
            raise QuarantineError("counts") from None
    if len(values) != 3 or any(type(value) is not int or value < 0 for value in values):
        raise QuarantineError("counts")
    if set(native_missing_by_kind) - set(KINDS) or any(
        type(value) is not int or value < 0 for value in native_missing_by_kind.values()
    ):
        raise QuarantineError("native_missing")
    manual = {"song": MANUAL_SONG_COUNT, "album": 0, "artist": MANUAL_ARTIST_COUNT}
    expected = [
        physical["song"]
        - native_missing_by_kind.get("song", 0)
        - manual["song"]
        - by_kind_state.get("song:D", 0),
        physical["album"]
        - native_missing_by_kind.get("album", 0)
        - manual["album"]
        - by_kind_state.get("album:D", 0),
        physical["artist"]
        - native_missing_by_kind.get("artist", 0)
        - manual["artist"]
        - by_kind_state.get("artist:D", 0),
    ]
    if values != expected:
        raise QuarantineError("visible_counts")
    if binding is not None and binding.expected_visible is not None:
        configured = [binding.expected_visible[kind] for kind in KINDS]
        # Older beta manifests pin totals after manual and D exclusions,
        # before the native missing rows are removed. Require one consistent
        # convention across all three kinds.
        pre_missing = [value + native_missing_by_kind.get(kind, 0)
                       for kind, value in zip(KINDS, values)]
        if configured not in (values, pre_missing):
            raise QuarantineError("visible_counts")
    return values


def pre_publish_gate(
    *,
    counts,
    physical,
    native_missing_by_kind,
    isolation_by_kind_state,
    rows=(),
    hidden=(),
    gate: QuarantineGate,
    sent: int,
    binding: QuarantineBinding | None = None,
    leaks: int = 0,
    residual_edge_leaks: int = 0,
) -> dict:
    if type(sent) is not int or sent <= 0:
        raise QuarantineError("empty_scan")
    if leaks or residual_edge_leaks:
        raise QuarantineLeak("pre_publish")
    checked = gate.check_public_rows(rows, hidden=hidden)
    validate_visible_counts(
        counts,
        physical=physical,
        native_missing_by_kind=native_missing_by_kind,
        by_kind_state=isolation_by_kind_state,
        binding=binding or gate.binding,
    )
    return {
        "sent": sent,
        "rows": checked["rows"],
        "leaks": checked["leaks"],
        "residual_edges": checked["residual_edges"],
    }


# 区分物理删除与 V->D 隔离转移：原名触发隔离时不能按真删除发 tombstone
def state_transitions(previous_states, current_states) -> dict:
    """Classify isolation transitions; ``V->D`` is a quarantine, not deletion."""
    previous = {}
    for key, state in _state_map(previous_states).items():
        previous[key] = state
    current = _state_map(current_states)
    newly_hidden = []
    newly_visible = []
    changed = []
    for key in sorted(set(previous) | set(current)):
        old = previous.get(key)
        new = current.get(key)
        if old == new:
            continue
        changed.append((key, old, new))
        old_visible = old in PUBLIC_STATES
        new_visible = new in PUBLIC_STATES
        if old_visible and not new_visible:
            newly_hidden.append(key)
        elif not old_visible and new_visible:
            newly_visible.append(key)
    return {
        "newly_hidden": tuple(newly_hidden),
        "newly_visible": tuple(newly_visible),
        "changed": tuple(changed),
        "v_to_d": tuple(key for key, old, new in changed if old == "V" and new == "D"),
    }


def _state_map(states) -> dict:
    result = {}
    if isinstance(states, Mapping):
        for key, state in states.items():
            if not isinstance(key, tuple) or len(key) != 3:
                raise QuarantineError("state_shape")
            library, kind, ident = key
            if kind not in KINDS or not isinstance(ident, str):
                raise QuarantineError("state_row")
            if state not in ALLOWED_STATES:
                raise QuarantineError("state_unknown")
            result[(int(library), kind, ident)] = state
        return result
    for item in states or ():
        library, kind, ident, state = _state_key(item)
        result[(library, kind, ident)] = state
    return result


def validate_zero_leaks(rows, gate: QuarantineGate, *, hidden=()):
    return gate.check_public_rows(rows, hidden=hidden)


__all__ = [
    "ALLOWED_STATES",
    "EXPECTED_DECISION",
    "EXPECTED_LIBRARY",
    "HIDDEN_STATES",
    "MANUAL_ARTIST_COUNT",
    "MANUAL_SONG_COUNT",
    "MANUAL_TOTAL",
    "NATIVE_D_MAX",
    "PUBLIC_STATES",
    "Quarantine",
    "QuarantineBinding",
    "QuarantineError",
    "QuarantineFrozen",
    "QuarantineGate",
    "QuarantineLeak",
    "QuarantineSyncSource",
    "TOTAL_QUARANTINE_MAX",
    "full_digest",
    "id_digest",
    "load_binding",
    "pre_publish_gate",
    "sha256_text",
    "state_transitions",
    "validate_full_manifest",
    "validate_manifest",
    "validate_states",
    "validate_visible_counts",
    "validate_zero_leaks",
]
