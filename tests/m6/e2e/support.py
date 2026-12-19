"""Recorded/recording stubs and real immutable snapshot builders for M6 T-27d e2e."""

from __future__ import annotations

import itertools
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from app.config import Settings
from app.m5_kb.bindings import Bindings
from app.m5_kb.build import build, open_kb
from app.m5_kb.m6_contract import (
    AlbumDecision,
    AlbumSeed,
    CandidatePlan,
    FactSet,
    StagedDelta,
)
from app.m5_kb.match import Song
from app.m5_kb.normalize import dictionary_digest
from app.m5_kb.runtime import Runtime
from app.m5_kb.sources.cache import canonical, digest, inventory, store_page
from app.m6_rollout import (
    AlbumState,
    CandidateArtifact,
    CandidateBuildRequest,
    RolloutEngine,
    RolloutTuple,
)
from tests.m6.fixtures import golden_v1 as golden

INSTANCE = "local"
LIBRARY = "1"
NEW_ALBUM_ID = "ultraman-ost"
NEW_ALBUM_KEY = f"{INSTANCE}:{LIBRARY}:{NEW_ALBUM_ID}"
NEW_WORK_ID = "bangumi:subject:9"
RID_BASE = "mb:recording:00000000-0000-4000-8000-000000000001"
RID_NEW = "mb:recording:00000000-0000-4000-8000-000000000003"
PID = "vgmdb:artist:1"
WID_BASE = "bangumi:subject:2"

OLD_DOC = {
    "key": {"kind": "song", "id": "star"},
    "library": LIBRARY,
    "instance": INSTANCE,
    "name": "Star",
    "aliases": ["Stars OST"],
    "genres": [],
    "year": 2020,
    "duration_ms": 182000,
    "version": "unknown",
    "mbid": None,
    "isrc": None,
    "edges": [],
}
NEW_DOC = {
    "key": {"kind": "song", "id": "ultraman-theme"},
    "library": LIBRARY,
    "instance": INSTANCE,
    "name": "光之主题",
    "aliases": ["奥特曼 电视原声带"],
    "genres": [],
    "year": 2024,
    "duration_ms": 200000,
    "version": "unknown",
    "mbid": None,
    "isrc": None,
    "edges": [],
}

BASE_ROWS = [
    {"kind": "work", "id": WID_BASE, "name": "Star Works", "media": "anime"},
    {"kind": "person", "id": PID, "name": "Author"},
    {"kind": "recording", "id": RID_BASE, "name": "Star", "duration": 182000, "year": 2020},
    {"kind": "performer", "rid": RID_BASE, "pid": PID},
    {
        "kind": "track",
        "release": "vgmdb:album:2",
        "rid": RID_BASE,
        "catalog": "V-1",
        "album": "Stars OST",
        "disc": 1,
        "track": 1,
    },
    {"kind": "edge", "rid": RID_BASE, "wid": WID_BASE, "relation": "op"},
    {"kind": "credit", "rid": RID_BASE, "pid": PID, "role": "composer"},
    {"kind": "alias", "id": WID_BASE, "name": "Series", "locale": "en", "verified": True},
]
NEW_ROWS = [
    *BASE_ROWS,
    {"kind": "work", "id": NEW_WORK_ID, "name": golden.L1_ROOTS_GOLDEN[0]["variants"][0],
     "media": "anime"},
    {"kind": "recording", "id": RID_NEW, "name": "光之主题", "duration": 200000, "year": 2024},
    {"kind": "performer", "rid": RID_NEW, "pid": PID},
    {
        "kind": "track",
        "release": "vgmdb:album:9",
        "rid": RID_NEW,
        "catalog": "V-9",
        "album": "奥特曼 电视原声带",
        "disc": 1,
        "track": 1,
    },
    {"kind": "edge", "rid": RID_NEW, "wid": NEW_WORK_ID, "relation": "op"},
    {"kind": "credit", "rid": RID_NEW, "pid": PID, "role": "composer"},
    {
        "kind": "alias",
        "id": NEW_WORK_ID,
        "name": golden.L1_ROOTS_GOLDEN[0]["variants"][1],
        "locale": "ja",
        "verified": True,
    },
    {
        "kind": "alias",
        "id": NEW_WORK_ID,
        "name": golden.L1_ROOTS_GOLDEN[0]["variants"][2],
        "locale": "en",
        "verified": True,
    },
]

_DUMP_FIELDS = [
    "work",
    "person",
    "recording",
    "alias",
    "link",
    "edge",
    "credit",
    "track",
    "performer",
]


def write_cache(path: Path, rows) -> None:
    seeds = [
        {
            "source": "bangumi",
            "route": "dump",
            "id": "1",
            "revision": "1",
            "locale": "zh",
            "page": index,
            "pages": 2,
            "license": "synthetic",
            "fields": _DUMP_FIELDS,
        }
        for index in (1, 2)
    ]
    keys = inventory(seeds)
    objects = {
        key: store_page(path, canonical({"facts": rows[index::2]}), fetched=0)
        for index, key in enumerate(keys)
    }
    manifest = {"seeds": seeds, "inventory": digest(sorted(keys)), "objects": objects}
    (path / "manifest.json").write_bytes(canonical(manifest))


@dataclass(frozen=True)
class Snapshot:
    snapshot_dir: str
    bindings_path: str
    kb_version: str
    bindings_digest: str
    dictionary_digest: str
    rows: tuple[dict, ...]
    counts: dict

    @property
    def inventory_digest(self) -> str:
        return sha256(
            canonical(
                {
                    "kb_version": self.kb_version,
                    "bindings_digest": self.bindings_digest,
                    "rows": list(self.rows),
                }
            )
        ).hexdigest()


def new_seed(
    *,
    source_rev: str = "rev-1",
    member_digest: str = "",
) -> AlbumSeed:
    digest_value = member_digest or sha256(
        canonical({"album": NEW_ALBUM_ID, "rows": list(NEW_ROWS)})
    ).hexdigest()
    return AlbumSeed(
        INSTANCE,
        LIBRARY,
        NEW_ALBUM_ID,
        source_rev=source_rev,
        member_digest=digest_value,
        public_title="奥特曼 电视原声带",
        year=2024,
    )


def build_snapshot(
    root: Path,
    *,
    include_new: bool = False,
    extra_doc: bool = True,
) -> Snapshot:
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    rows = NEW_ROWS if include_new else BASE_ROWS
    write_cache(root, rows)
    rules = root / "rules.yaml"
    rules.write_bytes(canonical({"rules": []}))
    version = build(root, root, rules)
    kb = open_kb(root)
    writer = Bindings(root / "bindings.db", kb)
    docs_rows = [OLD_DOC]
    bindings_rows = [
        (OLD_DOC, Song("Star", "Author", "Stars OST", duration_ms=182000, year=2020))
    ]
    if include_new and extra_doc:
        docs_rows.append(NEW_DOC)
        bindings_rows.append(
            (
                NEW_DOC,
                Song(
                    "光之主题",
                    "Author",
                    "奥特曼 电视原声带",
                    duration_ms=200000,
                    year=2024,
                ),
            )
        )
    try:
        writer.update(INSTANCE, bindings_rows, replace_all=True)
    finally:
        writer.close()
        kb.close()
    bindings_bytes = (root / "bindings.db").read_bytes()
    counts = {
        "albums": 2 if include_new and extra_doc else 1,
        "songs": 2 if include_new and extra_doc else 1,
        "artists": 1,
    }
    return Snapshot(
        snapshot_dir=str(root),
        bindings_path=str(root / "bindings.db"),
        kb_version=version,
        bindings_digest=sha256(bindings_bytes).hexdigest(),
        dictionary_digest=dictionary_digest(),
        rows=tuple(docs_rows),
        counts=counts,
    )


def artifact_from_snapshot(
    snapshot: Snapshot,
    generation: str,
    *,
    base_generation: str = "",
    revision: int = 1,
    seq: int = 0,
    deletion_fence: int = 0,
    metadata: dict | None = None,
    **overrides,
) -> CandidateArtifact:
    identity = RolloutTuple(
        generation,
        revision,
        seq,
        snapshot.kb_version,
        snapshot.bindings_digest,
        snapshot.dictionary_digest,
    )
    values = {
        "tuple": identity,
        "snapshot_dir": snapshot.snapshot_dir,
        "bindings_path": snapshot.bindings_path,
        "digests": {
            "kb": snapshot.kb_version,
            "bindings": snapshot.bindings_digest,
            "dictionary": snapshot.dictionary_digest,
            "inventory": snapshot.inventory_digest,
        },
        "counts": snapshot.counts,
        "ambiguity": 0,
        "isolation_leaks": 0,
        "cross_library": 0,
        "dangling_edges": 0,
        "work_coverage_missing": 0,
        "dual_index_consistent": True,
        "shadow_consistent": True,
        "dual_index_tuples": {"candidate": identity.as_tuple(), "shadow": identity.as_tuple()},
        "deletion_fence": deletion_fence,
        "epoch": "epoch-1",
        "source_instance": INSTANCE,
        "metadata": {
            "base_generation": base_generation,
            "rows": list(snapshot.rows),
            "expected_counts": snapshot.counts,
            "watermark_consistent": True,
            "authorized": True,
            "inventory_digest": snapshot.inventory_digest,
            **(metadata or {}),
        },
    }
    values.update(overrides)
    return CandidateArtifact(**values)


class RecordingPoller:
    def __init__(self):
        self.deltas: list[StagedDelta] = []
        self.calls: list[object] = []

    def enqueue(self, delta: StagedDelta) -> None:
        self.deltas.append(delta)

    def poll(self, checkpoint=None):
        self.calls.append(checkpoint)
        if self.deltas:
            return self.deltas.pop(0)
        return None


class RecordingDiscovery:
    def __init__(self):
        self.calls: list[AlbumSeed] = []
        self.by_album = {
            NEW_ALBUM_ID: FactSet(
                canonical_name=golden.L1_ROOTS_GOLDEN[0]["variants"][0],
                verified_names=tuple(golden.L1_ROOTS_GOLDEN[0]["variants"]),
                media="anime",
                public_ids={"bangumi": NEW_WORK_ID.rsplit(":", 1)[-1]},
                parent=None,
                evidence=("canonical_name", "soundtrack_release", "authoritative_type"),
                reason="candidate",
            )
        }

    def discover(self, seed: AlbumSeed) -> FactSet:
        self.calls.append(seed)
        return self.by_album.get(
            seed.album_id,
            FactSet(canonical_name=seed.public_title, reason="reject"),
        )


class RecordingBinder:
    """Implements T-27b resolve/build with real immutable snapshot builds."""

    def __init__(self, workspace: Path):
        self.workspace = Path(workspace)
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.resolve_calls: list[tuple] = []
        self.build_calls: list[CandidateBuildRequest] = []
        self._counter = itertools.count(1)
        self.snapshots: dict[str, Snapshot] = {}

    def resolve_album(self, facts: FactSet, seed: AlbumSeed, members=()) -> AlbumDecision:
        self.resolve_calls.append((facts, seed, tuple(members)))
        work_id = NEW_WORK_ID if facts.public_ids else None
        return AlbumDecision(
            f"{seed.instance}:{seed.library}:{seed.album_id}",
            wid=work_id,
            relation="op" if work_id else None,
            score=1000 if work_id else 0,
            evidence_ids=tuple(facts.evidence),
            reason="qualified" if work_id else "rejected",
        )

    def build_candidate(self, request: CandidateBuildRequest) -> CandidateArtifact:
        self.build_calls.append(request)
        number = next(self._counter)
        generation = request.plan.generation or f"gen-candidate-{number}"
        include_new = (
            NEW_ALBUM_KEY in request.albums
            or any(seed.album_id == NEW_ALBUM_ID for seed in request.seeds)
        ) and NEW_ALBUM_KEY not in request.deletions
        root = self.workspace / f"build-{number:03d}-{generation}"
        snapshot = build_snapshot(root, include_new=include_new)
        artifact = artifact_from_snapshot(
            snapshot,
            generation,
            base_generation=request.plan.base_generation or "gen-base",
            revision=number,
            # Both replicas share the journal watermark at seq 0.
            seq=0,
            deletion_fence=request.deletion_fence,
            metadata={
                "base_generation": request.plan.base_generation or "gen-base",
                "built_generation": generation,
                "watermark": request.checkpoint,
            },
        )
        self.snapshots[generation] = snapshot
        return artifact


class StaticSource:
    def __init__(self, state: AlbumState | None):
        self.state = state
        self.calls: list[str] = []

    def lookup(self, key: str):
        self.calls.append(key)
        return self.state


@dataclass
class Harness:
    engine: RolloutEngine
    runtime: Runtime
    poller: RecordingPoller
    discovery: RecordingDiscovery
    binder: RecordingBinder
    source: StaticSource
    baseline_artifact: CandidateArtifact
    baseline_snapshot: Snapshot


def make_delta(
    checkpoint=("cp", 1),
    *,
    affected=(NEW_ALBUM_KEY,),
    events=(),
    revision: int = 1,
) -> StagedDelta:
    return StagedDelta(
        events=events,
        affected_albums=affected,
        checkpoint=checkpoint,
        digest=sha256(repr((checkpoint, affected, events)).encode()).hexdigest(),
        generation="gen-base",
        revision=revision,
        seq=revision,
        epoch="epoch-1",
    )


def make_harness(
    tmp_path: Path,
    *,
    fault=None,
    probe=None,
    auto_promote: bool = True,
    poller: RecordingPoller | None = None,
    source_state: AlbumState | None = None,
    max_stale_rebuilds: int = 8,
) -> Harness:
    baseline_root = Path(tmp_path) / "baseline"
    baseline_snapshot = build_snapshot(baseline_root, include_new=False)
    baseline_artifact = artifact_from_snapshot(
        baseline_snapshot,
        "gen-base",
        base_generation="",
        revision=1,
        seq=0,
    )
    runtime = Runtime(Settings(work_kb_source_instance=INSTANCE))
    poller = poller if poller is not None else RecordingPoller()
    discovery = RecordingDiscovery()
    binder = RecordingBinder(Path(tmp_path) / "candidates")
    seed = new_seed()
    state = source_state or AlbumState(
        NEW_ALBUM_KEY,
        seed=seed,
        member_digest=seed.member_digest,
        authorized=True,
        deleted=False,
        source_rev=seed.source_rev,
    )
    source = StaticSource(state)
    def authorized_probe(artifact):
        response = engine.search_response(
            "Star", generation=artifact.generation, authorized=True, record=False,
        )
        return {"authorized": response.authorized, "ok": response.count == 1}

    engine = RolloutEngine(
        runtime=runtime,
        poller=poller,
        discovery=discovery,
        binder=binder,
        source=source,
        fault=fault,
        probe=probe or authorized_probe,
        auto_promote=auto_promote,
        max_stale_rebuilds=max_stale_rebuilds,
    )
    engine.reconciler.last_full_at = engine.reconciler.clock()
    engine.adopt_baseline(baseline_artifact)
    return Harness(
        engine,
        runtime,
        poller,
        discovery,
        binder,
        source,
        baseline_artifact,
        baseline_snapshot,
    )


def new_album_delta(checkpoint=("cp", 1)) -> StagedDelta:
    return make_delta(checkpoint)


def plan_for(generation: str, *, base: str = "gen-base") -> CandidatePlan:
    return CandidatePlan(
        generation=generation,
        base_generation=base,
        affected_albums=(NEW_ALBUM_KEY,),
    )
