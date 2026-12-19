"""Frozen M6 v1 golden fixtures shared by T-27a through T-27d.

All identifiers, titles and environment values below are synthetic fixtures.
They are not production library content, credentials or acceptance denominators.
"""

import json
from hashlib import sha256

from app.m5_kb import m6_contract as contract

GOLDEN_VERSION = "m6-v1"

CONTRACT_CONSTANTS_GOLDEN = {
    "CONTRACT_VERSION": "v1",
    "MAX_SERIES_CLOSURE": 24,
    "ALBUM_SCORE_MIN": 900,
    "ALBUM_MARGIN_MIN": 150,
    "L3_MAX_BYTES": 2048,
    "L3_MIN_CONFIDENCE": 0.95,
    "DELTA_BATCH_MAX": 512,
    "DELTA_KEY_ROWS_MAX": 2048,
    "MAX_FULL_INVENTORY_AGE_HOURS": 72,
    "L3_ENV_KEYS": ("M6_AI_BASE_URL", "M6_AI_API_KEY", "M6_AI_MODEL"),
}

L1_ROOT_GROUPS_GOLDEN = (
    ("奥特曼", "ウルトラマン", "Ultraman"),
    ("假面骑士", "仮面ライダー", "Kamen Rider"),
    ("时王", "ジオウ", "Zi-O"),
)
L1_ROOT_KEYS_GOLDEN = ("ultraman", "kamen_rider", "zi_o")
L1_ROOTS_GOLDEN = (
    {
        "key": "ultraman",
        "variants": ("奥特曼", "ウルトラマン", "Ultraman"),
        "queries": ("奥特曼", "ウルトラマン", "ULTRAMAN"),
    },
    {
        "key": "kamen_rider",
        "variants": ("假面骑士", "仮面ライダー", "Kamen Rider"),
        "queries": ("假面骑士", "仮面ライダー", "kamen rider"),
    },
    {
        "key": "zi_o",
        "variants": ("时王", "ジオウ", "Zi-O"),
        "queries": ("时王", "ジオウ", "Zi-O", "ZI O", "zi_o"),
    },
)

L1_WRAPPER_TOKENS_GOLDEN = (
    "original soundtrack",
    "ost",
    "cd-box",
    "cd box",
    "电视原声带",
    "電視原聲帶",
    "tvアニメ",
    "サウンドトラック",
    "soundtrack",
    "卷盘包装",
)

L1_STRIP_POSITIVE_GOLDEN = (
    ("奥特曼 OST", "奥特曼", "ultraman"),
    ("奥特曼 电视原声带", "奥特曼", "ultraman"),
    ("ウルトラマン サウンドトラック", "ウルトラマン", "ultraman"),
    ("Ultraman - Original Soundtrack", "Ultraman", "ultraman"),
    ("假面骑士 CD-BOX", "假面骑士", "kamen_rider"),
    ("仮面ライダー TVアニメ サウンドトラック", "仮面ライダー", "kamen_rider"),
    ("Kamen Rider Original Soundtrack", "Kamen Rider", "kamen_rider"),
    ("假面骑士时王 卷盘包装", "假面骑士时王", "zi_o"),
    ("ジオウ サウンドトラック", "ジオウ", "zi_o"),
    ("Zi-O CD-BOX", "Zi-O", "zi_o"),
    ("奥特曼 1996 主题曲 OST", "奥特曼 1996 主题曲", "ultraman"),
)

L1_EMPTY_SHELLS_GOLDEN = (
    "OST",
    "Original Soundtrack",
    "CD-BOX",
    "电视原声带",
    "TVアニメ",
    "サウンドトラック",
    "卷盘包装",
)

L1_NEGATIVE_ALBUMS_GOLDEN = (
    {"raw": "合成夜曲", "reason": "ordinary-pop"},
    {"raw": "CD-BOX", "reason": "empty-shell"},
    {"raw": "Ultraman", "reason": "series-root-only"},
    {"raw": "合成原声带", "reason": "no-series-root"},
    {"raw": "奥特曼 多作品拼盘", "reason": "compilation"},
    {"raw": "假面骑士 翻唱集", "reason": "cover"},
    {"raw": "时王 同名流行专辑", "reason": "ambiguous-pop"},
)

ALBUM_SCORE_COMPONENTS_GOLDEN = {
    "canonical_name": 400,
    "soundtrack_release": 300,
    "authoritative_type": 200,
    "second_source": 100,
}
ALBUM_REQUIRED_COMPONENTS_GOLDEN = ("canonical_name", "soundtrack_release", "authoritative_type")

ALBUM_SCORE_CASES_GOLDEN = (
    {"name": "full", "score": 1000, "runner_up": 850, "required": True, "veto": False,
     "qualifies": True},
    {"name": "minimum", "score": 900, "runner_up": 750, "required": True, "veto": False,
     "qualifies": True},
    {"name": "below-margin", "score": 1000, "runner_up": 851, "required": True, "veto": False,
     "qualifies": False},
    {"name": "below-threshold", "score": 899, "runner_up": 0, "required": True, "veto": False,
     "qualifies": False},
    {"name": "missing-required", "score": 1000, "runner_up": 0, "required": False, "veto": False,
     "qualifies": False},
    {"name": "veto-conflict", "score": 1000, "runner_up": 0, "required": True, "veto": True,
     "qualifies": False},
)
ALBUM_VETO_REASONS_GOLDEN = (
    "year-conflict",
    "mixed-album",
    "public-id-conflict",
    "cross-library",
    "cover",
    "compilation",
)

SERIES_CLOSURE_GOLDEN = {
    "allowed": 24,
    "blocked": 25,
}

L3_RESPONSE_SCHEMA_GOLDEN = {
    "type": "object",
    "additionalProperties": False,
    "required": ["decision", "name", "confidence"],
    "properties": {
        "decision": {"enum": ["candidate", "reject"]},
        "name": {"type": "string", "maxLength": 96},
        "confidence": {"type": "number", "minimum": 0, "maximum": 1},
    },
    "oneOf": [
        {
            "properties": {
                "decision": {"const": "candidate"},
                "name": {"minLength": 1, "pattern": "\\S"},
                "confidence": {"minimum": 0.95},
            }
        },
        {
            "properties": {
                "decision": {"const": "reject"},
                "name": {"const": ""},
                "confidence": {"const": 0},
            }
        },
    ],
}
L3_RESPONSE_SCHEMA_SHA256 = (
    "029c3f5f8ebef52f8be970613e7b85c3b7bcd80d8af1baccd6c3fd10f4c6e07d"
)
L3_MAX_BYTES = 2048

L3_VALID_GOLDEN = (
    {
        "name": "candidate-min",
        "raw": '{"decision":"candidate","name":"Ultraman","confidence":0.95}',
        "expected": {"decision": "candidate", "name": "Ultraman", "confidence": 0.95},
    },
    {
        "name": "candidate-unity",
        "raw": '{"decision":"candidate","name":"假面骑士","confidence":1.0}',
        "expected": {"decision": "candidate", "name": "假面骑士", "confidence": 1.0},
    },
    {
        "name": "candidate-unicode-bytes",
        "raw": '{"decision":"candidate","name":"奥特曼","confidence":0.99}'.encode(),
        "expected": {"decision": "candidate", "name": "奥特曼", "confidence": 0.99},
    },
    {
        "name": "reject-zero",
        "raw": '{"decision":"reject","name":"","confidence":0}',
        "expected": {"decision": "reject", "name": "", "confidence": 0},
    },
    {
        "name": "reject-zero-float",
        "raw": '{"decision":"reject","name":"","confidence":0.0}',
        "expected": {"decision": "reject", "name": "", "confidence": 0.0},
    },
    {
        "name": "whitespace-wrapped",
        "raw": ' \n {"decision":"reject","name":"","confidence":0}\t',
        "expected": {"decision": "reject", "name": "", "confidence": 0},
    },
)

L3_INVALID_GOLDEN = (
    {"name": "oversize", "raw": b" " * L3_MAX_BYTES + b"{}", "reason": "size"},
    {"name": "invalid-utf8", "raw": b'\xff{"decision":"reject","name":"","confidence":0}',
     "reason": "encoding"},
    {"name": "bom", "raw": b'\xef\xbb\xbf{"decision":"reject","name":"","confidence":0}',
     "reason": "encoding"},
    {"name": "surrogate", "raw": '{"decision":"candidate","name":"\\ud800","confidence":0.95}',
     "reason": "encoding"},
    {"name": "fenced",
     "raw": '```json\n{"decision":"reject","name":"","confidence":0}\n```',
     "reason": "json"},
    {"name": "empty", "raw": "", "reason": "json"},
    {"name": "invalid-json", "raw": '{"decision":', "reason": "json"},
    {"name": "trailing-object",
     "raw": '{"decision":"reject","name":"","confidence":0}{"x":1}',
     "reason": "trailing"},
    {"name": "trailing-text",
     "raw": '{"decision":"reject","name":"","confidence":0} extra',
     "reason": "trailing"},
    {"name": "duplicate-key",
     "raw": '{"decision":"reject","name":"","confidence":0,"confidence":0}',
     "reason": "duplicate_key"},
    {"name": "nan", "raw": '{"decision":"candidate","name":"Ultraman","confidence":NaN}',
     "reason": "non_finite"},
    {"name": "infinity", "raw": '{"decision":"candidate","name":"Ultraman","confidence":Infinity}',
     "reason": "non_finite"},
    {"name": "negative-infinity",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":-Infinity}',
     "reason": "non_finite"},
    {"name": "extra-id",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":0.95,"id":"w1"}',
     "reason": "schema"},
    {"name": "extra-aliases",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":0.95,"aliases":["x"]}',
     "reason": "schema"},
    {"name": "extra-parent",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":0.95,"parent":"w0"}',
     "reason": "schema"},
    {"name": "extra-authorization",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":0.95,"authorized":true}',
     "reason": "schema"},
    {"name": "missing-field", "raw": '{"decision":"reject","name":""}', "reason": "schema"},
    {"name": "root-array", "raw": "[]", "reason": "schema"},
    {"name": "root-null", "raw": "null", "reason": "schema"},
    {"name": "wrong-decision",
     "raw": '{"decision":"accept","name":"Ultraman","confidence":0.95}',
     "reason": "decision"},
    {"name": "candidate-empty",
     "raw": '{"decision":"candidate","name":"","confidence":0.95}',
     "reason": "candidate_name"},
    {"name": "candidate-whitespace",
     "raw": '{"decision":"candidate","name":"   ","confidence":0.95}',
     "reason": "candidate_name"},
    {"name": "candidate-low-confidence",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":0.9499}',
     "reason": "candidate_confidence"},
    {"name": "candidate-negative-confidence",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":-0.1}',
     "reason": "confidence_range"},
    {"name": "candidate-above-one",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":1.1}',
     "reason": "confidence_range"},
    {"name": "candidate-huge-exponent",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":1e9999}',
     "reason": "confidence_type"},
    {"name": "candidate-huge-int",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":1' + "0" * 400 + "}",
     "reason": "confidence_range"},
    {"name": "candidate-bool-confidence",
     "raw": '{"decision":"candidate","name":"Ultraman","confidence":true}',
     "reason": "confidence_type"},
    {"name": "candidate-name-number",
     "raw": '{"decision":"candidate","name":123,"confidence":0.95}',
     "reason": "name_type"},
    {"name": "candidate-name-too-long",
     "raw": '{"decision":"candidate","name":"' + "A" * 97 + '","confidence":0.95}',
     "reason": "name_length"},
    {"name": "candidate-control-char",
     "raw": '{"decision":"candidate","name":"Ultra\\u0001man","confidence":0.95}',
     "reason": "name_control"},
    {"name": "reject-nonempty-name",
     "raw": '{"decision":"reject","name":"Ultraman","confidence":0}',
     "reason": "reject_shape"},
    {"name": "reject-nonzero-confidence",
     "raw": '{"decision":"reject","name":"","confidence":0.1}',
     "reason": "reject_shape"},
    {"name": "reject-bool-confidence",
     "raw": '{"decision":"reject","name":"","confidence":false}',
     "reason": "confidence_type"},
    {"name": "reject-string-confidence",
     "raw": '{"decision":"reject","name":"","confidence":"0"}',
     "reason": "confidence_type"},
)

L3_ENV_DISABLED_GOLDEN = (
    {},
    {"M6_AI_BASE_URL": "https://ai.fixture.invalid/v1"},
    {"M6_AI_BASE_URL": "https://ai.fixture.invalid/v1", "M6_AI_API_KEY": "fixture-only"},
    {"M6_AI_BASE_URL": "https://ai.fixture.invalid/v1", "M6_AI_API_KEY": "fixture-only",
     "M6_AI_MODEL": "   "},
)
L3_ENV_ENABLED_GOLDEN = {
    "M6_AI_BASE_URL": "https://ai.fixture.invalid/v1",
    "M6_AI_API_KEY": "fixture-only",
    "M6_AI_MODEL": "fixture-model",
}
L3_APPROVED_ENDPOINT_GOLDEN = "https://ai.fixture.invalid/v1"

PUBLIC_NAME_VALID_GOLDEN = (
    "奥特曼",
    "假面骑士时王",
    "Ultraman",
    "Original Soundtrack",
    "夜曲",
)
PUBLIC_NAME_INVALID_GOLDEN = (
    ("", "empty"),
    ("   ", "empty"),
    ("歌\x00曲", "control"),
    ("歌\n曲", "control"),
    ("http://example.invalid/album", "link"),
    ("ｈｔｔｐ：／／example.invalid", "link"),
    ("user@example.invalid", "email"),
    ("/data/music/private.flac", "path"),
    ("C:\\Music\\private.flac", "path"),
    ("Bearer fixture-token-value", "credential"),
    ("password=fixture-value", "credential"),
    ("私有注记 专辑", "private"),
    ("内部备注", "private"),
)

GOLDEN_SEED = contract.AlbumSeed(
    instance="instance-fixture",
    library=1,
    album_id="album-fixture-001",
    source_rev="rev-fixture-1",
    member_digest="0" * 64,
    public_title="奥特曼 电视原声带",
    year=1996,
    flags=frozenset(),
)
GOLDEN_BLOCKED_SEEDS = (
    contract.AlbumSeed(
        instance="instance-fixture",
        library=1,
        album_id="album-fixture-002",
        public_title="奥特曼 电视原声带",
        flags=frozenset({"quarantined"}),
    ),
    contract.AlbumSeed(
        instance="instance-fixture",
        library=1,
        album_id="album-fixture-003",
        public_title="http://example.invalid/album",
    ),
)
GOLDEN_FACTSET = contract.FactSet(
    version="v1",
    canonical_name="奥特曼",
    verified_names=("奥特曼", "ウルトラマン", "Ultraman"),
    media="tv",
    public_ids={"bangumi": "fixture-1"},
    parent=None,
    evidence=("l1:ultraman", "l2:fixture"),
    reason="candidate",
)
GOLDEN_ALBUM_DECISION = contract.AlbumDecision(
    album_key="instance-fixture:1:album-fixture-001",
    wid="work:ultraman",
    relation="ost",
    score=1000,
    evidence_ids=("proof:fixture-1", "proof:fixture-2"),
    reason="fixture-bind",
    version="v1",
)
GOLDEN_PROJECTION = contract.ValidatedProjection(
    base_digest="a" * 64,
    aliases=("Ultraman", "ウルトラマン"),
    work_refs=(
        {
            "work_id": "work:ultraman",
            "title": "奥特曼",
            "aliases": [],
            "media_type": "tv",
            "relation": "ost",
            "source": "fixture",
            "confidence": 3,
        },
    ),
    proof_version="v1",
)
GOLDEN_STAGED_DELTA = contract.StagedDelta(
    events=(
        {
            "seq": 10,
            "op": "put",
            "key": {"library": 1, "kind": "song", "id": "song-fixture-1"},
            "doc": {"id": "song-fixture-1", "title": "奥特曼"},
        },
    ),
    affected_albums=("album-fixture-001",),
    checkpoint=("instance-fixture", 1, "songs", 101),
    digest="b" * 64,
    generation="gen-fixture-2",
    revision=2,
    seq=10,
    epoch="epoch-fixture-1",
)
GOLDEN_PLAN = contract.CandidatePlan(
    generation="gen-fixture-2",
    base_generation="gen-fixture-1",
    affected_albums=("album-fixture-001",),
    checkpoint=("instance-fixture", 1, "songs", 101),
    kb_version="v1",
    bindings_digest="c" * 64,
    digests={"kb": "d" * 64, "bindings": "e" * 64},
)


def canonical_json_bytes(value):
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def canonical_sha256(value):
    return sha256(canonical_json_bytes(value)).hexdigest()
