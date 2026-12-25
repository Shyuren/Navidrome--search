"""Frozen M6 v1 shared contract for discovery, album, sync and rollout work.

This module is the P2 baseline shared by T-27a through T-27d. It contains only
structural contracts, limits, sanitized name checks and strict L3 parsing. It
performs no I/O, reads no credentials and never sends library content outbound.
"""

from __future__ import annotations

# M6 冻结共享契约：供发现（T-27a）、专辑绑定（T-27b）、增量轮询（T-27c）与灰度发布（T-27d）共用。
# 本文件刻意保持纯内存无 I/O，不读凭据也不外发数据，改动常量阈值或正则会直接影响上下游校验门禁。
import json
import math
import os
import re
import unicodedata as ud
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

CONTRACT_VERSION = "v1"

# 24 是含入口节点在内的系列闭包硬上限，避免 Rust 侧 WorkRef 上限（32）被单个庞大系列撑爆
# L4 series closure: reachable nodes include the entry itself (24 passes, 25 blocks).
MAX_SERIES_CLOSURE = 24

# L1/L2/L3 binding thresholds.
ALBUM_SCORE_MIN = 900
ALBUM_MARGIN_MIN = 150
L3_MAX_BYTES = 2048
L3_MIN_CONFIDENCE = 0.95
L3_NAME_MAX_LENGTH = 96

# Album evidence score components from the M6 architecture contract.
ALBUM_SCORE_CANONICAL_NAME = 400
ALBUM_SCORE_SOUNDTRACK_RELEASE = 300
ALBUM_SCORE_AUTHORITATIVE_TYPE = 200
ALBUM_SCORE_SECOND_SOURCE = 100
ALBUM_REQUIRED_SCORE_COMPONENTS = (
    ALBUM_SCORE_CANONICAL_NAME,
    ALBUM_SCORE_SOUNDTRACK_RELEASE,
    ALBUM_SCORE_AUTHORITATIVE_TYPE,
)

# T-27c incremental batching and inventory limits.
DELTA_BATCH_MAX = 512
DELTA_KEY_ROWS_MAX = 2048
MAX_FULL_INVENTORY_AGE_HOURS = 72
SYNC_LOOKBACK_SECONDS = 302

# Frozen M5a/E2 projection limits shared with the sidecar contract.
RUST_MAX_WORKS = 32
RUST_MAX_CREDITS = 32
RUST_SNAPSHOT_COMPACT_SEGMENTS = 32
WORK_ALIAS_MAX = 16
CREDIT_ALIAS_MAX = 8

# L3 is disabled unless all three independent settings are non-blank.
L3_ENV_KEYS = ("M6_AI_BASE_URL", "M6_AI_API_KEY", "M6_AI_MODEL")

# L1 trilingual series roots in the frozen order: zh-Hans / ja / en.
ROOT_GROUPS = (
    ("奥特曼", "ウルトラマン", "Ultraman"),
    ("假面骑士", "仮面ライダー", "Kamen Rider"),
    ("时王", "ジオウ", "Zi-O"),
)
L1_ROOT_GROUPS = ROOT_GROUPS
TRILINGUAL_ROOTS = ROOT_GROUPS
SERIES_ROOTS = {
    "ultraman": ROOT_GROUPS[0],
    "kamen_rider": ROOT_GROUPS[1],
    "zi_o": ROOT_GROUPS[2],
}

# L1 wrappers stripped only at leading/trailing boundaries after NFKC/casefold.
L1_SHELL_TOKENS = (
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
L1_WRAPPER_TOKENS = L1_SHELL_TOKENS

# Extensions preserve the frozen v1 tuple.
OST_EXTENSIONS = (
    "主题曲合集", "主题歌合集", "主題歌合集", "主題曲合集", "主題歌集", "主題歌全集",
    "主題歌コレクション", "主題歌シングル", "全曲集", "音楽集", "劇伴音楽集",
    "bgm集", "bgm collection", "bgm大全集", "原声", "原聲", "原聲音樂", "配樂",
    "オリジナル・サントラ", "オリジナル サウンドトラック", "サウンド・トラック",
    "オープニングテーマ", "エンディングテーマ", "opening theme", "ending theme",
    "original television soundtrack", "original series soundtrack", "original game soundtrack",
    "original video game soundtrack", "original motion picture sound track", "sound track",
    "original television score", "theme song collection", "theme songs", "original tv soundtrack",
    "电视剧原声音乐专辑", "影视原声音乐专辑", "原声音乐专辑", "原声专辑", "原声大碟",
    "动画原声音乐", "游戏原声音乐", "電影原聲", "電視劇原聲", "遊戲原聲",
    "主題歌ベスト", "主題歌", "テーマソング コレクション", "テーマソングコレクション",
    "テーマソング", "テーマ曲", "劇伴", "サントラ", "キャラクターソング",
    "挿入歌", "tvサイズ", "bgm", "主题曲", "主题歌", "片头曲", "片尾曲", "插曲",
    "影视原声", "电视剧原声", "电影原声", "网剧原声", "动画原声", "游戏原声",
    "原声音乐", "原声集", "配乐", "theme song", "original score",
    "电视剧原声带", "影视原声带", "网剧原声带", "动画原声带", "游戏原声带",
)
MEDIA_CONTEXT = (
    "tv", "tvドラマ", "ドラマ", "映画", "アニメ", "テレビドラマ", "特撮", "ゲーム",
    "動畫", "动画", "动漫", "游戏", "電視劇", "電影", "剧场版", "网剧", "特摄",
    "tv series", "tv anime", "anime", "video game", "tv drama", "tvアニメ", "テレビアニメ", "劇場版", "电视剧", "电影", "television series")
CONTEXT_COLLECTIONS = (
    "ソングコレクション", "ソングベスト", "ボーカルアルバム",
    "song best", "song collection", "music collection", "vocal album",
)

L1_WRAPPER_RE = re.compile(
    r"(?:^|[\s\-_:：·・])("
    + "|".join(re.escape(token) for token in (*OST_EXTENSIONS, *MEDIA_CONTEXT, *L1_SHELL_TOKENS))
    + r")(?=$|[\s\-_:：·・])",
    re.IGNORECASE,
)


def _variant_pattern(variant: str) -> str:
    parts = [re.escape(part) for part in re.split(r"[\s\-_]+", variant) if part]
    return r"[\s\-_]*".join(parts)


def _root_pattern(variants: tuple[str, ...]) -> re.Pattern:
    return re.compile(
        "|".join(_variant_pattern(variant) for variant in variants),
        re.IGNORECASE,
    )


L1_ROOT_PATTERNS = tuple(
    (variants[0], _root_pattern(variants)) for variants in ROOT_GROUPS
)
L1_ROOT_GROUP_PATTERNS = L1_ROOT_PATTERNS
L1_ROOT_RE = re.compile(
    "|".join(pattern.pattern for _, pattern in L1_ROOT_PATTERNS),
    re.IGNORECASE,
)
ZI_O_ROOT_RE = re.compile(
    "|".join(_variant_pattern(v) for v in SERIES_ROOTS["zi_o"]),
    re.IGNORECASE,
)
ZI_O_CONTEXT_RE = re.compile(
    "|".join(
        _variant_pattern(v)
        for group in (SERIES_ROOTS["ultraman"], SERIES_ROOTS["kamen_rider"])
        for v in group
    ),
    re.IGNORECASE,
)

# L1 public-name egress whitelist patterns. A match rejects the whole outbound.
CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")
URL_RE = re.compile(r"(?:https?|ftp)://|www\.", re.IGNORECASE)
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PATH_RE = re.compile(
    r"(?:^|[\s\"'(\[{])"
    r"(?:/[\w .-]+(?:/[\w .-]+)+|~/[\w.-]+|[A-Za-z]:\\|\\\\)",
    re.IGNORECASE,
)
CREDENTIAL_RE = re.compile(
    r"(?:\b(?:password|passwd|pwd|token|secret|api[_-]?key|authorization|bearer|cookie)"
    r"\b\s*[:=]\s*\S+"
    r"|\bbearer\s+[A-Za-z0-9._~+/=-]{8,}"
    r"|\b(?:sk|pk|ghp|gho|ghu|ghs|ghr|xox[baprs])[-_][A-Za-z0-9_-]{8,}"
    r"|\bAKIA[0-9A-Z]{16}\b)",
    re.IGNORECASE,
)
PRIVATE_NOTE_RE = re.compile(
    r"(?:\b(?:private\s+note|internal\s+note|internal\s+only|confidential"
    r"|do\s+not\s+share|do\s+not\s+distribute)\b"
    r"|私有注记|内部注记|内部备注|内部使用|保密|勿外传|请勿外传|禁止外传)",
    re.IGNORECASE,
)

SENSITIVE_NAME_RULES = (
    ("control", CONTROL_CHARS_RE),
    ("link", URL_RE),
    ("email", EMAIL_RE),
    ("path", PATH_RE),
    ("credential", CREDENTIAL_RE),
    ("private", PRIVATE_NOTE_RE),
)
SENSITIVE_NAME_PATTERNS = dict(SENSITIVE_NAME_RULES)
SENSITIVE_NAME_RE = tuple(pattern for _, pattern in SENSITIVE_NAME_RULES)
L1_SENSITIVE_NAME_RULES = SENSITIVE_NAME_RULES
L1_SENSITIVE_NAME_PATTERNS = SENSITIVE_NAME_PATTERNS
SENSITIVE_FLAGS = frozenset(
    {
        "private",
        "internal",
        "sensitive",
        "secret",
        "confidential",
        "quarantine",
        "quarantined",
        "isolated",
        "d",
        "p",
    }
)
PUBLIC_NAME_MAX_LENGTH = 256


def _as_tuple(value) -> tuple:
    if isinstance(value, tuple):
        return value
    if isinstance(value, str):
        return (value,)
    return tuple(value)


def _as_mapping(value) -> Mapping:
    if isinstance(value, Mapping):
        return MappingProxyType(dict(value))
    raise TypeError("mapping required")


def _as_frozenset(value) -> frozenset:
    if isinstance(value, str):
        return frozenset((value,))
    return frozenset(value)


def public_name_reason(text: str, *, max_length: int = PUBLIC_NAME_MAX_LENGTH) -> str | None:
    """Return a sanitized reason code when a public name must not leave the host."""
    if not isinstance(text, str):
        return "type"
    if not text or not text.strip():
        return "empty"
    if len(text) > max_length:
        return "length"
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return "encoding"
    # 原始字符串与 NFKC 归一化后各扫一遍，防止全角字符、兼容字母或变体符号绕过敏感规则
    for value in (text, ud.normalize("NFKC", text)):
        for reason, pattern in SENSITIVE_NAME_RULES:
            if pattern.search(value):
                return reason
    return None


def is_public_name(text: str, *, max_length: int = PUBLIC_NAME_MAX_LENGTH) -> bool:
    return public_name_reason(text, max_length=max_length) is None


def ensure_public_name(text: str, *, max_length: int = PUBLIC_NAME_MAX_LENGTH) -> str:
    reason = public_name_reason(text, max_length=max_length)
    if reason is not None:
        raise ValueError("public_name:" + reason)
    return text


@dataclass(frozen=True)
class AlbumSeed:
    """Local-only album input; only the verified public_title may leave the host."""

    instance: str
    library: int | str
    album_id: str
    source_rev: str = ""
    member_digest: str = ""
    public_title: str = ""
    year: int | None = None
    flags: frozenset[str] = field(default_factory=frozenset)

    def __post_init__(self):
        object.__setattr__(self, "flags", _as_frozenset(self.flags))

    def egress_reason(self) -> str | None:
        return egress_block_reason(self)


@dataclass(frozen=True)
class FactSet:
    """Cleaned discovery facts. v1 is the frozen interface version."""

    version: str = CONTRACT_VERSION
    canonical_name: str = ""
    verified_names: tuple[str, ...] = ()
    media: str = ""
    public_ids: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    parent: str | None = None
    evidence: tuple[str, ...] = ()
    reason: str = ""

    def __post_init__(self):
        object.__setattr__(self, "verified_names", _as_tuple(self.verified_names))
        object.__setattr__(self, "public_ids", _as_mapping(self.public_ids))
        object.__setattr__(self, "evidence", _as_tuple(self.evidence))

    @property
    def v(self) -> str:
        return self.version

    @property
    def parent_wid(self) -> str | None:
        return self.parent


@dataclass(frozen=True)
class AlbumDecision:
    """Controlled album-to-work binding decision from T-27b."""

    album_key: str
    wid: str | None = None
    relation: str | None = None
    score: int = 0
    evidence_ids: tuple[str, ...] = ()
    reason: str = ""
    version: str = CONTRACT_VERSION

    def __post_init__(self):
        object.__setattr__(self, "evidence_ids", _as_tuple(self.evidence_ids))


@dataclass(frozen=True)
class ValidatedProjection:
    """Validated per-song projection shared by T-27b and T-27c."""

    base_digest: str
    aliases: tuple[str, ...] = ()
    work_refs: tuple = ()
    proof_version: str = CONTRACT_VERSION

    def __post_init__(self):
        object.__setattr__(self, "aliases", _as_tuple(self.aliases))
        if isinstance(self.work_refs, Mapping):
            object.__setattr__(self, "work_refs", _as_mapping(self.work_refs))
        else:
            object.__setattr__(self, "work_refs", _as_tuple(self.work_refs))


@dataclass(frozen=True)
class StagedDelta:
    """Staged incremental batch from T-27c before Coordinator publication."""

    events: tuple = ()
    affected_albums: tuple[str, ...] = ()
    checkpoint: tuple | None = None
    digest: str = ""
    generation: str = ""
    revision: int = 0
    seq: int = 0
    epoch: str = ""

    def __post_init__(self):
        object.__setattr__(self, "events", _as_tuple(self.events))
        object.__setattr__(self, "affected_albums", _as_tuple(self.affected_albums))


@dataclass(frozen=True)
class CandidatePlan:
    """Rollout candidate build/switch plan consumed by T-27d."""

    generation: str = ""
    base_generation: str = ""
    affected_albums: tuple[str, ...] = ()
    checkpoint: tuple | None = None
    kb_version: str = CONTRACT_VERSION
    bindings_digest: str = ""
    digests: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))

    def __post_init__(self):
        object.__setattr__(self, "affected_albums", _as_tuple(self.affected_albums))
        object.__setattr__(self, "digests", _as_mapping(self.digests))


def egress_block_reason(seed: AlbumSeed) -> str | None:
    """Return a reason code when an album seed cannot be sent to any external service."""
    if not isinstance(seed, AlbumSeed):
        return "seed"
    flags = {str(flag).casefold() for flag in seed.flags}
    if flags & SENSITIVE_FLAGS:
        return "flags"
    return public_name_reason(seed.public_title)


def album_decision_qualifies(
    score: int,
    runner_up_score: int = 0,
    *,
    required_components: bool = True,
    veto: bool = False,
) -> bool:
    """Check the frozen L2/L1 score threshold, margin and mandatory components."""
    if veto or not required_components:
        return False
    return score >= ALBUM_SCORE_MIN and score - runner_up_score >= ALBUM_MARGIN_MIN


def series_closure_allowed(size: int) -> bool:
    """A deduplicated closure including the entry node must stay within 24."""
    return type(size) is int and 0 <= size <= MAX_SERIES_CLOSURE


L3_RESPONSE_SCHEMA = {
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


class L3ResponseError(ValueError):
    """Sanitized L3 parse error; only a reason code is retained."""

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class L3Config:
    """Independent L3 adapter config. Empty settings or unapproved endpoints disable it."""

    base_url: str = ""
    api_key: str = field(default="", repr=False)
    model: str = ""
    approved_endpoints: frozenset[str] = field(default_factory=frozenset)

    def __post_init__(self):
        object.__setattr__(self, "approved_endpoints", _as_frozenset(self.approved_endpoints))

    @property
    def configured(self) -> bool:
        return bool(self.base_url and self.api_key and self.model)

    @property
    def enabled(self) -> bool:
        return self.configured and self.base_url in self.approved_endpoints


def load_l3_config(
    environ: Mapping[str, str] | None = None,
    *,
    approved_endpoints=(),
) -> L3Config:
    """Load the three independent settings; blank or missing values disable L3."""
    env = os.environ if environ is None else environ
    values = {}
    for key in L3_ENV_KEYS:
        raw = env.get(key)
        if not isinstance(raw, str) or not raw.strip():
            values[key] = ""
        elif key == "M6_AI_API_KEY":
            # Preserve valid credential spacing; never expose or rewrite it.
            values[key] = raw
        else:
            values[key] = raw.strip()
    return L3Config(
        base_url=values["M6_AI_BASE_URL"],
        api_key=values["M6_AI_API_KEY"],
        model=values["M6_AI_MODEL"],
        approved_endpoints=_as_frozenset(approved_endpoints),
    )


def l3_enabled(
    environ: Mapping[str, str] | None = None,
    *,
    approved_endpoints=(),
) -> bool:
    return load_l3_config(environ, approved_endpoints=approved_endpoints).enabled


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise L3ResponseError("duplicate_key")
        result[key] = value
    return result


def _reject_constant(_value):
    raise L3ResponseError("non_finite")


def _validate_l3_payload(payload, validator=None):
    if not isinstance(payload, dict) or set(payload) != {"decision", "name", "confidence"}:
        raise L3ResponseError("schema")
    decision = payload["decision"]
    name = payload["name"]
    confidence = payload["confidence"]
    if type(decision) is not str or decision not in ("candidate", "reject"):
        raise L3ResponseError("decision")
    if type(name) is not str:
        raise L3ResponseError("name_type")
    if type(confidence) not in (int, float):
        raise L3ResponseError("confidence_type")
    if isinstance(confidence, float) and not math.isfinite(confidence):
        raise L3ResponseError("confidence_type")
    if confidence < 0 or confidence > 1:
        raise L3ResponseError("confidence_range")
    if len(name) > L3_NAME_MAX_LENGTH:
        raise L3ResponseError("name_length")
    if CONTROL_CHARS_RE.search(name):
        raise L3ResponseError("name_control")
    try:
        name.encode("utf-8")
    except UnicodeEncodeError:
        raise L3ResponseError("encoding") from None
    if decision == "candidate":
        if not name or not re.search(r"\S", name):
            raise L3ResponseError("candidate_name")
        if confidence < L3_MIN_CONFIDENCE:
            raise L3ResponseError("candidate_confidence")
    elif name != "" or confidence != 0:
        raise L3ResponseError("reject_shape")
    if validator is not None:
        try:
            verdict = validator(payload, L3_RESPONSE_SCHEMA)
        except Exception:
            raise L3ResponseError("validator") from None
        if verdict is False:
            raise L3ResponseError("validator")
    return {"decision": decision, "name": name, "confidence": confidence}


def parse_l3_response(raw: bytes | str, *, validator=None) -> dict:
    """Parse one strict UTF-8 JSON L3 response; never echo model content in errors."""
    if isinstance(raw, bytes):
        data = raw
    elif isinstance(raw, str):
        try:
            data = raw.encode("utf-8")
        except UnicodeEncodeError:
            raise L3ResponseError("encoding") from None
    else:
        raise TypeError("bytes or str required")
    if len(data) > L3_MAX_BYTES:
        raise L3ResponseError("size")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise L3ResponseError("encoding") from None
    if text.startswith("\ufeff"):
        # 显式拒绝 UTF-8 BOM，避免不同 JSON 解析器对前置不可见字符处理不一致
        raise L3ResponseError("encoding")
    stripped = text.lstrip()
    if not stripped or stripped.startswith("```"):
        # L3 强要求纯 JSON 对象，故意不剥离 Markdown 代码块，避免模型夹带废话漏网
        raise L3ResponseError("json")
    decoder = json.JSONDecoder(
        object_pairs_hook=_unique_object,
        parse_constant=_reject_constant,
    )
    try:
        payload, end = decoder.raw_decode(stripped)
    except L3ResponseError:
        raise
    except (ValueError, RecursionError):
        raise L3ResponseError("json") from None
    if stripped[end:].strip():
        raise L3ResponseError("trailing")
    return _validate_l3_payload(payload, validator=validator)
