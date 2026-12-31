"""Filter private information before querying public sources.

Only the cleaned public album title may leave the host.  Every rejection is
reported as a sanitized reason code; private identifiers are never echoed.
"""

from __future__ import annotations

# 出网隐私守门：只有脱敏后的公开专辑标题允许流向外部元数据站或 L3 AI。
# 任何含私库标识、文件路径、扩展名、邮箱/URL、UUID/长数字或命中 seed 私有字段的标题都会被拦下，
# 对外只返回脱敏原因码（如 rejected_sensitive），绝不回显原文。
import re
import unicodedata as ud

from app.m5_kb.m6_contract import (
    AlbumSeed,
    egress_block_reason,
    public_name_reason,
)

from .l1 import anthology_core

# Private library markers that are not part of the frozen contract patterns.
_PRIVATE_LIBRARY_RE = re.compile(
    r"(?:私库|私藏库|私有库|内部库|隔离库|测试库|校验库"
    r"|\b(?:instance|library|album[_-]?id|member[_-]?digest|source[_-]?rev)\s*[:=]"
    r"|[\\/]|(?:^|\s)(?:private|downloads|documents|desktop|my music)(?:\s|$)"
    r"|私人|私密|个人目录|下载目录|本地目录|我的音乐|隔离区|(?:^|\W)(?:uid|id|uuid|song[_-]?id|artist[_-]?id)\s*[:=#-]"
    r"|\.(?:flac|mp3|m4a|wav|aac|ogg|opus|ape|alac|wma|mp4|mkv|cue|zip|rar|jpg|png|txt|db)\b"
    r"|(?:[a-z0-9-]+\.)+(?:com|net|org|cn|jp|io|dev|xyz|me|tv)\b|@|://"
    r"|\b(?:album|artist|song|track|user|library|instance)[_-](?:id[_-]?)?[a-z0-9-]*\d"
    r"|\b(?:id|uid|uuid)\s*\d+|(?:\d{1,3}\.){3}\d{1,3}"
    r"|[0-9a-f]{16,}|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
    r"|\d(?:[ ().+-]*\d){6,})",
    re.IGNORECASE,
)

_PRIVATE_FIELDS = ("instance", "library", "album_id", "member_digest", "source_rev")


def _contains_private_field(seed: AlbumSeed, title: str) -> bool:
    folded_title = ud.normalize("NFKC", title).casefold()
    for name in _PRIVATE_FIELDS:
        value = getattr(seed, name, "")
        if not isinstance(value, str):
            if name == "library":
                continue
            value = str(value or "")
        value = value.strip().casefold()
        # 私有字段长度低于 4 容易误杀正常短歌名/短专辑名，只在 >=4 时做子串泄露拦截
        # Short values would cause false positives on ordinary titles.
        if len(value) >= 4 and value in folded_title:
            return True
    return False


def _private_marker(text: str) -> bool:
    # 精选集标题末尾的年份区间（如 "1995-2005"）豁免长数字拦截，但其余位置仍受完整隐私正则约束
    # Only the final range is exempt. All other markers remain subject to the gate.
    core = ud.normalize("NFKC", text)
    if anthology_core(core):
        core = re.sub(r"\d{4}\s*[-‐‑‒–—―−]\s*\d{4}\s*$", "", core)
    return bool(_PRIVATE_LIBRARY_RE.search(core))


def outbound_gate_reason(seed: AlbumSeed) -> str | None:
    """Return a reason code when the seed must not produce any outbound call."""
    if not isinstance(seed, AlbumSeed):
        return "seed"
    reason = egress_block_reason(seed)
    if reason is not None:
        return reason
    title = seed.public_title
    if _private_marker(title):
        return "private"
    if _contains_private_field(seed, title):
        return "private"
    return None


def outbound_gate(seed: AlbumSeed) -> tuple[bool, str]:
    """Return (allowed, sanitized_reason_code)."""
    reason = outbound_gate_reason(seed)
    if reason is None:
        return True, ""
    return False, "rejected_sensitive"


def outbound_name_reason(name: str) -> str | None:
    """Re-check a cleaned public name before any outbound call."""
    reason = public_name_reason(name)
    if reason is not None:
        return reason
    compact = re.sub(r"[\W_]", "", ud.normalize("NFKC", name)).casefold()
    if len(compact) < 2 or compact in {"unknown", "untitled", "track", "album", "未知", "无名"}:
        return "meaningless"
    if _private_marker(name):
        return "private"
    return None


def verify_outbound_name(name: str) -> str:
    """Return the name unchanged or raise ValueError with a sanitized code."""
    reason = outbound_name_reason(name)
    if reason is not None:
        raise ValueError("public_name:" + reason)
    return name


def is_outbound_name(name: str) -> bool:
    return outbound_name_reason(name) is None
