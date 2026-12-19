"""Outbound privacy gate for M6 discovery.

Only the cleaned public album title may leave the host.  Every rejection is
reported as a sanitized reason code; private identifiers are never echoed.
"""

from __future__ import annotations

import re
import unicodedata as ud

from app.m5_kb.m6_contract import (
    AlbumSeed,
    egress_block_reason,
    public_name_reason,
)

# Private library markers that are not part of the frozen contract patterns.
_PRIVATE_LIBRARY_RE = re.compile(
    r"(?:私库|私藏库|私有库|内部库|隔离库|测试库|校验库"
    r"|\b(?:instance|library|album[_-]?id|member[_-]?digest|source[_-]?rev)\s*[:=]"
    r"|file://|\\\\[A-Za-z0-9])",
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
        # Short values would cause false positives on ordinary titles.
        if len(value) >= 4 and value in folded_title:
            return True
    return False


def outbound_gate_reason(seed: AlbumSeed) -> str | None:
    """Return a reason code when the seed must not produce any outbound call."""
    if not isinstance(seed, AlbumSeed):
        return "seed"
    reason = egress_block_reason(seed)
    if reason is not None:
        return reason
    title = seed.public_title
    if _PRIVATE_LIBRARY_RE.search(title) or _PRIVATE_LIBRARY_RE.search(
        ud.normalize("NFKC", title)
    ):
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
    if _PRIVATE_LIBRARY_RE.search(name) or _PRIVATE_LIBRARY_RE.search(
        ud.normalize("NFKC", name)
    ):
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
