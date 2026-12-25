"""切换前的独立候选产物门禁校验器（无副作用，任一不变量失败立即抛 CandidateRejected）。

集中校验六元组格式、三类 SHA-256 摘要、零歧义/零隔离泄露/零跨库/零断边/零覆盖缺口，
以及双端（candidate/shadow 或 sidecar/rust）索引元组完全一致。
"""

from __future__ import annotations

import re
from collections.abc import Mapping

from .models import (
    CandidateArtifact,
    CandidateRejected,
    RolloutTuple,
    coerce_artifact,
    coerce_tuple,
)

_HEX64 = re.compile(r"[0-9a-f]{64}")


def normalize_tuple(value) -> tuple:
    if isinstance(value, RolloutTuple):
        return value.as_tuple()
    if isinstance(value, (tuple, list)):
        if len(value) != 6:
            raise CandidateRejected("tuple_shape")
        return tuple(value)
    if isinstance(value, Mapping) or hasattr(value, "generation"):
        return coerce_tuple(value).as_tuple()
    raise CandidateRejected("tuple_shape")


def _validate_tuple(values: tuple) -> None:
    generation, revision, seq, kb_version, bindings_digest, dictionary_digest = values
    if not isinstance(generation, str) or not generation:
        raise CandidateRejected("generation")
    if isinstance(revision, bool) or not (
        (isinstance(revision, int) and revision >= 0)
        or (isinstance(revision, str) and bool(revision))
    ):
        raise CandidateRejected("revision")
    if isinstance(seq, bool) or type(seq) is not int or seq < 0:
        raise CandidateRejected("seq")
    if not isinstance(kb_version, str) or not kb_version:
        raise CandidateRejected("kb_version")
    if not isinstance(bindings_digest, str) or not _HEX64.fullmatch(bindings_digest):
        raise CandidateRejected("bindings_digest")
    if not isinstance(dictionary_digest, str) or not _HEX64.fullmatch(dictionary_digest):
        raise CandidateRejected("dictionary_digest")


def _digest_value(mapping: Mapping, *names):
    for name in names:
        if name in mapping:
            return mapping[name]
    return None


def _check_digests(candidate: CandidateArtifact, requested: Mapping | None) -> None:
    digests = candidate.digests
    if not isinstance(digests, Mapping) or not digests:
        raise CandidateRejected("digests_missing")
    bindings = _digest_value(digests, "bindings", "bindings_digest", "bindings_db")
    dictionary = _digest_value(
        digests, "dictionary", "dictionary_digest", "norm_version"
    )
    kb = _digest_value(digests, "kb", "kb_digest", "kb_version")
    if bindings != candidate.bindings_digest:
        raise CandidateRejected("bindings_digest_mismatch")
    if dictionary != candidate.dictionary_digest:
        raise CandidateRejected("dictionary_digest_mismatch")
    if kb is None or not isinstance(kb, str) or not kb:
        raise CandidateRejected("kb_digest_missing")
    if requested:
        if not isinstance(requested, Mapping):
            raise CandidateRejected("digests_shape")
        for key, value in requested.items():
            actual = _digest_value(
                digests,
                key,
                {"bindings_digest": "bindings", "dictionary_digest": "dictionary"}.get(
                    key, key
                ),
            )
            if key == "bindings_digest" and actual is None:
                actual = bindings
            if key == "dictionary_digest" and actual is None:
                actual = dictionary
            if key == "kb_version" and actual is None:
                actual = candidate.kb_version
            if actual is None or actual != value:
                if key in ("bindings", "bindings_digest"):
                    raise CandidateRejected("bindings_digest_mismatch")
                if key in ("dictionary", "dictionary_digest"):
                    raise CandidateRejected("dictionary_digest_mismatch")
                raise CandidateRejected("digest_mismatch")


def _same(value) -> object:
    if isinstance(value, Mapping):
        return tuple(sorted((str(k), _same(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(_same(item) for item in value)
    return value


def _check_consistent(candidate: CandidateArtifact) -> None:
    if candidate.ambiguity != 0:
        raise CandidateRejected("ambiguity")
    if candidate.isolation_leaks != 0:
        raise CandidateRejected("isolation_leak")
    if candidate.cross_library != 0:
        raise CandidateRejected("cross_library")
    if candidate.dangling_edges != 0:
        raise CandidateRejected("dangling_edges")
    if candidate.work_coverage_missing != 0:
        raise CandidateRejected("work_coverage_missing")
    if not candidate.dual_index_consistent:
        raise CandidateRejected("dual_index_inconsistent")
    if not candidate.shadow_consistent:
        raise CandidateRejected("shadow_mismatch")
    tuples = candidate.dual_index_tuples
    if not ({"candidate", "shadow"} <= tuples.keys() or {"sidecar", "rust"} <= tuples.keys()):
        raise CandidateRejected("dual_index_tuple_missing")
    if tuples:
        if (
            "candidate" in tuples
            and "shadow" in tuples
            and _same(tuples["candidate"]) != _same(tuples["shadow"])
        ):
            raise CandidateRejected("dual_index_tuple_mismatch")
        if (
            "sidecar" in tuples
            and "rust" in tuples
            and _same(tuples["sidecar"]) != _same(tuples["rust"])
        ):
            raise CandidateRejected("dual_index_tuple_mismatch")
        expected = tuples.get("expected")
        if expected is not None:
            for key, value in tuples.items():
                if key != "expected" and _same(value) != _same(expected):
                    raise CandidateRejected("dual_index_tuple_mismatch")
        for key in ("candidate", "shadow", "sidecar", "rust"):
            if key not in tuples:
                continue
            try:
                actual_tuple = normalize_tuple(tuples[key])
            except CandidateRejected:
                raise CandidateRejected("dual_index_tuple_mismatch") from None
            if tuple(actual_tuple) != tuple(candidate.tuple.as_tuple()):
                raise CandidateRejected("dual_index_tuple_mismatch")
    meta = candidate.metadata
    if meta.get("watermark_consistent") is False:
        raise CandidateRejected("watermark_mismatch")


def verify_candidate(candidate, expected_tuple=None, digests=None) -> RolloutTuple:
    try:
        artifact = coerce_artifact(candidate)
    except Exception:  # noqa: BLE001
        raise CandidateRejected("artifact") from None
    values = artifact.tuple.as_tuple()
    _validate_tuple(values)
    if expected_tuple is not None:
        expected = normalize_tuple(expected_tuple)
        _validate_tuple(expected)
        if tuple(values) != tuple(expected):
            raise CandidateRejected("tuple_mismatch")
    _check_digests(artifact, digests)
    _check_consistent(artifact)
    return RolloutTuple(*values)


class CandidateVerifier:
    """严格、无副作用的切流前候选校验门禁。"""

    def verify(self, candidate, expected_tuple=None, digests=None) -> RolloutTuple:
        return verify_candidate(candidate, expected_tuple, digests)

    def __call__(self, candidate, expected_tuple=None, digests=None) -> RolloutTuple:
        return self.verify(candidate, expected_tuple, digests)
