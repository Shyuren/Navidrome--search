"""M6 public-work discovery pipeline coordinating L1, L2, L3 and cache."""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from app.m5_kb.m6_contract import (
    CONTRACT_VERSION,
    AlbumSeed,
    FactSet,
    L3Config,
)

from .cache import (
    CacheBusy,
    CacheKey,
    CacheResult,
    DiscoveryCache,
    DiscoveryVersions,
    LeaseLost,
    make_cache_key,
)
from .l1 import (
    DEFAULT_LEXICON,
    L1Result,
    Lexicon,
    analyze_l1,
)
from .l2 import (
    BangumiClient,
    L2Outcome,
    LocalPublicFactStore,
    ProviderError,
    ProviderResult,
    PublicWork,
    TmdbClient,
    verify_l2,
)
from .l3 import L3Adapter, L3Outcome, l3_eligible, resolve_l3_config
from .privacy import outbound_gate_reason, outbound_name_reason

__all__ = [
    "discover",
    "rejected_sensitive",
]


def _factset_candidate(
    l1_evidence: str,
    outcome: L2Outcome,
    extra_evidence: Sequence[str] = (),
) -> FactSet:
    evidence = (l1_evidence, *extra_evidence, *outcome.evidence)
    return FactSet(
        version=CONTRACT_VERSION,
        canonical_name=outcome.canonical_name,
        verified_names=outcome.verified_names,
        media=outcome.media,
        public_ids=outcome.public_ids,
        parent=outcome.parent,
        evidence=tuple(dict.fromkeys(evidence)),
        reason="candidate",
    )


def _l1_rejected(l1: L1Result, l1_evidence: str) -> FactSet:
    return FactSet(
        version=CONTRACT_VERSION,
        canonical_name=l1.cleaned_name,
        verified_names=l1.verified_names,
        evidence=(l1_evidence,),
        reason=l1.reason,
    )


def _l2_review(l1_evidence: str, outcome: L2Outcome, cleaned: str) -> FactSet:
    return FactSet(
        version=CONTRACT_VERSION,
        canonical_name=cleaned,
        evidence=tuple(dict.fromkeys((l1_evidence, *outcome.evidence))),
        reason=outcome.reason or "review",
    )


def _cached_or_run(
    cache: DiscoveryCache | None,
    key: CacheKey,
    loader: Callable[[], tuple[str, Any]],
    *,
    owner: str | None,
) -> CacheResult:
    if cache is None:
        try:
            outcome, payload = loader()
        except ProviderError as exc:
            return CacheResult(outcome="error", reason=exc.code, retry_at=None)
        return CacheResult(outcome=outcome, payload=payload)
    try:
        return cache.get_or_fetch(key, loader, owner=owner)
    except (CacheBusy, LeaseLost) as exc:
        return CacheResult(outcome="error", reason=type(exc).__name__.lower())


def _query_provider(
    provider: str,
    client: Any,
    query_name: str,
    versions: DiscoveryVersions,
    cache: DiscoveryCache | None,
    owner: str | None,
) -> ProviderResult:
    key = make_cache_key(query_name, versions, layer="l2", provider=provider)

    def loader() -> tuple[str, Any]:
        if provider == "tmdb" and hasattr(client, "enabled") and not client.enabled:
            return "miss", []
        works = client.search(query_name)
        encoded = [work.to_dict() for work in works]
        return ("hit" if encoded else "miss"), encoded

    result = _cached_or_run(cache, key, loader, owner=owner)
    if result.outcome == "error":
        return ProviderResult(provider=provider, error=result.reason or "error")
    works: list[PublicWork] = []
    if result.payload:
        for row in result.payload:
            works.append(row if isinstance(row, PublicWork) else PublicWork.from_dict(row))
    return ProviderResult(provider=provider, works=tuple(works))


def _resolve_l2(
    query_names: Sequence[str],
    local_store: LocalPublicFactStore,
    clients: Mapping[str, Any],
    versions: DiscoveryVersions,
    cache: DiscoveryCache | None,
    owner: str | None,
    seed_year: int | None,
    canonical_name: str,
    l1_verified_names: Sequence[str],
) -> L2Outcome:
    local_works: list[PublicWork] = []
    seen_local: set[tuple] = set()
    for name in query_names:
        for work in local_store.lookup(name):
            identity = (
                work.provider,
                tuple(sorted(work.public_ids.items())),
                tuple(work.names),
                work.media,
                work.year,
            )
            if identity not in seen_local:
                seen_local.add(identity)
                local_works.append(work)
    if local_works:
        local_result = ProviderResult(provider="local", works=tuple(local_works))
        local_outcome = verify_l2(
            query_names,
            [local_result],
            seed_year=seed_year,
            canonical_name=canonical_name,
            l1_verified_names=l1_verified_names,
        )
        # Local facts are exhaustive when a matching public record exists.
        if local_outcome.status != "miss":
            return local_outcome

    provider_results: list[ProviderResult] = []
    for provider, client in clients.items():
        provider_results.append(
            _query_provider(provider, client, query_names[0], versions, cache, owner)
        )
    return verify_l2(
        query_names,
        provider_results,
        seed_year=seed_year,
        canonical_name=canonical_name,
        l1_verified_names=l1_verified_names,
    )


def _resolve_clients(
    *,
    bangumi_client: Any,
    tmdb_client: Any,
    bangumi_transport: Any,
    tmdb_transport: Any,
    tmdb_token: str | None,
    environ: Mapping[str, str] | None,
    clock: Callable[[], float] | None,
    sleep: Callable[[float], None] | None,
) -> dict[str, Any]:
    common: dict[str, Any] = {}
    if clock is not None:
        common["clock"] = clock
    if sleep is not None:
        common["sleep"] = sleep
    clients: dict[str, Any] = {}
    if bangumi_client is None and bangumi_transport is not None:
        bangumi_client = BangumiClient(transport=bangumi_transport, **common)
    if bangumi_client is not None:
        clients["bangumi"] = bangumi_client
    env = os.environ if environ is None else environ
    if tmdb_client is None:
        token = tmdb_token if tmdb_token is not None else env.get("M5_TMDB_TOKEN", "")
        if isinstance(token, str) and token.strip():
            tmdb_client = TmdbClient(
                token=token,
                environ=environ,
                transport=tmdb_transport,
                **common,
            )
    if tmdb_client is not None:
        if not hasattr(tmdb_client, "enabled") or tmdb_client.enabled:
            clients["tmdb"] = tmdb_client
    return clients


def discover(
    seed: AlbumSeed,
    *,
    cache: DiscoveryCache | None = None,
    cache_path: str | Path | None = None,
    cache_db_path: str | Path | None = None,
    lexicon: Lexicon | None = None,
    local_facts: LocalPublicFactStore | None = None,
    bangumi_client: Any = None,
    tmdb_client: Any = None,
    bangumi_transport: Any = None,
    tmdb_transport: Any = None,
    tmdb_token: str | None = None,
    ai_config: L3Config | None = None,
    l3_adapter: L3Adapter | None = None,
    l3_transport: Any = None,
    environ: Mapping[str, str] | None = None,
    approved_endpoints=(),
    versions: DiscoveryVersions | None = None,
    rule_version: str | None = None,
    dict_version: str | None = None,
    source_version: str | None = None,
    model: str | None = None,
    prompt_schema_version: str | None = None,
    clock: Callable[[], float] | None = None,
    sleep: Callable[[float], None] | None = None,
    owner: str | None = None,
) -> FactSet:
    """Run L1 -> local/L2 -> optional L3 discovery for one local album seed."""
    gate = outbound_gate_reason(seed)
    if gate is not None:
        return FactSet(
            version=CONTRACT_VERSION,
            evidence=("gate:" + gate,),
            reason="rejected_sensitive",
        )

    active_lexicon = DEFAULT_LEXICON if lexicon is None else lexicon
    if versions is None:
        active_versions = DiscoveryVersions(dict_version=active_lexicon.version)
    else:
        active_versions = versions
    overrides: dict[str, str] = {}
    if rule_version is not None:
        overrides["rule_version"] = rule_version
    if dict_version is not None:
        overrides["dict_version"] = dict_version
    if source_version is not None:
        overrides["source_version"] = source_version
    if model is not None:
        overrides["model"] = model
    if prompt_schema_version is not None:
        overrides["prompt_schema_version"] = prompt_schema_version
    if overrides:
        active_versions = replace(active_versions, **overrides)

    if cache is None:
        path = cache_path if cache_path is not None else cache_db_path
        if path is not None:
            cache = DiscoveryCache(path)
    local_store = LocalPublicFactStore() if local_facts is None else local_facts

    # L1: deterministic cleaning, cached by raw public title and rule/dict versions.
    raw_key = make_cache_key(seed.public_title, active_versions, layer="l1", provider="l1-rules")

    def load_l1() -> tuple[str, Any]:
        result = analyze_l1(seed.public_title, active_lexicon)
        return "ok", result.to_dict()

    l1_cache_result = _cached_or_run(cache, raw_key, load_l1, owner=owner)
    if l1_cache_result.outcome == "ok" and isinstance(l1_cache_result.payload, Mapping):
        l1 = L1Result.from_dict(dict(l1_cache_result.payload))
    else:
        l1 = analyze_l1(seed.public_title, active_lexicon)

    if not l1.ok:
        l1_reason = "l1:" + (l1.reason or "rejected")
        return _l1_rejected(l1, l1_reason)

    # Re-check the cleaned public name before any outbound call.
    clean_reason = outbound_name_reason(l1.cleaned_name)
    if clean_reason is not None:
        return FactSet(
            version=CONTRACT_VERSION,
            canonical_name=l1.cleaned_name,
            evidence=("gate:" + clean_reason,),
            reason="rejected_sensitive",
        )

    l1_evidence = "l1:" + (l1.root_key or "clean")
    query_names = tuple(
        dict.fromkeys(
            name for name in (l1.cleaned_name, *l1.verified_names) if name
        )
    )

    clients = _resolve_clients(
        bangumi_client=bangumi_client,
        tmdb_client=tmdb_client,
        bangumi_transport=bangumi_transport,
        tmdb_transport=tmdb_transport,
        tmdb_token=tmdb_token,
        environ=environ,
        clock=clock,
        sleep=sleep,
    )

    l2_outcome = _resolve_l2(
        query_names,
        local_store,
        clients,
        active_versions,
        cache,
        owner,
        seed.year,
        l1.cleaned_name,
        l1.verified_names,
    )

    if l2_outcome.status == "candidate":
        return _factset_candidate(l1_evidence, l2_outcome)
    if l2_outcome.status == "review":
        return _l2_review(l1_evidence, l2_outcome, l1.cleaned_name)
    if l2_outcome.status == "error":
        return FactSet(
            version=CONTRACT_VERSION,
            canonical_name=l1.cleaned_name,
            verified_names=l1.verified_names,
            evidence=tuple(dict.fromkeys((l1_evidence, *l2_outcome.evidence))),
            reason="network-error",
        )

    # L3: default-off pluggable fallback, only after an explicit L2 miss.
    env = os.environ if environ is None else environ
    adapter = l3_adapter
    if adapter is None:
        config = resolve_l3_config(
            config=ai_config,
            environ=env,
            approved_endpoints=approved_endpoints,
        )
        adapter = L3Adapter(
            config,
            transport=l3_transport,
            clock=clock or time.monotonic,
            sleep=sleep or time.sleep,
        )

    if not l3_eligible(l1) or not adapter.enabled:
        reason = "ambiguous-pop" if l1.requires_proven else "no-match"
        return FactSet(
            version=CONTRACT_VERSION,
            canonical_name=l1.cleaned_name,
            verified_names=l1.verified_names,
            evidence=(l1_evidence,),
            reason=reason,
        )

    l3_versions = active_versions
    if model is None and adapter.model:
        l3_versions = replace(active_versions, model=adapter.model)
    l3_key = make_cache_key(
        l1.cleaned_name,
        l3_versions,
        layer="l3",
        provider="ai",
        model=adapter.model or l3_versions.model,
        prompt_schema_version=l3_versions.prompt_schema_version,
    )

    def load_l3() -> tuple[str, Any]:
        outcome = adapter.propose(l1.cleaned_name)
        if outcome.decision == "candidate":
            return "candidate", outcome.to_dict()
        if outcome.decision == "reject":
            return "reject", outcome.to_dict()
        return "invalid", outcome.to_dict()

    l3_result = _cached_or_run(cache, l3_key, load_l3, owner=owner)
    if l3_result.outcome == "error":
        return FactSet(
            version=CONTRACT_VERSION,
            canonical_name=l1.cleaned_name,
            verified_names=l1.verified_names,
            evidence=tuple(dict.fromkeys((l1_evidence, "l3:error"))),
            reason="network-error",
        )
    if isinstance(l3_result.payload, Mapping):
        l3_outcome = L3Outcome.from_dict(dict(l3_result.payload))
    else:
        l3_outcome = L3Outcome(decision="invalid", reason="payload")

    if l3_outcome.decision == "candidate":
        proposed = l3_outcome.name
        if outbound_name_reason(proposed) is not None:
            return FactSet(
                version=CONTRACT_VERSION,
                canonical_name=l1.cleaned_name,
                verified_names=l1.verified_names,
                evidence=(l1_evidence, "l3:unverified"),
                reason="l3-unverified",
            )
        reverified = _resolve_l2(
            (proposed,),
            local_store,
            clients,
            active_versions,
            cache,
            owner,
            seed.year,
            "",
            (),
        )
        if reverified.status == "candidate":
            return _factset_candidate(
                l1_evidence,
                reverified,
                extra_evidence=("l3:reverified",),
            )
        return FactSet(
            version=CONTRACT_VERSION,
            canonical_name=l1.cleaned_name,
            verified_names=l1.verified_names,
            evidence=tuple(
                dict.fromkeys((l1_evidence, "l3:unverified", *reverified.evidence))
            ),
            reason="l3-unverified",
        )

    if l3_outcome.decision == "reject":
        return FactSet(
            version=CONTRACT_VERSION,
            canonical_name=l1.cleaned_name,
            verified_names=l1.verified_names,
            evidence=(l1_evidence, "l3:reject"),
            reason="l3-reject",
        )
    reason = l3_outcome.reason or "invalid"
    return FactSet(
        version=CONTRACT_VERSION,
        canonical_name=l1.cleaned_name,
        verified_names=l1.verified_names,
        evidence=(l1_evidence, "l3:invalid:" + reason),
        reason="l3-invalid:" + reason,
    )


def rejected_sensitive(seed: AlbumSeed) -> FactSet:
    """Convenience helper returning the standardized sensitive rejection."""
    if outbound_gate_reason(seed) is None:
        return FactSet(version=CONTRACT_VERSION)
    return FactSet(
        version=CONTRACT_VERSION,
        evidence=("gate:" + str(outbound_gate_reason(seed)),),
        reason="rejected_sensitive",
    )
