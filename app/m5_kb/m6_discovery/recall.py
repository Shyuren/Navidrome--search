"""R3 local-first recall. Only provider spellings may enter a public dump."""

import re
from dataclasses import replace

from ..m6_contract import FactSet
from .cache import DiscoveryVersions, make_cache_key
from .l1 import match_key
from .l2 import BangumiClient
from .pipeline import _cached_or_run, discover
from .privacy import outbound_name_reason


class MediaBangumiClient(BangumiClient):
    subject_types = (2, 4, 6)


# 仅抽取白名单语言译名与单一明确父条目，过滤不合规出站名，绝不缓存原始响应体
def _detail(client, provider, media, identifier):
    """Return only approved public fields, never cache raw response bodies."""
    names = []
    parent = None
    if provider == "tmdb":
        data = client.details(media, identifier)
        if not isinstance(data, dict) or str(data.get("id")) != identifier:
            return "miss", {}
        translations = data.get("translations") or {}
        if isinstance(translations, dict) and isinstance(translations.get("translations"), list):
            for row in translations.get("translations") or []:
                if not isinstance(row, dict) or row.get("iso_639_1") not in ("ja", "zh", "en"):
                    continue
                fields = row.get("data")
                if isinstance(fields, dict):
                    names.append(fields.get("name") or fields.get("title"))
        collection = data.get("belongs_to_collection") or data.get("series")
        if isinstance(collection, dict):
            parent = ("tmdb:collection", collection.get("id"), collection.get("name"), "other")
    else:
        data = client.policy.request_json("GET", f"/v0/subjects/{identifier}/subjects")
        if not isinstance(data, list):
            return "miss", {}
        parents = [
            x
            for x in data
            if isinstance(x, dict)
            and x.get("relation") in ("主线故事", "主线", "本篇", "母系列", "父条目", "parent")
            and x.get("type") in (2, 4, 6)
            and str(x.get("id")) != identifier
        ]
        if len(parents) == 1:
            row = parents[0]
            parent = (
                "bangumi:subject",
                row.get("id"),
                row.get("name_cn") or row.get("name"),
                {2: "anime", 4: "game", 6: "tv"}[row["type"]],
            )
    result = {"names": [n for n in names if not outbound_name_reason(n)]}
    if parent:
        prefix, number, title, kind = parent
        if re.fullmatch("[1-9][0-9]{0,11}", str(number)) and not outbound_name_reason(title):
            result["parent"] = dict(kind="work", id=f"{prefix}:{number}", name=title, media=kind)
    return ("hit" if result["names"] or "parent" in result else "miss"), result


# 先查本地事实再按需走 L2 详情；双源命中时优先选 TMDB，不靠同名强行合并公共 ID
def recall(seed, *, local_facts, cache, bangumi_client, tmdb_client):
    """Return (private decision input, public dump rows). Reuse clients across albums."""
    versions = DiscoveryVersions(source_version="m6-series-1")
    facts = discover(
        seed,
        cache=cache,
        local_facts=local_facts,
        versions=versions,
        bangumi_client=bangumi_client,
        tmdb_client=tmdb_client,
        environ={},
        l2_only=True,
    )
    if facts.reason != "candidate" or "l2:local" in facts.evidence:
        return facts, []
    if facts.media not in ("tv", "movie", "anime", "game") or not facts.verified_names:
        return FactSet(reason="unverified-media"), []
    # A matching name alone is insufficient authority to merge two IDs.
    # Prefer TMDB for common screen media, retaining the other source as evidence.
    provider = "tmdb" if "tmdb" in facts.public_ids else "bangumi"
    identifier = facts.public_ids.get(provider, "")
    if not re.fullmatch("[1-9][0-9]{0,11}", identifier):
        return FactSet(reason="invalid-public-id"), []
    media = facts.media
    if provider == "tmdb":
        media = "tv" if media == "anime" else media
        prefix = f"tmdb:{media}"
        client = tmdb_client
    else:
        prefix = "bangumi:subject"
        client = bangumi_client
    uid = f"{prefix}:{identifier}"
    key = make_cache_key(uid, versions, layer="l2", provider=provider + "-details")
    detail = _cached_or_run(
        cache, key, lambda: _detail(client, provider, media, identifier), owner=None
    )
    if detail.outcome == "error":
        return FactSet(reason="network-error"), []
    payload = detail.payload or {}
    names = tuple(dict.fromkeys((*facts.verified_names, *payload.get("names", ()))))
    canonical = next((n for n in names if match_key(n) == match_key(facts.canonical_name)), None)
    if not canonical:
        return FactSet(reason="unverified-name"), []
    work = dict(kind="work", id=uid, media=media, name=names[0])
    for token in facts.evidence:
        if re.fullmatch(r"work-year:[0-9]{4}", token):
            work["year"] = int(token[-4:])
    rows = [work]
    parent = payload.get("parent")
    if parent:
        rows.append(parent)
        work["parent"] = parent["id"]
    elif facts.parent:
        work["parent"] = facts.parent
    for name in names[1:]:
        rows.append(dict(kind="alias", id=uid, name=name, verified=True))
    return replace(
        facts,
        canonical_name=canonical,
        public_ids={provider: identifier},
        media=media,
        verified_names=names,
        parent=work.get("parent"),
    ), rows


# 从已封存 KB 只读抽取无歧义主别名与公开 ID，供离线复跑避免重复联网
def snapshot_facts(kb):
    """Load public identities and unambiguous spellings for offline re-discovery."""
    from .l2 import LocalPublicFactStore, PublicWork

    names = {}
    for uid, raw in kb.execute(
        "SELECT DISTINCT entity_id, raw FROM alias WHERE kind='work' AND form='norm' "
        "AND ambiguous=0 AND priority<=1 ORDER BY entity_id, raw"
    ):
        names.setdefault(uid, []).append(raw)
    store = LocalPublicFactStore()
    for uid, media, year, public_id, parent in kb.execute(
        "SELECT wid,media_type,year,i.public_id,parent_wid FROM work "
        "JOIN identity i ON wid=i.id ORDER BY wid,i.public_id"
    ):
        provider = public_id.split(":")[0]
        if uid in names:
            store.add(PublicWork("local", tuple(names[uid]), media, {provider: public_id}, year, parent))
    return store
