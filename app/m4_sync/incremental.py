"""M4 增量扫描衔接层：把 M3 catalog_delta 的变更闭包转成有序、可重放的 sidecar 事件流。

核心职责是守住两道门禁：水位只进不退（带 2 秒回看重叠），以及所有 delete 事件必须附带
与当前代次清单匹配的完整盘点证明，否则拒绝生成删除事件并强制触发全量重建。
"""

import sqlite3
from contextlib import closing
from datetime import timedelta

from app.catalog_delta import confirmed_inventory, projection_signatures, scan_delta, stamp_time
from app.sync_sources import Inventory

OVERLAP_SECONDS = 2


def inventory_matches(inventory, current_proof):
    # 扁平盘点清单只带按 kind 分组的 ID 列表，无法把非空列表拆回多个曲库，因此多曲库场景直接拒绝
    ids = inventory["ids"]
    libraries = inventory["libraries"]
    if not any(ids.values()) and "inventory_digest" not in inventory["before"]:
        # 已带 inventory_digest 的新代次绝不允许降级接受无摘要的旧格式盘点证明
        return (
            "inventory_digest" not in current_proof
            and current_proof.get("scan") == inventory["before"]["scan"]
            and not any(current_proof.get("counts", {}).values())
        )
    if len(libraries) != 1:
        return False
    with closing(sqlite3.connect("")) as db:
        observed = Inventory(db)
        for kind, values in ids.items():
            for ident in values:
                observed.add(kind, ident, libraries[0])
        summary = observed.summary(inventory["source_key"], libraries)
    return all((proof["counts"], proof.get("inventory_digest")) == summary
               for proof in (inventory["before"], inventory["after"]))


def approved_deletions(delta, current):
    if (
        delta.complete is not True
        or delta.watermark.get("full_rebuild_required")
        or delta.watermark.get("disabled")
    ):
        return ()
    try:
        if confirmed_inventory(delta, current) and inventory_matches(
            delta.watermark["inventory"], current["proof"]
        ):
            return tuple(sorted(set(delta.tombstones), key=lambda r: (r.kind, r.upstream_id)))
    except (KeyError, ValueError, TypeError, AttributeError):
        pass
    return ()


def changed(previous, records, edges):
    known = set(map(tuple, previous))
    records = list(records)
    latest = {
        sig[:3]: (sig, row)
        for sig, row in zip(projection_signatures(records, edges), records, strict=True)
    }
    return tuple(row for sig, row in latest.values() if sig not in known)


async def scan(source, checkpoint, deadline, **options):
    # 下层 M3 适配器还会额外扩展安全窗口；无论回看窗口拉到什么，绝不让已提交水位倒退
    cursor = checkpoint.get("updated_at")
    window = dict(checkpoint)
    if cursor:
        lower = stamp_time(cursor) - timedelta(seconds=OVERLAP_SECONDS)
        window["updated_at"] = lower.strftime("%Y-%m-%dT%H:%M:%S") + f".{lower.nanos:09d}Z"
    delta = await scan_delta(source, window, deadline, **options)
    if cursor and stamp_time(delta.watermark.get("updated_at") or cursor) < stamp_time(cursor):
        delta.watermark["updated_at"] = cursor
    return delta


def events_for(delta, current, start, *, enrich=None, isolation_aliases=None):
    """把一轮已核验的 M3 增量闭包转成按键有序、整组覆盖的 put/delete 事件序列。"""
    from app.catalog_delta import record_ref

    from .docs import MAX_PART_BYTES, ProjectionRefused, docs, encode, project, validate

    if (
        not delta.complete
        or delta.watermark.get("full_rebuild_required")
        or delta.watermark.get("disabled")
    ):
        raise ProjectionRefused("full_rebuild_required")
    approved = approved_deletions(delta, current)
    if set(approved) != set(delta.tombstones):
        raise ProjectionRefused("inventory")
    if any(r.missing or record_ref(r) in approved for r in delta.upserts):
        raise ProjectionRefused("full_rebuild_required")
    grouped = {}

    rows = docs(delta.upserts, delta.edges)
    if isolation_aliases:
        for row in rows:
            key = (int(row["library"]), row["key"]["kind"], row["key"]["id"])
            row["aliases"] = isolation_aliases.get(key, [])
            validate(row)
    for row in project(rows, enrich):
        grouped.setdefault((row["key"]["kind"], row["key"]["id"]), []).append(row)
    for ref in approved:
        grouped[ref.kind, ref.upstream_id] = None
    for seq, ((kind, ident), rows) in enumerate(sorted(grouped.items()), start):
        event = {
            "seq": seq,
            "key": {"kind": kind, "id": ident},
            "op": "put" if rows else "delete",
            "doc": rows,
        }
        if rows and (len(rows) > 2048 or len(encode(event)) > MAX_PART_BYTES - 2048):
            raise ProjectionRefused("full_rebuild_required")
        yield event
