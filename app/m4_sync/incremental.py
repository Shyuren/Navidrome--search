from datetime import timedelta

from app.catalog_delta import confirmed_inventory, projection_signatures, scan_delta, stamp_time

OVERLAP_SECONDS = 2


def approved_deletions(delta, current):
    if (
        delta.complete is not True
        or delta.watermark.get("full_rebuild_required")
        or delta.watermark.get("disabled")
    ):
        return ()
    try:
        if confirmed_inventory(delta, current):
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
    # The M3 adapters also read a wider safety window. Never regress the committed cursor.
    cursor = checkpoint.get("updated_at")
    window = dict(checkpoint)
    if cursor:
        lower = stamp_time(cursor) - timedelta(seconds=OVERLAP_SECONDS)
        window["updated_at"] = lower.strftime("%Y-%m-%dT%H:%M:%S") + f".{lower.nanos:09d}Z"
    delta = await scan_delta(source, window, deadline, **options)
    if cursor and stamp_time(delta.watermark.get("updated_at") or cursor) < stamp_time(cursor):
        delta.watermark["updated_at"] = cursor
    return delta


def events_for(delta, current, start, *, enrich=None):
    """Convert an M3 closure to complete, deterministic per-key replacements."""
    from app.catalog_delta import record_ref

    from .docs import MAX_PART_BYTES, ProjectionRefused, docs, encode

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
    for row in docs(delta.upserts, delta.edges, enrich=enrich):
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
