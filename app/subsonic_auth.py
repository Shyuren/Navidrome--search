"""Caller-only first-hop authorization; no cached or inferred library scope."""
import asyncio
import re
from dataclasses import replace

from app.subsonic_codec import AUTH_KEYS, decode, fail
from app.subsonic_contract import Scope, UpstreamRequest


async def authorize(req, transport, deadline):
    values = dict(req.params + req.form)
    first = UpstreamRequest('GET', '/rest/getMusicFolders.view',
                            tuple((k, v) for k, v in values.items() if k in AUTH_KEYS),
                            req.auth.headers)
    try:
        async with asyncio.timeout_at(deadline):
            wire = await transport(first)
        if wire.status in {401, 403}:
            return wire
        if wire.status != 200:
            raise ValueError('Unexpected upstream status')
        root, meta = decode(wire, budget=req.decode_budget)
        if root['status'] == 'failed':
            return wire
        folders = root.get('musicFolders')
        if not isinstance(folders, dict):
            raise TypeError('Missing folders container')
        rows = folders.get('musicFolder', [])
        if not isinstance(rows, list):
            raise TypeError('Invalid folders list')
        ids = []
        for row in rows:
            value = row.get('id') if isinstance(row, dict) else None
            if (isinstance(value, bool) or not re.fullmatch(r'[0-9]+', str(value))
                    or not 0 < int(value) <= 2147483647):
                raise ValueError('Invalid folder ID')
            ids.append(int(value))
        allowed = frozenset(ids)
        requested = req.filters.get('library_ids')
        for library in requested or ():
            if library not in allowed:
                return fail(meta, 70, f'Library {library} not found or not accessible', req.format)
        return Scope(allowed, frozenset(requested) if requested is not None else allowed,
                     requested is not None, meta)
    except Exception as exc:  # noqa: BLE001 -- protocol boundary never leaks credentials
        status = 503 if isinstance(exc, (TimeoutError, OSError)) else 502
        return replace(fail(req.meta, 0, 'Upstream unavailable', req.format), status=status)
