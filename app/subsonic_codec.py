"""Bounded strict Subsonic framing and structured serialization."""
import gzip
import io
import json
import math
import re
import zlib
from contextvars import ContextVar
from dataclasses import replace
from datetime import datetime
from itertools import islice
from urllib.parse import parse_qsl
from xml.etree import ElementTree as ET

from defusedxml.ElementTree import fromstring

from app.subsonic_contract import AuthContext, Bypass, Error, Meta, Page, Request, Verified, Wire

LIMIT = 4 * 1024 * 1024
REQUEST_LIMIT = 12 * 1024 * 1024
decode_budget = ContextVar('subsonic_decode_budget', default=None)


# 单次请求共享的解码字节预算，防止多次上游回填或压缩响应累积撑爆内存
class DecodeBudget:
    """One request's monotonically consumed decoded-byte allowance."""

    def __init__(self, limit=REQUEST_LIMIT):
        if type(limit) is not int or not 0 <= limit <= REQUEST_LIMIT:
            raise ValueError('Invalid decode budget')
        self.remaining = limit

    def charge(self, size):
        if type(size) is not int or size < 0:
            raise ValueError('Invalid decoded byte count')
        if size > self.remaining:
            self.remaining = 0
            raise ValueError('Request decode limit')
        self.remaining -= size


# 按 64 KiB 分块流式解压 gzip，每次按剩额限幅，确保压缩炸弹在分配大缓冲前即中止
async def read_frame(response, budget):
    """Read raw HTTP bytes; bound decompressor output before allocating it."""
    encoding = response.headers.get('content-encoding', '').lower()
    if encoding not in {'', 'identity', 'gzip'}:
        raise ValueError('Unsupported encoding')
    inflater = zlib.decompressobj(16 + zlib.MAX_WBITS) if encoding == 'gzip' else None
    data = bytearray()

    def append(chunk):
        if len(data) + len(chunk) > LIMIT:
            raise ValueError('Frame limit')
        budget.charge(len(chunk))
        data.extend(chunk)

    # Mock/preloaded responses are already decoded by HTTPX.
    if response.is_stream_consumed:
        append(response.content)
        return bytes(data)
    # Do not ask HTTPX to coalesce raw chunks: a small compressed bomb must
    # fail before pulling the next network chunk, even below 64 KiB on wire.
    async for incoming in response.aiter_raw():
        view = memoryview(incoming)
        for start in range(0, len(view), 65536):
            raw = view[start:start + 65536]
            if inflater is None:
                append(raw)
                continue
            while raw:
                if inflater.eof:
                    inflater = zlib.decompressobj(16 + zlib.MAX_WBITS)
                chunk = inflater.decompress(raw, min(65536, LIMIT-len(data)+1,
                                                    budget.remaining+1))
                append(chunk)
                raw = inflater.unused_data if inflater.eof else inflater.unconsumed_tail
    if inflater is not None and not inflater.eof:
        raise ValueError('Truncated gzip frame')
    return bytes(data)
AUTH_KEYS = {'u', 't', 's', 'p', 'c', 'v', 'f', 'format', 'player'}


# 严检路径、表单、重复键与认证参数冲突；非增强目标返回 Bypass，畸形或越界参数返 Error
def parse(method, path, query_bytes, headers, body):
    try:
        if len(path.encode()) + len(query_bytes) > 8192 or len(body) > 65536:
            return Error()
        params = tuple(parse_qsl(query_bytes.decode('utf-8'), keep_blank_values=True,
                                 encoding='utf-8', errors='strict'))
        hs = {k.decode().lower(): v.decode('latin-1') for k, v in headers}
        media = hs.get('content-type', '').split(';', 1)[0].strip().lower()
        is_form = (method == 'POST' and media == 'application/x-www-form-urlencoded'
                   and 'content-encoding' not in hs
                   and sum(k.lower() == b'content-type' for k, _ in headers) == 1)
        form = tuple(parse_qsl(body.decode('utf-8'), keep_blank_values=True,
                               encoding='utf-8', errors='strict')) if is_form else ()
        if len(params) + len(form) > 128:
            return Error()
        values = {}
        for pairs in (params, form):
            local = {}
            for k, v in pairs:
                if k == 'musicFolderId':
                    continue
                if k in local and local[k] != v:
                    return Error()
                local[k] = v
            for k, v in local.items():
                if k in AUTH_KEYS and k in values and values[k] != v:
                    return Error()
            values.update(local)
        bypass = Bypass(method, path, params, body)
        match = re.fullmatch(r'/rest/(search|search2|search3)(?:\.view)?', path)
        # 仅放行已读完的无类型空体查询，未知正文不能当作 URL 参数请求处理。
        empty_post = (not body and 'content-type' not in hs
                      and hs.get('content-length', '0') == '0'
                      and 'transfer-encoding' not in hs and 'content-encoding' not in hs
                      and match and match[1] in {'search2', 'search3'})
        fmt = values.get('f', 'xml').lower()
        if (not match or method not in {'GET', 'POST'} or fmt not in {'xml', 'json'}
                or 'callback' in values or 'jsonp' in values
                or (method == 'POST' and not (is_form or empty_post))):
            return bypass
        op = match[1]
        query = values.get('query', '').strip().strip('\"\'').strip()
        filters = {k: values[k] for k in ('artist', 'album', 'title', 'any') if values.get(k)}
        if op == 'search' and 'any' in filters and query:
            return Error()
        if len(query) > 256 or any(len(v) > 256 for v in filters.values()):
            return Error()
        if 'newerThan' in values:
            filters['newer_than'] = int(values['newerThan'])
            if filters['newer_than'] < 0:
                return Error()
        if not query and not (op == 'search' and filters):
            return bypass
        libraries = [v for k, v in params + form if k == 'musicFolderId']
        if libraries and set(libraries) != {''}:
            if any(not re.fullmatch(r'[0-9]+', v) or not 0 < int(v) <= 2147483647 for v in libraries):
                return Error()
            filters['library_ids'] = tuple(dict.fromkeys(int(v) for v in libraries))
        else:
            filters['library_ids'] = None
        groups = {}
        for kind in (('match',) if op == 'search' else ('artist', 'album', 'song')):
            offset, count = ('offset', 'count') if kind == 'match' else (kind+'Offset', kind+'Count')
            page = Page(int(values.get(offset, 0)), int(values.get(count, 20)))
            if page.offset < 0 or page.count < 0:
                return Error()
            groups[kind] = page
        safe = tuple((k.decode().lower(), v) for k, v in headers
                     if k.lower() in {b'authorization', b'cookie', b'user-agent'})
        auth = AuthContext(*(values.get(k) for k in ('u', 't', 's', 'p', 'c', 'v', 'f', 'player')),
                           headers=safe)
        return Request(op, method, path, fmt, query or None, params, form, body,
                       groups, filters, auth=auth)
    except (ValueError, UnicodeError, TypeError):
        return Error()


# Navidrome 10114574 ArtistID3, AlbumID3 and Child. replayGain is singular.
_XML_ARRAYS = {
    'artist': {'album', 'roles'},
    'album': {'song', 'genres', 'discTitles', 'releaseTypes', 'recordLabels', 'moods', 'artists'},
    'song': {'isrc', 'genres', 'moods', 'artists', 'albumArtists', 'contributors',
             'groupings', 'works', 'movements'},
}
_XML_STRINGS = {'roles', 'releaseTypes', 'moods', 'isrc', 'groupings'}


def decode_objects(wire, *, budget=None):
    """Decode stock get* responses without broadening auth or batch envelopes."""
    if wire.status != 200:
        raise ValueError('Upstream status')
    return decode(wire, budget=budget, objects=True)


# 严格解码 Subsonic JSON/XML：拦重复键、NaN、超 32 层嵌套与 XML 外部实体，同一帧不重复扣预算
def decode(wire, *, budget=None, objects=False):
    budget = budget or decode_budget.get() or DecodeBudget()
    data = wire.body
    encoding = dict(wire.headers).get(b'content-encoding', b'').lower()
    if encoding == b'gzip':
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
            data = stream.read(min(LIMIT, budget.remaining) + 1)
    elif encoding not in {b'', b'identity'}:
        raise ValueError('Unsupported encoding')
    if len(data) > LIMIT:
        raise ValueError('Frame limit')
    if wire.decode_budget is not budget:
        budget.charge(len(data))

    def pairs(items):
        result = {}
        for k, v in items:
            if k in result:
                raise ValueError('Duplicate key')
            result[k] = v
        return result

    def invalid(_):
        raise ValueError('Nonfinite value')

    def depth(value, level=0):
        if level > 32 or (isinstance(value, float) and not math.isfinite(value)):
            raise ValueError('Depth or number')
        for child in (value.values() if isinstance(value, dict) else value if isinstance(value, list) else ()):
            depth(child, level+1)

    if data.lstrip().startswith(b'{'):
        packet = json.loads(data, object_pairs_hook=pairs, parse_constant=invalid)
        depth(packet)
        if set(packet) != {'subsonic-response'} or not isinstance(packet['subsonic-response'], dict):
            raise ValueError('Root')
        root = packet['subsonic-response']
        namespace = Meta().namespace
    else:
        node = fromstring(data, forbid_dtd=True, forbid_entities=True, forbid_external=True)
        if node.tag.rsplit('}', 1)[-1] != 'subsonic-response':
            raise ValueError('Root')
        namespace = node.tag[1:].split('}')[0] if node.tag.startswith('{') else Meta().namespace

        def convert(node, level=0):
            if level > 32 or 'XInclude' in node.tag:
                raise ValueError('XML structure')
            parent = node.tag.rsplit('}', 1)[-1]
            if objects and parent == 'musicFolderId' and not node.attrib and not len(node):
                return node.text or ''
            result = dict(node.attrib)
            for child in node:
                key = child.tag.rsplit('}', 1)[-1]
                item = convert(child, level+1)
                repeated = objects and key in _XML_ARRAYS.get(parent, ())
                if repeated and key in _XML_STRINGS:
                    if child.attrib or len(child):
                        raise ValueError('Invalid XML text item')
                    item = child.text or ''
                if repeated or (not objects and parent == 'musicFolders' and key == 'musicFolder'):
                    if key in node.attrib:
                        raise ValueError('Duplicate XML attribute')
                    result.setdefault(key, []).append(item)
                else:
                    if key in result:
                        raise ValueError('Duplicate container')
                    result[key] = item
            return result
        root = convert(node)
    if root.get('status') not in {'ok', 'failed'}:
        raise ValueError('Status')
    if (root['status'] == 'ok' and 'error' in root) or (root['status'] == 'failed' and not isinstance(root.get('error'), dict)):
        raise ValueError('Envelope')
    meta = Meta(root['status'], root.get('version', '1.16.1'), root.get('type'),
                root.get('serverVersion'), root.get('openSubsonic'), namespace)
    return root, meta


# 序列化响应一律加 private, no-store，避免共享缓存把单个调用者的鉴权结果串给他人
def serialize(meta, group, fmt, tags=None):
    root = {'status': meta.status, 'version': meta.version}
    for k, v in (('type', meta.type), ('serverVersion', meta.server_version), ('openSubsonic', meta.open_subsonic)):
        if v is not None:
            root[k] = v
    root.update(group)
    if fmt == 'json':
        body = json.dumps({'subsonic-response': root}, ensure_ascii=False, allow_nan=False).encode()
    else:
        def text(v):
            return str(v).lower() if isinstance(v, bool) else str(v)
        node = ET.Element('subsonic-response', xmlns=meta.namespace)
        def add(parent, data):
            for key, value in data.items():
                if isinstance(value, dict):
                    add(ET.SubElement(parent, key), value)
                elif isinstance(value, list):
                    for item in value:
                        child = ET.SubElement(parent, (tags or {}).get(key, key))
                        if key in _XML_STRINGS and isinstance(item, str):
                            child.text = item
                        else:
                            add(child, item)
                else:
                    parent.set(key, text(value))
        add(node, root)
        body = ET.tostring(node, encoding='utf-8')
    if len(body) > LIMIT:
        raise ValueError('Rendered frame limit')
    return Wire(200, ((b'content-type', b'application/json' if fmt == 'json' else b'application/xml'),
                      (b'content-length', str(len(body)).encode()),
                      (b'cache-control', b'private, no-store')), body)


def fail(meta, code, message, fmt):
    return serialize(replace(meta, status='failed'), {'error': {'code': code, 'message': message}}, fmt)


FIELDS = frozenset(['id', 'name', 'title', 'album', 'artist', 'albumId', 'artistId', 'isDir', 'created', 'size', 'starred', 'playCount', 'userRating', 'duration', 'track', 'year', 'genre', 'contentType', 'suffix', 'bitRate', 'discNumber', 'type'])
ENTITY_FIELDS = {
    'song': FIELDS - {'name'},
    'artist': frozenset({'id', 'name', 'starred', 'userRating'}),
    'album': frozenset({'id', 'name', 'artist', 'artistId', 'created', 'starred',
                        'userRating', 'year', 'genre', 'duration', 'playCount'}),
}
VERIFY_LIMIT = 5000


class IncompleteWindow(ValueError):
    pass


# 仅渲染完整窗口内的 Verified 行，按类型白名单裁字段，并补齐 search2 专辑的 title/isDir 约定
def visible_groups(req, result):
    bounded = {}
    for kind, source in result.groups.items():
        rows = tuple(islice(source, VERIFY_LIMIT + 1))
        if len(rows) > VERIFY_LIMIT:
            raise IncompleteWindow('Verification window incomplete')
        if any(not isinstance(row, Verified) for row in rows):
            raise TypeError('Only verified rows may be rendered')
        bounded[kind] = rows
    if not result.complete:
        raise IncompleteWindow('Verification window incomplete')
    groups = {}
    for kind, page in req.groups.items():
        if page.offset + page.count > VERIFY_LIMIT:
            raise IncompleteWindow('Verification window incomplete')
        rows, seen = [], set()
        for row in bounded.get(kind, ()):
            expected = 'song' if kind == 'match' else kind
            if row.kind != expected or row.payload.get('id') != row.id:
                raise ValueError('Identity mismatch')
            if row.id in seen:
                continue
            seen.add(row.id)
            payload = {k: v for k, v in row.payload.items()
                       if k in ENTITY_FIELDS[expected] and isinstance(v, (str, int, float, bool))}
            if not payload.get('id') or not payload.get('title' if expected == 'song' else 'name'):
                raise ValueError('Required fields missing')
            if kind == 'match':
                fields = req.filters
                if any(str(fields[k]).casefold() not in str(payload.get(k, '')).casefold()
                       for k in ('artist', 'album', 'title') if k in fields):
                    continue
                term = fields.get('any', req.query)
                if term and not any(term.casefold() in str(payload.get(k, '')).casefold() for k in ('title', 'artist', 'album')):
                    continue
                if 'newer_than' in fields:
                    try:
                        created = datetime.fromisoformat(payload['created']).timestamp()*1000
                        if created <= fields['newer_than']:
                            continue
                    except (ValueError, KeyError):
                        continue
            if kind == 'album' and req.op == 'search2':
                payload['title'] = payload.pop('name')
                payload['isDir'] = True
            if expected == 'song':
                payload['isDir'] = False
            rows.append(payload)
        groups[kind] = rows[page.offset:page.offset+page.count]
        if kind == 'match':
            groups.update(totalHits=len(rows), offset=page.offset)
    return groups


def render(req, meta, result, *, standard_xml=False):
    try:
        groups = visible_groups(req, result)
    except IncompleteWindow:
        return fail(meta, 0, 'Verification window incomplete', req.format)
    key = {'search': 'searchResult', 'search2': 'searchResult2', 'search3': 'searchResult3'}[req.op]
    # 直接使用结果分组名，避免 search2 专辑和歌曲同为 Child 后丢失归属。
    if standard_xml:
        return serialize(replace(meta, status='ok'), {key: groups}, req.format)
    tags = {'artist': 'ArtistID3' if req.op == 'search3' else 'Artist',
            'album': 'AlbumID3' if req.op == 'search3' else 'Child', 'song': 'Child'}
    return serialize(replace(meta, status='ok'), {key: groups}, req.format, tags)
