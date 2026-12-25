"""Opt-in fixed-origin mTLS resolve protocol. No public route or stock fallback."""
# 私有批量水合协议（/internal/v1/subsonic/resolve），仅在显式启用且通过私网 HTTPS + mTLS 时使用。
# 失败时绝不自动降级到公开路由，也不允许携带代理信任认证头（remote-user/cookie/authorization 等）。

import asyncio
import gzip
import io
import ipaddress
import json
import re
import ssl
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlencode, urlsplit
from weakref import WeakKeyDictionary

from defusedxml.ElementTree import fromstring

from app.native_hydrate import ShieldedCloseStream, close_upstream
from app.subsonic_codec import (
    AUTH_KEYS,
    LIMIT,
    DecodeBudget,
    decode,
    decode_budget,
    read_frame,
)
from app.subsonic_contract import UpstreamRequest, Verified, Wire

BATCH_PATH = '/internal/v1/subsonic/resolve'
MAX_IDS = 64
MAX_BODY = 64 * 1024
SUBSONIC_BATCH_ENABLED = False
_ID_KEYS = ('songId', 'albumId', 'artistId')
_KINDS = ('song', 'album', 'artist')
_HEADERS = ((b'content-type', b'application/x-www-form-urlencoded'),)
_batch_limits = WeakKeyDictionary()


class BatchError(ValueError):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class BatchRequest:
    shape: str
    music_folder_ids: tuple[int, ...]
    song_ids: tuple[str, ...] = ()
    album_ids: tuple[str, ...] = ()
    artist_ids: tuple[str, ...] = ()


def valid_id(value):
    return (isinstance(value, str) and bool(value.strip()) and len(value) <= 255
            and not any(ord(c) < 32 or ord(c) == 127 for c in value))


def encode_request(request, *, credentials=()):
    pairs = list(credentials)
    if any(key not in AUTH_KEYS for key, _ in pairs):
        raise BatchError(400, 'Invalid credential field')
    pairs.append(('shape', request.shape))
    pairs.extend(('musicFolderId', str(value)) for value in request.music_folder_ids)
    for key, values in zip(_ID_KEYS, (request.song_ids, request.album_ids, request.artist_ids),
                           strict=True):
        pairs.extend((key, value) for value in values)
    return urlencode(pairs).encode()


def parse_request(body, headers):
    if len(body) > MAX_BODY:
        raise BatchError(413, 'Resolve body limit')
    hs = {k.decode().lower() if isinstance(k, bytes) else k.lower():
          v.decode() if isinstance(v, bytes) else v for k, v in headers}
    if (hs.get('content-type', '').split(';')[0] != 'application/x-www-form-urlencoded'
            or any(k in {'remote-user', 'x-remote-user', 'x-auth-user',
                         'authorization', 'cookie'} or k.startswith((
                             'x-forwarded-', 'x-auth-request-')) for k in hs)):
        # 拒绝任何反向代理透传身份头，强制凭据只走表单 AUTH_KEYS 字段
        raise BatchError(400, 'Resolve headers')
    try:
        text = body.decode('utf-8', errors='strict')
        if re.search(r'%(?![0-9a-fA-F]{2})', text):
            raise ValueError('Invalid form escape')
        pairs = parse_qsl(text, keep_blank_values=True, strict_parsing=True,
                          encoding='utf-8', errors='strict', max_num_fields=128)
        values = {}
        for key, value in pairs:
            if key not in AUTH_KEYS | {'shape', 'musicFolderId', *_ID_KEYS}:
                raise ValueError('Unknown resolve field')
            values.setdefault(key, []).append(value)
        if any(len(v) != 1 for k, v in values.items()
               if k not in {'musicFolderId', *_ID_KEYS}):
            raise ValueError('Duplicate scalar')
        shape = values.get('shape', [''])[0]
        if shape not in {'search', 'search2', 'search3'}:
            raise ValueError('Resolve shape')
        folders = values.get('musicFolderId', [])
        if (not folders or any(not re.fullmatch(r'[0-9]+', v)
                               or not 0 < int(v) <= 2147483647 for v in folders)
                or len(folders) != len(set(map(int, folders)))):
            raise ValueError('Resolve scope')
        groups = tuple(tuple(values.get(k, ())) for k in _ID_KEYS)
        if not 1 <= sum(map(len, groups)) <= MAX_IDS:
            raise ValueError('Resolve ID limit')
        if any(not valid_id(v) for group in groups for v in group):
            raise ValueError('Resolve ID')
        if any(len(group) != len(set(group)) for group in groups):
            raise ValueError('Duplicate ID')
        return BatchRequest(shape, tuple(map(int, folders)), *groups)
    except (ValueError, TypeError, UnicodeError) as exc:
        raise BatchError(400, 'Invalid resolve form') from exc


def validate_origin(origin):
    # 只允许 RFC1918 / 回环 / ULA 的纯 IP HTTPS 地址，防 SSRF 或经 DNS/路径跳转到公网
    try:
        url = urlsplit(origin)
        ip = ipaddress.ip_address(url.hostname or '')
        networks = ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16',
                    '127.0.0.0/8', '::1/128', 'fc00::/7')
        if (url.scheme != 'https' or url.username is not None or url.password is not None
                or url.path or url.query or url.fragment or '%' in url.netloc
                or not any(ip in ipaddress.ip_network(net) for net in networks)
                or (url.port is not None and url.port == 0)):
            raise ValueError('Origin')
    except (ValueError, TypeError) as exc:
        raise BatchError(400, 'A fixed private HTTPS origin is required') from exc
    return origin


def decode_objects(wire, *, budget=None):
    """Strict framing plus the repeated typed children used by read/resolve APIs."""
    if wire.status != 200:
        raise ValueError('Upstream status')
    budget = budget or decode_budget.get() or DecodeBudget()
    data = wire.body
    encoding = dict(wire.headers).get(b'content-encoding', b'').lower()
    if encoding == b'gzip':
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
            data = stream.read(min(LIMIT, budget.remaining) + 1)
    elif encoding not in {b'', b'identity'}:
        raise ValueError('Encoding')
    if len(data) > LIMIT:
        raise ValueError('Frame limit')
    if data.lstrip().startswith(b'{'):
        return decode(wire, budget=budget)
    if wire.decode_budget is not budget:
        budget.charge(len(data))
    node = fromstring(data, forbid_dtd=True, forbid_entities=True, forbid_external=True)
    if node.tag.rsplit('}', 1)[-1] != 'subsonic-response':
        raise ValueError('Root')

    def convert(element, depth=0):
        if depth > 32 or 'XInclude' in element.tag:
            raise ValueError('XML depth')
        name = element.tag.rsplit('}', 1)[-1]
        if name == 'musicFolderId' and not element.attrib and not len(element):
            return element.text or ''
        result = dict(element.attrib)
        for child in element:
            key = child.tag.rsplit('}', 1)[-1]
            item = convert(child, depth + 1)
            repeated = ((name == 'resolve' and key in {*_KINDS, 'musicFolderId'})
                        or (name == 'album' and key == 'song')
                        or (name == 'artist' and key == 'album')
                        or (name in _KINDS and key == 'artists'))
            if repeated:
                if key in result and not isinstance(result[key], list):
                    raise ValueError('Duplicate XML attribute')
                result.setdefault(key, []).append(item)
            elif key in result:
                raise ValueError('Duplicate XML container')
            else:
                result[key] = item
        return result

    normalized = Wire(200, (), json.dumps({'subsonic-response': convert(node)}).encode(),
                      decode_budget=budget)
    return decode(normalized, budget=budget)


def validate_response(request, wire):
    try:
        root, meta = decode_objects(wire)
        data = root.get('resolve')
        if (root['status'] != 'ok' or meta.version != '1.16.1'
                or not isinstance(data, dict)
                or set(data) - {'musicFolderId', *_KINDS}):
            raise ValueError('Resolve envelope')
        folders = data.get('musicFolderId')
        if (not isinstance(folders, list) or len(folders) != len(request.music_folder_ids)
                or any(isinstance(v, bool) or not re.fullmatch(r'[0-9]+', str(v))
                       for v in folders)
                or set(map(int, folders)) != set(request.music_folder_ids)):
            # 上游回显的曲库集合与请求不一致说明权限范围中途漂移，整批拒收
            raise ValueError('Resolve scope changed')
        rows = []
        for kind, expected in zip(_KINDS, (request.song_ids, request.album_ids,
                                          request.artist_ids), strict=True):
            group = data.get(kind, [])
            if not isinstance(group, list) or len(group) > len(expected):
                raise ValueError('Resolve group bounds')
            objects = {}
            for payload in group:
                ident = payload.get('id') if isinstance(payload, dict) else None
                if not valid_id(ident) or ident not in expected or ident in objects:
                    raise ValueError('Resolve identity set')
                if (kind == 'song' and payload.get('isDir') in (True, 'true')):
                    raise ValueError('Resolve type')
                if kind != 'song' and payload.get('isDir') in (False, 'false'):
                    raise ValueError('Resolve type')
                name = payload.get('title' if kind == 'song' else 'name')
                if not isinstance(name, str) or not name.strip():
                    raise ValueError('Required resolve field')
                library = payload.get('musicFolderId')
                if library is not None and (isinstance(library, bool)
                                             or not re.fullmatch(r'[0-9]+', str(library))
                                             or int(library) not in request.music_folder_ids):
                    raise ValueError('Resolve object scope')
                relations = tuple(v for v in (payload.get('artistId'), payload.get('albumId'))
                                  if valid_id(v))
                roles = tuple((edge['id'], edge['role']) for edge in payload.get('artists', ())
                              if isinstance(edge, dict) and valid_id(edge.get('id'))
                              and edge.get('role') in {'main', 'featured', 'album-artist', 'writer'})
                relations = tuple(dict.fromkeys((*relations, *(key for key, _ in roles))))
                cleaned = {k: v for k, v in payload.items()
                           if not isinstance(v, (list, dict))
                           and (not k.endswith('Count') or k == 'playCount')
                           and k not in {'totalTracks'}}
                objects[ident] = Verified(kind, ident, cleaned, {
                    'kind': kind, 'id': ident, 'libraries': request.music_folder_ids,
                    'relations': relations, 'relation_roles': roles, 'batch': True,
                    'main_artists_complete': payload.get('mainArtistsComplete') in (True, 'true')})
            rows.extend(objects[ident] for ident in expected if ident in objects)
        return tuple(rows)
    except (ValueError, TypeError, KeyError) as exc:
        raise BatchError(502, 'Invalid resolve response') from exc


class BatchClient:
    """Injected transport is a trusted adapter; None uses isolated real mTLS HTTP."""

    follow_redirects = False
    trust_env = False

    def __init__(self, transport=None, *, origin, client_cert, ca_bundle,
                 enabled=SUBSONIC_BATCH_ENABLED):
        self.origin = validate_origin(origin)
        if enabled and (not client_cert or not ca_bundle):
            raise BatchError(400, 'Both client certificate and server CA are required')
        self.transport = transport
        self.client_cert, self.ca_bundle, self.enabled = client_cert, ca_bundle, enabled

    async def resolve(self, request, *, credentials=(), deadline=None):
        if not self.enabled:
            raise BatchError(503, 'Resolve disabled')
        body = encode_request(request, credentials=credentials)
        parse_request(body, _HEADERS)
        outbound = UpstreamRequest('POST', BATCH_PATH, (), _HEADERS, body)
        loop = asyncio.get_running_loop()
        if loop not in _batch_limits:
            _batch_limits[loop] = asyncio.Semaphore(1)
        async with asyncio.timeout_at(deadline):
            async with _batch_limits[loop]:
                if self.transport is not None:
                    wire = await self.transport(outbound)
                else:
                    import httpx

                    tls = ssl.create_default_context(cafile=self.ca_bundle)
                    certificate = self.client_cert
                    tls.load_cert_chain(*(certificate if isinstance(certificate, tuple)
                                          else (certificate,)))
                    # 按请求新建独立客户端，避免不同调用者复用连接池里的 Cookie 或认证状态
                    # A new client per resolve prevents cookie/auth state crossing callers.
                    client = httpx.AsyncClient(verify=tls, trust_env=False, follow_redirects=False)
                    try:
                        response = await client.send(client.build_request(
                            'POST', self.origin + BATCH_PATH, content=body,
                            headers={'content-type': 'application/x-www-form-urlencoded'}),
                            stream=True)
                        response.stream = ShieldedCloseStream(response.stream)
                        try:
                            budget = decode_budget.get() or DecodeBudget()
                            content = await read_frame(response, budget)
                            wire = Wire(response.status_code,
                                        ((b'content-type', response.headers.get(
                                            'content-type', '').encode()),), content, budget)
                        finally:
                            await close_upstream(response)
                    finally:
                        await close_upstream(client)
                return validate_response(request, wire)
