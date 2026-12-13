"""Locked acceptance tests for M3 T-08 Subsonic request/response codec.

The T-08 modules do not exist yet, so every import of ``app.subsonic_*`` happens
inside a test or helper. Collection stays green while each test fails with a
clear ``ImportError`` / ``AttributeError`` until T-08 lands.

Frozen public contract (see also ``tests/test_m3_auth.py``)::

    Wire(status: int, headers: tuple[tuple[bytes, bytes], ...], body: bytes)
    Meta(status="ok", version="1.16.1", type="navidrome",
         server_version="0.64.2", open_subsonic=True,
         namespace="http://subsonic.org/restapi")
    Page(offset=0, count=20)
    Verified(kind, id, payload, proof)
    Result(groups: Mapping[str, Sequence[Verified]], complete=True,
           reason="complete")
    parse(method, path, query_bytes, headers, body) -> Request | Bypass | Error
    render(req, meta, result) -> Wire
    fail(meta, code, message, fmt) -> Wire

``render`` accepts only ``Verified`` rows and serializes structured JSON/XML; it
never concatenates attacker-controlled XML and always recomputes Content-Length.
``parse`` decodes UTF-8 exactly once, prefers scalar form values, folds identical
duplicates, rejects ambiguous request parameters, and passes unsupported calls
through as an unchanged ``Bypass``.
"""

import gzip
import json
import time
from urllib.parse import urlencode
from xml.etree import ElementTree as ET

import pytest

NAMESPACE = "http://subsonic.org/restapi"
CREDS = (("u", "listener"), ("t", "token"), ("s", "salt"),
         ("p", "enc:value"), ("c", "client"), ("v", "1.16.1"))


def deadline():
    return time.monotonic() + 5


def raw(params):
    return urlencode(list(params)).encode()


def parse_request(method="GET", path="/rest/search3", params=(), form=None,
                  body=None, headers=()):
    from app.subsonic_codec import parse

    hs = list(headers)
    payload = body
    if form is not None:
        payload = raw(form)
        hs.append((b"content-type", b"application/x-www-form-urlencoded"))
    if payload is None:
        payload = b""
    return parse(method, path, raw(params), tuple(hs), payload)


def request_for(*args, **kwargs):
    from app.subsonic_contract import Request

    parsed = parse_request(*args, **kwargs)
    assert isinstance(parsed, Request), parsed
    return parsed


def meta():
    from app.subsonic_contract import Meta

    return Meta(status="ok", version="1.16.1", type="navidrome",
                server_version="0.64.2", open_subsonic=True,
                namespace=NAMESPACE)


def verified(kind, ident, payload):
    from app.subsonic_contract import Verified

    return Verified(kind, ident, payload, {"kind": kind, "id": ident})


def result(groups, *, complete=True, reason="complete"):
    from app.subsonic_contract import Result

    return Result(groups, complete=complete, reason=reason)


def render(req, rows, **kwargs):
    from app.subsonic_codec import render as perform

    return perform(req, meta(), result(rows, **kwargs))


def fail(code, message, fmt, **overrides):
    from app.subsonic_codec import fail as perform

    return perform(meta(**overrides), code, message, fmt)


def envelope(wire, fmt):
    if fmt == "json":
        return json.loads(wire.body)["subsonic-response"]
    return ET.fromstring(wire.body)


def local(tag):
    return tag.rsplit("}", 1)[-1]


def header_map(wire):
    return {name.lower(): value for name, value in wire.headers}


def assert_wire(wire, fmt):
    assert wire.status == 200
    headers = header_map(wire)
    assert headers[b"content-length"] == str(len(wire.body)).encode()
    expected = b"application/json" if fmt == "json" else b"application/xml"
    assert headers[b"content-type"].split(b";")[0] == expected


# ---------------------------------------------------------------------------
# Request parsing
# ---------------------------------------------------------------------------

PATHS = [f"/rest/{name}{suffix}" for name in ("search", "search2", "search3")
         for suffix in ("", ".view")]


@pytest.mark.parametrize("fmt", ["xml", "json"])
@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("path", PATHS)
async def test_six_paths_and_both_methods_parse(path, method, fmt):
    params = CREDS + (("query", "晴天"), ("f", fmt))
    form = tuple(params) if method == "POST" else None
    req = request_for(method, path, params=() if form else params, form=form)

    assert req.op == path.split("/")[2].split(".")[0]
    assert req.method == method
    assert req.format == fmt
    assert req.query == "晴天"
    if req.op == "search":
        page = req.groups["match"]
        assert (page.offset, page.count) == (0, 20)
    else:
        for group in ("artist", "album", "song"):
            page = req.groups[group]
            assert (page.offset, page.count) == (0, 20)


@pytest.mark.parametrize("flag,expected", [(None, "xml"), ("xml", "xml"),
                                           ("json", "json"), ("JSON", "json")])
async def test_format_selection_and_default(flag, expected):
    params = CREDS + (("query", "晴天"),)
    if flag is not None:
        params += (("f", flag),)
    req = request_for(params=params)
    assert req.format == expected


@pytest.mark.parametrize("case", ["empty", "quoted-empty", "callback", "jsonp",
                                  "non-target", "unsupported-format"])
async def test_empty_and_unsupported_requests_bypass_unchanged(case):
    from app.subsonic_contract import Bypass

    path, params, form = "/rest/search3", CREDS + (("query", "晴天"),), None
    if case == "empty":
        params = CREDS + (("query", "   "),)
    elif case == "quoted-empty":
        params = CREDS + (("query", '"   "'),)
    elif case == "callback":
        params = CREDS + (("query", "晴天"), ("callback", "cb"))
    elif case == "jsonp":
        params = CREDS + (("query", "晴天"), ("jsonp", "cb"))
    elif case == "non-target":
        path = "/rest/ping"
    else:
        params = CREDS + (("query", "晴天"), ("f", "jsonp"))
    form = tuple(params) if case == "jsonp" else None
    parsed = parse_request("POST" if form else "GET", path,
                           params=() if form else params, form=form)

    assert isinstance(parsed, Bypass)
    assert parsed.method == ("POST" if form else "GET")
    assert parsed.path == path
    assert tuple(parsed.params) == tuple(() if form else params)
    assert parsed.body == (raw(form) if form else b"")


@pytest.mark.parametrize("kind", ["line", "form", "pairs", "word"])
async def test_entry_limits_are_enforced(kind):
    from app.subsonic_contract import Error

    if kind == "line":
        parsed = parse_request(params=CREDS + (("query", "晴" * 3000),))
    elif kind == "form":
        parsed = parse_request("POST", form=CREDS + (("query", "晴" * 30000),))
    elif kind == "pairs":
        parsed = parse_request(params=CREDS + tuple(
            (f"pad{index}", "x") for index in range(129)))
    else:
        parsed = parse_request(params=CREDS + (("query", "晴" * 257),))

    assert isinstance(parsed, Error)


async def test_utf8_is_decoded_once_and_form_scalar_wins():
    form_type = ((b"content-type", b"application/x-www-form-urlencoded"),)
    parsed = parse_request(
        "POST", params=CREDS + (("query", "紅豆"),),
        body=raw(CREDS) + b"&query=%E6%99%B4%E5%A4%A9", headers=form_type)
    assert parsed.query == "晴天"

    from app.subsonic_contract import Error

    invalid = parse_request("POST", params=CREDS,
                            body=raw(CREDS) + b"&query=%ff", headers=form_type)
    assert isinstance(invalid, Error)


async def test_identical_duplicates_fold():
    dupes = CREDS + (("query", "晴天"), ("query", "晴天"))
    assert request_for("GET", params=dupes).query == "晴天"
    assert request_for("POST", form=dupes).query == "晴天"


@pytest.mark.parametrize("case", ["auth", "format", "query", "pagination", "player"])
async def test_ambiguous_request_parameters_are_rejected(case):
    from app.subsonic_contract import Error

    params = list(CREDS) + [("query", "晴天")]
    if case == "auth":
        params = [("u", "one"), ("u", "two")] + params[1:]
    elif case == "format":
        params += [("f", "json"), ("f", "xml")]
    elif case == "query":
        params += [("query", "紅豆")]
    elif case == "pagination":
        params += [("songCount", "1"), ("songCount", "2")]
    else:
        params += [("player", "desktop"), ("player", "mobile")]

    assert isinstance(parse_request(params=params), Error)


@pytest.mark.parametrize("params,expected", [
    ((("musicFolderId", "1"), ("musicFolderId", "2")), {1, 2}),
    ((("musicFolderId", "2"),), {2}),
])
async def test_library_parameters_merge_across_locations(params, expected):
    url = CREDS + (("query", "晴天"),) + params[:1]
    form = params[1:] or (("musicFolderId", params[0][1]),)
    req = request_for("POST", params=url, form=CREDS + form)
    ids = req.filters.get("library_ids")
    assert set(ids) == expected
    assert len(ids) == len(expected)


@pytest.mark.parametrize("case", ["blank-alone", "blank-mixed", "non-integer",
                                  "overflow"])
async def test_invalid_library_parameters_are_rejected(case):
    from app.subsonic_contract import Error, Request

    params = CREDS + (("query", "晴天"),)
    if case == "blank-alone":
        parsed = parse_request(params=params + (("musicFolderId", ""),))
        assert isinstance(parsed, Request)
        assert parsed.filters.get("library_ids") is None
        return
    if case == "blank-mixed":
        extra = (("musicFolderId", ""), ("musicFolderId", "1"))
    elif case == "non-integer":
        extra = (("musicFolderId", "abc"),)
    else:
        extra = (("musicFolderId", "999999999999999999999999"),)
    assert isinstance(parse_request(params=params + extra), Error)


async def test_group_pages_are_independent_and_zero_disables():
    req = request_for(params=CREDS + (
        ("query", "晴天"), ("artistOffset", "2"), ("artistCount", "5"),
        ("songCount", "0")))
    assert (req.groups["artist"].offset, req.groups["artist"].count) == (2, 5)
    assert req.groups["album"].count == 20
    assert req.groups["song"].count == 0


@pytest.mark.parametrize("path,params", [
    ("/rest/search3", (("songOffset", "-1"),)),
    ("/rest/search3", (("songCount", "-1"),)),
    ("/rest/search", (("offset", "-1"),)),
    ("/rest/search", (("count", "-1"),)),
])
async def test_negative_pagination_is_rejected(path, params):
    from app.subsonic_contract import Error

    assert isinstance(parse_request(path=path, params=CREDS + (("query", "晴天"),) + params),
                      Error)


async def test_newer_than_is_epoch_milliseconds():
    req = request_for(path="/rest/search", params=CREDS + (
        ("newerThan", "1700000000000"), ("artist", "周杰伦")))
    assert req.filters.get("newer_than") == 1700000000000

    from app.subsonic_contract import Error

    assert isinstance(parse_request(path="/rest/search", params=CREDS + (
        ("newerThan", "not-a-number"), ("artist", "周杰伦"))), Error)


async def test_legacy_query_cannot_shadow_an_explicit_any_field():
    from app.subsonic_contract import Error

    parsed = parse_request(path="/rest/search", params=CREDS + (
        ("query", "晴天"), ("any", "晴天")))
    assert isinstance(parsed, Error)


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------

SONG = {
    "id": "s1", "parent": "al1", "title": "晴天", "album": "叶惠美",
    "artist": "周杰伦", "albumId": "al1", "artistId": "ar1", "isDir": False,
    "created": "2024-01-02T03:04:05Z", "size": 12345, "starred": True,
    "playCount": 7,
}


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_search_result3_renders_whitelisted_id3_objects(fmt):
    req = request_for(params=CREDS + (("query", "晴天"), ("f", fmt)))
    rows = {
        "artist": (verified("artist", "ar1", {
            "id": "ar1", "name": "周杰伦", "albumCount": 42,
            "album": [{"id": "al1"}], "similarArtist": [{"id": "x"}]}),),
        "album": (verified("album", "al1", {
            "id": "al1", "name": "叶惠美", "artist": "周杰伦", "artistId": "ar1",
            "song": [{"id": "s1"}], "songCount": 10}),),
        "song": (verified("song", "s1", dict(SONG)),),
    }

    wire = render(req, rows)
    assert_wire(wire, fmt)
    root = envelope(wire, fmt)
    if fmt == "json":
        assert root["status"] == "ok"
        assert root["version"] == "1.16.1"
        assert root["type"] == "navidrome"
        assert root["serverVersion"] == "0.64.2"
        assert root["openSubsonic"] is True
        group = root["searchResult3"]
        artist, album, song = group["artist"][0], group["album"][0], group["song"][0]
        assert artist["id"] == "ar1" and artist["name"] == "周杰伦"
        assert "album" not in artist and "similarArtist" not in artist
        assert "albumCount" not in artist
        assert "song" not in album and "songCount" not in album
        assert song["created"] == "2024-01-02T03:04:05Z"
        assert song["size"] == 12345 and song["starred"] is True
        assert "parent" not in song and "song" not in song and "album" in song
    else:
        assert root.tag == f"{{{NAMESPACE}}}subsonic-response"
        assert root.get("status") == "ok"
        assert root.get("version") == "1.16.1"
        assert root.get("type") == "navidrome"
        assert root.get("serverVersion") == "0.64.2"
        assert root.get("openSubsonic") == "true"
        tags = [local(node.tag) for node in root.iter()]
        assert "ArtistID3" in tags and "AlbumID3" in tags and "Child" in tags
        album = next(node for node in root.iter() if local(node.tag) == "AlbumID3")
        assert all(local(child.tag) == "Child" for child in album)
        song = next(node for node in root.iter() if local(node.tag) == "Child")
        assert song.get("created") == "2024-01-02T03:04:05Z"
        assert song.get("size") == "12345"
        assert song.get("starred") == "true"
        assert song.get("parent") is None


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_search_result2_renders_artist_directory_and_song(fmt):
    req = request_for(path="/rest/search2",
                      params=CREDS + (("query", "晴天"), ("f", fmt)))
    rows = {
        "artist": (verified("artist", "ar1", {"id": "ar1", "name": "周杰伦"}),),
        "album": (verified("album", "al1", {
            "id": "al1", "name": "叶惠美", "artist": "周杰伦", "artistId": "ar1"}),),
        "song": (verified("song", "s1", dict(SONG)),),
    }

    wire = render(req, rows)
    assert_wire(wire, fmt)
    root = envelope(wire, fmt)
    if fmt == "json":
        group = root["searchResult2"]
        assert group["artist"][0]["id"] == "ar1"
        directory = group["album"][0]
        assert directory["id"] == "al1"
        assert directory["title"] == "叶惠美"
        assert directory["isDir"] is True
        assert group["song"][0]["id"] == "s1"
        assert group["song"][0]["isDir"] is False
    else:
        tags = [local(node.tag) for node in root.iter()]
        assert "Artist" in tags and "Child" in tags and "ArtistID3" not in tags
        directory = next(node for node in root.iter()
                         if local(node.tag) == "Child" and node.get("isDir") == "true")
        assert directory.get("id") == "al1"
        assert directory.get("title") == "叶惠美"


LEGACY_SONGS = (
    {"id": "s1", "title": "晴天", "artist": "周杰伦", "album": "叶惠美",
     "created": "2024-01-02T00:00:00Z"},
    {"id": "s2", "title": "七里香", "artist": "周杰伦", "album": "七里香",
     "created": "2023-12-31T00:00:00Z"},
    {"id": "s3", "title": "晴天", "artist": "蔡依林", "album": "舞娘"},
)


def legacy_rows():
    return {"match": tuple(verified("song", item["id"], dict(item))
                           for item in LEGACY_SONGS)}


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_legacy_intersection_total_hits_and_requested_offset(fmt):
    req = request_for(path="/rest/search", params=CREDS + (
        ("artist", "周杰伦"), ("offset", "1"), ("count", "1"), ("f", fmt)))

    wire = render(req, legacy_rows())
    assert_wire(wire, fmt)
    root = envelope(wire, fmt)
    if fmt == "json":
        group = root["searchResult"]
        assert group["offset"] == 1
        assert group["totalHits"] == 2
        assert [item["id"] for item in group["match"]] == ["s2"]
    else:
        result = next(node for node in root.iter()
                      if local(node.tag) == "searchResult")
        assert result.get("offset") == "1"
        assert result.get("totalHits") == "2"
        assert [node.get("id") for node in result
                if local(node.tag) == "match"] == ["s2"]


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_legacy_fully_matching_query_is_an_any_filter(fmt):
    req = request_for(path="/rest/search", params=CREDS + (
        ("query", "晴天"), ("artist", "蔡依林"), ("f", fmt)))
    wire = render(req, legacy_rows())
    root = envelope(wire, fmt)
    if fmt == "json":
        assert [item["id"] for item in root["searchResult"]["match"]] == ["s3"]
    else:
        result = next(node for node in root.iter()
                      if local(node.tag) == "searchResult")
        assert [node.get("id") for node in result
                if local(node.tag) == "match"] == ["s3"]


async def test_legacy_newer_than_uses_verified_created_only():
    req = request_for(path="/rest/search", params=CREDS + (
        ("newerThan", "1704067200000"), ("artist", "周杰伦"), ("f", "json")))
    rows = {"match": tuple(verified("song", item["id"], dict(item))
                           for item in LEGACY_SONGS) + (
        verified("song", "s4", {"id": "s4", "title": "无日期", "artist": "周杰伦"}),)}

    wire = render(req, rows)
    group = envelope(wire, "json")["searchResult"]
    assert [item["id"] for item in group["match"]] == ["s1"]
    assert group["totalHits"] == 1


async def test_legacy_count_zero_still_reports_verified_total():
    req = request_for(path="/rest/search", params=CREDS + (
        ("artist", "周杰伦"), ("count", "0"), ("f", "json")))
    wire = render(req, legacy_rows())
    group = envelope(wire, "json")["searchResult"]
    assert group["match"] == []
    assert group["totalHits"] == 2


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_render_accepts_only_verified_rows(fmt):
    req = request_for(params=CREDS + (("query", "晴天"), ("f", fmt)))

    with pytest.raises(TypeError):
        render(req, {"song": ({"id": "s1"},)})


async def test_render_recomputes_length_and_escapes_xml_text():
    req = request_for(params=CREDS + (("query", "晴天"), ("f", "xml")))
    payload = dict(SONG, title="a<b&c", artist="<script>")
    wire = render(req, {"song": (verified("song", "s1", payload),),
                        "artist": (), "album": ()})
    assert_wire(wire, "xml")
    assert b"<script>" not in wire.body
    root = ET.fromstring(wire.body)
    song = next(node for node in root.iter() if local(node.tag) == "Child")
    assert song.get("title") == "a<b&c"
    assert song.get("artist") == "<script>"


@pytest.mark.parametrize("fmt", ["json", "xml"])
@pytest.mark.parametrize("code", [0, 10])
async def test_failure_envelope_shape(fmt, code):
    wire = fail(code, "failed-message", fmt)
    assert_wire(wire, fmt)
    root = envelope(wire, fmt)
    if fmt == "json":
        assert root["status"] == "failed"
        assert root["error"] == {"code": code, "message": "failed-message"}
    else:
        assert root.get("status") == "failed"
        error = root.find(f"{{{NAMESPACE}}}error")
        assert error.get("code") == str(code)
        assert error.get("message") == "failed-message"


async def test_incomplete_deep_page_is_not_silently_truncated():
    req = request_for(params=CREDS + (
        ("query", "晴天"), ("songOffset", "5"), ("songCount", "20"),
        ("f", "json")))
    rows = {"artist": (), "album": (),
            "song": (verified("song", "s1", dict(SONG)),)}

    wire = render(req, rows, complete=False, reason="cap")
    root = envelope(wire, "json")
    assert wire.status == 200
    assert root["status"] == "failed"
    assert root["error"]["code"] == 0


# ---------------------------------------------------------------------------
# Upstream frame hardening (the decoder behind authorize())
# ---------------------------------------------------------------------------

def auth_request(fmt="json"):
    from app.subsonic_codec import parse

    params = (("u", "listener"), ("t", "token"), ("s", "salt"),
              ("p", "enc:value"), ("c", "client"), ("v", "1.16.1"),
              ("f", fmt), ("query", "晴天"))
    return parse("GET", "/rest/search3", raw(params), (), b"")


class Transport:
    def __init__(self, wire):
        self.wire = wire
        self.calls = 0

    async def __call__(self, request):
        self.calls += 1
        return self.wire


def hostile_body(case):
    from app.subsonic_contract import Wire

    headers = ()
    if case == "gzip-bomb":
        body = gzip.compress(b"<subsonic-response>" + b"a" * (5 * 1024 * 1024))
        headers = ((b"content-encoding", b"gzip"),)
    elif case == "oversized":
        body = (b'{"subsonic-response":{"status":"ok","pad":"'
                + b"a" * (5 * 1024 * 1024) + b'"}}')
    elif case == "duplicate-json-key":
        body = b'{"subsonic-response":{"status":"ok","status":"failed"}}'
    elif case == "non-finite":
        body = b'{"subsonic-response":{"status":"ok","musicFolders":NaN}}'
    elif case == "wrong-root":
        body = b'{"not-subsonic":{}}'
    elif case == "wrong-type":
        body = b'{"subsonic-response":[]}'
    elif case == "dtd-entity":
        body = (b'<!DOCTYPE subsonic-response [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>'
                b'<subsonic-response status="ok">&xxe;</subsonic-response>')
    elif case == "xinclude":
        body = (b'<subsonic-response xmlns:xi="http://www.w3.org/2001/XInclude" '
                b'status="ok"><xi:include href="file:///etc/passwd"/></subsonic-response>')
    else:  # deep
        body = ("<subsonic-response status=\"ok\">" + "<a>" * 40 + "</a>" * 40
                + "</subsonic-response>").encode()
    return Wire(200, headers, body)


@pytest.mark.parametrize("case", ["gzip-bomb", "oversized", "duplicate-json-key",
                                  "non-finite", "wrong-root", "wrong-type",
                                  "dtd-entity", "xinclude", "deep"])
async def test_upstream_frames_reject_unsafe_or_oversized_bodies(case):
    from app.subsonic_auth import authorize

    req = auth_request()
    transport = Transport(hostile_body(case))

    wire = await authorize(req, transport, deadline())

    assert wire.status in {502, 503}
    assert b"root:" not in wire.body and b"/etc/passwd" not in wire.body
    root = json.loads(wire.body)["subsonic-response"]
    assert root["status"] == "failed"
    assert transport.calls == 1


def decompression_frame(payload_bytes):
    """A valid gzip frame whose decompressed body is ``payload_bytes`` long."""
    from app.subsonic_contract import Wire

    body = json.dumps({"subsonic-response": {
        "status": "ok", "pad": "a" * payload_bytes}}).encode()
    return Wire(200, ((b"content-encoding", b"gzip"),), gzip.compress(body))


async def test_r1_request_cumulative_decompression_budget():
    """R1 boundary: one 12 MiB decompression budget per request.

    ``decode(wire, budget=...)`` charges every frame it expands to a request
    scoped ``DecodeBudget``. The caller shares that instance between the
    authorization first hop and hydration. Four 3 MiB frames are each far below
    the 4 MiB single-frame limit and together stay inside the 12 MiB budget; the
    fifth frame pushes the request over budget and must be rejected instead of
    expanded, so per-frame limits cannot be used to bypass the request total.
    """
    from app.subsonic_codec import DecodeBudget, decode

    budget = DecodeBudget(12 * 1024 * 1024)
    packet = decompression_frame(3 * 1024 * 1024 - 4096)  # each < 4 MiB

    for _ in range(4):  # first hop + hydration share the same request budget
        root, _meta = decode(packet, budget=budget)
        assert root["status"] == "ok"

    with pytest.raises(ValueError):
        decode(packet, budget=budget)
