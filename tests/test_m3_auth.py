"""Locked acceptance tests for M3 T-08 Subsonic authorization and library scope.

The T-08 modules do not exist yet, so every import of ``app.subsonic_*`` happens
inside a test or helper. Collection stays green while each test fails with a
clear ``ImportError`` / ``AttributeError`` until T-08 lands.

Frozen public contract used by this file (the same records are exercised by
``tests/test_m3_codec.py`` and ``tests/test_m3_dispatch.py``)::

    Wire(status: int, headers: tuple[tuple[bytes, bytes], ...], body: bytes)
    Meta(status="ok", version="1.16.1", type="navidrome",
         server_version="0.64.2", open_subsonic=True,
         namespace="http://subsonic.org/restapi")
    Page(offset=0, count=20)
    AuthContext(user, token, salt, password, client, version, format, player,
                headers, auth_method)          # repr=False credential fields
    Request(op, method, path, format, query, params, form, body, groups,
            filters, requested_ids, auth, scope, meta)   # immutable
    Scope(allowed: frozenset[int], target: frozenset[int], explicit: bool,
          envelope: Meta)                      # request-local, never cached
    UpstreamRequest(method, path, params, headers, body=b"")
    parse(method, path, query_bytes, headers, body) -> Request | Bypass | Error
    authorize(req, transport, deadline) -> Scope | Wire
    transport: async callable(UpstreamRequest) -> Wire

``authorize`` always performs exactly one authenticated first hop to
``/rest/getMusicFolders.view`` with the caller's own credentials and then
intersects caller-visible folders with an optional explicit ``musicFolderId``.
"""

import json
import time
from urllib.parse import urlencode
from xml.etree import ElementTree as ET

import httpx
import pytest

NAMESPACE = "http://subsonic.org/restapi"


def deadline():
    return time.monotonic() + 5


def raw(params):
    return urlencode(list(params)).encode()


def credentials(fmt="json"):
    return (("u", "listener"), ("t", "caller-token"), ("s", "caller-salt"),
            ("p", "enc:caller+password"), ("c", "third-party"),
            ("v", "1.16.1"), ("f", fmt), ("format", "raw"),
            ("player", "desktop"))


def request_for(method="GET", path="/rest/search3", params=(), form=None,
                headers=()):
    from app.subsonic_codec import parse
    from app.subsonic_contract import Request

    hs = list(headers)
    body = b""
    if form is not None:
        body = raw(form)
        hs.append((b"content-type", b"application/x-www-form-urlencoded"))
    parsed = parse(method, path, raw(params), tuple(hs), body)
    assert isinstance(parsed, Request), parsed
    return parsed


def folder_wire(fmt, ids, *, status=200, include_container=True):
    from app.subsonic_contract import Wire

    if fmt == "json":
        root = {"status": "ok", "version": "1.16.1"}
        if include_container:
            root["musicFolders"] = {
                "musicFolder": [{"id": str(value)} for value in ids]
            }
        body = json.dumps({"subsonic-response": root}).encode()
        headers = ((b"content-type", b"application/json"),)
    else:
        folders = "".join(f'<musicFolder id="{value}"/>' for value in ids)
        container = f"<musicFolders>{folders}</musicFolders>" if include_container else ""
        body = (
            f'<subsonic-response xmlns="{NAMESPACE}" status="ok" version="1.16.1">'
            f"{container}</subsonic-response>"
        ).encode()
        headers = ((b"content-type", b"application/xml"),)
    return Wire(status, headers, body)


class Transport:
    """Async IO adapter that records every first/sub request."""

    def __init__(self, responder):
        self.responder = responder
        self.calls = []

    async def __call__(self, request):
        self.calls.append(request)
        result = self.responder(request, len(self.calls))
        if isinstance(result, BaseException):
            raise result
        return result


async def authorize(req, transport):
    from app.subsonic_auth import authorize as perform

    return await perform(req, transport, deadline())


def envelope(wire, fmt):
    if fmt == "json":
        return json.loads(wire.body)["subsonic-response"]
    return ET.fromstring(wire.body)


def status_of(root, fmt):
    return root["status"] if fmt == "json" else root.get("status")


def error_code(root, fmt):
    if fmt == "json":
        return root["error"]["code"]
    return int(root.find(f"{{{NAMESPACE}}}error").get("code"))


def error_message(root, fmt):
    if fmt == "json":
        return root["error"]["message"]
    return root.find(f"{{{NAMESPACE}}}error").get("message")


@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_first_hop_reuses_exact_caller_context(method, fmt):
    caller = credentials(fmt)
    if method == "GET":
        params, form = caller + (("query", "晴天"),), None
    else:
        params, form = (), caller + (("query", "晴天"),)
    request = request_for(method, "/rest/search3", params=params, form=form,
                          headers=((b"authorization", b"Bearer caller"),))
    transport = Transport(lambda _request, _count: folder_wire(fmt, [1, 2]))

    scope = await authorize(request, transport)

    assert len(transport.calls) == 1
    first = transport.calls[0]
    assert first.method == "GET"
    assert first.path == "/rest/getMusicFolders.view"
    values = dict(first.params)
    for key, expected in caller:
        assert values[key] == expected
    assert "query" not in values
    assert "musicFolderId" not in values
    # Index credentials are never borrowed for the caller's first hop.
    assert "index-user" not in values.values()
    assert ("authorization", b"Bearer caller") in first.headers
    assert scope.allowed == frozenset({1, 2})
    assert scope.target == frozenset({1, 2})
    assert scope.explicit is False


async def test_bearer_only_caller_is_not_switched_to_credentials():
    request = request_for(params=(("query", "晴天"), ("f", "json"), ("c", "app")),
                          headers=((b"authorization", b"Bearer only"),))
    transport = Transport(lambda _request, _count: folder_wire("json", [7]))

    await authorize(request, transport)

    values = dict(transport.calls[0].params)
    assert values["c"] == "app"
    assert "u" not in values and "p" not in values and "t" not in values
    assert ("authorization", b"Bearer only") in transport.calls[0].headers


@pytest.mark.parametrize("fmt", ["json", "xml"])
@pytest.mark.parametrize("explicit,expected", [
    (("2",), {2}),
    (("1", "2"), {1, 2}),
])
async def test_explicit_library_is_a_verified_subset(fmt, explicit, expected):
    params = credentials(fmt) + (("query", "晴天"),)
    params += tuple(("musicFolderId", value) for value in explicit)
    request = request_for(params=params)
    transport = Transport(lambda _request, _count: folder_wire(fmt, [1, 2]))

    scope = await authorize(request, transport)

    assert scope.allowed == frozenset({1, 2})
    assert scope.target == frozenset(expected)
    assert scope.explicit is True
    assert len(transport.calls) == 1


@pytest.mark.parametrize("bad_id", ["3", "999"])
@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_explicit_unknown_library_is_whole_request_rejection(bad_id, fmt):
    params = credentials(fmt) + (("query", "晴天"), ("musicFolderId", "1"),
                                 ("musicFolderId", bad_id))
    request = request_for(params=params)
    transport = Transport(lambda _request, _count: folder_wire(fmt, [1, 2]))

    wire = await authorize(request, transport)

    assert wire.status == 200
    root = envelope(wire, fmt)
    assert status_of(root, fmt) == "failed"
    assert error_code(root, fmt) == 70
    assert error_message(root, fmt) == f"Library {bad_id} not found or not accessible"
    assert len(transport.calls) == 1


@pytest.mark.parametrize("fmt", ["json", "xml"])
@pytest.mark.parametrize("status", [401, 403])
async def test_authentication_status_passes_through_immediately(fmt, status):
    from app.subsonic_contract import Wire

    failure = b"denied-body"
    request = request_for(params=credentials(fmt) + (("query", "晴天"),))
    transport = Transport(
        lambda _request, _count: Wire(status, ((b"content-type", b"text/plain"),),
                                      failure))

    wire = await authorize(request, transport)

    assert wire.status == status
    assert wire.body == failure
    assert len(transport.calls) == 1


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_protocol_failed_status_passes_through_unchanged(fmt):
    from app.subsonic_contract import Wire

    if fmt == "json":
        body = json.dumps({"subsonic-response": {
            "status": "failed", "version": "1.16.1",
            "error": {"code": 40, "message": "Wrong username or password"}}}).encode()
    else:
        body = (f'<subsonic-response xmlns="{NAMESPACE}" status="failed" '
                'version="1.16.1"><error code="40" '
                'message="Wrong username or password"/></subsonic-response>').encode()
    request = request_for(params=credentials(fmt) + (("query", "晴天"),))
    transport = Transport(lambda _request, _count: Wire(200, (), body))

    wire = await authorize(request, transport)

    assert wire.status == 200
    assert wire.body == body
    assert len(transport.calls) == 1


@pytest.mark.parametrize("fmt", ["json", "xml"])
@pytest.mark.parametrize("kind", ["connect", "malformed", "missing-container"])
async def test_bad_upstream_is_a_controlled_failure(fmt, kind):
    from app.subsonic_contract import Wire

    request = request_for(params=credentials(fmt) + (("query", "晴天"),))
    if kind == "connect":
        transport = Transport(lambda _request, _count: httpx.ConnectError("synthetic"))
    elif kind == "malformed":
        transport = Transport(lambda _request, _count: Wire(200, (), b"not-a-packet"))
    else:
        transport = Transport(lambda _request, _count: folder_wire(
            fmt, [], include_container=False))

    wire = await authorize(request, transport)

    assert wire.status in {502, 503}
    root = envelope(wire, fmt)
    assert status_of(root, fmt) == "failed"
    assert len(transport.calls) == 1


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_valid_empty_folder_list_is_an_empty_scope(fmt):
    request = request_for(params=credentials(fmt) + (("query", "晴天"),))
    transport = Transport(lambda _request, _count: folder_wire(fmt, []))

    scope = await authorize(request, transport)

    assert scope.allowed == frozenset()
    assert scope.target == frozenset()
    assert scope.explicit is False
    assert 1 not in scope.allowed  # never infer library #1
    assert len(transport.calls) == 1


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_missing_folder_container_is_not_a_valid_empty_list(fmt):
    request = request_for(params=credentials(fmt) + (("query", "晴天"),))
    transport = Transport(lambda _request, _count: folder_wire(
        fmt, [], include_container=False))

    wire = await authorize(request, transport)

    assert wire.status in {502, 503}
    root = envelope(wire, fmt)
    assert status_of(root, fmt) == "failed"


async def test_auth_context_repr_does_not_leak_credentials():
    password = "enc:super-secret-password"
    bearer = "Bearer super-secret-token"
    request = request_for(params=[
        ("u", "listener"), ("t", "token"), ("s", "salt"), ("p", password),
        ("c", "client"), ("v", "1.16.1"), ("f", "json"), ("query", "晴天"),
    ], headers=((b"authorization", bearer.encode()),))

    for rendered in (repr(request), str(request), repr(request.auth),
                     str(request.auth)):
        assert "super-secret-password" not in rendered
        assert "super-secret-token" not in rendered


async def test_scope_is_request_local_and_never_cached():
    request = request_for(params=credentials("json") + (("query", "晴天"),))
    sets = iter(([1], [2]))

    transport = Transport(lambda _request, _count: folder_wire("json", next(sets)))

    first = await authorize(request, transport)
    second = await authorize(request, transport)

    assert first is not second
    assert first.allowed == frozenset({1})
    assert second.allowed == frozenset({2})
    assert len(transport.calls) == 2


@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_legacy_search_failure_has_a_legal_failed_envelope(fmt):
    request = request_for(path="/rest/search",
                          params=credentials(fmt) + (("query", "晴天"),))
    transport = Transport(lambda _request, _count: httpx.ConnectError("synthetic"))

    wire = await authorize(request, transport)

    assert wire.status in {502, 503}
    root = envelope(wire, fmt)
    assert status_of(root, fmt) == "failed"
    assert error_code(root, fmt) == 0
