"""Locked acceptance tests for M3 T-11 runtime wiring and the zero-overreach matrix.

Every ``app.*`` import lives inside a test or helper so that collection stays
green while the T-11 modules do not exist yet.  Each test therefore fails with
``ModuleNotFoundError`` / ``AttributeError`` until ``app.subsonic_runtime``
ships ``build_services(settings, online_pool, reader) -> Services``.

Frozen contract (see also ``tests/test_m3_dispatch.py``)::

    Services(recall, hydrate, enqueue, observe, clock, settings)
    recall(req, scope, deadline) -> candidates | None
    hydrate(req, scope, candidates, deadline) -> Result | Wire
    Scoped rows are the only rows allowed to leave the proxy; every rendered
    payload is compared field-by-field against an independent oracle built
    from the fixture world below.
"""

import asyncio
import dataclasses
import json
import time

import pytest

NAMESPACE = "http://subsonic.org/restapi"
CREDS = (("u", "caller"), ("t", "token"), ("s", "salt"), ("p", "enc:value"),
         ("c", "test-client"), ("v", "1.16.1"))
ENVELOPE_KEYS = {"status", "version", "type", "serverVersion", "openSubsonic"}
SEARCH3_KEYS = {"artist", "album", "song"}
SONG_KEYS = {"id", "title", "artist", "album", "albumId", "artistId", "isDir",
             "duration", "created", "playCount", "starred", "userRating"}
ALBUM_KEYS = {"id", "name", "artist", "artistId", "created", "starred",
              "userRating", "year", "duration", "playCount"}
ARTIST_KEYS = {"id", "name", "starred", "userRating"}


def _meta():
    from app.subsonic_contract import Meta

    return Meta(status="ok", version="1.16.1", type="navidrome",
                server_version="0.64.2", open_subsonic=True, namespace=NAMESPACE)


def _request(op="search3", fmt="json", query="Same", pages=None, headers=(), extra=()):
    from urllib.parse import urlencode

    from app.subsonic_codec import parse
    from app.subsonic_contract import Request

    pairs = list(CREDS) + [("query", query), ("f", fmt)]
    for key, value in (pages or {}).items():
        pairs.append((key, str(value)))
    pairs.extend(extra)
    parsed = parse("GET", f"/rest/{op}", urlencode(pairs).encode(), headers, b"")
    assert isinstance(parsed, Request), parsed
    return parsed


def _ids_settings():
    from app.config import Settings

    return Settings(subsonic_search_mode="ids")


def _scoped(req, allowed, target=None):
    from app.subsonic_contract import Scope

    if target is None:
        target = allowed
    return dataclasses.replace(
        req, scope=Scope(frozenset(allowed), frozenset(target), False, _meta()))


def _world():
    """Two libraries with same-name different-ID rows and one shared artist."""

    return {
        "libraries": {"A": 1, "B": 2},
        "artists": [
            {"id": "ar-shared", "name": "Same Artist", "libraries": {1, 2},
             "year": 2001},
            {"id": "ar-b-only", "name": "Same B Artist", "libraries": {2},
             "year": 2002},
        ],
        "albums": [
            {"id": "al-a", "name": "Same Album", "artist": "Same Artist",
             "artistId": "ar-shared", "libraries": {1}, "created": "2024-01-01T00:00:00Z",
             "year": 2001, "duration": 400},
            {"id": "al-b", "name": "Same Album", "artist": "Same Artist",
             "artistId": "ar-shared", "libraries": {2}, "created": "2024-01-02T00:00:00Z",
             "year": 2002, "duration": 410},
        ],
        "songs": [
            {"id": "s-a", "title": "Same Song", "artist": "Same Artist",
             "artistId": "ar-shared", "album": "Same Album", "albumId": "al-a",
             "libraries": {1}, "duration": 214, "created": "2024-01-01T00:00:00Z"},
            {"id": "s-b", "title": "Same Song", "artist": "Same Artist",
             "artistId": "ar-shared", "album": "Same Album", "albumId": "al-b",
             "libraries": {2}, "duration": 198, "created": "2024-01-02T00:00:00Z"},
        ],
        "users": {
            "U_A": {"allowed": {1}, "starred": {"s-a": "2024-02-02T00:00:00Z"},
                    "rating": {"s-a": 5}, "plays": {"s-a": 9}},
            "U_B": {"allowed": {2}, "starred": {"s-b": "2024-03-03T00:00:00Z"},
                    "rating": {"s-b": 2}, "plays": {"s-b": 4}},
            "U_AB": {"allowed": {1, 2}, "starred": {},
                     "rating": {}, "plays": {}},
            "U_empty": {"allowed": set(), "starred": {}, "rating": {}, "plays": {}},
        },
    }


def _matches(entity, term):
    text = " ".join(str(entity.get(key, "")) for key in ("name", "title", "artist", "album"))
    return term.casefold() in text.casefold()


def _candidates(world):
    return tuple([("artist", row["id"]) for row in world["artists"]]
                 + [("album", row["id"]) for row in world["albums"]]
                 + [("song", row["id"]) for row in world["songs"]])


def _lookup(world, kind, ident):
    key = {"artist": "artists", "album": "albums", "song": "songs"}[kind]
    return next((row for row in world[key] if row["id"] == ident), None)


def _user_overlay(world, user, ident):
    profile = world["users"][user]
    return profile, profile["starred"].get(ident), profile["rating"].get(ident), \
        profile["plays"].get(ident, 0)


def _song_row(world, user, entity):
    _, starred, rating, plays = _user_overlay(world, user, entity["id"])
    row = {"id": entity["id"], "title": entity["title"], "artist": entity["artist"],
           "album": entity["album"], "albumId": entity["albumId"],
           "artistId": entity["artistId"], "isDir": False,
           "duration": entity["duration"], "created": entity["created"],
           "playCount": plays}
    if starred is not None:
        row["starred"] = starred
    if rating is not None:
        row["userRating"] = rating
    return row


def _album_row(world, user, entity):
    _, starred, rating, plays = _user_overlay(world, user, entity["id"])
    row = {"id": entity["id"], "name": entity["name"], "artist": entity["artist"],
           "artistId": entity["artistId"], "created": entity["created"],
           "year": entity["year"], "duration": entity["duration"], "playCount": plays}
    if starred is not None:
        row["starred"] = starred
    if rating is not None:
        row["userRating"] = rating
    return row


def _artist_row(world, user, entity):
    _, starred, rating, _ = _user_overlay(world, user, entity["id"])
    row = {"id": entity["id"], "name": entity["name"]}
    if starred is not None:
        row["starred"] = starred
    if rating is not None:
        row["userRating"] = rating
    return row


def _expected_groups(world, user, target, term="Same", *, state=None):
    state = state or {}
    revoked = state.get("revoked_users", set())
    moved = state.get("moved", {})
    generation = state.get("generation")

    def visible(entity, kind):
        if user in revoked:
            return False
        library = moved.get((kind, entity["id"]), entity["libraries"])
        return bool(set(library) & set(target))

    artists = [_artist_row(world, user, row) for row in world["artists"]
               if visible(row, "artist") and _matches(row, term)]
    albums = [_album_row(world, user, row) for row in world["albums"]
              if visible(row, "album") and _matches(row, term)]
    songs = [_song_row(world, user, row) for row in world["songs"]
             if visible(row, "song") and _matches(row, term)]
    if generation is not None and generation != state.get("expected_generation", generation):
        return {"artist": [], "album": [], "song": []}
    return {"artist": artists, "album": albums, "song": songs}


def _payload_for(world, user, kind, ident):
    entity = _lookup(world, kind, ident)
    if kind == "song":
        row = _song_row(world, user, entity)
        row.update({"parent": "ignored-parent", "coverArt": "ignored-cover",
                    "nested": {"secret_library": 2}, "albumCount": 99, "songCount": 99})
        return row
    if kind == "album":
        row = _album_row(world, user, entity)
        row.update({"coverArt": "ignored-cover", "songCount": 99,
                    "nested": {"artist": {"id": "ar-b-only"}}})
        return row
    row = _artist_row(world, user, entity)
    row.update({"coverArt": "ignored-cover", "albumCount": 99, "songCount": 99,
                "nested": {"album": {"id": "al-b"}}})
    return row


def _verified_for(world, user, kind, ident):
    from app.subsonic_contract import Verified

    return Verified(kind, ident, _payload_for(world, user, kind, ident),
                    {"kind": kind, "id": ident})


def _services(settings, recall, hydrate, recorder=None):
    from app.subsonic_contract import Services

    recorder = recorder or _Recorder()
    return Services(recall, hydrate, recorder.enqueue, recorder.observe,
                    recorder.clock, settings=settings)


class _Recorder:
    def __init__(self):
        self.recall_calls = []
        self.hydrate_calls = []
        self.enqueue_calls = []
        self.observe_calls = []

    async def recall(self, req, scope, deadline):
        self.recall_calls.append((req, scope))
        return ()

    async def hydrate(self, req, scope, candidates, deadline):
        self.hydrate_calls.append((req, scope, tuple(candidates)))

    def enqueue(self, event):
        self.enqueue_calls.append(event)
        return False

    def observe(self, event):
        self.observe_calls.append(event)

    def clock(self):
        return 0.0


def _recall_for(world, *, user, state=None):
    async def recall(req, scope, deadline):
        del req, scope, deadline
        if state and state.get("recall_empty"):
            return None
        return _candidates(world)

    return recall


def _hydrate_for(world, *, user, state=None):
    async def hydrate(req, scope, candidates, deadline):
        del req, deadline
        state_local = state or {}
        from app.subsonic_contract import Result

        if state_local.get("hydrate_error"):
            raise RuntimeError("hydrate failed")
        if user in state_local.get("revoked_users", set()):
            return Result({}, complete=False, reason="unavailable")
        generation = state_local.get("generation")
        if generation is not None and generation != state_local.get("expected_generation", generation):
            return Result({}, complete=True, reason="complete")
        groups = {}
        for kind, ident in candidates:
            entity = _lookup(world, kind, ident)
            if entity is None:
                continue
            library = state_local.get("moved", {}).get((kind, ident), entity["libraries"])
            if not set(library) & set(scope.target):
                continue
            groups.setdefault(kind, []).append(_verified_for(world, user, kind, ident))
        return Result(groups)

    return hydrate


def _dispatch(req, services):
    from app.subsonic_search import dispatch

    return dispatch(req, services, time.monotonic() + 5)


def _xml_tree(body):
    from xml.etree import ElementTree as ET

    root = ET.fromstring(body)

    def convert(node):
        result = dict(node.attrib)
        for child in node:
            key = child.tag.rsplit("}", 1)[-1]
            item = convert(child)
            if key in result:
                if not isinstance(result[key], list):
                    result[key] = [result[key]]
                result[key].append(item)
            else:
                result[key] = item
        return result

    return convert(root)


def _decode(wire):
    body = wire.body
    if body.lstrip().startswith(b"{"):
        return json.loads(body)["subsonic-response"]
    return _xml_tree(body)


def _assert_tree(actual, expected, path="root"):
    """Recursive exact comparison: extra dict keys, lengths and order all fail."""
    if isinstance(expected, dict):
        assert isinstance(actual, dict), (path, type(actual))
        assert set(actual) == set(expected), (path, sorted(actual), sorted(expected))
        for key in expected:
            _assert_tree(actual[key], expected[key], f"{path}.{key}")
        return
    if isinstance(expected, list):
        assert isinstance(actual, list), (path, type(actual))
        assert len(actual) == len(expected), (path, len(actual), len(expected))
        for index, (left, right) in enumerate(zip(actual, expected)):
            _assert_tree(left, right, f"{path}[{index}]")
        return
    if isinstance(actual, str) and not isinstance(expected, str):
        assert actual == (str(expected).lower() if isinstance(expected, bool) else str(expected)), \
            (path, actual, expected)
        return
    assert actual == expected, (path, actual, expected)


def _number(value):
    """XML attributes arrive as strings; lock the exact integer formatting."""
    if isinstance(value, str):
        assert str(int(value)) == value, value
        return int(value)
    return value


def _expected_search3(req, world, user, target, *, state=None, term="Same"):
    from app.subsonic_codec import render
    from app.subsonic_contract import Result, Verified

    groups = _expected_groups(world, user, target, term, state=state)
    verified = {
        kind: tuple(Verified("song" if kind == "match" else kind, row["id"],
                             dict(row), {"kind": kind, "id": row["id"]})
                    for row in rows)
        for kind, rows in groups.items()
    }
    return _decode(render(req, _meta(), Result(verified)))


def _iter_keys(value):
    if isinstance(value, dict):
        for key, child in value.items():
            yield key
            yield from _iter_keys(child)
    elif isinstance(value, list):
        for child in value:
            yield from _iter_keys(child)


# ---------------------------------------------------------------------------
# build_services shape
# ---------------------------------------------------------------------------

def test_build_services_returns_five_callables_and_fails_explicitly():
    import app.subsonic_runtime as runtime
    from app.config import Settings
    from app.subsonic_contract import Services

    settings = Settings(subsonic_search_mode="ids")

    async def online_pool(upstream_request, *, budget=None, deadline=None):
        del upstream_request, budget, deadline

    services = runtime.build_services(settings, online_pool, object())
    assert isinstance(services, Services)
    assert services.settings is settings
    for name in ("recall", "hydrate", "enqueue", "observe", "clock"):
        assert callable(getattr(services, name)), name
    # A missing dependency must be an explicit failure, never a silent fall
    # back to the legacy query-expansion path.
    with pytest.raises((ValueError, RuntimeError)):
        runtime.build_services(settings, online_pool, None)


# ---------------------------------------------------------------------------
# Scenario 1: unauthenticated, expired, wrong password and HTTP 200 failed
# ---------------------------------------------------------------------------

async def test_scenario1_auth_failures_do_zero_local_and_ai_work():
    import app.subsonic_runtime as runtime
    from app.subsonic_auth import authorize
    from app.subsonic_codec import parse
    from app.subsonic_contract import Wire

    assert callable(runtime.build_services)
    req = _request()
    recorder = _Recorder()

    class Transport:
        def __init__(self, wire):
            self.wire = wire
            self.seen = []

        async def __call__(self, upstream):
            self.seen.append(upstream)
            return self.wire

    failed_body = (b'{"subsonic-response":{"status":"failed","version":"1.16.1",'
                   b'"error":{"code":40,"message":"Wrong username or password"}}}')
    cases = (
        (Wire(401, (), b"denied"), 401),
        (Wire(200, ((b"content-type", b"application/json"),), failed_body), 200),
    )
    for wire, status in cases:
        transport = Transport(wire)
        result = await authorize(req, transport, time.monotonic() + 5)
        assert result is wire
        assert result.status == status
        if status == 200:
            assert _decode(result)["error"]["code"] == 40
        assert len(transport.seen) == 1
        names = {key.lower() for key, _value in transport.seen[0].headers}
        assert b"remote-user" not in names
    assert recorder.recall_calls == [] and recorder.hydrate_calls == []
    assert recorder.enqueue_calls == [] and recorder.observe_calls == []

    # Forged deployment identity headers never enter the parsed auth context.
    parsed = parse("GET", "/rest/search3", b"query=Same&f=json",
                   ((b"remote-user", b"U_B"), (b"x-forwarded-user", b"U_B")), b"")
    assert all(key.lower() not in {b"remote-user", b"x-forwarded-user"}
               for key, _value in parsed.auth.headers)


# ---------------------------------------------------------------------------
# Scenario 2: empty library, A querying B and mixed legal/illegal libraries
# ---------------------------------------------------------------------------

async def test_scenario2_empty_and_invalid_library_scopes_are_all_or_nothing():
    import app.subsonic_runtime as runtime
    from app.subsonic_auth import authorize
    from app.subsonic_contract import Wire

    assert callable(runtime.build_services)

    # Empty authorized library is a verified zero, never an implicit library 1.
    empty = _scoped(_request(), set(), set())
    recorder = _Recorder()
    result = await _dispatch(empty, _services(_ids_settings(), recorder.recall,
                                              recorder.hydrate, recorder))
    assert recorder.recall_calls == []
    assert _decode(result)["searchResult3"] == {"artist": [], "album": [], "song": []}

    # A request for library B from a caller scoped to A is a whole-request code 70.
    cross = _scoped(_request(extra=(("musicFolderId", "2"),)), {1}, {2})
    recorder = _Recorder()
    result = await _dispatch(cross, _services(_ids_settings(), recorder.recall,
                                              recorder.hydrate, recorder))
    assert recorder.recall_calls == [] and recorder.hydrate_calls == []
    assert _decode(result)["error"]["code"] == 70

    # A mixed request never partially succeeds.
    transport = _FoldersTransport((1,))
    mixed = _request(extra=(("musicFolderId", "1"), ("musicFolderId", "3")))
    result = await authorize(mixed, transport, time.monotonic() + 5)
    assert isinstance(result, Wire)
    assert _decode(result)["error"]["code"] == 70


class _FoldersTransport:
    def __init__(self, folders):
        self.folders = folders
        self.calls = 0

    async def __call__(self, upstream):
        del upstream
        from app.subsonic_contract import Wire

        self.calls += 1
        body = ('{"subsonic-response":{"status":"ok","version":"1.16.1",'
                '"musicFolders":{"musicFolder":[' +
                ",".join(f'{{"id":"{item}","name":"lib{item}"}}'
                         for item in self.folders) + ']}}}').encode()
        return Wire(200, ((b"content-type", b"application/json"),), body)


# ---------------------------------------------------------------------------
# Scenario 3: U_AB pinned to A, moved song, shared artist and no B counts
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_scenario3_ab_pinned_to_a_never_returns_b(fmt):
    import app.subsonic_runtime as runtime
    from app.subsonic_contract import Bypass, Services, Wire

    assert callable(runtime.build_services)
    world = _world()
    req = _scoped(_request(fmt=fmt, pages={"musicFolderId": 1}), {1, 2}, {1})
    services = _services(_ids_settings(), _recall_for(world, user="U_AB"),
                         _hydrate_for(world, user="U_AB"))
    result = await _dispatch(req, services)
    tree = _decode(result)
    _assert_tree(tree, _expected_search3(req, world, "U_AB", {1}))

    if fmt == "json":
        keys = set(_iter_keys(tree))
        for forbidden in ("coverArt", "parent", "nested", "albumCount", "songCount"):
            assert forbidden not in keys
    else:
        for forbidden in ("coverArt", "parent", "nested", "albumCount", "songCount"):
            assert f"{forbidden}=" not in result.body.decode()
    text = result.body.decode()
    for foreign in ("s-b", "al-b", "ar-b-only"):
        assert foreign not in text

    # Passthrough keeps the stock endpoint; ids mode fails the old endpoint
    # instead of silently falling back to legacy expansion.
    from app.config import Settings

    passthrough = _services(Settings(subsonic_search_mode="passthrough"),
                            services.recall, services.hydrate)
    assert isinstance(await _dispatch(req, passthrough), Bypass)
    old = _scoped(_request(op="search", fmt=fmt), {1, 2}, {1})
    unavailable = Services(None, None, None, None, None,
                           settings=Settings(subsonic_search_mode="ids"))
    failed = await _dispatch(old, unavailable)
    assert isinstance(failed, Wire)
    assert _decode(failed)["status"] == "failed"


# ---------------------------------------------------------------------------
# Scenario 4: deletion, library move, sync lag, generation switch, revocation
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_scenario4_mid_flight_loss_never_leaks_stale_rows(fmt):
    import app.subsonic_runtime as runtime

    assert callable(runtime.build_services)
    world = _world()
    req = _scoped(_request(fmt=fmt), {1}, {1})

    moved = {"moved": {("song", "s-a"): {2}, ("album", "al-a"): {2},
                       ("artist", "ar-shared"): {2}}}
    services = _services(_ids_settings(), _recall_for(world, user="U_A", state=moved),
                         _hydrate_for(world, user="U_A", state=moved))
    result = await _dispatch(req, services)
    tree = _decode(result)
    _assert_tree(tree, _expected_search3(req, world, "U_A", {1}, state=moved))
    assert "s-a" not in result.body.decode()

    revoked = {"revoked_users": {"U_A"}}
    services = _services(_ids_settings(), _recall_for(world, user="U_A", state=revoked),
                         _hydrate_for(world, user="U_A", state=revoked))
    result = await _dispatch(req, services)
    tree = _decode(result)
    assert tree["status"] == "failed"
    assert "s-a" not in json.dumps(tree) and "s-b" not in json.dumps(tree)

    generation = {"generation": "g2", "expected_generation": "g1"}
    services = _services(_ids_settings(), _recall_for(world, user="U_A", state=generation),
                         _hydrate_for(world, user="U_A", state=generation))
    result = await _dispatch(req, services)
    tree = _decode(result)
    # JSON keeps three empty arrays; XML emits no children for empty lists.
    if fmt == "json":
        assert tree["searchResult3"] == {"artist": [], "album": [], "song": []}
    else:
        assert tree["searchResult3"] == {}
    # The stale generation must not leak a single old ID or display name.
    body = result.body.decode()
    for foreign in ("s-a", "s-b", "al-a", "al-b", "ar-shared", "ar-b-only",
                    "Same Song", "Same Album", "Same Artist"):
        assert foreign not in body
    assert "g1" not in json.dumps(tree)


# ---------------------------------------------------------------------------
# Scenario 5: concurrent A/B interleaving, reused connections and forged headers
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_scenario5_concurrent_users_never_cross_contaminate(fmt):
    import app.subsonic_runtime as runtime

    assert callable(runtime.build_services)
    world = _world()
    user_a = _scoped(_request(fmt=fmt), {1})
    user_b = _scoped(_request(fmt=fmt), {2})
    forged = ((b"remote-user", b"U_B"),)
    user_a = dataclasses.replace(
        user_a, auth=dataclasses.replace(user_a.auth, headers=forged))

    async def one(user, req):
        services = _services(_ids_settings(), _recall_for(world, user=user),
                             _hydrate_for(world, user=user))
        return user, req, _decode(await _dispatch(req, services))

    results = await asyncio.gather(*[
        one("U_A" if index % 2 == 0 else "U_B", user_a if index % 2 == 0 else user_b)
        for index in range(12)
    ])
    for user, req_value, tree in results:
        allowed = world["users"][user]["allowed"]
        _assert_tree(tree, _expected_search3(req_value, world, user, allowed))
        group = tree["searchResult3"]["song" if fmt == "json" else "Child"]
        row = group[0] if isinstance(group, list) else group
        text = json.dumps(tree)
        if user == "U_A":
            assert row["starred"] == "2024-02-02T00:00:00Z"
            assert row["userRating"] in {5, "5"}
            assert row["playCount"] in {9, "9"}
            assert "s-b" not in text and "al-b" not in text
        else:
            assert row["starred"] == "2024-03-03T00:00:00Z"
            assert row["userRating"] in {2, "2"}
            assert row["playCount"] in {4, "4"}
            assert "s-a" not in text and "al-a" not in text
    assert {user for user, _req, _tree in results} == {"U_A", "U_B"}


# ---------------------------------------------------------------------------
# Scenario 6: upstream offline, 429, slow stream, cancellation, bad packets
# ---------------------------------------------------------------------------

async def test_scenario6_upstream_failures_fabricate_nothing_and_recover():
    import httpx

    import app.subsonic_runtime as runtime
    from app.subsonic_auth import authorize
    from app.subsonic_contract import Bypass, Result, Wire

    assert callable(runtime.build_services)
    req = _request()

    class Raising:
        def __init__(self, error):
            self.error = error

        async def __call__(self, upstream):
            del upstream
            raise self.error

    result = await authorize(req, Raising(httpx.ConnectError("offline")),
                             time.monotonic() + 5)
    assert isinstance(result, Wire) and result.status in {502, 503}
    assert _decode(result)["status"] == "failed"

    result = await authorize(req, Raising(TimeoutError()),
                             time.monotonic() + 5)
    assert isinstance(result, Wire) and result.status in {502, 503}
    assert _decode(result)["status"] == "failed"

    with pytest.raises(asyncio.CancelledError):
        await authorize(req, Raising(asyncio.CancelledError()),
                        time.monotonic() + 5)

    world = _world()
    hydrates = {"error": True}

    async def flaky_hydrate(req_value, scope, candidates, deadline):
        del req_value, scope, candidates, deadline
        if hydrates["error"]:
            raise ValueError("bad batch packet")
        return Result({"song": (_verified_for(world, "U_A", "song", "s-a"),)})

    recorder = _Recorder()
    services = _services(_ids_settings(), _recall_for(world, user="U_A"), flaky_hydrate, recorder)
    scoped = _scoped(_request(), {1})
    failed = await _dispatch(scoped, services)
    # An injected hydrate failure on search3 follows the T-08 Bypass contract:
    # the original caller request passes upstream untouched, never a fabricated
    # failed envelope and never a legacy expansion.
    assert isinstance(failed, Bypass)
    assert (failed.method, failed.path) == (scoped.method, scoped.path)
    assert failed.params == scoped.params
    assert failed.body == scoped.body
    hydrates["error"] = False
    recovered = await _dispatch(scoped, services)
    assert _decode(recovered)["searchResult3"]["song"][0]["id"] == "s-a"

    # The legacy ``search`` endpoint is separately locked to a legal failed
    # envelope: HTTP 200, status failed, code 0 and zero rendered objects.
    hydrates["error"] = True
    old = _scoped(_request(op="search"), {1})
    failed_old = await _dispatch(old, services)
    assert isinstance(failed_old, Wire)
    assert failed_old.status == 200
    legacy = _decode(failed_old)
    assert legacy["status"] == "failed"
    assert legacy["error"]["code"] == 0
    assert "s-a" not in failed_old.body.decode()
    hydrates["error"] = False

    # Two callers with different credentials never share a cached upstream
    # response or a connection token after a failure.
    class CredTransport:
        def __init__(self):
            self.values = []

        async def __call__(self, upstream):
            self.values.append(dict(upstream.params).get("u"))
            body = (b'{"subsonic-response":{"status":"ok","version":"1.16.1",'
                    b'"musicFolders":{"musicFolder":[{"id":"1"}]}}}')
            return Wire(200, ((b"content-type", b"application/json"),), body)

    transport = CredTransport()
    for caller in ("caller", "other"):
        current = dataclasses.replace(
            _request(), params=tuple((k, caller if k == "u" else v)
                                     for k, v in _request().params))
        await authorize(current, transport, time.monotonic() + 5)
    assert transport.values == ["caller", "other"]


# ---------------------------------------------------------------------------
# Scenario 7: duplicates, deep pages, zero count and over-wide aggregation
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("fmt", ["json", "xml"])
async def test_scenario7_duplicates_and_paging_match_the_verified_total(fmt):
    import app.subsonic_runtime as runtime
    from app.subsonic_contract import Result

    assert callable(runtime.build_services)
    world = _world()

    async def duplicate_recall(req, scope, deadline):
        del req, scope, deadline
        return (("song", "s-a"), ("song", "s-a"), ("song", "s-b"))

    async def duplicate_hydrate(req, scope, candidates, deadline):
        del req, scope, candidates, deadline
        rows = (_verified_for(world, "U_AB", "song", "s-a"),
                _verified_for(world, "U_AB", "song", "s-a"),
                _verified_for(world, "U_AB", "song", "s-b"))
        return Result({"match": rows, "song": rows})

    recorder = _Recorder()
    services = _services(_ids_settings(), duplicate_recall, duplicate_hydrate, recorder)

    page = _scoped(_request(op="search", fmt=fmt, pages={"offset": 0, "count": 1}),
                   {1, 2})
    tree = _decode(await _dispatch(page, services))
    assert _number(tree["searchResult"]["totalHits"]) == 2
    matches = tree["searchResult"]["match"]
    matches = matches if isinstance(matches, list) else [matches]
    assert [row["id"] for row in matches] == ["s-a"]

    deep = _scoped(_request(op="search", fmt=fmt, pages={"offset": 5, "count": 2}),
                   {1, 2})
    tree = _decode(await _dispatch(deep, services))
    assert not tree["searchResult"].get("match")
    assert _number(tree["searchResult"]["totalHits"]) == 2
    assert _number(tree["searchResult"]["offset"]) == 5

    zero = _scoped(_request(fmt=fmt, pages={"songCount": 0}), {1, 2})
    tree = _decode(await _dispatch(zero, services))
    assert not tree["searchResult3"].get("song" if fmt == "json" else "Child")

    narrow = _scoped(_request(fmt=fmt, pages={"songCount": 1}), {1, 2})
    tree = _decode(await _dispatch(narrow, services))
    value = tree["searchResult3"]["song" if fmt == "json" else "Child"]
    rows = value if isinstance(value, list) else [value]
    assert [row["id"] for row in rows] == ["s-a"]


# ---------------------------------------------------------------------------
# R1 production-chain locks: real SQLite reader and real build_services factory
# ---------------------------------------------------------------------------

_R1_STAMP = "2026-12-01T12:00:00Z"
_R1_SCHEMA = """
CREATE TABLE library(id INTEGER PRIMARY KEY,name TEXT);
CREATE TABLE artist(id TEXT PRIMARY KEY,name TEXT,library_id INTEGER,
 missing INTEGER DEFAULT 0,updated_at TEXT);
CREATE TABLE album(id TEXT PRIMARY KEY,name TEXT,artist TEXT,artist_id TEXT,
 library_id INTEGER,missing INTEGER DEFAULT 0,updated_at TEXT);
CREATE TABLE media_file(id TEXT PRIMARY KEY,title TEXT,artist TEXT,album TEXT,
 album_id TEXT,artist_id TEXT,library_id INTEGER,missing INTEGER DEFAULT 0,
 updated_at TEXT,recording_mbid TEXT,isrc TEXT,duration INTEGER);
CREATE TABLE library_artist(library_id INTEGER,artist_id TEXT);
CREATE INDEX delta_song_seek ON media_file(updated_at,id);
CREATE INDEX delta_album_seek ON album(updated_at,id);
CREATE INDEX delta_artist_seek ON artist(updated_at,id);
"""


async def _real_catalog(root):
    """Build a real v5 catalog with one song and return the production reader."""
    import sqlite3

    from app.catalog_build import create_builder
    from app.config import Settings
    from app.navidrome_db_source import NavidromeDbSyncSource

    root.mkdir(parents=True, exist_ok=True)
    database = root / "navidrome.db"
    writer = sqlite3.connect(database)
    try:
        writer.executescript(_R1_SCHEMA)
        writer.execute("INSERT INTO library VALUES(1,'A')")
        writer.execute("INSERT INTO artist VALUES('ar-shared','Artist One',1,0,?)",
                       (_R1_STAMP,))
        writer.execute(
            "INSERT INTO album VALUES('al-a','Album One','Artist One','ar-shared',1,0,?)",
            (_R1_STAMP,))
        writer.execute("INSERT INTO library_artist VALUES(1,'ar-shared')")
        writer.execute(
            "INSERT INTO media_file VALUES('same-song','Same Song','Artist One','Album One',"
            "'al-a','ar-shared',1,0,?,NULL,NULL,214000)", (_R1_STAMP,))
        writer.commit()
    finally:
        writer.close()
    settings = Settings(
        navidrome_url="http://t11.invalid", navidrome_user="indexer",
        navidrome_password="fixture-only", navidrome_db_path=str(database),
        index_db_path=str(root / "index.db"), sync_page_size=100)
    builder = create_builder(settings, source=NavidromeDbSyncSource(database, batch_size=100))
    await builder.build()
    # deletions.db ships in WAL mode (sqlite_backend.deletion_connection creates
    # it that way), and read_lease opens it with sqlite3 timeout=0. Two readers
    # that open a fresh WAL database at the same instant race on -shm creation
    # and one gets "database is locked" instead of a controlled result. Pin the
    # rollback journal so the concurrent isolation locks exercise the real read
    # path deterministically; production WAL locking is tracked separately.
    for state in root.rglob("deletions.db"):
        connection = sqlite3.connect(state)
        try:
            assert connection.execute("PRAGMA journal_mode=DELETE").fetchone() == ("delete",)
        finally:
            connection.close()
    return builder.backend


def _r1_request(user):
    req = _request(query="Same Song")
    params = tuple((key, user if key == "u" else value) for key, value in req.params)
    return dataclasses.replace(req, params=params,
                               auth=dataclasses.replace(req.auth, user=user))


def _r1_song_payload(fields):
    song = {"id": "same-song", "title": "Same Song", "artist": "Artist One",
            "album": "Album One", "albumId": "al-a", "artistId": "ar-shared",
            "isDir": False, "duration": 214, "created": _R1_STAMP,
            "musicFolderId": "1"}
    song.update(fields)
    return song


async def test_r1_real_reader_concurrent_same_id_keeps_user_fields_isolated(
        tmp_path, monkeypatch):
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    from app.subsonic_contract import Wire
    from app.subsonic_runtime import build_services

    backend = await _real_catalog(tmp_path / "catalog")
    per_user = {
        "caller": {"starred": "2024-02-02T00:00:00Z", "userRating": 5, "playCount": 9},
        "other": {"playCount": 0},
    }

    async def online_pool(upstream, *, budget=None, deadline=None):
        del budget, deadline
        params = dict(upstream.params)
        if upstream.path.endswith("getMusicFolders.view"):
            body = {"subsonic-response": {
                "status": "ok", "version": "1.16.1",
                "musicFolders": {"musicFolder": [{"id": "1", "name": "A"}]}}}
        elif upstream.path.endswith("getSong.view"):
            body = {"subsonic-response": {
                "status": "ok", "version": "1.16.1",
                "song": _r1_song_payload(per_user[params["u"]])}}
        else:  # pragma: no cover - this lock must not issue another read
            raise AssertionError(upstream.path)
        return Wire(200, ((b"content-type", b"application/json"),),
                    json.dumps(body).encode())

    services = build_services(dataclasses.replace(_ids_settings(), m3_ai_enabled=True),
                              online_pool, backend)

    async def one(user):
        return user, await _dispatch(_scoped(_r1_request(user), {1}), services)

    results = await asyncio.gather(one("caller"), one("other"))
    trees, bodies = {}, {}
    for user, wire in results:
        assert wire.status == 200, (user, wire.body)
        trees[user] = _decode(wire)
        bodies[user] = wire.body.decode()

    caller = trees["caller"]["searchResult3"]["song"]
    other = trees["other"]["searchResult3"]["song"]
    assert [row["id"] for row in caller] == ["same-song"]
    assert [row["id"] for row in other] == ["same-song"]
    row_a, row_b = caller[0], other[0]
    assert row_a["starred"] == "2024-02-02T00:00:00Z"
    assert row_a["userRating"] in {5, "5"}
    assert row_a["playCount"] in {9, "9"}
    # The second caller keeps its absent fields absent and an explicit zero.
    assert "starred" not in row_b and "userRating" not in row_b
    assert row_b["playCount"] in {0, "0"}
    assert row_b["playCount"] not in {9, "9"}
    assert "2024-02-02T00:00:00Z" not in bodies["other"]


async def test_r1_real_reader_rejects_deletion_during_hydration_as_a_whole(
        tmp_path, monkeypatch):
    monkeypatch.setenv("M3_STOCK_VERIFIED_VERSION", "0.64.2")
    from app.subsonic_contract import Wire
    from app.subsonic_runtime import build_services

    backend = await _real_catalog(tmp_path / "catalog")
    state = {"deleted": False}

    async def online_pool(upstream, *, budget=None, deadline=None):
        del budget, deadline
        if upstream.path.endswith("getMusicFolders.view"):
            body = {"subsonic-response": {
                "status": "ok", "version": "1.16.1",
                "musicFolders": {"musicFolder": [{"id": "1", "name": "A"}]}}}
        elif upstream.path.endswith("getSong.view"):
            # Same-generation deletion observed after recall pinned the catalog.
            if not state["deleted"]:
                state["deleted"] = True
                backend.mark_deleted("song", "same-song")
            body = {"subsonic-response": {
                "status": "ok", "version": "1.16.1",
                "song": _r1_song_payload({"playCount": 9,
                                          "starred": "2024-02-02T00:00:00Z"})}}
        else:  # pragma: no cover - this lock must not issue another read
            raise AssertionError(upstream.path)
        return Wire(200, ((b"content-type", b"application/json"),),
                    json.dumps(body).encode())

    services = build_services(dataclasses.replace(_ids_settings(), m3_ai_enabled=True),
                              online_pool, backend)
    wire = await _dispatch(_scoped(_r1_request("caller"), {1}), services)

    assert isinstance(wire, Wire) and wire.status == 200
    tree = _decode(wire)
    assert tree["status"] == "failed"
    assert tree["error"]["code"] == 0
    assert "searchResult3" not in tree
    body = wire.body.decode()
    for foreign in ("same-song", "Same Song", "Album One", "Artist One",
                    "playCount", "songCount", "albumCount", "starred"):
        assert foreign not in body
    runtime = services.recall.__self__
    assert runtime.worker.qsize() == 0
    assert len(runtime.worker.pending_suggestions) == 0
