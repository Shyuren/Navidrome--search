import httpx
import pytest

from app.m5_kb.sources import adapt
from app.m5_kb.sources.cache import pages
from scripts.m5.fetch import fetch

SEED = {
    "source": "bangumi",
    "route": "subject",
    "id": "12",
    "revision": "1",
    "locale": "ja",
    "page": 1,
    "pages": 1,
    "license": "synthetic",
    "fields": ["id", "name", "name_cn", "type"],
}


def test_private_inputs_and_retries(tmp_path, monkeypatch, caplog):
    sent = []
    waits = []
    responses = iter([429, 503, 200, 304, 302, 500, 500, 500, 500])
    sentinels = ["PRIVATE-TRACK", "PRIVATE-USER", "/PRIVATE/PATH", "PRIVATE-TOKEN"]
    for key, value in zip(["TITLE", "USER", "LIBRARY", "TOKEN"], sentinels):
        monkeypatch.setenv(key, value)

    def respond(req):
        sent.append(str(req.url) + str(dict(req.headers)))
        assert req.url.host == "api.bgm.tv"
        return httpx.Response(
            next(responses),
            headers={
                "Retry-After": "4",
                "Location": "https://example.org/",
                "ETag": '"abc"',
                "Set-Cookie": "title=PRIVATE-TRACK",
            },
            json={"id": 12, "name": "君の名は", "name_cn": "你的名字", "type": 2},
        )

    def run(seed):
        fetch([seed], tmp_path, transport=httpx.MockTransport(respond), sleep=waits.append)

    for change in [
        {"route": "search"},
        {"id": "../secret"},
        {"host": "bad"},
        {"query": sentinels[0]},
        {"locale": "zh?token=abc"},
    ]:
        with pytest.raises(ValueError):
            run(SEED | change)
    assert not sent
    run(SEED)
    assert waits.count(4) == 2
    pointer = tmp_path / "manifest.json"
    saved = pointer.read_bytes()
    run(SEED)
    assert "if-none-match" in sent[-1]
    for _ in range(2):
        with pytest.raises(ValueError):
            run(SEED)
        assert pointer.read_bytes() == saved
    assert len(sent) == 9
    assert not any(
        s in str(sent) + caplog.text + str(saved) + str(list(tmp_path.iterdir())) for s in sentinels
    )
    assert list(adapt(*next(pages(tmp_path))))[1]["row"]["name"] == "你的名字"


def test_checkpoint_resume(tmp_path):
    requests = []
    statuses = iter([200, 503, 503, 503, 503, 200])
    waits = []

    def respond(request):
        uid = int(request.url.path.split("/")[-1])
        requests.append(uid)
        return httpx.Response(next(statuses), json={"id": uid, "name": "A", "type": 2})

    seeds = [SEED, SEED | {"id": "13"}]
    args = {"transport": httpx.MockTransport(respond), "sleep": waits.append}
    with pytest.raises(ValueError):
        fetch(seeds, tmp_path, **args)
    assert not (tmp_path / "manifest.json").exists()
    fetch(seeds[::-1], tmp_path, **args)
    assert requests == [12] + [13] * 5
    assert len(list(pages(tmp_path))) == 2
    assert waits[0] > 1 and waits[-1] > 1


def test_adapters():
    for source, route, raw, expected in [
        (
            "tmdb",
            "movie",
            {
                "id": 12,
                "original_title": "X",
                "release_date": "2019-01-01",
                "credits": {"crew": [{"id": 11, "name": "X", "job": "Composer"}]},
            },
            ["work", "person", "participation"],
        ),
        (
            "mb",
            "recording",
            {
                "id": "00000000-0000-4000-8000-000000000001",
                "title": "X",
                "relations": [{"type": "composer", "artist": {"id": "2", "name": "X"}}],
            },
            ["recording", "person", "credit"],
        ),
        (
            "vgmdb",
            "album",
            {
                "link": "album/12",
                "name": "Album",
                "catalog": "X",
                "discs": [{"tracks": [{"names": {"English": "X"}, "track_length": "1:00"}]}],
            },
            ["recording", "track"],
        ),
    ]:
        rows = list(
            adapt(
                SEED
                | {
                    "source": source,
                    "route": route,
                    "id": str(raw.get("id", 12)),
                    "fields": list(raw),
                },
                raw,
            )
        )
        assert [r["row"]["kind"] for r in rows] == expected
        assert all(
            r["license"] == "synthetic" and r["field"] and r["revision"] == "1" for r in rows
        )


def test_r1_final_retry_after_survives_restart(tmp_path, monkeypatch):
    import time
    from types import SimpleNamespace

    now = time.time()
    requests = []

    def advance(seconds):
        nonlocal now
        now += seconds

    def respond(request):
        requests.append(now)
        if len(requests) <= 4:
            return httpx.Response(429, headers={"Retry-After": "90" if len(requests) == 4 else "3"})
        return httpx.Response(200, json={"id": 13, "name": "A", "type": 2})

    monkeypatch.setattr("scripts.m5.fetch.time", SimpleNamespace(time=lambda: now))
    with pytest.raises(ValueError):
        fetch([SEED], tmp_path, transport=httpx.MockTransport(respond), sleep=advance)
    assert len(requests) == 4
    advance(7)
    fetch([SEED | {"id": "13"}], tmp_path, transport=httpx.MockTransport(respond), sleep=advance)
    assert requests[4] - requests[3] == pytest.approx(90)


def test_r1_invalid_success_preserves_cache(tmp_path):
    valid = {"id": 12, "name": "A", "type": 2}

    def refresh(payload):
        transport = httpx.MockTransport(lambda request: httpx.Response(200, json=payload))
        fetch([SEED], tmp_path, transport=transport, sleep=lambda seconds: None)

    def saved():
        return {p.name: p.read_bytes() for p in tmp_path.iterdir() if not p.name.startswith(".")}

    refresh(valid)
    before = saved()
    for bad in ({"name": ""}, {"name": "  "}, {"type": []}, {"name_cn": {}}, {"extra": 1}):
        with pytest.raises(ValueError):
            refresh(valid | bad)
        assert saved() == before
        assert next(pages(tmp_path))[1] == valid


def r2_response(case):
    if case.startswith("translation"):
        seed = SEED | {"source": "tmdb", "route": "movie"}
        valid = {"id": 12, "original_title": "Star", "title": "Star",
                 "translations": {"translations": [{"iso_639_1": "zh", "data": {"title": "星"}}]}}
        bad = valid | {"translations": {"translations": [
            {"iso_639_1": "zh", "data": {"title": [] if case.endswith("list") else {}}}
        ]}}
    else:
        seed = SEED | {"source": "mb", "route": "recording",
                       "id": "00000000-0000-4000-8000-000000000001"}
        valid = {"id": seed["id"], "title": "Star", "first-release-date": "2020-01-01",
                 "length": 180000}
        bad = valid | ({"first-release-date": []} if case == "date" else {"length": 2**63})
    seed = seed | {"fields": sorted(set(valid) | set(bad))}
    return seed, valid, bad


@pytest.mark.parametrize("case", ["translation-list", "translation-object", "date", "duration"])
def test_r2_fetch_rejects_before_cache_write(tmp_path, case):
    seed, valid, bad = r2_response(case)

    def refresh(payload):
        fetch([seed], tmp_path, sleep=lambda _: None,
              transport=httpx.MockTransport(lambda _: httpx.Response(200, json=payload)))

    refresh(valid)
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir() if not p.name.startswith(".")}
    with pytest.raises(ValueError):
        refresh(bad)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()
            if not p.name.startswith(".")} == before
    assert next(pages(tmp_path))[1] == valid


@pytest.mark.parametrize("case", ["translation-list", "translation-object", "date", "duration"])
def test_r2_build_rejects_valid_digest_bad_response(tmp_path, case):
    from app.m5_kb.build import build
    from app.m5_kb.sources.cache import canonical, digest, inventory, store_page

    seed, valid, bad = r2_response(case)
    approved = inventory([seed])

    def freeze(payload):
        objects = {key: store_page(tmp_path, canonical(payload)) for key in approved}
        (tmp_path / "manifest.json").write_bytes(canonical(
            {"seeds": [seed], "objects": objects, "inventory": digest(sorted(approved))}
        ))

    freeze(valid)
    build(tmp_path, tmp_path)
    previous = (tmp_path / "CURRENT").read_bytes()
    published = sorted(p.name for p in tmp_path.iterdir() if p.is_dir())
    freeze(bad)
    with pytest.raises(ValueError):
        build(tmp_path, tmp_path)
    assert (tmp_path / "CURRENT").read_bytes() == previous
    assert sorted(p.name for p in tmp_path.iterdir() if p.is_dir()) == published


def test_r2_mb_relation_type_false_rejected_on_fetch_and_build(tmp_path):
    from app.m5_kb.build import build
    from app.m5_kb.sources.cache import canonical, digest, inventory, store_page

    seed, valid, _ = r2_response("date")
    seed = seed | {"fields": sorted(set(seed["fields"]) | {"relations"})}
    valid = valid | {"relations": [{"type": "other"}]}

    def refresh(payload):
        fetch([seed], tmp_path, sleep=lambda _: None,
              transport=httpx.MockTransport(lambda _: httpx.Response(200, json=payload)))

    refresh(valid)
    build(tmp_path, tmp_path)
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()
              and not p.name.startswith(".")}
    published = sorted(p.name for p in tmp_path.iterdir() if p.is_dir())
    for relation in ({"type": False}, {"type": ""}, {"type": "  "}, {"type": 1},
                     {"type": []}, {"type": {}}, {},
                     {"type": "other", "artist": {"id": "2", "name": False}}):
        bad = valid | {"relations": [relation]}
        with pytest.raises(ValueError):
            refresh(bad)
        assert {p.name: p.read_bytes() for p in tmp_path.iterdir() if p.is_file()
                and not p.name.startswith(".")} == before
        assert next(pages(tmp_path))[1] == valid
        approved = inventory([seed])
        objects = {key: store_page(tmp_path, canonical(bad)) for key in approved}
        (tmp_path / "manifest.json").write_bytes(canonical(
            {"seeds": [seed], "objects": objects, "inventory": digest(sorted(approved))}
        ))
        with pytest.raises(ValueError):
            build(tmp_path, tmp_path)
        assert (tmp_path / "CURRENT").read_bytes() == before["CURRENT"]
        assert sorted(p.name for p in tmp_path.iterdir() if p.is_dir()
                      and not p.name.startswith(".")) == published
        (tmp_path / objects[next(iter(approved))]["sha256"]).unlink()
        (tmp_path / "manifest.json").write_bytes(before["manifest.json"])


def test_r2_tmdb_empty_aliases_accepted(tmp_path):
    from app.m5_kb.build import build, open_kb, validated_facts

    seed = SEED | {"source": "tmdb", "route": "person",
                   "fields": ["id", "name", "also_known_as"]}
    raw = {"id": 12, "name": "Composer", "also_known_as": []}
    fetch([seed], tmp_path, sleep=lambda _: None,
          transport=httpx.MockTransport(lambda _: httpx.Response(200, json=raw)))
    assert next(pages(tmp_path))[1] == raw
    build(tmp_path, tmp_path)
    with open_kb(tmp_path) as db:
        assert [row[0] for row in db.execute("SELECT name FROM person")] == ["Composer"]
        assert db.execute("SELECT count(*) FROM proof").fetchone()[0] == 1
    assert len(list(validated_facts(seed, raw | {"also_known_as": ["Alias"]}))) == 2
    for aliases in (False, "", {}, None, [False], [1], [[]], [{}], [""]):
        with pytest.raises(ValueError):
            list(validated_facts(seed, raw | {"also_known_as": aliases}))


def test_r2_bangumi_empty_aliases_accepted(tmp_path):
    from app.m5_kb.build import build, open_kb, validated_facts

    seed = SEED | {"fields": ["id", "name", "type", "infobox"]}
    raw = {"id": 12, "name": "作品", "type": 2,
           "infobox": [{"key": "别名", "value": []}]}
    fetch([seed], tmp_path, sleep=lambda _: None,
          transport=httpx.MockTransport(lambda _: httpx.Response(200, json=raw)))
    assert next(pages(tmp_path))[1] == raw
    build(tmp_path, tmp_path)
    with open_kb(tmp_path) as db:
        assert [row[0] for row in db.execute("SELECT title FROM work")] == ["作品"]
        assert db.execute("SELECT count(*) FROM proof").fetchone()[0] == 1
    valid = raw | {"infobox": [{"key": "别名", "value": [{"v": "Alias"}]}]}
    assert len(list(validated_facts(seed, valid))) == 2
    for aliases in (False, "", {}, None, [False], [1], [[]], [{}], [{"v": False}],
                    [{"v": []}], [{"v": {}}], [{"v": ""}]):
        with pytest.raises(ValueError):
            list(validated_facts(seed, raw | {"infobox": [{"key": "别名", "value": aliases}]}))
