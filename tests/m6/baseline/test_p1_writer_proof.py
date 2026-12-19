"""P1 lock tests for the relation-free Work-KB writer proof in Edge entries."""

from types import SimpleNamespace

import pytest

from app.catalog_models import CandidateHit, MatchEvidence
from app.m4_edge.entries import proofs, rank_rows
from app.m4_edge.schema import DEFS
from app.m4_edge.wire import validate


def evidence(
    *,
    route="work_kb",
    role="writer",
    relation_id=None,
    field="title",
    span=(0, 1),
):
    return MatchEvidence(
        span=span,
        term="t",
        route=route,
        match_type="exact",
        field=field,
        role=role,
        relation_id=relation_id,
        library_id=1,
    )


def hit(kind="song", *items):
    return CandidateHit(
        kind=kind,
        entity_id="s1",
        name="",
        library_id=1,
        evidence=tuple(items),
    )


def test_work_kb_writer_on_authorized_song_keeps_its_proof():
    writer = evidence()
    assert proofs(hit("song", writer), {"id": "s1", "title": "t"}, ()) == (0,)

    literal = evidence(route="literal", role="title")
    assert proofs(hit("song", literal, writer), {"id": "s1", "title": "t"}, ()) == (0, 1)


@pytest.mark.parametrize(
    ("kind", "item"),
    [
        ("album", evidence()),
        ("artist", evidence()),
        ("song", evidence(route="literal")),
        ("song", evidence(role="artist")),
        ("song", evidence(role="composer")),
        ("song", evidence(span=(0, 1), relation_id="w1", field="work")),
        ("song", evidence(relation_id="a1", field="album")),
    ],
)
def test_work_kb_writer_still_requires_song_route_writer_and_no_relation(kind, item):
    assert proofs(hit(kind, item), {"id": "s1", "title": "t", "albumId": "a2"}, ()) == ()


def test_existing_relation_free_and_relation_proofs_are_preserved():
    row = {"id": "s1", "title": "t", "albumId": "a1"}
    roles = (("ar1", "main"),)
    literal = evidence(route="literal", role=None)
    title = evidence(route="literal", role="title")
    version = evidence(route="pinyin", role="version")
    artist = evidence(route="literal", role="artist")
    album = evidence(route="literal", role="album", relation_id="a1", field="album")
    related_artist = evidence(route="literal", role="main", relation_id="ar1", field="artist")
    song = hit("song", literal, title, version, artist, album, related_artist)
    assert proofs(song, row, roles) == (0, 1, 2, 4, 5)

    artist_hit = hit("artist", evidence(route="literal", role="artist"))
    assert proofs(artist_hit, {"id": "ar1", "name": "t"}, ()) == (0,)


def test_wire_evidence_enforces_work_kb_writer_and_relation_shape():
    valid = {
        "lane": "work_kb",
        "start": 0,
        "end": 1,
        "role": "writer",
        "relation": None,
        "related": None,
        "confidence": 3,
    }
    validate(valid, DEFS["Evidence"])

    for override in (
        {"role": "composer"},
        {"related": {"kind": "artist", "id": "ar1"}, "relation": "ar1"},
        {"related": {"kind": "work", "id": "w1"}, "relation": "w1"},
    ):
        with pytest.raises(ValueError):
            validate({**valid, **override}, DEFS["Evidence"])


def test_cross_library_writer_candidate_is_not_ranked_or_returned():
    writer = evidence()
    catalog = SimpleNamespace(
        hits=[hit("song", writer)],
        generation_id="gen-1",
        revision=1,
    )

    class Reader:
        def rank(self, _catalog, accepted):
            assert accepted == []
            return SimpleNamespace(ids=())

    row = SimpleNamespace(
        kind="song",
        id="s1",
        payload={"id": "s1", "title": "t"},
        proof={"libraries": [2]},
        upstream_id="s1",
    )
    assert rank_rows(Reader(), catalog, [row]) == ((), set())


def test_malformed_work_kb_writer_hit_is_rejected_by_wire_validation():
    malformed = {
        "key": {"kind": "song", "id": "s1"},
        "library": "1",
        "score": 10,
        "mask": 32,
        "evidence": [
            {
                "lane": "work_kb",
                "start": 0,
                "end": 1,
                "role": "writer",
                "relation": "ar1",
                "related": {"kind": "artist", "id": "ar1"},
                "confidence": 3,
            }
        ],
    }
    with pytest.raises(ValueError):
        validate(malformed, DEFS["Hit"])
