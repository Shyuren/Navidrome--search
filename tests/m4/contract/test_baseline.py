import json
from pathlib import Path

from app import catalog_models, search_backend
from app.search_rank import _confidence

ROOT = Path(__file__).resolve().parents[3] / "contracts/m4"


def test_baseline():
    fixtures = json.loads((ROOT / "baseline.json").read_text())
    for kind, (dto, expected) in fixtures.items():
        cls = getattr(catalog_models, kind)
        if kind != "MatchEvidence":
            assert getattr(search_backend, kind) is cls
        obj = cls.from_dict(dto)
        assert json.loads(json.dumps(obj.to_dict())) == dto
        if kind == "ArtistEdge":
            actual = {
                "to": {"kind": "artist", "id": obj.artist_id},
                "role": {"main": "primary"}[obj.role],
                "relation": obj.artist_id,
            }
        elif kind == "MatchEvidence":
            actual = {
                "lane": obj.route,
                "start": obj.span[0],
                "end": obj.span[1],
                "role": obj.role or obj.field,
                "relation": obj.relation_id,
                "related": {"kind": obj.field, "id": obj.relation_id},
                "confidence": _confidence([obj], True),
            }
        else:
            entity = kind.removesuffix("Projection").lower()
            identifier = getattr(obj, entity + "_id")
            actual = {
                "key": {"kind": entity, "id": identifier},
                "library": str(obj.library_id),
                "instance": identifier,
                "name": obj.title if entity == "song" else obj.name,
                "aliases": [],
                "genres": list(getattr(obj, "genres", ())),
                "year": getattr(obj, "year", None),
                "duration_ms": getattr(obj, "duration_ms", None),
                "version": "unknown",
                "mbid": getattr(obj, "recording_mbid", getattr(obj, "mbid", None)),
                "isrc": getattr(obj, "isrc", None),
                "edges": [],
            }
        assert actual == expected
