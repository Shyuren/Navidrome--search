import runpy
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[3]
facts = SimpleNamespace(**runpy.run_path(str(ROOT / "tests/m5/t21/conftest.py")))
db = SimpleNamespace(**runpy.run_path(str(ROOT / "tests/test_m3_delta_db.py")))

DOC = {
    "key": {"kind": "song", "id": "s"}, "library": "1", "instance": "s",
    "name": "Star", "aliases": [], "genres": [], "year": None,
    "duration_ms": 182000, "version": "unknown", "mbid": None, "isrc": None, "edges": [],
}


def prepare(root, rows=None):
    from app.config import Settings
    from app.m5_kb.bindings import Bindings
    from app.m5_kb.build import build, open_kb
    from app.m5_kb.match import Song
    from app.m5_kb.sources.cache import canonical

    facts.cache(root, facts.FACTS if rows is None else rows)
    rules = root / "rules.yaml"
    rules.write_bytes(canonical({"rules": []}))
    version = build(root, root, rules)
    kb = open_kb(root)
    writer = Bindings(root / "bindings.db", kb)
    writer.update("local", [(DOC, Song("Star", "作者", "Stars OST", duration_ms=182000))])
    settings = Settings(work_kb_enabled=True, work_kb_snapshot_dir=str(root),
                        work_kb_bindings=str(root / "bindings.db"),
                        work_kb_source_instance="local", work_kb_version=version,
                        work_kb_base_socket="/base.sock", work_kb_enhanced_socket="/enhanced.sock")
    return settings, kb, writer
