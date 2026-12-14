from pathlib import Path

import support

DOCS = support.ROOT / "docs/m5-acceptance.md"
HANDOFF = support.ROOT / ".pipeline/handoff/T-24.md"


def text(path):
    assert Path(path).is_file(), path
    return Path(path).read_text(encoding="utf-8")


def test_acceptance_document_covers_release_gates():
    body = text(DOCS)
    for tier in ("影子", "1%", "10%", "50%", "100%"):
        assert tier in body
    assert "24 h" in body
    assert "10,000" in body
    for stop in ("泄露", "越权", "混代", "失配"):
        assert stop in body
    for fault in ("断电", "坏摘要", "撤权", "删除", "延迟", "重启"):
        assert fault in body
    assert "3 s" in body


def test_acceptance_document_is_honest_about_scale():
    body = text(DOCS)
    assert "local_small_scale" in body
    assert "production_million_licensed=false" in body
    assert "不构成百万曲上线许可" in body
    assert "T-24a" in body
    assert "当前未验证" in body
    assert "45.8" in body
    assert "100 万" in body
    assert "2,000" in body
    assert "8 / 32 / 64" in body
    assert "105%" in body
    assert "200 MiB" in body


def test_handoff_records_branch_checks_and_boundaries():
    body = text(HANDOFF)
    assert "kettu/m5a-t24b-300-abbench-deepseek" in body
    assert "5cca71e" in body
    assert "T-24a" in body
    assert "tests/m5/t24/" in body
    assert "scripts/m5/ab.py" in body
    assert "scripts/m5/bench.py" in body
    assert "白名单" in body or "whitelist" in body
