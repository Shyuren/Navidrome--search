import pytest


@pytest.mark.parametrize(
    "score,gap,expected", [(849, 120, False), (850, 119, False), (850, 120, True)]
)
def test_gate(score, gap, expected):
    from app.m5_kb.match import qualifies

    assert qualifies((300, 230, 220, score - 750, 0), score - gap) is expected


@pytest.mark.parametrize(
    "scores", [(269, 260, 260, 100, 80), (300, 229, 260, 100, 80), (300, 260, 219, 100, 80)]
)
def test_independent_groups(scores):
    from app.m5_kb.match import qualifies

    assert not qualifies(scores, 0)


def test_kana_only_reading():
    from app.m5_kb.normalize import keys

    assert "pinyin" not in keys("進撃の巨人", "ja")
    assert keys("シンゲキ", "ja")["hepburn"] == "shingeki"
    assert keys("原神", "zh")["pinyin"] == "yuanshen"
    assert keys(" Ｙour… NAME!", "en")["norm"] == "your name"
