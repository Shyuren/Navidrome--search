"""L1 deterministic shell stripping, lexicon and negative album rules."""

from __future__ import annotations

import pytest

from app.m5_kb.m6_discovery import (
    DEFAULT_LEXICON,
    Lexicon,
    RootGroup,
    analyze_l1,
    clean_l1,
    strip_l1_shells,
)
from tests.m6.fixtures import golden_v1 as golden


@pytest.mark.parametrize(
    ("raw", "expected", "group_key"),
    golden.L1_STRIP_POSITIVE_GOLDEN,
)
def test_trilingual_shell_stripping_matches_golden(raw, expected, group_key):
    cleaned, removed, _ = strip_l1_shells(raw)
    assert cleaned == expected
    assert removed
    assert golden.L1_ROOT_KEYS_GOLDEN.index(group_key) in range(3)
    result = analyze_l1(raw)
    assert result.cleaned_name == expected
    assert result.shells_removed == removed
    # CD-BOX only packaging is not enough evidence to bind a bare root.
    if raw == "假面骑士 CD-BOX":
        assert result.status == "rejected"
        assert result.reason == "series-root-only"


@pytest.mark.parametrize(
    ("raw", "expected", "group_key"),
    [
        ("奥特曼 OST", "奥特曼", "ultraman"),
        ("奥特曼 电视原声带", "奥特曼", "ultraman"),
        ("奥特曼 主題歌 オリジナル・サウンドトラック", "奥特曼", "ultraman"),
        ("奥特曼 Original Motion Picture Score/Soundtrack", "奥特曼", "ultraman"),
        ("奥特曼 COMPLETE CD-BOX", "奥特曼", "ultraman"),
        ("奥特曼 SONG BEST BOX", "奥特曼", "ultraman"),
        ("假面骑士 电影原声带", "假面骑士", "kamen_rider"),
        ("仮面ライダー オリジナル・サウンドトラック", "仮面ライダー", "kamen_rider"),
        ("TVアニメ「仮面ライダー」 サウンドトラック", "仮面ライダー", "kamen_rider"),
        ("假面骑士时王 OST", "假面骑士时王", "zi_o"),
        ("假面骑士时王 卷盘包装", "假面骑士时王", "zi_o"),
        ("扶摇 OST", "扶摇", "fuyao"),
        ("扶摇 电视原声带", "扶摇", "fuyao"),
        ("扶摇电影原声带", "扶摇", "fuyao"),
        ("扶摇 サウンドトラック", "扶摇", "fuyao"),
        ("东京喰种 サウンドトラック", "东京喰种", "tokyo_ghoul"),
        ("东京喰种OST", "东京喰种", "tokyo_ghoul"),
        ("TVアニメ「东京喰种」 サウンドトラック", "东京喰种", "tokyo_ghoul"),
        ("東京喰種 オリジナル・サウンドトラック", "東京喰種", "tokyo_ghoul"),
        ("Tokyo Ghoul Original Soundtrack", "Tokyo Ghoul", "tokyo_ghoul"),
        ("奥特曼OST", "奥特曼", "ultraman"),
        ("假面骑士オリジナル・サウンドトラック", "假面骑士", "kamen_rider"),
        ("TVアニメ「假面骑士」オリジナルサウンドトラック", "假面骑士", "kamen_rider"),
        ("假面骑士时王OST", "假面骑士时王", "zi_o"),
    ],
)
def test_additional_trilingual_shell_cases(raw, expected, group_key):
    cleaned, removed, _ = strip_l1_shells(raw)
    assert cleaned == expected
    assert removed
    result = analyze_l1(raw)
    assert result.cleaned_name == expected
    assert result.normalized_name
    if result.status == "ok":
        assert result.root_key == group_key


@pytest.mark.parametrize("raw", golden.L1_EMPTY_SHELLS_GOLDEN)
def test_empty_shells_are_rejected(raw):
    result = clean_l1(raw)
    assert result.status == "rejected"
    assert result.reason == "empty-shell"
    assert result.cleaned_name == ""


@pytest.mark.parametrize(("raw", "reason"), [(c["raw"], c["reason"]) for c in golden.L1_NEGATIVE_ALBUMS_GOLDEN])
def test_golden_negative_albums_match_frozen_reasons(raw, reason):
    result = analyze_l1(raw)
    assert result.status == "rejected"
    assert result.reason == reason


def test_subtitle_year_and_season_are_preserved():
    result = analyze_l1("假面骑士 2009 第2季 主題曲 OST")
    assert result.status == "ok"
    assert result.cleaned_name == "假面骑士 2009 第2季 主題曲"
    assert "2009" in result.cleaned_name
    assert "第2季" in result.cleaned_name
    assert result.root_key == "kamen_rider"


def test_longest_combined_root_wins_and_produces_trilingual_names():
    result = analyze_l1("假面骑士时王 电视原声带")
    assert result.status == "ok"
    assert result.root_key == "zi_o"
    assert result.parent_root_key == "kamen_rider"
    assert result.cleaned_name == "假面骑士时王"
    assert "假面骑士时王" in result.verified_names
    assert any("Kamen Rider" in name and "Zi-O" in name for name in result.verified_names)
    assert any("仮面ライダー" in name and "ジオウ" in name for name in result.verified_names)


def test_zi_o_alone_requires_context_or_proven_work():
    alone = analyze_l1("时王 OST")
    assert alone.status == "ok"
    assert alone.requires_proven is True
    pop = analyze_l1("时王 同名流行专辑")
    assert pop.status == "rejected"
    assert pop.reason == "ambiguous-pop"


def test_bare_roots_and_non_soundtrack_pop_are_rejected():
    for raw in ("奥特曼", "假面骑士", "Ultraman", "Kamen Rider", "Zi-O"):
        result = analyze_l1(raw)
        assert result.status == "rejected"
        assert result.reason == "series-root-only"
    assert analyze_l1("合成夜曲").reason == "ordinary-pop"
    assert analyze_l1("CD-BOX").reason == "empty-shell"
    assert analyze_l1("合成原声带").ok


def test_compilation_cover_and_multiple_roots_are_rejected():
    assert analyze_l1("奥特曼 多作品拼盘").reason == "compilation"
    assert analyze_l1("假面骑士 翻唱集").reason == "cover"
    assert analyze_l1("奥特曼 假面骑士 合作 OST").reason == "compilation"


def test_lexicon_is_extensible_with_custom_group():
    assert DEFAULT_LEXICON.version
    lexicon = Lexicon((RootGroup(key="custom", variants=("测试作品", "テスト作品", "Test Work")),))
    assert lexicon.version != DEFAULT_LEXICON.version
    extended = DEFAULT_LEXICON.extend(lexicon.groups)
    assert extended.version != DEFAULT_LEXICON.version
    assert DEFAULT_LEXICON.extend(extended.groups) == extended  # duplicate keys ignored
    result = analyze_l1("测试作品 OST", lexicon=lexicon)
    assert result.status == "ok"
    assert result.root_key == "custom"
    assert result.verified_names == ("测试作品", "テスト作品", "Test Work")
    assert analyze_l1("测试作品 OST").ok


def test_normalization_handles_fullwidth_and_dash_variants():
    result = analyze_l1("Ｕｌｔｒａｍａｎ　ＯＳＴ")
    assert result.status == "ok"
    assert result.cleaned_name == "Ultraman"
    combo = analyze_l1("KAMEN RIDER ZI O OST")
    assert combo.status == "ok"
    assert combo.root_key == "zi_o"
    assert combo.parent_root_key == "kamen_rider"


@pytest.mark.parametrize(
    "wrapper",
    [
        "テーマ曲",
        "ソングコレクション",
        "ソングベスト",
        "テーマソングコレクション",
        "劇伴",
        "サントラ",
        "ボーカルアルバム",
        "キャラクターソング",
        "挿入歌",
        "TVサイズ",
        "BGM",
        "主题曲",
        "片头曲",
        "片尾曲",
        "插曲",
        "影视原声",
        "电视剧原声",
        "电影原声",
        "网剧原声",
        "动画原声",
        "游戏原声",
        "原声音乐",
        "原声集",
        "配乐",
        "Theme Song",
        "Song Collection",
        "Music Collection",
        "Vocal Album",
        "Original Score",
    ],
)
def test_commercial_soundtrack_shells(wrapper):
    core, _, soundtrack = strip_l1_shells("仮面ライダージオウ " + wrapper)
    assert core == "仮面ライダージオウ" and soundtrack


def test_media_context_can_discover_without_release_score():
    result = analyze_l1("New World Television Series")
    assert result.ok and result.cleaned_name == "New World"
    assert not result.soundtrack_evidence
