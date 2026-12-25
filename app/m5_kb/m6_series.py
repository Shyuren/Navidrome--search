"""Reviewed public catalogue data for offline M6 builds. No network or library inputs."""

from .sources import cache

POKEMON = "mb:series:ffc69a0482867d75d151"
ULTRAMAN = "tmdb:tv:3425"
HORIZONS = "bangumi:subject:411247"
SHIN = "tmdb:movie:634429"
GAIA = "tmdb:tv:4426"

# Sony MHCL-30990 and King Records KICA-92606~7. Keep disc boundaries.
# https://www.sonymusic.co.jp/PR/pokemon/discography/MHCL-30990
# https://www.kingrecords.co.jp/cs/g/gKICA-92606/
HORIZONS_CORE = "「ポケットモンスター」~リコとロイの冒険~"
HORIZONS_OST = "テレビアニメ「ポケットモンスター」～リコとロイの冒険～ オリジナル・サウンドトラック"
SHIN_ARTISTS = frozenset({"鷺巣詩郎", "宮内國郎", "宮内國郎 & 鷺巣詩郎"})
# 已核实的官方原声碟边界（作品 ID、曲目数、艺人集合与唱片编号），供专辑决策复核
RELEASES = {
    HORIZONS_OST: (HORIZONS, 42, frozenset({"コーニッシュ"}), "MHCL-30990"),
    "シン・ウルトラマン音楽集 DISC1": (SHIN, 35, SHIN_ARTISTS, "KICA-92606"),
    "シン・ウルトラマン音楽集 DISC2": (SHIN, 13, SHIN_ARTISTS, "KICA-92607"),
}


# 仅按已核实的公开作品 ID 挂到指定系列根，不靠标题模糊推断父子关系
def reviewed_pages():
    """Append these pages to the public dump inventory before build(strict=True).

    Requires the M6 Pokémon and Ultraman roots. Conflicting definitions and
    missing parents fail normal entity validation. No title-based ID links.
    """
    # bgm.tv/subject/3022 and pokemon.co.jp/tv_movie/movie/1998/
    # bgm.tv/subject/411247, pokemon.cn/anime/17045.html and horizons.pokemon.com
    # bgm.tv/subject/283379 and tsuburaya-prod.com/news/3778 confirm the
    # 2022-05-13 film. Use TMDB's movie ID, never infer a link from type 6.
    # m-78.jp/ultraman-bd/ultramangaia/outlines/ covers the 1998 TV work only.
    works = (
        ("bangumi:subject:3022", "剧场版宝可梦: 超梦的逆袭", "anime", 1998, POKEMON, ()),
        (
            HORIZONS,
            "宝可梦 地平线",
            "tv",
            2023,
            POKEMON,
            (HORIZONS_CORE, "Pokémon Horizons", "Pokémon Horizons: The Series"),
        ),
        (SHIN, "新·奥特曼", "movie", 2022, ULTRAMAN, ("シン・ウルトラマン", "Shin Ultraman")),
        (GAIA, "盖亚奥特曼", "tv", 1998, ULTRAMAN, ("ウルトラマンガイア", "Ultraman Gaia")),
    )
    for uid, name, media, year, parent, aliases in works:
        source, _, number = uid.split(":")
        seed = dict(
            source=source,
            route="dump",
            id=number,
            revision="m6-series-1",
            locale="und",
            page=1,
            pages=1,
            fields=["work", "alias"],
            license="approved" if source == "tmdb" else "CC-BY-SA",
        )
        rows = [dict(kind="work", id=uid, name=name, media=media, year=year, parent=parent)]
        rows.extend(dict(kind="alias", id=uid, name=n, verified=True) for n in aliases)
        yield seed, {"facts": rows}


# 幂等追加页面到隔离缓存副本；同 seed 已存在时须核对内容一致，最后重算 inventory 原子落盘
def add_reviewed_series(staging_cache):
    """Extend an isolated copy of a public cache, idempotently by seed."""
    path = staging_cache / "manifest.json"
    manifest = cache.decode(path.read_bytes())
    keys = cache.inventory(manifest["seeds"])
    cache.check(keys.keys() == manifest["objects"].keys())
    cache.check(cache.digest(sorted(keys)) == manifest["inventory"])
    for seed, data in reviewed_pages():
        key = cache.seed_key(seed)
        if key in keys:
            cache.check(cache.read_page(staging_cache, manifest["objects"][key]) == data)
            continue
        manifest["seeds"].append(seed)
        manifest["objects"][key] = cache.store_page(staging_cache, cache.canonical(data))
    manifest["inventory"] = cache.digest(sorted(cache.inventory(manifest["seeds"])))
    cache.publish(path, cache.canonical(manifest))
