"""查询期热重载别名词典与目录建库期的别名绑定逻辑。

内建 aliases.json / work_aliases.json 和可选自定义词典独立于元数据同步周期，
通过文件 mtime/inode/size 检测变化并在锁内原子替换内存表，坏文件时保留上份快照。
"""

import json
import os
import re
import sqlite3
import threading
import unicodedata
from contextlib import closing
from functools import lru_cache
from pathlib import Path

import zhconv

from app.search_text import _normalize, _variants, strip_query_quotes

KINDS = ("artists", "albums", "songs")


def load_groups(paths, *, query_only=False):
    """加载并合并多份别名 JSON，按实体类型隔离并过滤不安全词条。

    artists/albums/songs 组为双向等价别名（多文件追加合并）；
    song_queries 为单向“作品/梗名 -> 核心歌名”映射（最多 3 条，自定义文件覆盖内置同触发词）。
    """
    from app.m4_sync.isolation import safe

    groups = {kind: {} for kind in (*KINDS, "song_queries")}
    for path in paths:
        with path.open(encoding="utf-8") as source:
            data = json.load(source)
        if isinstance(data, dict) and path == Path(__file__).with_name("work_aliases.json"):
            # Query-only fallbacks must never become aliases on every same-title
            # recording at catalog reconciliation.
            fallback = data.pop("query_only", {})
            if not isinstance(fallback, dict) or not isinstance(data.get("song_queries"), dict):
                raise ValueError("Invalid work queries")
            if query_only:
                for trigger, names in fallback.items():
                    current = data["song_queries"].setdefault(trigger, [])
                    if not isinstance(names, list) or not isinstance(current, list):
                        raise ValueError("Invalid query-only aliases")
                    current.extend(names)
        if not isinstance(data, dict) or data.keys() - groups.keys():
            raise ValueError("Invalid alias groups")
        for kind, entries in data.items():
            if not isinstance(entries, dict):
                raise ValueError("Invalid alias group")  # noqa: TRY004 -- malformed JSON document
            for canonical, alternatives in entries.items():
                if (not isinstance(canonical, str) or not canonical.strip()
                        or not isinstance(alternatives, list)
                        or any(not isinstance(name, str) or not name.strip()
                               for name in alternatives)):
                    raise ValueError("Invalid alias entry")
                if not safe(canonical) or not all(map(safe, alternatives)):
                    continue
                if kind == "song_queries":
                    if (len(canonical) > 256 or not 1 <= len(alternatives) <= 3
                            or any(len(name) > 256 for name in alternatives)):
                        raise ValueError("Song queries require 1-3 bounded core titles")
                    # 自定义文件命中相同触发词时直接覆盖，控制单向扩词扇出上限；
                    # 普通双向分组仍保留追加合并语义
                    groups[kind][canonical.strip()] = list(dict.fromkeys(
                        name.strip() for name in alternatives))
                else:
                    groups[kind].setdefault(canonical.strip(), []).extend(
                        name.strip() for name in alternatives)
    return groups


def _lookup(groups):
    """展开所有触发词的简繁/拼音/首字母变体，构建查询期 O(1) 倒排表。"""
    lookup = {group: {} for group in KINDS}

    def add(group, trigger, candidates):
        for form in _variants(trigger):
            values = lookup[group].setdefault(form, [])
            values.extend(candidate for candidate in candidates if candidate not in values)

    for group in KINDS:
        for canonical, alternatives in groups[group].items():
            names = tuple(dict.fromkeys((canonical, *alternatives)))
            for name in names:
                add(group, name, names)
    for trigger, targets in groups["song_queries"].items():
        # 单向作品/梗名规则：只登记触发词，目标歌名绝不反指回作品名，也不做递归二次展开
        add("songs", trigger, targets)
    return lookup


def bind_catalog_aliases(connection, catalog_version, custom_path=None, verified=()):
    """在目录对账后把别名词典落地到 SQLite，只绑定能唯一对应到真实曲库实体的条目。

    同名歧义（命中多个 ID）或曲库中不存在的词条写入 alias_pending 留痕而不强绑；
    作品/梗名保持单向，且任何别名绑定都不改动实体本身的原名 lexeme 引用。
    """
    from app.catalog_schema import MAX_FORM_LENGTH, MAX_FORMS_PER_NAME, NORMALIZER_VERSION

    paths = [Path(__file__).with_name("aliases.json"),
             Path(__file__).with_name("work_aliases.json")]
    if custom_path:
        paths.append(Path(custom_path))
    groups = load_groups(paths)

    def targets(kind, names):
        found = set()
        for name in names:
            found.update(row[0] for row in connection.execute("""
                SELECT e.upstream_id FROM lexeme l
                JOIN entity_lexeme el ON el.lexeme_id=l.pk
                JOIN catalog_entity e ON e.pk=el.entity_pk
                WHERE l.key=? AND e.kind=? AND e.missing=0
                """, (f"{NORMALIZER_VERSION}:{_normalize(name)}", kind)))
        return found

    def bind(kind, names, candidates):
        if len(candidates) != 1:
            for name in names:
                connection.execute("INSERT OR IGNORE INTO alias_pending VALUES(?,?,?)",
                                   (kind, name, "ambiguous" if candidates else "absent"))
            return
        target = next(iter(candidates))
        for name in names:
            forms = tuple(dict.fromkeys(form[:MAX_FORM_LENGTH] for form in _variants(name)))
            key = f"{NORMALIZER_VERSION}:alias:{_normalize(name)}"
            connection.execute("INSERT OR IGNORE INTO lexeme(key) VALUES(?)",
                               (key,))
            lexeme = connection.execute("SELECT pk FROM lexeme WHERE key=?",
                                        (key,)).fetchone()[0]
            for form in forms[:MAX_FORMS_PER_NAME]:
                inserted = connection.execute("""INSERT OR IGNORE INTO lexeme_form
                    (lexeme_id,form_type,form) VALUES(?,'alias',?) RETURNING pk""",
                    (lexeme, form)).fetchone()
                if inserted:
                    connection.execute("INSERT INTO lexeme_trigram(rowid,form,lexeme_id) "
                                       "VALUES(?,?,?)", (inserted[0], form, lexeme))
                form_id = connection.execute("SELECT pk FROM lexeme_form "
                                             "WHERE lexeme_id=? AND form=?",
                                             (lexeme, form)).fetchone()[0]
                connection.execute("""INSERT OR IGNORE INTO alias_target
                    (form_id,target_kind,target_id,catalog_version) VALUES(?,?,?,?)""",
                    (form_id, kind, target, catalog_version))

    for plural in KINDS:
        kind = plural[:-1]
        for canonical, alternatives in groups[plural].items():
            names = tuple(dict.fromkeys((canonical, *alternatives)))
            bind(kind, names, targets(kind, names))
    for trigger, names in groups["song_queries"].items():
        for name in names:
            bind("song", (trigger,), targets("song", (name,)))
    for kind, ident, aliases in verified:
        bind(kind, aliases, {ident})


@lru_cache(maxsize=2)
def _builtin_lookup(paths, stamp):
    # Share only immutable, file-versioned builtins between Edge instances.
    # Custom paths and their previous known-good snapshots stay caller-local.
    return _lookup(load_groups(paths, query_only=True))


class QueryAliases:
    """线程安全的查询期别名展开器，按需检测词典文件变更并整体替换内存映射。"""
    def __init__(self, custom_path=None, *, builtin_path=None, builtin_queries_path=None):
        self.builtin_path = builtin_path or Path(__file__).with_name("aliases.json")
        self.builtin_queries_path = builtin_queries_path or (
            Path(__file__).with_name("work_aliases.json") if builtin_path is None else None)
        self.custom_path = custom_path
        self._lock = threading.Lock()
        self._stamp = None
        self._lookup = {kind: {} for kind in KINDS}

    def expand_by_kind(self, query, *, kind=None, limit=8):
        # 每次查询只 stat 几个小文件；把 inode 和 size 也纳入指纹，避免原子替换或粗粒度 mtime 漏检
        with self._lock:
            builtin_paths = [self.builtin_path]
            if self.builtin_queries_path:
                builtin_paths.append(Path(self.builtin_queries_path))
            paths = list(builtin_paths)
            if self.custom_path:
                paths.append(Path(self.custom_path))
            try:
                stamp = tuple((str(path), stat.st_mtime_ns, stat.st_ino, stat.st_size)
                              for path in paths for stat in (path.stat(),))
            except OSError:
                stamp = tuple(str(path) for path in paths)
            if stamp != self._stamp:
                try:
                    if self.custom_path:
                        # A valid custom dictionary owns optional query-only fallbacks.
                        # Still merge all regular builtins and explicit song_queries.
                        lookup = _lookup(load_groups(paths))
                    else:
                        lookup = _builtin_lookup(tuple(paths), stamp)
                except (OSError, ValueError, UnicodeError):
                    # 遇到半写入或损坏 JSON 时保留上份完整快照，等下次文件变化再重试；不记路径与用户文本
                    if self._stamp is None:
                        # 自定义文件缺失不能把内置词典一起拖垮
                        try:
                            self._lookup = _lookup(load_groups(builtin_paths, query_only=True))
                        except (OSError, ValueError, UnicodeError):
                            pass
                else:
                    self._lookup = lookup
                self._stamp = stamp
            normalized = _normalize(query)
            keys = (normalized, normalized.replace(" ", ""))
            # 网页端查 songs 时允许用歌手/专辑的中文别名扩词，再交由下游展开到单曲
            kinds = KINDS if kind in (None, "songs") else (kind,)
            return {
                group: list(dict.fromkeys(name for key in keys
                                         for name in self._lookup.get(group, {}).get(key, ())))[:limit]
                for group in kinds
            }

    def expand(self, query, *, kind=None, limit=8):
        groups = self.expand_by_kind(query, kind=kind, limit=limit)
        return list(dict.fromkeys(name for names in groups.values() for name in names))[:limit]


# Canonical spellings are also useful before the first rebuild of a Work-KB.
_ROMANS = "I II III IV V VI VII VIII IX X XI XII XIII XIV XV XVI".split()
_NUMBERS = {str(i): numeral for i, numeral in enumerate(_ROMANS, 1)}
_NUMBERS.update({roman: str(i) for i, roman in enumerate(_ROMANS, 1)})


def _series():
    yield from (
        ("机动战士高达UC", "高达独角兽", "機動戦士ガンダムUC", "高达UC", "Gundam Unicorn"),
        ("机动战士高达00", "高达00", "機動戦士ガンダム00", "Gundam 00", "高达OO"),
        ("机动战士高达SEED", "高达SEED", "機動戦士ガンダムSEED", "Gundam SEED"),
        ("机动战士高达SEED DESTINY", "高达SEED命运", "高达SEED DESTINY",
         "機動戦士ガンダムSEED DESTINY", "Gundam SEED Destiny"),
        ("新机动战记高达W", "高达W", "新機動戦記ガンダムW", "Gundam Wing"),
        ("机动战士高达 铁血的奥尔芬斯", "高达铁血", "機動戦士ガンダム 鉄血のオルフェンズ"),
        ("机动战士Z高达", "高达Z", "機動戦士Ζガンダム", "Zeta Gundam"),
        ("机动战士高达 闪光的哈萨维", "闪光的哈萨维", "高达闪光的哈萨维", "機動戦士ガンダム 閃光のハサウェイ"),
        ("机动战士高达 水星的魔女", "水星的魔女", "高达水星的魔女", "機動戦士ガンダム 水星の魔女"),
        ("八方旅人", "OCTOPATH TRAVELER", "歧路旅人", "オクトパストラベラー"),
        ("异度之刃", "ゼノブレイド", "异度神剑", "Xenoblade Chronicles", "Xenoblade"),
        ("宝可梦", "ポケットモンスター", "口袋妖怪", "神奇宝贝", "宠物小精灵", "Pokémon", "精灵宝可梦"),
        ("钢之炼金术师", "钢炼", "鋼の錬金術師"),
        ("鬼灭之刃", "鬼灭", "鬼滅の刃"),
        ("怪物猎人", "怪猎", "モンスターハンター", "Monster Hunter"),
        ("最终幻想", "FINAL FANTASY", "FF", "ファイナルファンタジー"),
        ("女神异闻录", "ペルソナ", "Persona"),
        ("破晓传说", "テイルズ オブ アライズ", "Tales of Arise"),
        ("暗喻幻想", "暗喻幻想：ReFantazio", "メタファー：リファンタジオ", "Metaphor: ReFantazio"),
        ("尼尔", "NieR", "ニーア"),
        ("尼尔机械纪元", "NieR:Automata", "机械纪元", "ニーア オートマタ", "NieR Automata"),
        ("塞尔达", "塞尔达传说", "The Legend of Zelda", "ゼルダの伝説", "Zelda"),
        ("新世纪福音战士", "EVA", "新世紀エヴァンゲリオン", "Neon Genesis Evangelion"),
        ("名侦探柯南", "名探偵コナン", "柯南", "Detective Conan"),
        ("海贼王", "ONE PIECE", "航海王", "ワンピース"),
        ("火影忍者", "NARUTO", "火影", "ナルト"),
        ("死神", "BLEACH", "ブリーチ"),
        ("咒术回战", "呪術廻戦", "咒术", "Jujutsu Kaisen"),
        ("进击的巨人", "進撃の巨人", "Attack on Titan"),
        ("葬送的芙莉莲", "葬送のフリーレン", "芙莉莲", "Frieren"),
        ("孤独摇滚", "ぼっち・ざ・ろっく！", "Bocchi the Rock!"),
        ("摇曳露营", "摇曳露营△", "ゆるキャン△", "Laid-Back Camp"),
        ("幸运星", "幸运☆星", "らき☆すた", "Lucky Star"),
        ("排球少年", "ハイキュー!!", "Haikyu!!"),
        ("反叛的鲁路修", "コードギアス 反逆のルルーシュ", "鲁路修", "Code Geass"),
        ("命运之夜", "Fate/stay night", "Fate", "フェイト/ステイナイト"),
        ("刀剑神域", "ソードアート・オンライン", "Sword Art Online", "SAO"),
        ("凉宫春日的忧郁", "涼宮ハルヒの憂鬱", "凉宫春日", "The Melancholy of Haruhi Suzumiya"),
        ("犬夜叉", "Inuyasha", "いぬやしゃ"),
        ("银魂", "銀魂", "Gintama"),
        ("龙珠", "ドラゴンボール", "七龙珠", "Dragon Ball"),
        ("圣斗士星矢", "聖闘士星矢", "圣斗士", "Saint Seiya"),
        ("数码宝贝", "デジモンアドベンチャー", "数码暴龙", "Digimon"),
        ("灌篮高手", "SLAM DUNK", "スラムダンク"),
        ("头文字D", "頭文字D", "Initial D"),
        ("狼与香辛料", "狼と香辛料", "Spice and Wolf"),
        ("剑风传奇", "ベルセルク", "烙印勇士", "Berserk"),
        ("甲铁城的卡巴内瑞", "甲鉄城のカバネリ", "甲铁城", "Kabaneri of the Iron Fortress"),
        ("迷宫饭", "ダンジョン飯", "Delicious in Dungeon"),
        ("假面骑士", "仮面ライダー", "Kamen Rider"),
        ("奥特曼", "ウルトラマン", "Ultraman"),
        ("超级战队", "スーパー戦隊", "Super Sentai"),
    )
    for suffix, jp, en in (
        ("世界", "：ワールド", "World"), ("冰原", "ワールド：アイスボーン", "World: Iceborne"),
        ("崛起", "ライズ", "Rise"), ("曙光", "ライズ：サンブレイク", "Rise: Sunbreak"),
    ):
        yield ("怪物猎人" + suffix, "モンスターハンター" + jp, "怪猎" + suffix,
               "Monster Hunter " + en, "怪物猎人：" + suffix)
    for arc, jp in zip("空 零 碧 闪 创 黎 界".split(), "空零碧閃創黎界", strict=True):
        yield (f"英雄传说 {arc}之轨迹", f"{arc}之轨迹", f"英雄伝説 {jp}の軌跡", f"{jp}の軌跡")
    for n, roman in enumerate(_ROMANS, 1):
        yield (f"FINAL FANTASY {roman}", f"最终幻想{n}", f"FF{n}", f"最终幻想{roman}",
               f"ファイナルファンタジー{roman}", f"FF{roman}", f"FINAL FANTASY {n}")
        yield (f"真・女神転生{roman}", f"真女神转生{n}", f"真女神転生{n}", f"真女神转生{roman}")
        if n <= 5:
            yield (f"ペルソナ{n}", f"女神异闻录{n}", f"Persona {n}", f"P{n}")


def _key(value):
    return _normalize(value).replace(" ", "")


_SERIES = {_key(name): group for group in _series() for name in group}
_EDITION = re.compile(
    r"\s*(?:第[一二三四五六七八九十0-9]+季|オリジナル[・ ]?サウンドトラック|リロード"
    r"|(?<![a-z])(?:Evolution|OST|Original Soundtrack|Season\s*\d+|MEMORIAL EDITION"
    r"|Vengeance|Reload))$", re.I
)
_PREFIX = re.compile(
    r"^(?:机动战士|機動戦士|機動戰士|新机动战记|新機動戦記|英雄传说|英雄伝説|剧场版|劇場版"
    r"|电影|映画|名侦探|新世纪|mobile suit (?=Gundam\b))\s*", re.I
)
_DECORATION = str.maketrans("", "", "☆★△!?·・「」『』:〜~")
_NUMBER = re.compile(r"(?<!\d)(1[0-6]|[1-9])$|(?<![a-zA-Z])([IVX]+)$")
_HAN = re.compile("[一-鿿]")
_BARE = {"高达", "高達", "ガンダム", "轨迹", "軌跡", "gundam", "final"}


def work_queries(query):
    key = _key(query)
    options = list(_SERIES.get(key, ()))
    if not options:
        match = re.fullmatch(r"(?:高达|高達|ガンダム|gundam) *(.{2,80})", _normalize(query))
        if match and match[1].replace(" ", "").isalnum():
            suffix = match[1].upper()
            options.extend(("机动战士高达" + suffix, "機動戦士ガンダム" + suffix,
                            "Gundam " + suffix))
    return [name for name in options if _key(name) != key]


def _distinctive(name):
    key = _key(name)
    return (key not in _BARE and 3 <= len(key) <= 256
            and (not key.isascii() or len(key) >= 5))


def short_names(title):
    """Derive bounded candidates. WorkIndex resolves collisions across owners."""
    base = unicodedata.normalize("NFKC", title).strip()
    while shorter := _EDITION.search(base):
        base = base[:shorter.start()].rstrip(" :-〜~")
    left, separator, right = base.partition(":")
    stems = [base]
    if separator:
        if len(_HAN.findall(left)) >= 3 or len(re.findall("[A-Za-z]", left)) >= 5:
            stems.append(left.strip())
        if len(_HAN.findall(right)) >= 4:
            stems.append(right.strip())
    choices = []
    for stem in stems:
        compact = stem.translate(_DECORATION).strip()
        stripped = _PREFIX.sub("", compact)
        choices.extend((stem, compact, stripped))
        if stripped.startswith("ガンダム") and len(stripped) > 4:
            choices.append("高达" + stripped[4:].strip())
        for value in dict.fromkeys((stem, compact, stripped)):
            choices.extend(_SERIES.get(_key(value), ()))
            number = _NUMBER.search(value)
            if number and number[0] in _NUMBERS:
                choices.append(value[:number.start()] + _NUMBERS[number[0]])
    return tuple(name for name in dict.fromkeys(choices)
                 if name != title and _distinctive(name))[:32]


class WorkIndex:
    """Build an optional reverse lookup off the request path; discard collisions."""

    def __init__(self, root=None, executor=None, version=None):
        root = root or os.getenv("WORK_KB_SNAPSHOT_DIR")
        self.root = Path(root) if root else None
        self.executor = executor
        self.version = version or os.getenv("WORK_KB_VERSION")
        self._lock = threading.Lock()
        self._stamp = self._pending = None
        self._names = {}

    def _read(self):
        from app.m5_kb.build import open_kb

        names, exact = {}, {}
        with closing(open_kb(self.root)) as db:
            if self.version and self.version != dict(db.execute("SELECT * FROM meta"))["kb_version"]:
                return {}
            for wid, title, raw in db.execute(
                "SELECT wid,title,title FROM work UNION ALL "
                "SELECT wid,title,raw FROM work JOIN alias ON entity_id=wid "
                "WHERE kind='work' AND form='norm' AND raw<>title"
            ):
                for name in (raw, *short_names(raw)):
                    if name == raw and not _distinctive(raw):
                        continue
                    key = _key(name)
                    table = exact if name == raw else names
                    if table.setdefault(key, (wid, title)) != (wid, title):
                        table[key] = None
        # A derived short form from a sequel must not hide a real parent title.
        names.update(exact)
        return {key: pair[1] for key, pair in names.items() if pair}

    def _load(self, stamp):
        try:
            names = self._read()
        except (OSError, sqlite3.Error, KeyError, ValueError, TypeError, RecursionError):
            names = {}
        with self._lock:
            if stamp == self._stamp:
                self._names = names
            self._pending = None

    def lookup(self, query):
        if not self.root:
            return None
        try:
            stat = (self.root / "CURRENT").stat()
            stamp = stat.st_ino, stat.st_mtime_ns, stat.st_size
        except OSError:
            return None
        with self._lock:
            if stamp != self._stamp:
                if self._pending:
                    return None
                self._stamp = self._pending = stamp
                self._names = {}
            else:
                return self._names.get(_key(query))
        if self.executor:
            self.executor.submit(self._load, stamp)
            return None
        self._load(stamp)
        return self._names.get(_key(query))


def _foreign_key(text):
    return zhconv.convert(_key(text), "zh-cn")


@lru_cache(maxsize=2)
def _foreign_lookup(path, stamp):
    """Keep mined names exact. Pinyin initials would collide across large dictionaries."""
    from app.m4_sync.isolation import safe

    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.keys() - {"artists", "songs", "ambiguous_songs"}:
        raise ValueError("Invalid foreign dictionary")
    normal, bare = {}, {}

    def add(table, trigger, name, kind):
        values = table.setdefault(_foreign_key(trigger), [])
        if len(values) < 8 and (name, kind) not in values:
            values.append((name, kind))

    def validate(names):
        if not all(safe(name) and len(name) <= 256 for name in names):
            raise ValueError("Invalid foreign alias")

    for kind in ("song", "artist"):
        for original, aliases in data.get(kind + "s", {}).items():
            if not isinstance(aliases, list):
                raise ValueError("Invalid foreign aliases")
            names = [original, *aliases]
            validate(names)
            for trigger in names:
                for name in names[:8]:
                    if trigger != name:
                        add(normal, trigger, name, kind)
    for alias, records in data.get("ambiguous_songs", {}).items():
        for row in records:
            title, artist, aliases = row["title"], row["artist"], row["artist_aliases"]
            if not isinstance(aliases, list):
                raise ValueError("Invalid performer aliases")
            validate([alias, title, artist, *aliases])
            add(bare, alias, title, "song")
            for singer in [artist, *aliases]:
                for trigger in (alias + singer, singer + alias):
                    add(normal, trigger, f"{title} {artist}", "song")
    return normal, bare


class ForeignAliases:
    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.stamp = None
        self.tables = {}, {}

    def lookup(self, query):
        with self.lock:
            try:
                stat = self.path.stat()
                stamp = stat.st_mtime_ns, stat.st_ino, stat.st_size
                if stamp != self.stamp:
                    self.stamp = stamp
                    self.tables = _foreign_lookup(self.path, stamp)
            except FileNotFoundError:
                self.stamp = None
                self.tables = {}, {}
            except (OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError):
                pass  # Retain the previous complete snapshot during a broken update.
            key = _foreign_key(query)
            normal, bare = self.tables
            return normal.get(key, ()), bare.get(key, ())


class QueryExpander:
    def __init__(self, settings, executor, version):
        path = (getattr(settings, "custom_aliases_path", None) or os.getenv("CUSTOM_ALIASES_PATH")
                or os.getenv("QUERY_ALIASES_PATH"))
        self.foreign = ForeignAliases(Path(__file__).with_name("foreign_aliases.json"))
        self.foreign.lookup("")
        self.aliases = QueryAliases(path)
        self.aliases.expand_by_kind("")
        root = getattr(settings, "work_kb_snapshot_dir", None) or os.getenv("WORK_KB_SNAPSHOT_DIR")
        version = version or getattr(settings, "work_kb_version", None)
        self.index = WorkIndex(root, executor, version) if root else None
        if self.index:
            self.index.lookup("")  # Warm the immutable index outside the request path.

    def plan(self, query, kinds):
        from app.m4_sync.isolation import safe

        term = strip_query_quotes(query)
        if not safe(term):
            return []
        groups = self.aliases.expand_by_kind(term, limit=5)
        key = _key(term)
        normal, bare = self.foreign.lookup(term)
        works = work_queries(term) if "song" in kinds else []
        title = self.index.lookup(term) if self.index and "song" in kinds else None
        choices = [(title, "song")] if title else []
        choices.extend((name, kind) for name, kind in normal if kind in kinds)
        for kind in ("song", "album", "artist"):
            if kind in kinds and not (kind == "song" and title):
                choices.extend((name, kind) for name in groups[kind + "s"])
        if "song" in kinds:
            choices.extend((name, "song") for name in works)
            # A legacy dictionary can contain the same translation (e.g. First Love).
            # Defer it to the last optional slot even in that case. Edge ranks all
            # extension hits behind exact primary results on separate short leases.
            if bare and not title:
                deferred = {_foreign_key(name) for name, _ in bare}
                deferred.add(_foreign_key(term))
                choices = [(name, kind) for name, kind in choices
                           if kind != "song" or _foreign_key(name) not in deferred]
                choices.extend(bare)
        result = {}
        for name, kind in choices:
            candidate = _key(name)
            if len(name) <= 256 and candidate != key and safe(name):
                result.setdefault((candidate, kind), (name, kind))
        return list(result.values())[:4]
