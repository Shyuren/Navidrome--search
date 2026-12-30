"""录音解析。优先使用发行与歌手证据，独特标题只在唯一且有作品证据时兜底。"""

import re
import unicodedata
from collections import defaultdict
from dataclasses import dataclass
from functools import lru_cache

from .normalize import (
    JAPANESE, hepburn, japanese_form, kana_reading_matches, norm,
    romaji_keys, simplified_form, title_form,
)
from .recording import compact_readings, loanword_key, recording_readings, romanized_loanword


@dataclass(frozen=True)
class Song:
    title: str = ""
    artist: str = ""
    album: str = ""
    recording_id: str = ""
    artist_id: str = ""
    catalog: str = ""
    disc: int = 0
    track: int = 0
    duration_ms: int | None = None
    year: int | None = None
    version: str = "unknown"
    deleted: bool = False
    authorized: bool = True
    locale: str = "und"
    sample_correct: bool | None = None


@dataclass(frozen=True)
class Match:
    rid: str | None = None
    scores: tuple = ()
    confidence: int = 0
    reason: str = "unconfirmed"
    works: tuple = ()
    credits: tuple = ()


def qualifies(scores, runner):
    title, artist, release, _, _ = scores
    return (
        title >= 270
        and artist >= 230
        and release >= 220
        and sum(scores) >= 850
        and sum(scores) - runner >= 120
    )


def identity(db, key, kind):
    row = db.execute(
        "SELECT id FROM identity JOIN entity USING(id) WHERE public_id=? AND kind=?", (key, kind)
    ).fetchone()
    return row[0] if row else None


_FULL_NAME = re.compile(r"[a-z]{2,} [a-z]{2,}")
_UNKNOWN_ARTISTS = {"unknown", "unknown artist", "various", "various artists", "未知歌手", "群星"}
_WAVES = str.maketrans("〜∼～", "~~~")


def _artist_names(raw):
    # feat. 后的客串者不能替代主唱。角色 CV 和 [nZk]: 后才是实际演唱者。
    text = unicodedata.normalize("NFKC", raw.translate(_WAVES)).casefold()
    if re.search(r"\([^()]*\b(?:feat(?:uring)?|ft|cover|with)\b[^()]*\)\s*$", text, re.ASCII):
        return [norm(raw)] if norm(raw) else []
    lead = re.split(r"\b(?:feat(?:uring)?|ft)\b\.?|[×&,、]", text, maxsplit=1)[0]
    lead = re.split(r"\[nzk\]\s*:|\bcv\b\.?\s*:?", lead, maxsplit=1)[-1]
    name = norm(lead)
    if not name or name in _UNKNOWN_ARTISTS:
        return []
    names = {norm(raw), name, norm(lead.replace("~", " "))}
    reading = re.search(r"\s*\(([一-鿿ぁ-ゖァ-ヺa-z][一-鿿ぁ-ゖァ-ヺー・a-z0-9. '~\-]*)\)\s*$", lead)
    if reading:
        primary = norm(lead[:reading.start()])
        if sum(c.isalnum() for c in primary) < 2:
            return [norm(raw)]
        if primary in _UNKNOWN_ARTISTS:
            return []
        names.update(_artist_forms(norm(reading[1])))
        name = primary
    names.update(_artist_forms(name))
    return sorted(names - _UNKNOWN_ARTISTS - {""})


def _artist_forms(name):
    names = {name, norm(name.replace("~", " ")), japanese_form(name), simplified_form(name)}
    name = name.replace("步", "歩")
    if JAPANESE.search(name):
        words = [hepburn(word) for word in name.split()]
        name = " ".join(words) if all(words) else romaji_keys(name)[0]
    # 只在双词全名内处理日式姓名次序和「島」的清浊读法，绝不按单个姓或名召回。
    if _FULL_NAME.fullmatch(name):
        first, last = name.split()
        for a, b in ((first, last), (last, first)):
            names.add(f"{a} {b}")
            for old, new in (("jima", "shima"), ("shima", "jima")):
                if a.endswith(old):
                    alt = a.removesuffix(old) + new
                    names.update((f"{alt} {b}", f"{b} {alt}"))
    return names


def _artist_scores(db, raw):
    names = _artist_names(raw)
    if not names:
        return {}
    marks = ",".join("?" for _ in names)
    scores = {}
    strong = set()
    for uid, form, name, ambiguous, priority in db.execute(
        f"""SELECT entity_id,form,norm,ambiguous,priority FROM alias INDEXED BY lookup
            WHERE kind='person' AND form IN ('norm','hans','hant','pinyin','hepburn')
              AND norm IN ({marks})""", names
    ):
        if form == "pinyin" or (form == "hepburn" and not _FULL_NAME.fullmatch(name)):
            points = 80
        else:
            strong.add(uid)
            points = 230 if not ambiguous and priority <= 1 else 0
        scores[uid] = max(scores.get(uid, 0), points)
    # 倒序、转写和原名跨键发生碰撞时同样需要公开 ID 消歧。
    if len(strong) > 1:
        for uid in strong:
            scores[uid] = 0
    return scores


_GENERIC = {
    "ost", "op", "ed", "soundtrack", "original soundtrack", "theme", "theme song",
    "opening", "ending", "opening theme", "ending theme", "intro", "outro", "track",
    "song", "unknown", "untitled", "bonus track", "main theme", "主題歌", "主题曲",
    "主題曲", "片頭曲", "片尾曲", "片头曲", "挿入歌", "插曲", "無題", "无题",
}


def _main_title(text):
    parts = text.split("~")
    if len(parts) == 3 and not parts[-1] and parts[0].strip() and parts[1].strip():
        return parts[0].strip(), parts[1].strip()
    return text, None


def _same_title(left, right):
    if left == right or title_form(left) == title_form(right):
        return True
    # 只跨文字体系音译，避免将不同汉字的同音歌或两个英文歌名折成同一首。
    if bool(JAPANESE.search(left)) == bool(JAPANESE.search(right)):
        return False
    compact = romaji_keys(left)[1]
    return bool(compact) and compact == romaji_keys(right)[1]


def _reading_match(left, right):
    # Broader readings must not merge two public recording IDs during import.
    return (bool(JAPANESE.search(left)) != bool(JAPANESE.search(right)) and
            not compact_readings(left).isdisjoint(compact_readings(right)))


def _aligned_title(left, right):
    main, subtitle = _main_title(left)
    bare, other = _main_title(right)
    if subtitle and other:
        return _same_title(main, bare) and _same_title(subtitle, other)
    if not (subtitle or other):
        return "~" not in left + right and _same_title(left, right)
    for name in (main, bare):
        if "~" in name or name in _GENERIC or (
            len(re.findall("[a-z]", name)) < 4 and len(re.findall("[一-鿿]", name)) < 2
        ):
            return False
    return _same_title(main, bare)


_NOTE = re.compile(r"\s*\(([^()]+)\)$")
_PACKAGING = (
    r"(?:\d{4}\s+)?(?:digital(?:ly)?\s+)?remaster(?:ed)?(?:\s+\d{4})?|"
    r"(?:all\s+time\s+best|single|original)\s+ver(?:sion)?\.?|"
    r"tv\s*(?:\d{1,2}(?:st|nd|rd|th)\s*)?シーズン(?:挿入歌|主題歌)"
)
_SUFFIX = re.compile(rf"\s*(?:\(\s*(?:{_PACKAGING})\s*\)|\s+[-–—]\s*(?:{_PACKAGING}))$")


def _unpack(text):
    text = unicodedata.normalize("NFKC", text.translate(_WAVES)).casefold().strip()
    while suffix := _SUFFIX.search(text):
        text = text[:suffix.start()].rstrip()
    return text
# 版本词也可出现在片假名副标或合作括注内，剥离前先检查原文。
_NOTE_VARIANT = re.compile(
    r"版|器[乐樂楽]|不插[电電]|重[录錄]|再録|再收[录錄]|再収録|管[弦絃]|交[响響]|"
    r"編曲|编曲|改[编編]|演奏|独奏|獨奏|合奏|重制|重製|再発|再发行|再發行|"
    r"デモ|リメイク|ロング|オルゴール|オーケストラ|アンプラグド|メドレー|ヴォーカル|ボーカル|"
    r"アカペラ|カペラ|リプライズ|アンビエント|オーバードライブ|ダブ|エクステンデッド|"
    r"アレンジ|テレビ|リマスター|ミックス|エディット|ヴァージョン|バージョン|"
    r"(?<![a-z])mix(?![a-z])|(?<![a-z])(?:ver(?:sion)?|edit(?:ion)?|arr(?:ange(?:ment)?)?|"
    r"orchestral?|symphonic|unplugged|remaster(?:ed)?|re[ -]?record(?:ed|ing)?|"
    r"off[\s_-]*vocals?)(?![a-z])"
)
_COLLAB = re.compile(r"\s*(?:\((?:with|feat\.?|ft\.?)\s+([^\[\]()]+)\)|"
                     r"\[(?:with|feat\.?|ft\.?)\s+([^\[\]()]+)\])$")
_KATA = re.compile(r"(?=[ァ-ヺー・ ]*[ァ-ヺ])[ァ-ヺー・ ]+")
_HYPHEN = re.compile(r"(.+?)\s*-([^-]+)-")
_LETTER_NAMES = dict(zip("abcdefghijklmnopqrstuvwxyz", (
    "エー ビー シー ディー イー エフ ジー エイチ アイ ジェー ケー エル エム "
    "エヌ オー ピー キュー アール エス ティー ユー ブイ ダブリュー エックス ワイ ゼット"
).split(), strict=True))


@lru_cache(maxsize=8192)
def _title_parts(raw):
    text = _unpack(raw)
    if versions(text, "unknown") or _NOTE_VARIANT.search(text):
        return norm(text), None
    if text.endswith((")", "]")):
        while note := _COLLAB.search(text) or _NOTE.search(text):
            if note.re is _COLLAB and not norm(note[1] or note[2]):
                break
            if note.re is _NOTE and not _translation(text[:note.start()], note[1]):
                break
            text = _unpack(text[:note.start()])
    if text.endswith("-") and (parts := _HYPHEN.fullmatch(text)):
        subtitle = parts[2].strip()
        main = norm(parts[1])
        if _KATA.fullmatch(subtitle):
            # norm 会抹去分隔符前的额外标点，先核对原始边界。
            base = parts[1].rstrip()
            if not base or not base[-1].isalnum():
                return norm(raw), None
            kana = subtitle.replace("・", "").replace(" ", "")
            spelled = re.fullmatch(r"[a-z](?:-[a-z])+", base) and kana == "".join(
                _LETTER_NAMES[letter] for letter in base.split("-")
            )
            if (_NOTE_VARIANT.search(kana) or versions(kana, "unknown")
                    or not (spelled or kana_reading_matches(main, kana))):
                return norm(raw), None
            return main, subtitle
        # 仅供双方都有副标时完整对照，不能用 norm 消掉标点后再判片假名。
        return main, subtitle
    return norm(text), None


def _translation(main, note):
    return bool(norm(main) and (
        note.startswith("from ") or JAPANESE.search(note) or (
            JAPANESE.search(main) and re.fullmatch(r"[a-zāīūēō][a-zāīūēō .,'’-]+", note)
        )
    ))


def title_stem(raw):
    main, subtitle = _title_parts(raw)
    return main if subtitle is None or _KATA.fullmatch(subtitle) else norm(raw)


@lru_cache(maxsize=8192)
def title_candidates(raw):
    """Preserve exact text and alternate spellings. Notes alone need a singer."""
    text = _unpack(raw)
    names = [norm(raw), title_stem(raw)]
    if not versions(text, "unknown") and not _NOTE_VARIANT.search(text):
        while note := _NOTE.search(text):
            if not _translation(text[:note.start()], note[1]):
                break
            if not note[1].startswith("from "):
                names.append(norm(note[1]))
            text = _unpack(text[:note.start()])
    return tuple(dict.fromkeys(filter(None, names)))


def _punctuation_subtitle(raw):
    # 纯标点副标会在别名索引中与裸标题共用一个 norm 键。
    subtitle = _title_parts(raw)[1]
    return subtitle if subtitle is not None and not norm(subtitle) else None


def _titles_match(local, stored):
    left, subtitle = local
    right, other = _title_parts(stored)
    if subtitle is None and other is None:
        return _aligned_title(left, right)
    if not (left and right and _same_title(left, right)):
        return False
    if subtitle is None or other is None:
        return bool(_KATA.fullmatch(subtitle or other or "") and left not in _GENERIC)
    if _same_title(subtitle, other):
        return True
    # A repeated Latin subtitle must echo the consonants of its kana reading.
    kana = other if subtitle == left else subtitle if other == right else ""
    if left != right or not _KATA.fullmatch(kana) or not re.fullmatch("[a-z]+", left):
        return False

    def consonants(word):
        return re.sub(r"(.)\1+", r"\1", re.sub("[aeiou]", "", word))

    key = consonants(left)
    return len(key) >= 3 and key == consonants(romaji_keys(kana)[1])


@lru_cache(maxsize=32768)
def performer_title_match(raw, stored):
    """Additional readings and foreign loanwords require a confirmed singer."""
    if _titles_match(_title_parts(raw), stored):
        return True
    for left in title_candidates(raw):
        for right in title_candidates(stored):
            if _aligned_title(left, right) or _reading_match(left, right):
                return True
            if romanized_loanword(left, right):
                return True
            for kana, latin in ((left, right), (right, left)):
                if (_KATA.fullmatch(kana) and len(kana) >= 3 and
                        re.fullmatch("[a-z ]{4,}", latin) and (
                            kana_reading_matches(latin, kana) or
                            loanword_key(latin) == loanword_key(hepburn(kana)))):
                    return True
    return False


def distinctive_title(name):
    if name in _GENERIC or "~" in name or _NOTE_VARIANT.search(name):
        return False
    words = re.findall("[a-z]{2,}", name)
    return (len(words) >= 2 and sum(map(len, words)) >= 11 or
            len(JAPANESE.findall(name)) >= 8)


def _unique_title(db, song):
    """Check global ambiguity before considering artist, release or work edges."""
    stem = title_stem(song.title)
    if (not distinctive_title(stem) or versions(song.title, song.version)
            or not song.artist.strip() or norm(song.artist) in _UNKNOWN_ARTISTS):
        return None
    names = {stem, *compact_readings(stem)}
    if JAPANESE.search(stem):
        names.update(recording_readings(stem))
    marks = ','.join('?' for _ in names)
    rows = db.execute(
        f"""SELECT DISTINCT entity_id FROM alias INDEXED BY lookup
            WHERE kind='recording' AND form IN ('norm','hans','hant','hepburn','compact')
            AND norm IN ({marks}) LIMIT 2""", sorted(names)
    ).fetchall()
    if len(rows) == 1:
        return rows[0][0]


def candidates(db, s, rid, pid, artists):
    """按目录、标题及专辑索引召回，再对严格歌手的曲目补齐跨文字匹配。"""
    if rid:
        return [rid]
    title, album = norm(s.title), norm(s.album)
    catalog = norm(s.catalog)
    cat = "SELECT rid FROM release_track WHERE catalog_no=? AND disc=? AND track_no=?"
    cat_args = (catalog, s.disc, s.track)
    by_catalog = catalog and s.disc and s.track
    by_album = "SELECT rid FROM release_track INDEXED BY albums WHERE album_norm=?"
    title_sql = """SELECT entity_id AS rid FROM alias INDEXED BY lookup WHERE kind='recording'
                   AND form IN ('norm','hans','hant','pinyin','hepburn') AND norm=?"""
    ids = [pid] if pid else list(artists)
    marks = ",".join("?" for _ in ids)
    by_artist = f"SELECT rid FROM performer INDEXED BY artists WHERE pid IN ({marks})"

    def lookup(narrow=False):
        found = set()
        if by_catalog:
            found.update(row[0] for row in db.execute(cat + " LIMIT 65", cat_args))
            if not narrow and len(found) > 64:
                return found
            if narrow:
                if len(found) <= 64 or not (ids and title and album):
                    return found
                found.clear()
        if not title or not (ids or album):
            return found
        paths, args = [], []
        if ids:
            paths.append(by_artist + " AND rid=alias.entity_id")
            args.extend(ids)
        if album:
            paths.append(by_album + " AND rid=alias.entity_id")
            args.append(album)
        if narrow and by_catalog:
            paths.append(cat + " AND rid=alias.entity_id")
            args.extend(cat_args)
        if not narrow:
            paths = [" UNION ALL ".join(paths)]
        sql = title_sql + " AND " + " AND ".join(f"EXISTS ({path})" for path in paths)
        for key in title_candidates(s.title):
            found.update(row[0] for row in db.execute(
                sql + " GROUP BY entity_id LIMIT 65", (key, *args)
            ))
        if len(found) > 64:
            return found
        # 只检查已消歧歌手的主标题。即使已有精确命中，也要保留竞争录音参与分差判断。
        for uid in ids:
            if not pid and artists[uid] < 230:
                continue
            sql = "SELECT rid,title FROM recording JOIN performer USING(rid) WHERE pid=?"
            params = [uid]
            if narrow:
                sql += f" AND rid IN ({by_album})"
                params.append(album)
                if by_catalog:
                    sql += f" AND rid IN ({cat})"
                    params.extend(cat_args)
            for candidate, name in db.execute(sql, params):
                if candidate not in found and performer_title_match(s.title, name):
                    found.add(candidate)
                    if len(found) > 64:
                        return found
        return found

    found = lookup()
    if len(found) > 64 and (by_catalog or (ids and title and album)):
        found = lookup(narrow=True)
    return sorted(found)


VERSION_MARKERS = {
    "arrangement": r"\bre[ -]?arrange(?:d|ment)?\b|\balbum mix\b|不插[电電]|重[录錄]|再録",
    "acoustic": r"\bacoustic\b|アコースティック|原声版|原聲版",
    "piano": r"\bpiano\b|ピアノ|钢琴|鋼琴",
    "live": r"\blive\b|现场|現場|ライブ|ライヴ",
    "cover": r"\bcover\b|翻唱|翻录|翻錄|カバー|カヴァー",
    "tv_size": r"\btv(?:\s*(?:size|ver(?:sion)?|edit)\b|\s*(?:サイズ|版)|\b)|テレビサイズ",
    "short": r"\bshort(?:\s*(?:ver(?:sion)?|edit|size))?\b|ショート|短版|短縮版|缩短版",
    "remix": r"\bremix\b|混音|リミックス",
    "instrumental": r"\b(?:inst(?:rumental)?|off\s*vocals?|karaoke)\b|インスト|カラオケ|オフボーカル|器[乐樂楽]版|伴奏|纯音乐|純音樂",
}


def versions(text, version):
    title = norm(_unpack(text))
    # 日文 TV size 经常紧贴拉丁歌名（如 "SongTVサイズ"），补空格后再按词边界提取版本标记
    title = re.sub(r"tv(?=サイズ)", " tv", title)
    marks = {
        name for name, pattern in VERSION_MARKERS.items() if re.search(pattern, title, re.ASCII)
    }
    version = "" if re.fullmatch(_PACKAGING, version.strip().casefold()) else norm(version)
    if version not in ("studio", "unknown", ""):
        for name, pattern in VERSION_MARKERS.items():
            if re.fullmatch(pattern, version, re.ASCII):
                marks.add(name)
                break
        else:
            marks.add(version.replace(" ", "_"))
    return marks


def score(db, s, rid, pid, artists, tracks, *, fallback=False):
    """对单个候选录音按版本、时长、年份、标题、演唱者、发行信息打分；硬冲突直接返回冲突原因字符串。"""
    rec = db.execute("SELECT * FROM recording WHERE rid=?", (rid,)).fetchone()
    markers = versions(rec["title"], rec["version"])
    if versions(s.title, s.version) != markers:
        return "version"
    duration = year = 0
    if s.duration_ms and rec["duration_ms"]:
        delta = abs(s.duration_ms - rec["duration_ms"])
        if delta > 10000:
            return "duration"
        duration = 100 if delta <= 2000 else 50 if delta <= 5000 else 0
    if s.year and rec["year"]:
        gap = abs(s.year - rec["year"])
        year = 80 if not gap else 40 if gap == 1 else 0
    title = artist = release = 0
    for form, priority in db.execute(
        "SELECT form,priority FROM alias WHERE entity_id=? AND norm=? AND form<>'compact'",
        (rid, norm(s.title)),
    ):
        if form in ("pinyin", "hepburn"):
            title = max(title, 120)
        elif priority <= 1:
            title = max(title, 300 if priority == 0 else 270)
    if title and _punctuation_subtitle(s.title) != _punctuation_subtitle(rec["title"]):
        return "title"
    performers = {r[0] for r in db.execute("SELECT pid FROM performer WHERE rid=?", (rid,))}
    if pid and pid not in performers:
        return "artist_id"
    if s.artist and performers:
        matched = performers.intersection(artists)
        if not matched and not fallback:
            return "artist"
        artist = max((artists[uid] for uid in matched), default=0)
    if pid:
        artist = 260
    if title < 300 and (artist >= 230 or fallback):
        names = db.execute(
            "SELECT raw FROM alias WHERE entity_id=? AND form='norm' AND priority<=1", (rid,)
        )
        if fallback:
            stem = title_stem(s.title)
            if any(_same_title(stem, other) or _reading_match(stem, other)
                   for other in (title_stem(row[0]) for row in names)):
                title = 270
        elif any(performer_title_match(s.title, row[0]) for row in names):
            title = 300
    album = norm(s.album)
    if re.search(r"\b(ost|op|ed|soundtrack)\b", album):
        release = 40
    known_catalog = False
    for cat, disc, track, name in tracks:
        if cat and s.catalog and s.disc and s.track:
            known_catalog = True
            if (cat, disc, track) == (norm(s.catalog), s.disc, s.track):
                release = 260
        if (
            album == name
            and album
            and album not in ("ost", "op", "ed", "soundtrack", "original soundtrack")
        ):
            release = max(release, 220)
    if (
        s.catalog
        and s.disc
        and s.track
        and release != 260
        and (
            known_catalog
            or db.execute(
                "SELECT 1 FROM release_track WHERE catalog_no=? AND disc=? AND track_no=?",
                (norm(s.catalog), s.disc, s.track),
            ).fetchone()
        )
    ):
        return "catalog"
    scores = title, artist, release, duration, year
    # 保留五项实测分，不把缺失的时长或发行信息伪装成命中。排名不参考作品边，仅对
    # 完整版主标题 + 严格歌手启用保底，已有曲目表时仍须核对专辑或目录。
    sparse = (
        title == 300 and artist >= 230
        and (not rec["duration_ms"] or (not tracks and duration == 100))
        and (not tracks or release >= 220)
        and not markers
        and not (s.year and rec["year"] and not year)
    )
    return scores, sparse


def edges(db, rid, confidence):
    """读取已命中 RID 的作品边与词曲作者边，应用 override_rule 的 deny/pin 覆盖规则。

    同一作品对同一录音若有多条关系冲突，只保留人工 pin（curated）的边，不盲目合并。
    """
    rules = {}
    for target, rel, action in db.execute(
        "SELECT target,relation,action FROM override_rule WHERE selector=?", (rid,)
    ):
        rules.setdefault((target, rel), set()).add(action)
    works, credits = [], []
    for table, column, role, out in [
        ("work_recording", "wid", "relation", works),
        ("credit", "pid", "role", credits),
    ]:
        selected = {}
        for uid, rel, edge in db.execute(
            f"SELECT {column},{role},confidence FROM {table} WHERE rid=?", (rid,)
        ):
            actions = rules.get((uid, rel), set())
            if "deny" in actions:
                continue
            pin = "pin" in actions
            final = 1000 if pin else min(edge, confidence)
            if final >= 850:
                selected.setdefault(uid, []).append((uid, rel, final, "curated" if pin else "kb"))
        for items in selected.values():
            if table == "work_recording" and len(items) > 1:
                items = [i for i in items if i[3] == "curated"]
            out.extend(items)
    return tuple(sorted(works)), tuple(sorted(credits))


def album_version_eligible(song):
    """TV cuts can belong to an OST without being the same studio recording."""
    return (
        song.authorized and not song.deleted
        and song.version in ("studio", "unknown")
        and versions(song.title, song.version) <= {"tv_size"}
    )


def prepare(db, s):
    if s.deleted or not s.authorized:
        return Match(reason="excluded")
    rid = identity(db, s.recording_id, "recording") if s.recording_id else None
    pid = identity(db, s.artist_id, "person") if s.artist_id else None
    if (s.recording_id and not rid) or (s.artist_id and not pid):
        return Match(reason="public_id")
    artists = _artist_scores(db, s.artist)
    bucket = candidates(db, s, rid, pid, artists)
    if len(bucket) > 64:
        return Match(reason="overflow")
    fallback = None
    if not (rid or pid or (s.catalog and s.disc and s.track)) and (
        not bucket or (len(bucket) == 1 and not any(p >= 230 for p in artists.values()))
    ):
        unique = _unique_title(db, s)
        if unique and (not bucket or bucket == [unique]):
            bucket = [unique]
            fallback = unique
    return rid, pid, bucket, artists, fallback


def match_batch(db, songs, *, album=False):
    """批量预取候选录音的发行曲目上下文（release_track），减少逐首查询 SQLite 次数。"""
    prepared = [(s, prepare(db, s)) for s in songs]
    ids = sorted({rid for _, part in prepared if not isinstance(part, Match) for rid in part[2]})
    tracks = defaultdict(list)
    for start in range(0, len(ids), 500):
        chunk = ids[start : start + 500]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"SELECT rid,catalog_no,disc,track_no,album_norm FROM release_track WHERE rid IN ({marks})",
            chunk,
        ):
            tracks[row[0]].append(row[1:])
    return [
        part if isinstance(part, Match) else resolve(db, s, *part, tracks, album=album) for s, part in prepared
    ]


def match(db, s):
    return match_batch(db, [s])[0]


def resolve(db, s, rid, pid, bucket, artists, fallback, tracks, *, album=False):
    ranked = []
    conflicts = set()
    for candidate in bucket:
        result = score(db, s, candidate, pid, artists, tracks[candidate], fallback=bool(fallback))
        if isinstance(result, str):
            conflicts.add(result)
        else:
            scores, sparse = result
            total = max(850, sum(scores)) if sparse else sum(scores)
            ranked.append((total, candidate, scores, sparse))
    if not ranked:
        return Match(reason=",".join(sorted(conflicts)) or "missing")
    ranked.sort(reverse=True)
    total, chosen, scores, sparse = ranked[0]
    runner = ranked[1][0] if len(ranked) > 1 else 0
    if fallback:
        confidence = 850 if scores[0] >= 270 and edges(db, chosen, 850)[0] else 0
    elif rid and (scores[0] >= 270 or scores[1] >= 230):
        confidence = 980
    elif qualifies(scores, runner):
        confidence = total
    elif sparse and total - runner >= 120:
        # 只有胜出者才可用经过冲突、deny 和 pin 裁决的作品边佐证，单独署名不足。
        confidence = max(880, total) if edges(db, chosen, total)[0] else 0
    else:
        confidence = 0
    works, credits = edges(db, chosen, confidence) if confidence or rid else ((), ())
    if not works and not credits:
        # E1 在空投影时会丢弃已选 RID；若该 RID 存在 deny 规则或已有冲突作品边，
        # 显式标成 recording-rule，防止后续专辑继承把刚被拒掉的边又加回来
        if album and db.execute(
            "SELECT 1 FROM override_rule WHERE selector=? UNION ALL "
            "SELECT 1 FROM work_recording WHERE rid=? LIMIT 1", (chosen, chosen)
        ).fetchone():
            return Match(scores=scores, reason="recording-rule")
        return Match(
            scores=scores,
            reason="review"
            if not confidence and (700 <= total < 850 or total - runner < 120)
            else "unconfirmed",
        )
    return Match(chosen, scores, confidence, "accepted", works, credits)
