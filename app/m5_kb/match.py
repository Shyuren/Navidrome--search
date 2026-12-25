"""高置信度录音解析器：先在公开知识库中确认唯一录音（RID），再决定挂哪些作品或词曲作者边。

匹配门槛极严（标题/歌手/发行三项各有保底分、总分>=850 且领先第二名>=120，且版本标签与
时长必须吻合），宁可不绑也绝不把普通同名曲误绑到某部动漫/电影主题曲。
"""

import re
from collections import defaultdict
from dataclasses import dataclass

from .normalize import norm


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


def candidates(db, s, rid, pid):
    """按目录编号（catalog_no+disc+track）或“标题 + 歌手/专辑”召回至多 64 个候选 RID，超限则先收窄再溢出拒绝。"""
    if rid:
        return [rid]
    title, artist, album = map(norm, (s.title, s.artist, s.album))
    catalog = norm(s.catalog)
    cat = "SELECT rid FROM release_track WHERE catalog_no=? AND disc=? AND track_no=?"
    cat_args = (catalog, s.disc, s.track)
    by_catalog = catalog and s.disc and s.track
    title_sql = "SELECT entity_id FROM alias WHERE kind='recording' AND form IN ('norm','hans','hant','pinyin','hepburn') AND norm=?"
    by_album = "SELECT rid FROM release_track WHERE album_norm=?"
    by_artist = (
        "SELECT rid FROM performer WHERE pid=?"
        if pid
        else """SELECT rid FROM performer JOIN alias ON pid=entity_id
        WHERE kind='person' AND form IN ('norm','hans','hant','pinyin','hepburn') AND norm=?"""
    )

    def query(sql, args):
        return [
            row[0] for row in db.execute("SELECT DISTINCT rid FROM (" + sql + ") LIMIT 65", args)
        ]

    paths = []
    args = []
    if by_catalog:
        paths.append(cat)
        args.extend(cat_args)
    if title and (pid or artist or album):
        paths.append(
            f"SELECT entity_id AS rid FROM ({title_sql}) WHERE entity_id IN ({by_artist}) OR entity_id IN ({by_album})"
        )
        args.extend((title, pid or artist, album))
    if not paths:
        return []
    found = query(" UNION ALL ".join(paths), args)
    if len(found) > 64:
        if by_catalog:
            found = query(cat, cat_args)
        if len(found) > 64 and (artist or pid) and album and title:
            sql = f"SELECT entity_id AS rid FROM ({title_sql}) WHERE entity_id IN ({by_artist}) AND entity_id IN ({by_album})"
            narrowed = [title, pid or artist, album]
            if by_catalog:
                sql += f" AND entity_id IN ({cat})"
                narrowed.extend(cat_args)
            found = query(sql, narrowed)
    return found


VERSION_MARKERS = {
    "live": r"\blive\b|现场|現場|ライブ|ライヴ",
    "cover": r"\bcover\b|翻唱|翻录|翻錄|カバー|カヴァー",
    "tv_size": r"\btv(?:\s*(?:size|ver(?:sion)?|edit)\b|\s*(?:サイズ|版)|\b)|テレビサイズ",
    "short": r"\bshort(?:\s*(?:ver(?:sion)?|edit|size))?\b|ショート|短版|短縮版|缩短版",
    "remix": r"\bremix\b|混音|リミックス",
    "instrumental": r"\b(?:inst(?:rumental)?|off\s*vocals?|karaoke)\b|インスト|カラオケ|オフボーカル|伴奏|纯音乐|純音樂",
}


def versions(text, version):
    title = norm(text)
    # 日文 TV size 经常紧贴拉丁歌名（如 "SongTVサイズ"），补空格后再按词边界提取版本标记
    title = re.sub(r"tv(?=サイズ)", " tv", title)
    marks = {
        name for name, pattern in VERSION_MARKERS.items() if re.search(pattern, title, re.ASCII)
    }
    version = norm(version)
    if version not in ("studio", "unknown", ""):
        for name, pattern in VERSION_MARKERS.items():
            if re.fullmatch(pattern, version, re.ASCII):
                marks.add(name)
                break
        else:
            marks.add(version.replace(" ", "_"))
    return marks


def score(db, s, rid, pid, tracks=None):
    """对单个候选录音按版本、时长、年份、标题、演唱者、发行信息打分；硬冲突直接返回冲突原因字符串。"""
    rec = db.execute("SELECT * FROM recording WHERE rid=?", (rid,)).fetchone()
    if versions(s.title, s.version) != versions(rec["title"], rec["version"]):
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
        "SELECT form,priority FROM alias WHERE entity_id=? AND norm=?", (rid, norm(s.title))
    ):
        if form in ("pinyin", "hepburn"):
            title = max(title, 120)
        elif priority <= 1:
            title = max(title, 300 if priority == 0 else 270)
    performers = {r[0] for r in db.execute("SELECT pid FROM performer WHERE rid=?", (rid,))}
    if pid and pid not in performers:
        return "artist_id"
    if s.artist and performers:
        for form, ambiguous, priority in db.execute(
            """SELECT form, ambiguous OR EXISTS (
                   SELECT 1 FROM alias AS other
                   WHERE other.kind='person' AND other.form IN ('norm','hans','hant')
                     AND other.norm=a.norm AND other.entity_id<>a.entity_id
               ), priority FROM performer JOIN alias AS a ON pid=a.entity_id
               WHERE rid=? AND a.norm=?""",
            (rid, norm(s.artist)),
        ):
            if form in ("pinyin", "hepburn"):
                artist = max(artist, 80)
            elif not ambiguous and priority <= 1:
                artist = max(artist, 230)
            else:
                artist = max(artist, 1)
        if not artist:
            return "artist"
        if artist == 1:
            artist = 0
    if pid:
        artist = 260
    album = norm(s.album)
    if re.search(r"\b(ost|op|ed|soundtrack)\b", album):
        release = 40
    if tracks is None:
        tracks = db.execute(
            "SELECT catalog_no,disc,track_no,album_norm FROM release_track WHERE rid=?", (rid,)
        )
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
    return title, artist, release, duration, year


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
    """只有已授权、未删除且非 live/翻唱/伴奏/短版等衍生版本的原版录音，才允许继承专辑级作品边。"""
    return (
        song.authorized and not song.deleted
        and song.version in ("studio", "unknown")
        and not versions(song.title, song.version)
    )


def prepare(db, s):
    if s.deleted or not s.authorized:
        return Match(reason="excluded")
    rid = identity(db, s.recording_id, "recording") if s.recording_id else None
    pid = identity(db, s.artist_id, "person") if s.artist_id else None
    if (s.recording_id and not rid) or (s.artist_id and not pid):
        return Match(reason="public_id")
    bucket = candidates(db, s, rid, pid)
    if len(bucket) > 64:
        return Match(reason="overflow")
    return rid, pid, bucket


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


def resolve(db, s, rid, pid, bucket, tracks, *, album=False):
    ranked = []
    conflicts = set()
    for candidate in bucket:
        scores = score(db, s, candidate, pid, tracks[candidate])
        if isinstance(scores, str):
            conflicts.add(scores)
        else:
            ranked.append((sum(scores), candidate, scores))
    if not ranked:
        return Match(reason=",".join(sorted(conflicts)) or "missing")
    ranked.sort(reverse=True)
    total, chosen, scores = ranked[0]
    runner = ranked[1][0] if len(ranked) > 1 else 0
    if rid and (scores[0] >= 270 or scores[1] >= 230):
        confidence = 980
    elif qualifies(scores, runner):
        confidence = total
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
