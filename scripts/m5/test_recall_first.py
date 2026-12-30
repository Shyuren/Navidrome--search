"""Offline end-to-end recall tests. Run with python -B -m unittest scripts.m5.test_recall_first."""

import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from app.m5_kb.bindings import Bindings
from app.m5_kb.build import build, open_kb
from app.m5_kb.m6_album import AlbumSeed, album_member_digest, make_member_doc, resolve_album
from app.m5_kb.m6_discovery.l2 import LocalPublicFactStore, PublicWork
from app.m5_kb.m6_discovery.recall import recall, snapshot_facts
from app.m5_kb.match import Song, _artist_names, match, title_candidates
from app.m5_kb.recording import compact_readings
from app.m5_kb.sources import anisongdb, cache
from scripts.m5 import offline_rebind_worker, rebuild_m7_kb

TV = "tmdb:tv:21732"
MOVIE = "tmdb:movie:37048"
YUNA = "mb:artist:4dbe211d-c208-41e3-9810-ab17149412e0"
CORE = "機動戦士ガンダム00"
FILM = f"劇場版 {CORE} -A wakening of the Trailblazer-"
PEOPLE = {
    159: "L'Arc~en~Ciel",
    3324: "Tommy heavenly⁶",
    4466: "THE BACK HORN",
    3412: "UVERworld",
    3041: "Chiaki Ishikawa",
    4714: "Ayumi Tsunematsu",
    4076: "Stephanie",
    55: "Another Artist",
}
TRACKS = [
    (8992, "DAYBREAK'S BELL", 159, TV, "op"),
    (9738, "Hakanaku mo Towa no Kanashi", 3412, TV, "op"),
    (8995, "Wana", 4466, TV, "ed"),
    (10216, "Qualia", 3412, MOVIE, "ed"),
    (10217, "Mou Nani mo Kowakunai, Kowaku wa Nai", 3041, MOVIE, "insert"),
    (9744, "Unlimited Sky", 3324, TV, "insert"),
    (9742, "TOMORROW", 4714, TV, "ed"),
    (8996, "Friends", 4076, TV, "ed"),
    (37796, "CHANGE", 3412, MOVIE, "insert"),
    (50, "Another Unique Ballad", 55, TV, "insert"),
    (51, "An Ambiguous Ballad", 55, TV, "op"),
    (52, "An Ambiguous Ballad", 4076, MOVIE, "ed"),
]


def fixture(root):
    rows = [
        dict(kind="work", id=TV, name=CORE, media="tv"),
        dict(kind="work", id=MOVIE, name=FILM, media="movie", parent=TV),
        dict(kind="alias", id=TV, name="Mobile Suit Gundam 00", verified=True),
        dict(kind="person", id=YUNA, name="伊藤由奈"),
        dict(kind="person", id="mb:artist:role", name="REIRA starring YUNA ITO"),
        dict(kind="edge", rid="anisongdb:recording:8992", wid=TV, relation="ed"),
    ]
    for number, name in PEOPLE.items():
        rows.append(dict(kind="person", id=f"anisongdb:artist:{number}", name=name))
    for number, title, pid, wid, relation in TRACKS:
        rid = f"anisongdb:recording:{number}"
        rows.extend(
            [
                dict(kind="recording", id=rid, name=title),
                dict(kind="performer", rid=rid, pid=f"anisongdb:artist:{pid}"),
                dict(kind="edge", rid=rid, wid=wid, relation=relation),
            ]
        )
    seed = dict(
        source="anisongdb",
        route="dump",
        id="10157",
        locale="und",
        revision="m7-r1",
        license="unspecified",
        page=1,
        pages=1,
        fields=sorted({r["kind"] for r in rows}),
    )
    key = cache.seed_key(seed)
    obj = cache.store_page(root, cache.canonical(dict(facts=rows)))
    cache.publish(
        root / "manifest.json",
        cache.canonical(dict(seeds=[seed], objects={key: obj}, inventory=cache.digest([key]))),
    )


class RecallFirst(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        fixture(cls.root)
        cls.snapshot = cls.root / "snapshot"
        build(
            cls.root, cls.snapshot, Path(__file__).with_name("curated_overrides.yaml"), strict=True
        )
        cls.db = open_kb(cls.snapshot)
        cls.addClassCleanup(cls.db.close)
        cls.local = snapshot_facts(cls.db)

    def test_recordings(self):
        for title, singer, rid, wid in [
            ("DAYBREAK'S BELL (破晓之钟)", "L'Arc〜en〜Ciel (彩虹乐队)", 8992, TV),
            ("DAYBREAK'S BELL（破晓之钟）", "L'Arc～en～Ciel", 8992, TV),
            ("DAYBREAK'S BELL - Remastered 2022", "彩虹乐队", 8992, TV),
            ("DAYBREAK'S BELL", "未收录译名", 8992, TV),
            ("儚くも永久のカナシ (短暂而永恒的悲哀)", "UVERworld (ウーバーワールド)", 9738, TV),
            ("儚くも永久のカナシ", "未收录译名", 9738, TV),
            ("罠 (wana)", "THE BACK HORN (爆轰乐团)", 8995, TV),
            ("罠", "爆轰乐团", 8995, TV),
            ("罠 (Single ver.)", "THE BACK HORN", 8995, TV),
            ("trust you", "伊藤由奈", 9743, TV),
            ("trust you (相信你)", "Yuna Ito", 9743, TV),
            ("クオリア(ALL TIME BEST ver.)", "UVERworld", 10216, MOVIE),
            ("クオリア (感质)", "UVERworld", 10216, MOVIE),
            ("kuoria", "UVERworld", 10216, MOVIE),
            (
                "もう何も怖くない、怖くはない (已经无所畏惧)",
                "石川智晶 (いしかわ ちあき)",
                10217,
                MOVIE,
            ),
            ("もう何も怖くない、怖くはない", "译名未知", 10217, MOVIE),
            ("Unlimited Sky (TV 2ndシーズン挿入歌)", "川濑智子 (かわせ ともこ)", 9744, TV),
            ("Unlimited Sky", "Tommy heavenly6", 9744, TV),
            ("TOMORROW ~第14話エンディングテーマ~", "恒松步", 9742, TV),
            ("TOMORROW", "Ayumi Tsunematsu", 9742, TV),
        ]:
            with self.subTest(title=title, singer=singer):
                result = match(self.db, Song(title, singer))
                self.assertEqual(result.rid, f"anisongdb:recording:{rid}")
                self.assertEqual([w[0] for w in result.works], [wid])

    def test_keys(self):
        self.assertIn("wana", title_candidates("罠 (wana)"))
        self.assertIn("ishikawa chiaki", _artist_names("石川智晶 (いしかわ ちあき)"))
        self.assertTrue(
            {"l arc en ciel", "彩虹乐队"} <= set(_artist_names("L'Arc〜en〜Ciel (彩虹乐队)"))
        )
        for a, b in [
            ("ou uu oo", "o u o"),
            ("ha he wo", "wa e o"),
            ("si ti tu zi hu", "shi-chi-tsu ji fu"),
        ]:
            self.assertEqual(compact_readings(a), compact_readings(b))

    def test_ambiguity_and_vetoes(self):
        for song in [
            Song("Friends", "郑秀文"),
            Song("罠", "橘麻美(排球少年)"),
            Song("TOMORROW", "岡本真夜"),
            Song("CHANGE", "Other"),
            Song("クオリア", "Other"),
            Song("kuoria", "Other"),
            Song("An Ambiguous Ballad", "Other"),
            Song("Friends", "Other (feat. Stephanie)"),
            Song("Unlimited Sky (Live)", "川濑智子"),
            Song("Unlimited Sky", "Other", version="cover"),
            Song("Unlimited Sky", "Other", artist_id="anisongdb:artist:55"),
            Song("Unlimited Sky", "Other", recording_id="mb:recording:missing"),
            Song("Unlimited Sky", "Other", authorized=False),
            Song("Unlimited Sky", "Other", deleted=True),
        ]:
            with self.subTest(song=song):
                self.assertFalse(match(self.db, song).works)
        weak = match(self.db, Song("Another Unique Ballad", "译名"))
        strong = match(self.db, Song("Another Unique Ballad", "Another Artist"))
        self.assertEqual(weak.rid, strong.rid)
        self.assertGreaterEqual(weak.confidence, 850)
        self.assertLess(weak.confidence, strong.confidence)

    def album(self, title):
        seed = AlbumSeed("source", "1", "album-id", public_title=title)
        facts, _ = recall(
            seed, local_facts=self.local, cache=None, bangumi_client=None, tmdb_client=None
        )
        return resolve_album(facts, seed, kb=self.db)

    def test_album_and_projection(self):
        for title, wid in [
            (FILM.replace("blazer", "blazor") + " Original Soundtrack", MOVIE),
            (FILM.replace("blazer", "blozor") + " OST", MOVIE),
            (CORE + " 10th ANNIVERSARY BEST", TV),
            ("Mobile Suit Gundam 00 Vocal Collection", TV),
            (CORE + " Theme Album", TV),
        ]:
            with self.subTest(title=title):
                self.assertEqual(self.album(title).wid, wid)
        for bad in [
            FILM.replace("00", "01") + " OST",
            CORE + " Best",
            CORE + " Cover Album OST",
            CORE + " Compilation OST",
            CORE + " -A completely different movie- OST",
        ]:
            self.assertIsNone(self.album(bad).wid)
        ost = CORE + " Original Soundtrack 04"
        decision = self.album(ost)
        songs = [Song(f"Prototype (TV-Size {i})", "石川智晶", ost) for i in range(1, 7)]
        songs.extend(
            [
                Song("Friends", "Other", ost),
                Song("Prototype (TV-Size 1) (Live)", "Other", ost),
                Song("Prototype", "Other", ost, version="instrumental"),
            ]
        )
        with closing(Bindings(self.root / "bindings.db", self.db)) as bindings:
            docs = [
                make_member_doc("source", "1", f"s{i}", song, album_id="album-id")
                for i, song in enumerate(songs)
            ]
            bindings.update_with_album(
                "source", [(doc, s, decision) for doc, s in zip(docs, songs)]
            )
            projections = bindings.lookup(bindings.key("source", d) for d in docs)
            for item in projections[:7]:
                self.assertEqual([w["work_id"] for w in item.works], [TV])
                self.assertFalse(item.credits)
            self.assertFalse(any(item.works for item in projections[7:]))

    def test_importer(self):
        bridge = anisongdb.wikidata.Bridge(12, names={("en", "REIRA starring YUNA ITO")})
        catalog = anisongdb.Catalog(
            {}, {4716: ["Yuna Ito"], 3412: ["UVERworld"]}, {}, {4716: bridge}
        )
        importer = anisongdb.Importer(self.db, catalog)
        self.assertEqual(importer.person(4716, []), YUNA)
        for source, local in [
            ("Qualia", "クオリア"),
            ("Hakanaku mo Towa no Kanashi", "儚くも永久のカナシ"),
        ]:
            anime = anisongdb.Anime(
                ["Work"], None, "anime", [anisongdb.Track(1, source, "op", {"performer": [3412]})]
            )
            titles = {k: [(local, {"uverworld"})] for k in anisongdb.discovery_keys(local)}
            self.assertTrue(importer.related(anime, titles))
        pages = list(rebuild_m7_kb.inherited_pages(self.db))
        self.assertEqual(len(pages), 1)
        self.assertTrue(any(row.get("id") == TV for row in pages[0][1]["facts"]))

    def test_public_spellings_and_deny(self):
        catalog = anisongdb.Catalog({}, {3412: ["UVERworld"]}, {}, {})
        importer = anisongdb.Importer(self.db, catalog)
        rows = []
        importer.add_track(
            rows,
            MOVIE,
            anisongdb.Track(10216, "Qualia", "ed", {"performer": [3412]}, ("クオリア", "くおりあ")),
        )
        names = {r["name"] for r in rows if r.get("id") == "anisongdb:recording:10216"}
        self.assertTrue({"クオリア", "くおりあ"} <= names)
        data = cache.decode(Path(__file__).with_name("curated_overrides.yaml").read_bytes())
        data["rules"].append(
            dict(
                selector="anisongdb:recording:9744",
                version="studio",
                target=TV,
                relation="insert",
                action="deny",
                reason="synthetic deny",
                citation="anisongdb:anime:10157",
            )
        )
        rules = self.root / "deny.json"
        rules.write_bytes(cache.canonical(data))
        build(self.root, self.root / "denied", rules, strict=True)
        with closing(open_kb(self.root / "denied")) as kb:
            for singer in ("Other", "Tommy heavenly6"):
                self.assertFalse(match(kb, Song("Unlimited Sky", singer)).works)

    def test_ambiguous_subtitles(self):
        local = LocalPublicFactStore(
            [
                PublicWork(
                    names=(FILM.replace("blazer", word),), media="movie", public_ids={"tmdb": key}
                )
                for word, key in [("blazer", "1"), ("blazar", "2")]
            ]
        )
        seed = AlbumSeed(
            "source", "1", "album-id", public_title=FILM.replace("blazer", "blazor") + " OST"
        )
        facts, _ = recall(
            seed, local_facts=local, cache=None, bangumi_client=None, tmdb_client=None
        )
        self.assertEqual(facts.reason, "ambiguous")

    def test_worker_local_album(self):
        title = CORE + " Original Soundtrack 04"
        song = Song("Prototype (TV-Size 4)", "石川智晶", title)
        doc = make_member_doc("source", "1", "song", song, album_id="album-id")
        members = [dict(library="1", song_id="song", song=vars(song), doc=doc)]
        digest = album_member_digest(members)
        seed = AlbumSeed("source", "1", "album-id", public_title=title, member_digest=digest)
        task = dict(
            kind="album",
            library="1",
            task_id="task",
            seed=vars(seed),
            members=members,
            member_digest=digest,
            album_policy_version="v4",
            fact_version="v1",
        )
        envelope = dict(self.db.execute("SELECT * FROM meta"), source_instance="source")
        with tempfile.TemporaryDirectory() as tmp:
            result = offline_rebind_worker.bind(Path(tmp), self.snapshot, envelope, [task], None)
            self.assertEqual(result[0]["status"], "matched")
            with closing(Bindings(Path(tmp) / "bindings.db", self.db, readonly=True)) as bindings:
                self.assertEqual(bindings.work_refs_for_doc("source", doc)[0]["work_id"], TV)


if __name__ == "__main__":
    unittest.main()
