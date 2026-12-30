use super::*;
use search_runtime::{
    isolation::{Identity, State},
    search_sidecar::wire::{Edge, Key, Version},
};
use serde_json::{json, Value};
fn member(kind: Kind, id: &str, name: &str) -> Member {
    let doc = Doc {
        key: Key {
            kind,
            id: id.into(),
        },
        library: "1".into(),
        instance: id.into(),
        name: name.into(),
        aliases: vec![],
        genres: vec![],
        year: None,
        duration_ms: None,
        version: Version::Unknown,
        mbid: None,
        isrc: None,
        edges: vec![],
        works: vec![],
        credits: vec![],
        embedding_ref: None,
    };
    Member {
        identity: Identity::of(&doc),
        state: State::V,
        manual: false,
        source_edges: vec![],
        public: Some(doc),
        updated_at: 1,
    }
}
fn fixture(
    n: usize,
    title: impl Fn(usize) -> String,
    artist: impl Fn(usize) -> String,
    count: u64,
) -> AlbumIndex {
    fixture_with_counts(n, title, artist, |_| count)
}
fn fixture_with_counts(
    n: usize,
    title: impl Fn(usize) -> String,
    artist: impl Fn(usize) -> String,
    song_count: impl Fn(usize) -> u64,
) -> AlbumIndex {
    let mut rows = vec![];
    let mut hints = Hints::default();
    for i in 0..n {
        let id = format!("a{i:02}");
        let mut row = member(Kind::Album, &id, &title(i));
        row.public.as_mut().unwrap().year = Some(1990 + i as u64);
        rows.push(row);
        let count = song_count(i);
        hints.observe(
            &id,
            "1",
            1,
            &json!({"albumArtist":artist(i),"songCount":count,"duration":count*60}),
        );
    }
    Builder::new(&rows, &hints).finish()
}
#[test]
fn same_artist_across_years_and_unicode() {
    for (n, title, artist) in [
        (18, "精选集", "容祖儿"),
        (19, "精选", "Twins"),
        (10, "新歌+精选", "庄心妍"),
    ] {
        let index = fixture(n, |_| title.into(), |_| artist.into(), 5);
        let g = index.get("a00").unwrap();
        assert_eq!(g.member_ids.len(), n);
        assert_eq!(g.total_songs, n as u64 * 5);
        assert_eq!(g.total_duration, n as u64 * 300);
    }
    let index = fixture(
        9,
        |i| {
            [
                "ＨＥＡＶＥＮ - Single",
                "Heaven   - single",
                "HEAVEN - SINGLE",
            ][i % 3]
                .into()
        },
        |i| ["Straße", "STRASSE"][i % 2].into(),
        1,
    );
    assert_eq!(index.get("a01").unwrap().member_ids.len(), 9);
}
#[test]
fn featured_and_character_credits() {
    let idx = fixture(
        32,
        |_| "Tha Blue Carpet Treatment".into(),
        |i| format!("Snoop Dogg feat. {i}"),
        2,
    );
    assert_eq!(idx.get("a15").unwrap().member_ids.len(), 32);
    let idx = fixture(
        12,
        |_| "MEGARE! (M@STER VERSION) [ORT]".into(),
        |i| format!("役{i} (CV:声優{i})"),
        1,
    );
    assert_eq!(idx.get("a05").unwrap().member_ids.len(), 12);
}
#[test]
fn disc_suffix_and_volumes() {
    for suffix in ["[Disc 1]", "(Disc 1)", "Disc 1", "[CD1]", "(CD 1)", "CD 1"] {
        assert_eq!(disc(&format!("Box {suffix}")), Some(("Box", 1)))
    }
    let idx = fixture(
        20,
        |i| format!("仮面ライダー電王 超·CD-BOX [Disc {}]", i + 1),
        |i| {
            if i == 0 {
                "Various Artists"
            } else {
                "作曲家"
            }
            .into()
        },
        8,
    );
    let g = idx.get("a19").unwrap();
    assert_eq!(g.member_ids.len(), 20);
    assert_eq!(g.discs["a19"], 20);
    assert_eq!(g.display_name, "仮面ライダー電王 超·CD-BOX");
    assert!(fixture(2, |i| format!("Box Vol. {i}"), |_| "A".into(), 1).is_empty());
    assert!(fixture(2, |i| format!("Box [CD{}]", i + 1), |i| i.to_string(), 1).is_empty());
}
#[test]
fn den_ou_box_merges_all_nineteen_discs_across_five_credits() {
    // Disc 1 has two Various Artists entries.
    let index = fixture_with_counts(
        20,
        |i| format!("仮面ライダー電王 超·CD-BOX [Disc {}]", i.max(1)),
        |i| {
            match i {
                0..=9 => "Various Artists",
                10..=15 => "佐橋俊彦",
                16..=17 => "鈴村健一",
                18 => "関俊彦",
                _ => "遊佐浩二",
            }
            .into()
        },
        |i| 7 + i.max(1) as u64 - 1,
    );
    let group = index.get("a00").unwrap();
    assert_eq!(group.member_ids.len(), 20);
    assert_eq!(group.display_name, "仮面ライダー電王 超·CD-BOX");
    assert_eq!(group.total_songs, 311);
    for i in 0..20 {
        let id = format!("a{i:02}");
        assert!(Arc::ptr_eq(group, index.get(&id).unwrap()));
        assert_eq!(group.discs[&id], i.max(1));
    }
}
#[test]
fn generic_discs_with_distinct_artists_stay_separate() {
    for title in ["Greatest Hits", "Best", "Love", "OST"] {
        let index = fixture(
            2,
            |i| format!("{title} [Disc {}]", i + 1),
            |i| ["Artist A", "Artist B"][i].into(),
            8,
        );
        assert!(index.is_empty(), "{title}");
    }
}
#[test]
fn generic_title_variants_cannot_bridge_numbered_discs() {
    let merged: Vec<_> = [
        "Greatest Hits!",
        "The Greatest Hits",
        "Best Hits",
        "The Best Collection",
        "Love Songs!",
        "The Very Best of Hits",
        "My All-Time Greatest Love Songs",
        "A Complete Singles Collection",
        "An Ultimate Anthology",
        "Golden / Super Top_Hits?",
        "~Essential: Ballads~",
        "Essential Singles",
        "  The   Essentials / Demos ",
        "Original Soundtrack + Live",
        "O.S.T.",
        "新歌+精选",
        "新曲・精選",
        "原声大碟！",
        "ベスト・アルバム",
    ]
    .into_iter()
    .filter(|title| {
        assert!(is_generic_title(&norm(title)), "{title}");
        !fixture(
            2,
            |i| format!("{title} [Disc {}]", i + 1),
            |i| ["Artist A", "Artist B"][i].into(),
            8,
        )
        .is_empty()
    })
    .collect();
    assert!(merged.is_empty(), "merged across artists: {merged:?}");
}
#[test]
fn generic_guard_preserves_exact_artist_groups_and_specific_titles() {
    let index = fixture(
        4,
        |i| format!("The Best Collection [CD{}]", i + 1),
        |i| ["Alpha & Echo", "Beta & Echo"][i / 2].into(),
        8,
    );
    assert_eq!(index.get("a00").unwrap().member_ids, ["a00", "a01"]);
    assert_eq!(index.get("a02").unwrap().member_ids, ["a02", "a03"]);
    let unknown = fixture(
        2,
        |i| format!("Best Hits [CD{}]", i + 1),
        |_| String::new(),
        8,
    );
    assert!(unknown.is_empty());
    for title in [
        "All Delicious Collection",
        "City Lights 3CD Box Set",
        "Alive",
    ] {
        let index = fixture(
            2,
            |i| format!("{title} [CD{}]", i + 1),
            |i| ["Various Artists", "Artist B"][i].into(),
            8,
        );
        assert_eq!(index.get("a00").unwrap().member_ids.len(), 2, "{title}");
    }
}
#[test]
fn packaging_and_editions_cannot_turn_generic_titles_into_box_sets() {
    let merged: Vec<_> = [
        "CD Box Set Greatest Hits",
        "Greatest Hits Complete Box Set",
        "Greatest Hits - Deluxe Edition CD-BOX",
        "Complete Box Set",
        "CD-BOX [Limited Edition] Vol. IV",
        "Volume 2 - The Best - Special Edition Box Set",
        "Greatest Hits 25th Anniversary Edition CD-BOX",
    ]
    .into_iter()
    .filter(|title| {
        !fixture(
            3,
            |i| format!("{title} [Disc {}]", i + 1),
            |i| format!("Artist {i}"),
            8,
        )
        .is_empty()
    })
    .collect();
    assert!(merged.is_empty(), "merged across artists: {merged:?}");
}
#[test]
fn every_box_marker_is_removed_from_the_generic_core() {
    for package in ["cd-box", "box-set", "complete-box"] {
        for title in [
            package.to_owned(),
            format!("{package} remastered greatest hits"),
            format!("love songs (deluxe edition) {package}"),
            format!("pt. iii original soundtrack {package} standard edition"),
        ] {
            assert!(is_generic_title(&title), "{title}");
        }
        assert!(!is_generic_title(&format!("city lights {package}")));
    }
    for word in ["box", "set", "disc", "cd", "edition", "complete"] {
        assert!(is_generic_title(word));
    }
}
#[test]
fn disc_pack_numbers_require_leading_digits_and_a_known_suffix() {
    for word in [
        "3", "1st", "2nd", "3rd", "25th", "80s", "1990s", "2cd", "3cd", "2disc",
    ] {
        assert!(disc_pack_number(word), "{word}");
    }
    for word in ["", "s", "th", "cd", "disc", "cd3", "3cd2", "2pac", "u2"] {
        assert!(!disc_pack_number(word), "{word}");
    }
}
#[test]
fn generic_words_split_digits_and_scripts_without_losing_pack_suffixes() {
    assert_eq!(
        words("日本盤greatest hits3cd日版").collect::<Vec<_>>(),
        ["日本盤", "greatest", "hits", "3", "cd", "日版"]
    );
    for title in [
        "ost 25th anniversary",
        "collection 80s",
        "原声带3cd box set",
    ] {
        assert!(is_generic_title(title), "{title}");
    }
    for title in ["myanthology", "anthologyworks", "city lights 3cd"] {
        assert!(!is_generic_title(title), "{title}");
    }
}
#[test]
fn attached_generic_roots_and_soundtracks_block_a_four_song_compilation_disc() {
    for title in [
        "Greatest Hits3CD",
        "Greatest Hits2",
        "Best Of2",
        "The Best2",
        "Greatest Hits日本盤",
        "日本盤Greatest Hits",
        "Greatest Hits日版",
        "Original Motion Picture Soundtrack",
        "Original Game Soundtrack",
        "Motion Picture Soundtrack",
        "Game Soundtrack",
        "Anthology Japan Edition",
    ] {
        assert!(hard_generic_root(&norm(title)), "{title}");
        let index = fixture_with_counts(
            3,
            |i| format!("{title} [Disc {}]", i + 1),
            |i| ["Artist A", "Artist B", "Various Artists"][i].into(),
            |i| [8, 8, 4][i],
        );
        assert!(index.is_empty(), "{title}");
    }
}
#[test]
fn generic_editions_stay_separate_even_with_compilation_evidence() {
    for title in [
        "Greatest Hits (Remastered)",
        "Greatest Hits (Deluxe Edition)",
        "Greatest Hits: The Collection",
        "Greatest Hits Vol. 1",
        "Love Songs [2020] Volume II",
        "The Best (25th Anniversary Edition) Pt. IV",
        "Best of the Hits & Singles and Ballads Part 3 [Stereo]",
        "Collection: Midnight in Tokyo",
        "Greatest Hits CD-BOX",
        "CD-BOX Greatest Hits (Expanded)",
        "Love Songs [Special Edition] CD Box Set",
        "O:S:T [Reissue]",
    ] {
        for artist in ["Artist A", "Various Artists"] {
            let index = fixture(
                2,
                |i| format!("{title} [Disc {}]", i + 1),
                |i| [artist, "Artist B"][i].into(),
                8,
            );
            assert!(index.is_empty(), "{title} / {artist}");
        }
    }
}
#[test]
fn cross_artist_generic_compilation_roots_are_hard_blocked() {
    let titles = [
        // P0-1
        "Greatest Hits 3 CD Box Set",
        "Greatest Hits 3CD Box Set",
        "精选集 3CD Box Set",
        // P0-2
        "Greatest Hits II CD-BOX",
        "Greatest Hits Vol. 1 & 2 CD-BOX",
        "Greatest Hits (Disc 1 of 3) CD-BOX",
        // P0-3
        "Greatest Hits Digitally Remastered CD-BOX",
        "Greatest Hits 25 Years CD-BOX",
        "Greatest Hits 80s CD-BOX",
        "Greatest Hits (Japan) CD-BOX",
        "Greatest Hits Bonus Tracks CD-BOX",
        "Greatest Hits The Platinum Collection CD-BOX",
        // P0-4
        "Best Album CD-BOX",
        "Greatest Hits (2CD)",
        "Greatest Hits II",
        "The Best 3 CD Box Set",
        "Best Of 3CD Box Set",
        "Anthology 3CD Box Set",
        "原声带 3CD Box Set",
        "3CD Box Set",
        "Japan Edition (Greatest Hits) CD-BOX",
        "Japan Edition [精选集] CD-BOX",
        "Japan Edition (ベスト) CD-BOX",
        "Japan Edition Greatest (Remastered) Hits CD-BOX",
        "The Best Japan Edition CD-BOX",
        "The Best of Tokyo",
        "Best Of Tokyo CD-BOX",
    ];
    for title in titles {
        assert!(is_generic_title(&norm(title)), "{title}");
        for third in ["Artist C", "Various Artists"] {
            let index = fixture(
                3,
                |i| format!("{title} [Disc {}]", i + 1),
                |i| ["Artist A", "Artist B", third][i].into(),
                8,
            );
            assert!(index.is_empty(), "{title} / {third}");
        }
    }
    // Exact same album_artist still merges generic titles unchanged.
    let index = fixture(
        18,
        |_| "All Delicious Collection".into(),
        |_| "容祖儿".into(),
        5,
    );
    assert_eq!(index.get("a00").unwrap().member_ids.len(), 18);
    let index = fixture(
        18,
        |i| format!("Greatest Hits II CD-BOX [Disc {}]", i + 1),
        |_| "容祖儿".into(),
        8,
    );
    assert_eq!(index.get("a00").unwrap().member_ids.len(), 18);
}

#[test]
fn various_artists_fragment_cannot_anchor_complete_albums() {
    for anchor in ["Various Artists", "V.A.", "群星", "オムニバス"] {
        let build = |va| {
            fixture_with_counts(
                3,
                |i| format!("City Lights [CD{}]", i + 1),
                |i| match i {
                    0 => "Artist A".into(),
                    1 => "Artist B".into(),
                    _ => anchor.into(),
                },
                move |i| [8, 8, va][i],
            )
        };
        for va in 1..=3 {
            let index = build(va);
            assert!(index.is_empty(), "{anchor} / {va} songs");
        }
        let complete = build(4);
        assert_eq!(
            complete.get("a00").unwrap().member_ids.len(),
            3,
            "{anchor} / 4 songs"
        );
    }
    // The named Greatest Hits (2CD) / Greatest Hits II anchors must not let a
    // one-song Various Artists fragment bridge two complete albums either.
    for title in ["Greatest Hits (2CD)", "Greatest Hits II"] {
        let index = fixture_with_counts(
            3,
            |i| format!("{title} [Disc {}]", i + 1),
            |i| match i {
                0 => "Artist A".into(),
                1 => "Artist B".into(),
                _ => "Various Artists".into(),
            },
            |i| [8, 8, 1][i],
        );
        assert!(index.is_empty(), "{title}");
    }
}

#[test]
fn unrelated_credits_need_a_substantial_compilation_disc_even_in_a_box() {
    for title in [
        "All Delicious Collection",
        "The Best of Tokyo",
        "Alive",
        "City Lights",
        "City Lights (Remastered)",
        "City Lights (Deluxe Edition)",
        "City Lights Vol. 1",
        "City Lights CD-BOX",
    ] {
        let index = fixture(
            2,
            |i| format!("{title} [Disc {}]", i + 1),
            |i| ["Artist A", "Artist B"][i].into(),
            8,
        );
        assert!(index.is_empty(), "{title}");
    }
    let fragment = fixture_with_counts(
        3,
        |i| {
            [
                "City Lights [CD1]",
                "City Lights (Disc 1)",
                "City Lights [CD2]",
            ][i]
                .into()
        },
        |i| ["A", "B", "C"][i].into(),
        |i| [4, 3, 8][i],
    );
    assert!(fragment.is_empty());
    for anchor in ["Various Artists", "V.A.", "群星", "オムニバス"] {
        let index = fixture(
            2,
            |i| format!("City Lights [Disc {}]", i + 1),
            |i| [anchor, "Artist B"][i].into(),
            8,
        );
        assert_eq!(index.get("a00").unwrap().member_ids.len(), 2, "{anchor}");
    }
    for marker in ["CD-BOX", "CD Box", "Box Set", "Complete Box"] {
        let build = |numbers: [u32; 3]| {
            fixture_with_counts(
                3,
                |i| format!("City Lights {marker} [Disc {}]", numbers[i]),
                |i| format!("Artist {i}"),
                |i| [8, 2, 8][i],
            )
        };
        assert!(build([1, 1, 2]).is_empty(), "{marker}");
        assert!(build([1, 2, 3]).is_empty(), "{marker}");
        for third in ["Artist C", "Various", "VA", "V.A"] {
            let index = fixture(
                3,
                |i| format!("City Lights {marker} [Disc {}]", i + 1),
                |i| ["Artist A", "Artist B", third][i].into(),
                8,
            );
            assert!(index.is_empty(), "{marker} / {third}");
        }
    }
    for title in ["City Lights", "Music Box Settings", "Greatest Hits CD-BOX"] {
        assert!(
            fixture(
                3,
                |i| format!("{title} [Disc {}]", i + 1),
                |i| format!("Artist {i}"),
                8
            )
            .is_empty(),
            "{title}"
        );
    }
}
#[test]
fn compilation_anchor_requires_numbered_members_and_stays_with_its_release() {
    let mut rows = ["City Lights [CD1]", "City Lights [CD2]", "City Lights"]
        .map(|title| member(Kind::Album, title, title));
    let mut hints = Hints::default();
    for (row, artist) in rows.iter().zip(["Alpha", "Beta", "Various Artists"]) {
        hints.observe(
            &row.identity.id,
            "1",
            1,
            &json!({"albumArtist":artist,"songCount":8}),
        );
    }
    assert!(Builder::new(&rows, &hints).finish().is_empty());
    rows[2].public.as_mut().unwrap().name = "City Lights [CD3]".into();
    assert_eq!(Builder::new(&rows, &hints).finish().by_id.len(), 3);
    for (row, mbid) in rows.iter_mut().zip(["one", "one", "two"]) {
        row.public.as_mut().unwrap().mbid = Some(mbid.into());
    }
    assert!(Builder::new(&rows, &hints).finish().is_empty());
}
#[test]
fn fourze_box_unites_six_distinct_credits_only_with_a_compilation_disc() {
    let title = "KAMEN RIDER FOURZE CD-BOX";
    let build = |first: &str, count| {
        fixture_with_counts(
            6,
            |i| format!("{title} [Disc {}]", i + 1),
            |i| {
                if i == 0 {
                    first.into()
                } else {
                    format!("Artist {i}")
                }
            },
            |i| if i == 0 { count } else { 8 },
        )
    };
    assert!(build("Artist 0", 8).is_empty());
    for count in 0..=3 {
        assert!(
            build("Various Artists", count).is_empty(),
            "{count} VA songs"
        );
    }
    let index = build("Various Artists", 8);
    let group = index.get("a00").unwrap();
    assert_eq!(group.display_name, title);
    assert_eq!(group.member_ids.len(), 6);
    assert_eq!(group.total_songs, 48);
    for i in 0..6 {
        let id = format!("a{i:02}");
        assert!(Arc::ptr_eq(group, index.get(&id).unwrap()));
        assert_eq!(group.discs[&id], i + 1);
    }
}
#[test]
fn a_second_disc_cannot_bridge_conflicting_full_albums_on_disc_one() {
    let index = fixture(
        3,
        |i| {
            [
                "City Lights [CD1]",
                "City Lights [CD1]",
                "City Lights [CD2]",
            ][i]
                .into()
        },
        |i| ["A", "B", "C"][i].into(),
        8,
    );
    assert!(index.is_empty());
}
#[test]
fn explicit_box_accepts_a_fragment_but_not_another_full_album() {
    let build = |count| {
        fixture_with_counts(
            3,
            |i| {
                [
                    "City Lights [CD1]",
                    "City Lights (Disc 1)",
                    "City Lights [CD2]",
                ][i]
                    .into()
            },
            |i| ["A", "B", "Various Artists"][i].into(),
            |i| [4, count, 8][i],
        )
    };
    assert_eq!(build(3).get("a01").unwrap().member_ids.len(), 3);
    assert!(build(4).is_empty());
}
#[test]
fn compatible_credits_on_distinct_discs_need_no_compilation_anchor() {
    let index = fixture(
        3,
        |i| format!("City Lights CD-BOX [CD{}]", i + 1),
        |i| format!("Artist {i} & Echo"),
        8,
    );
    assert_eq!(index.get("a00").unwrap().member_ids.len(), 3);
}
#[test]
fn complete_albums_with_shared_secondary_credit_stay_separate() {
    let index = fixture(
        2,
        |_| "City Lights".into(),
        |i| ["Alpha & Echo", "Beta & Echo"][i].into(),
        8,
    );
    assert!(index.is_empty());
}
#[test]
fn complete_albums_with_equal_disc_numbers_stay_separate() {
    let index = fixture(
        2,
        |_| "City Lights [CD1]".into(),
        |i| ["Alpha & Echo", "Beta & Echo"][i].into(),
        8,
    );
    assert!(index.is_empty());
}
#[test]
fn complete_albums_with_one_disc_number_stay_separate() {
    let index = fixture(
        2,
        |i| ["City Lights [CD1]", "City Lights"][i].into(),
        |i| ["Alpha & Echo", "Beta & Echo"][i].into(),
        8,
    );
    assert!(index.is_empty());
}
#[test]
fn unrelated_disc_marker_cannot_bridge_complete_albums() {
    let index = fixture(
        3,
        |i| ["City Lights", "City Lights", "City Lights [CD1]"][i].into(),
        |i| ["Alpha & Echo", "Beta & Echo", "Various Artists"][i].into(),
        4,
    );
    assert!(index.is_empty());
}
#[test]
fn generic_and_complete_titles_never_bridge() {
    for title in ["Greatest Hits", "Love", "Best", "OST", "精选"] {
        assert!(fixture(25, |_| title.into(), |i| format!("artist {i}"), 1).is_empty());
    }
    assert!(fixture(2, |_| "City Lights".into(), |i| i.to_string(), 4).is_empty());
    assert!(fixture(65, |_| "City Lights".into(), |_| "one".into(), 1).is_empty());
}
#[test]
fn mbids_and_libraries_are_hard_boundaries() {
    let mut rows = ["a", "b", "c"].map(|id| member(Kind::Album, id, "City Lights"));
    for (row, mbid) in rows.iter_mut().zip(["first", "second", ""]) {
        row.public.as_mut().unwrap().mbid = Some(mbid.into())
    }
    assert!(Builder::new(&rows, &Hints::default()).finish().is_empty());
    rows[1].public.as_mut().unwrap().library = "2".into();
    assert!(Builder::new(&rows[..2], &Hints::default())
        .finish()
        .is_empty());
}
fn discs() -> AlbumIndex {
    let rows = [
        member(Kind::Album, "main", "Box [Disc 2]"),
        member(Kind::Album, "part", "Box (CD 1)"),
    ];
    let mut hints = Hints::default();
    hints.observe(
        "main",
        "1",
        1,
        &json!({"albumArtist":"Band","coverArt":"art-main","songCount":2,"duration":120}),
    );
    hints.observe(
        "part",
        "1",
        1,
        &json!({"albumArtist":"Band","songCount":3,"duration":180}),
    );
    Builder::new(&rows, &hints).finish()
}
#[test]
fn representative_and_checkpoint_edges() {
    let index = discs();
    let g = index.get("part").unwrap();
    assert_eq!(g.representative_id, "main");
    assert!(Arc::ptr_eq(g, index.get("main").unwrap()));
    let mut rows = vec![
        member(Kind::Album, "a", "Box"),
        member(Kind::Album, "b", "Box"),
        member(Kind::Artist, "p", "Band"),
    ];
    let edge = |kind, id: &str, role| Edge {
        to: Key {
            kind,
            id: id.into(),
        },
        role,
        relation: id.into(),
    };
    for row in &mut rows[..2] {
        row.public
            .as_mut()
            .unwrap()
            .edges
            .push(edge(Kind::Artist, "p", EdgeRole::AlbumArtist))
    }
    let mut builder = Builder::new(&rows, &Hints::default());
    for id in ["a", "b", "b"] {
        let mut song = member(Kind::Song, "track", "Track").public.unwrap();
        song.duration_ms = Some(60000);
        song.edges.push(edge(Kind::Album, id, EdgeRole::Album));
        builder.count(&song);
    }
    let index = builder.finish();
    let g = index.get("a").unwrap();
    assert_eq!(g.representative_id, "b");
    assert_eq!(g.display_artist, "Band");
    assert_eq!(g.total_duration, 180);
}
#[test]
#[ignore = "release scale measurement"]
fn album_scale() {
    let rows = (0..72973)
        .map(|i| {
            member(
                Kind::Album,
                &format!("album-{i:08}"),
                &format!("仮面ライダー電王 超·CD-BOX {}", i % 71000),
            )
        })
        .collect::<Vec<_>>();
    let mut song = member(Kind::Song, "s", "T").public.unwrap();
    song.edges.push(Edge {
        role: EdgeRole::Album,
        to: rows[0].public.as_ref().unwrap().key.clone(),
        relation: "album".into(),
    });
    let start = std::time::Instant::now();
    let mut builder = Builder::new(&rows, &Hints::default());
    for i in 0..458000 {
        song.edges[0]
            .to
            .id
            .clone_from(&rows[i % rows.len()].identity.id);
        builder.count(&song)
    }
    let index = builder.finish();
    eprintln!("album index {:?}", start.elapsed());
    assert_eq!(index.by_id.len(), 3946);
}
use crate::{
    config::Config,
    http::{managed_router, Control, Forward},
};
use axum::{
    body::{to_bytes, Body},
    extract::{ConnectInfo, Request},
    http::StatusCode,
    response::{IntoResponse, Response},
    Router,
};
use hyper::service::Service;
use hyper_util::service::TowerToHyperService;
use std::{
    net::SocketAddr,
    sync::atomic::{AtomicUsize, Ordering},
};
struct Active(Arc<AlbumIndex>);
impl Control for Active {
    type Lease = ();
    fn albums(&self) -> Option<Arc<AlbumIndex>> {
        Some(self.0.clone())
    }
    fn acquire(&self) -> Option<()> {
        Some(())
    }
    async fn commit(&self, _: ()) -> bool {
        true
    }
}
struct Mock {
    app: Router,
    task: tokio::task::JoinHandle<()>,
    calls: Arc<AtomicUsize>,
}
impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort()
    }
}
async fn origin(req: Request) -> Response {
    if req.headers().contains_key("x-sonara-internal-token") {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let path = req.uri().path().trim_end_matches(".view").to_owned();
    let auth = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let mut q = form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
        .into_owned()
        .collect::<HashMap<_, _>>();
    q.extend(form_urlencoded::parse(&to_bytes(req.into_body(), 65536).await.unwrap()).into_owned());
    let xml = q.get("f").is_some_and(|v| v == "xml");
    let id = q
        .get("id")
        .or_else(|| q.get("album_id"))
        .map_or_else(|| path.rsplit('/').next().unwrap(), String::as_str);
    if id == "solo" {
        return "  unmodified body  ".into_response();
    }
    if q.contains_key("fail") && id == "part" {
        return StatusCode::BAD_GATEWAY.into_response();
    }
    if q.contains_key("fail_all") {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let tracks = if id == "main" {
        json!([{"id":"s3","track":1,"title":"Finale","artist":"B","duration":80},{"id":"copy","track":2,"title":"ＯＰ","artist":"A","duration":62},{"id":"s1","track":3,"title":"Other","duration":99}])
    } else {
        json!([{"id":"s2","track":2,"title":"B","duration":70},{"id":"s1","track":1,"title":"op","artist":"a","duration":60}])
    };
    let rows = json!([{"id":"part","name":"Box (CD 1)"},{"id":"solo","name":"unrelated"},{"id":"main","name":"Box [Disc 2]"}]);
    if path.starts_with("/api/") {
        if auth != "Bearer user" {
            return StatusCode::FORBIDDEN.into_response();
        }
        return match path.as_str() {
            "/api/song" => tracks.to_string(),
            "/api/album" => rows.to_string(),
            _ => json!({"id":id,"name":"Box","year":2001}).to_string(),
        }
        .into_response();
    }
    if q.get("u").map(String::as_str) != Some("web") {
        return StatusCode::FORBIDDEN.into_response();
    }
    let key = match path.as_str() {
        "/rest/search3" => "searchResult3",
        "/rest/search2" => "searchResult2",
        "/rest/getAlbumList2" => "albumList2",
        "/rest/getAlbumList" => "albumList",
        _ => "album",
    };
    if xml {
        let body = if key == "album" {
            let mut s = format!(r#"<album id="{id}" name="Box">"#);
            for row in tracks.as_array().unwrap() {
                s.push_str(&format!(
                    r#"<song id={} title={} artist="{}" duration="{}" track="{}"/>"#,
                    row["id"],
                    row["title"],
                    row["artist"].as_str().unwrap_or_default(),
                    row["duration"],
                    row["track"]
                ))
            }
            s + "</album>"
        } else {
            format!(r#"<{key}><album id="part"/><album id="main"/></{key}>"#)
        };
        return format!(
            r#"<subsonic-response status="ok" version="1.16.1">{body}</subsonic-response>"#
        )
        .into_response();
    }
    let data = if key == "album" {
        json!({"id":id,"year":2001,"song":tracks,"musicBrainzId":if q.contains_key("distinct"){id}else{""}})
    } else {
        json!({"album":rows})
    };
    json!({"subsonic-response":{"status":"ok",(key):data}})
        .to_string()
        .into_response()
}
impl Mock {
    async fn new(gate: bool, token: Option<&str>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let cfg = Config {
            upstream: format!("http://{}", listener.local_addr().unwrap())
                .parse()
                .unwrap(),
            allowlist_path: gate.then(|| "/nonexistent/sonara-test-deny".into()),
            internal_web_token: token.map(str::to_owned),
            ..Default::default()
        };
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new().fallback(move |req: Request| {
                    count.fetch_add(1, Ordering::SeqCst);
                    origin(req)
                }),
            )
            .await
            .unwrap()
        });
        Self {
            app: managed_router(cfg, Forward, Active(Arc::new(discs()))).unwrap(),
            task,
            calls,
        }
    }
    async fn call(&self, request: Request) -> (u16, String) {
        let response = TowerToHyperService::new(self.app.clone())
            .call(request)
            .await
            .unwrap();
        (
            response.status().as_u16(),
            String::from_utf8(
                to_bytes(response.into_body(), 1 << 20)
                    .await
                    .unwrap()
                    .to_vec(),
            )
            .unwrap(),
        )
    }
    async fn get(&self, path: &str) -> String {
        let (code, body) = self
            .call(
                Request::get(path)
                    .header("authorization", "Bearer user")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        assert_eq!(code, 200, "{path} {body}");
        body
    }
}
fn json_body(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap()
}
#[tokio::test]
async fn search_and_browse_preserve_first_rank_and_wire_format() {
    let mock = Mock::new(false, None).await;
    for (op, key) in [
        ("search3.view", "searchResult3"),
        ("search2", "searchResult2"),
        ("getAlbumList2", "albumList2"),
        ("getAlbumList.view", "albumList"),
    ] {
        let url = format!("/rest/{op}?u=web&query=Box&f=");
        let body = json_body(&mock.get(&format!("{url}json")).await);
        let rows = &body["subsonic-response"][key]["album"];
        assert_eq!(rows.as_array().unwrap().len(), 2);
        assert_eq!(rows[0]["id"], "main");
        assert_eq!(rows[0]["duration"], 300);
        assert_eq!(rows[0]["songCount"], 5);
        assert_eq!(rows[0]["sonaraMergedCount"], 2);
        assert_eq!(rows[1], json!({"name":"unrelated","id":"solo"}));
        let xml = mock.get(&format!("{url}xml")).await;
        assert!(!xml.contains("sonaraMergedCount"));
        assert_eq!(xml.matches("<album ").count(), 1);
        assert!(xml.contains(r#"id="main""#));
    }
}
fn assert_album(album: &Value, field: &str) {
    assert_eq!(album["id"], "main");
    assert_eq!(album["songCount"], 3);
    assert_eq!(album["duration"], 210);
    assert_eq!(album["sonaraMergedCount"], 2);
    assert_eq!(album["year"], 2001);
    let rows = album[field].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["s1", "s2", "s3"]
    );
    assert_eq!(rows[2]["discNumber"], 2);
}
#[tokio::test]
async fn details_accept_aliases_and_forms() {
    let mock = Mock::new(false, None).await;
    for (op, id) in [("getAlbum", "main"), ("getAlbum.view", "part")] {
        let body = json_body(&mock.get(&format!("/rest/{op}?u=web&id={id}&f=json")).await);
        assert_album(&body["subsonic-response"]["album"], "song");
        let xml = mock.get(&format!("/rest/{op}?u=web&id={id}&f=xml")).await;
        assert!(!xml.contains("sonaraMergedCount"));
        assert_eq!(xml.matches("<song ").count(), 3);
        assert!(xml.find("s1").unwrap() < xml.find("s3").unwrap());
        assert!(xml.contains(r#"songCount="3""#));
    }
    let (_, body) = mock
        .call(
            Request::post("/rest/getAlbum.view")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from("u=web&f=json&id=part"))
                .unwrap(),
        )
        .await;
    assert_album(&json_body(&body)["subsonic-response"]["album"], "song");
}
#[tokio::test]
async fn native_search_detail_and_song_page() {
    let mock = Mock::new(false, None).await;
    let rows = json_body(&mock.get("/api/album?name=Box").await);
    assert_eq!(rows[0]["sonaraMergedCount"], 2);
    assert_eq!(rows.as_array().unwrap().len(), 2);
    for id in ["part", "main"] {
        assert_album(
            &json_body(&mock.get(&format!("/api/album/{id}")).await),
            "songs",
        );
        let songs = json_body(
            &mock
                .get(&format!("/api/song?album_id={id}&_start=1&_end=2"))
                .await,
        );
        assert_eq!(songs.as_array().unwrap().len(), 1);
        assert_eq!(songs[0]["id"], "s2");
    }
}
#[tokio::test]
async fn unmerged_and_failed_details_pass_through() {
    let mock = Mock::new(false, None).await;
    for url in [
        "/rest/getAlbum?id=solo",
        "/api/album/solo",
        "/api/song?album_id=solo",
    ] {
        assert_eq!(mock.get(url).await, "  unmodified body  ")
    }
    assert_eq!(mock.calls.load(Ordering::SeqCst), 3);
    let body = mock.get("/rest/getAlbum?id=main&u=web&f=json&fail=1").await;
    assert!(!body.contains("sonaraMergedCount"));
    let conflict = mock
        .get("/rest/getAlbum?id=main&u=web&f=json&distinct=1")
        .await;
    assert!(!conflict.contains("sonaraMergedCount"));
    let (code, _) = mock
        .call(
            Request::get("/rest/getAlbum?id=main&fail_all=1")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(code, 503);
}
#[tokio::test]
async fn cache_rechecks_requested_id_and_isolates_callers() {
    let mock = Mock::new(false, None).await;
    let path = "/rest/getAlbum?id=main&u=web&f=json";
    for _ in 0..2 {
        assert!(mock.get(path).await.contains("sonaraMergedCount"))
    }
    assert_eq!(mock.calls.load(Ordering::SeqCst), 3);
    assert!(mock
        .get(&format!("{path}&c=other"))
        .await
        .contains("sonaraMergedCount"));
    assert_eq!(mock.calls.load(Ordering::SeqCst), 5);
}
#[tokio::test]
async fn loopback_only_with_exact_configured_token() {
    for configured in [None, Some(""), Some("internal-test")] {
        let mock = Mock::new(true, configured).await;
        for (ip, token) in [
            ("127.0.0.1:9", "internal-test"),
            ("[::1]:9", "internal-test"),
            ("192.0.2.1:9", "internal-test"),
            ("127.0.0.1:9", "internal-tesT"),
            ("127.0.0.1:9", ""),
        ] {
            let peer = ip.parse::<SocketAddr>().unwrap();
            let allowed =
                peer.ip().is_loopback() && token == "internal-test" && configured == Some(token);
            for path in [
                "/rest/search3.view?query=Box&u=web&f=json",
                "/api/album?name=Box",
            ] {
                let mut request = Request::get(path)
                    .extension(ConnectInfo(peer))
                    .header("authorization", "Bearer user")
                    .header("x-forwarded-for", "127.0.0.1")
                    .header("x-real-ip", "127.0.0.1");
                if !token.is_empty() {
                    request = request.header("x-sonara-internal-token", token)
                }
                let (code, body) = mock.call(request.body(Body::empty()).unwrap()).await;
                if allowed {
                    assert_eq!(code, 200);
                    assert!(body.contains("sonaraMergedCount"))
                } else if path.starts_with("/api") {
                    assert_eq!(code, 403)
                } else {
                    assert_eq!(json_body(&body)["subsonic-response"]["error"]["code"], 50)
                }
            }
        }
    }
}
pub(crate) fn page_index() -> Arc<AlbumIndex> {
    let rows = [
        member(Kind::Album, "a", "City Lights"),
        member(Kind::Album, "z", "City Lights"),
    ];
    Arc::new(Builder::new(&rows, &Hints::default()).finish())
}
#[tokio::test]
async fn runtime_tcp_supplies_peer_and_strips_internal_header() {
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = upstream.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(upstream, Router::new().fallback(origin))
            .await
            .unwrap()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let edge = listener.local_addr().unwrap();
    let config = crate::config::RuntimeConfig {
        http: Config {
            upstream: format!("http://{addr}").parse().unwrap(),
            allowlist_path: Some("/nonexistent/sonara-test-deny".into()),
            internal_web_token: Some("loopback-test".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    let runtime = tokio::spawn(crate::runtime::serve(
        listener,
        config,
        None,
        std::future::pending(),
    ));
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http::<Body>();
    for (copies, expected) in [(0, 403), (1, 200), (2, 403)] {
        let mut req = Request::get(format!("http://{edge}/api/album/main"))
            .header("authorization", "Bearer user");
        for _ in 0..copies {
            req = req.header("x-sonara-internal-token", "loopback-test")
        }
        let result = client
            .request(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(result.status(), expected);
    }
    runtime.abort();
    server.abort();
}
#[test]
fn series_can_share_a_composer_but_not_distinct_release_ids() {
    let mut rows = [
        member(Kind::Album, "a", "City Lights CD 1"),
        member(Kind::Album, "b", "City Lights CD 2"),
    ];
    let mut hints = Hints::default();
    for row in &mut rows {
        row.public.as_mut().unwrap().edges.push(Edge {
            to: Key {
                kind: Kind::Artist,
                id: "writer".into(),
            },
            role: EdgeRole::Artist,
            relation: "writer".into(),
        });
        hints.observe(
            &row.identity.id,
            "1",
            1,
            &json!({"artist":row.identity.id,"songCount":8}),
        );
    }
    assert_eq!(
        Builder::new(&rows, &hints)
            .finish()
            .get("b")
            .unwrap()
            .member_ids
            .len(),
        2
    );
    for row in &rows {
        hints.observe(
            &row.identity.id,
            "1",
            1,
            &json!({"mbid":row.identity.id,"artist":"band"}),
        );
    }
    assert!(Builder::new(&rows, &hints).finish().is_empty());
}
