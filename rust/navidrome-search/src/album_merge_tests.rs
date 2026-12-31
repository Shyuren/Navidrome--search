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
    discs_with_other(false)
}
fn discs_with_other(other: bool) -> AlbumIndex {
    let mut rows = vec![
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
    if other {
        rows.extend([
            member(Kind::Album, "other-main", "Harbor [Disc 2]"),
            member(Kind::Album, "other-part", "Harbor (CD 1)"),
        ]);
        for id in ["other-main", "other-part"] {
            hints.observe(
                id,
                "1",
                1,
                &json!({"albumArtist":"Harbor Band","songCount":2,"duration":120,"coverArt":if id == "other-main" {"art-other"} else {""}}),
            );
        }
    }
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
    let mut foreign = member(Kind::Song, "foreign", "Other").public.unwrap();
    foreign.library = "2".into();
    foreign.duration_ms = Some(90000);
    foreign.edges.push(edge(Kind::Album, "a", EdgeRole::Album));
    builder.count(&foreign);
    let index = builder.finish();
    let g = index.get("a").unwrap();
    assert_eq!(g.representative_id, "b");
    assert_eq!(g.display_artist, "Band");
    assert_eq!(g.total_songs, 3);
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
fn release_aliases(album: &mut Value, case: &str) {
    let main = album["id"] == "main";
    match case {
        "mbid-pair-visible" | "mbid-pair-absent" => {
            album["mbzAlbumId"] = json!("release-a");
            album["musicBrainzId"] = json!(if main { "release-b" } else { "release-a" });
        }
        "mbid-self-visible" if main => {
            album["mbid"] = json!("release-a");
            album["albumMbid"] = json!("release-b");
        }
        "mbid-self-absent" if main => {
            album["mbz_album_id"] = json!("release-a");
            album["album_mbid"] = json!("release-b");
        }
        _ => (),
    }
}
fn artist_fixture(path: &str, id: &str, case: &str, json: bool) -> Option<String> {
    let (key, body) = match path {
        "/rest/getArtist" => {
            let mut part = json!({"id":"part","name":"Original part","songCount":3,"duration":180,"libraryId":1});
            let mut main = json!({"id":"main","name":"Original main","songCount":2,"duration":120,"musicFolderId":1});
            release_aliases(&mut part, case);
            release_aliases(&mut main, case);
            let unrelated = json!({"id":"solo","name":"Unrelated"});
            let mut duplicate = None;
            match case {
                "alias-match" | "alias-conflict" => {
                    part.as_object_mut().unwrap().remove("libraryId");
                    part["library_id"] = json!(if case == "alias-match" { 1 } else { 2 });
                }
                "nested-conflict" => part["relation"] = json!({"album":{"libraryId":2}}),
                "visible-track-conflict" => part["song"] = json!([{"id":"track","library_id":2}]),
                "ambiguous" => part["relation"] = json!({"library_ids":[{"id":1},{"id":2}]}),
                "missing"
                | "missing-live-multi"
                | "missing-live-ambiguous"
                | "missing-other-row" => {
                    part.as_object_mut().unwrap().remove("libraryId");
                    part["song"] = json!([{"id":"track","libraryId":1}]);
                }
                "duplicate" | "duplicate-cross-library" | "duplicate-other-group" => {
                    let mut first = part.clone();
                    first["name"] = json!("First occurrence");
                    first["songCount"] = json!(9);
                    first["duration"] = json!(900);
                    if case == "duplicate-cross-library" {
                        first["libraryId"] = json!(2);
                    }
                    duplicate = Some(first);
                }
                "mbid-visible" | "mbid-absent" | "mbid-match" => {
                    part["mbzAlbumId"] = json!(" release-a ");
                    if case == "mbid-match" {
                        part["musicBrainzId"] = json!("RELEASE-A");
                        part["mbid"] = json!("  ");
                    }
                    main["albumMbid"] = json!(if case == "mbid-match" {
                        "RELEASE-A"
                    } else {
                        "release-b"
                    });
                }
                _ => (),
            }
            let mut rows = Vec::new();
            rows.extend(duplicate);
            if case == "duplicate-other-group" {
                rows.push(json!({"id":"other-part","name":"Harbor (CD 1)","libraryId":1}));
            }
            rows.push(if case == "missing-other-row" {
                json!({"id":"solo","libraryId":2})
            } else {
                unrelated
            });
            rows.push(part);
            if !matches!(
                case,
                "mbid-absent"
                    | "mbid-pair-absent"
                    | "mbid-self-absent"
                    | "fetched-track-conflict"
                    | "fetched-missing"
            ) {
                rows.push(main);
            }
            if case == "duplicate-other-group" {
                rows.push(json!({"id":"other-main","name":"Harbor [Disc 2]","libraryId":1}));
            }
            (
                "artist",
                json!({"id":id,"albumCount":rows.len(),"album":rows}),
            )
        }
        "/rest/getAlbum" => {
            let mut album = json!({"id":id,"name":"Live detail","library_id":1,"song":[{"id":format!("song-{id}"),"title":"Live track"}]});
            release_aliases(&mut album, case);
            match case {
                "mbid-absent" | "mbid-visible" => {
                    album["musicBrainzId"] = json!(if id == "main" {
                        "release-b"
                    } else {
                        "release-a"
                    });
                }
                "fetched-track-conflict" => album["song"][0]["relation"] = json!({"library_id":2}),
                "fetched-missing" => {
                    album.as_object_mut().unwrap().remove("library_id");
                }
                _ => (),
            }
            ("album", album)
        }
        "/rest/getMusicFolders" => {
            let mut folders = json!({"musicFolder":[{"id":1}]});
            if case == "missing-live-multi" {
                folders["musicFolder"] = json!([{"id":1},{"id":2}]);
            }
            if case == "missing-live-ambiguous" {
                folders["libraryIds"] = json!([{"id":1},{"id":2}]);
            }
            ("musicFolders", folders)
        }
        _ => return None,
    };
    let tree = crate::subsonic::codec::json_tree(
        json!({"status":"ok",(key):body}).to_string().as_bytes(),
    )?;
    Some(crate::subsonic::codec::encode(tree.object()?.clone(), json))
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
    if let Some(case) = q
        .get("c")
        .and_then(|value| value.strip_prefix("artist-test-"))
    {
        if let Some(body) = artist_fixture(&path, id, case, !xml) {
            return body.into_response();
        }
    }
    if path == "/rest/getArtist" {
        if id == "failed" {
            return r#" {"subsonic-response":{"status":"failed","error":{"code":50}}} "#
                .into_response();
        }
        let mut albums = vec![
            json!({"id":"part","artistId":"guest","coverArt":"small","songCount":3,"duration":180,"libraryId":1}),
        ];
        match id {
            "band" => albums.extend([
                json!({"id":"solo","name":"unrelated"}),
                json!({"id":"main","artistId":"band","coverArt":"primary","libraryId":1}),
            ]),
            "empty" => albums.clear(),
            "moved" => albums[0]["libraryId"] = json!(2),
            _ => (),
        }
        let count = if id == "empty" { 8 } else { albums.len() };
        if xml {
            let children = albums
                .iter()
                .map(|album| {
                    let attributes = album
                        .as_object()
                        .unwrap()
                        .iter()
                        .map(|(name, value)| {
                            format!(
                                r#" {name}="{}""#,
                                value
                                    .as_str()
                                    .map_or_else(|| value.to_string(), str::to_owned)
                            )
                        })
                        .collect::<String>();
                    format!("<album{attributes}/>")
                })
                .collect::<String>();
            return format!(r#"<subsonic-response status="ok"><artist id="{id}" name="A &amp; B" albumCount="{count}">{children}</artist></subsonic-response>"#).into_response();
        }
        return json!({"subsonic-response":{"status":"ok","artist":{"id":id,"name":"A & B","albumCount":count,"album":albums}}}).to_string().into_response();
    }
    if path == "/rest/getAlbum" && q.contains_key("blocked") {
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
            let mut s = format!(r#"<album id="{id}" name="Box" libraryId="1">"#);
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
        json!({"id":id,"year":2001,"artistId":"band","libraryId":1,"song":tracks,"musicBrainzId":if q.contains_key("distinct"){id}else{""}})
    } else {
        json!({"album":rows})
    };
    json!({"subsonic-response":{"status":"ok",(key):data}})
        .to_string()
        .into_response()
}
impl Mock {
    async fn new(gate: bool, token: Option<&str>) -> Self {
        Self::with_control(gate, token, Active(Arc::new(discs()))).await
    }
    async fn with_control(gate: bool, token: Option<&str>, control: impl Control) -> Self {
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
            app: managed_router(cfg, Forward, control).unwrap(),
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
#[tokio::test]
async fn artist_folds_at_first_rank_with_primary_fields_and_exact_count() {
    let mock = Mock::new(false, None).await;
    for op in ["getArtist", "getArtist.view"] {
        let url = format!("/rest/{op}?u=web&id=band&f=");
        let body = json_body(&mock.get(&format!("{url}json")).await);
        let artist = &body["subsonic-response"]["artist"];
        assert_eq!(artist["id"], "band");
        assert_eq!(artist["albumCount"], 2);
        assert_eq!(artist["album"].as_array().unwrap().len(), 2);
        assert_eq!(
            artist["album"][0],
            json!({
                "id":"main", "name":"Box", "artist":"Band", "artistId":"band",
                "songCount":5, "duration":300, "coverArt":"art-main", "sonaraMergedCount":2,
                "libraryId":1
            })
        );
        assert_eq!(artist["album"][1], json!({"id":"solo","name":"unrelated"}));
        let xml = mock.get(&format!("{url}xml")).await;
        assert_eq!(xml.matches("<album ").count(), 2);
        for attr in [
            r#"albumCount="2""#,
            r#"name="A &amp; B""#,
            r#"id="main""#,
            r#"name="Box""#,
            r#"coverArt="art-main""#,
            r#"songCount="5""#,
            r#"duration="300""#,
            r#"id="solo""#,
        ] {
            assert!(xml.contains(attr), "{xml}");
        }
        assert!(!xml.contains("sonaraMergedCount") && !xml.contains("part"));
    }
    assert_eq!(mock.calls.load(Ordering::SeqCst), 4);
    let empty = json_body(&mock.get("/rest/getArtist?u=web&id=empty&f=json").await);
    assert_eq!(empty["subsonic-response"]["artist"]["albumCount"], 0);
    let xml = mock.get("/rest/getArtist?u=web&id=empty&f=xml").await;
    assert!(xml.contains(r#"albumCount="0""#));
}

#[tokio::test]
async fn artist_guest_requires_live_authorization_for_absent_members() {
    let mock = Mock::new(false, None).await;
    let request = || {
        Request::post("/rest/getArtist.view?musicFolderId=1")
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from("u=web&f=json&id=guest"))
            .unwrap()
    };
    for _ in 0..2 {
        let (code, body) = mock.call(request()).await;
        assert_eq!(code, 200);
        let artist = &json_body(&body)["subsonic-response"]["artist"];
        assert_eq!(artist["id"], "guest");
        assert_eq!(artist["albumCount"], 1);
        let album = &artist["album"][0];
        assert_eq!(album["id"], "main");
        assert_eq!(album["artistId"], "band");
        assert_eq!(album["songCount"], 5);
        assert!(album.get("song").is_none());
    }
    assert_eq!(mock.calls.load(Ordering::SeqCst), 4);
    let xml = mock.get("/rest/getArtist?u=web&id=guest&f=xml").await;
    assert!(xml.contains(r#"albumCount="1""#) && xml.contains(r#"id="main""#));
    assert!(!xml.contains("<song") && !xml.contains("part"));
    for params in ["id=guest&blocked=1", "id=guest&musicFolderId=2", "id=moved"] {
        let url = format!("/rest/getArtist?u=web&{params}&f=");
        let body = json_body(&mock.get(&format!("{url}json")).await);
        let album = &body["subsonic-response"]["artist"]["album"][0];
        assert_eq!(album["id"], "part");
        assert_eq!(album["songCount"], 3);
        assert_eq!(album["duration"], 180);
        let xml = mock.get(&format!("{url}xml")).await;
        assert!(xml.contains(r#"songCount="3""#) && !xml.contains("main"));
    }
}

async fn assert_artist_passthrough(mock: &Mock, case: &str, json: bool, calls: usize) {
    let format = if json { "json" } else { "xml" };
    let before = mock.calls.load(Ordering::SeqCst);
    let body = mock
        .get(&format!(
            "/rest/getArtist.view?u=web&id=band&f={format}&c=artist-test-{case}&musicFolderId=1"
        ))
        .await;
    assert_eq!(
        body,
        artist_fixture("/rest/getArtist", "band", case, json).unwrap(),
        "{case} ({format})"
    );
    assert_eq!(
        mock.calls.load(Ordering::SeqCst) - before,
        calls,
        "{case} ({format})"
    );
}

#[tokio::test]
async fn artist_rejects_recursive_library_conflict_and_unproven_scope() {
    let mock = Mock::new(false, None).await;
    let single = Mock::with_control(
        false,
        None,
        Active(Arc::new(discs().with_single_library(Some("1".into())))),
    )
    .await;
    for json in [true, false] {
        for (case, calls) in [
            ("alias-conflict", 1),
            ("nested-conflict", 1),
            ("visible-track-conflict", 1),
            ("ambiguous", 1),
            ("fetched-track-conflict", 2),
            ("fetched-missing", 2),
            ("missing", 1),
        ] {
            assert_artist_passthrough(&mock, case, json, calls).await;
        }
        for (case, calls) in [
            ("missing-live-multi", 2),
            ("missing-live-ambiguous", 2),
            ("missing-other-row", 1),
        ] {
            assert_artist_passthrough(&single, case, json, calls).await;
        }
        let format = if json { "json" } else { "xml" };
        let before = single.calls.load(Ordering::SeqCst);
        let (code, body) = single
            .call(
                Request::post("/rest/getArtist.view?musicFolderId=1")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(Body::from(format!(
                        "u=web&id=band&f={format}&c=artist-test-missing"
                    )))
                    .unwrap(),
            )
            .await;
        assert_eq!(code, 200);
        assert!(
            !body.contains("Original part") && body.contains("art-main"),
            "{body}"
        );
        assert_eq!(single.calls.load(Ordering::SeqCst) - before, 2);
        let body = mock
            .get(&format!(
                "/rest/getArtist?u=web&id=band&f={format}&c=artist-test-alias-match"
            ))
            .await;
        assert!(
            !body.contains("Original part") && body.contains("art-main"),
            "{body}"
        );
    }
}

#[tokio::test]
async fn artist_preserves_all_duplicate_members_in_original_order() {
    use crate::subsonic::codec::{array, decode};

    let mock = Mock::new(false, None).await;
    let mixed = Mock::with_control(false, None, Active(Arc::new(discs_with_other(true)))).await;
    let preserved = |body: &str| {
        let root = decode(body.as_bytes()).unwrap();
        array(root["artist"].object().unwrap(), "album")
            .unwrap()
            .iter()
            .filter(|row| {
                !row.object().unwrap()["id"]
                    .text()
                    .is_some_and(|id| id.starts_with("other-"))
            })
            .cloned()
            .collect::<Vec<_>>()
    };
    for json in [true, false] {
        for case in ["duplicate", "duplicate-cross-library"] {
            assert_artist_passthrough(&mock, case, json, 1).await;
        }
        let format = if json { "json" } else { "xml" };
        let body = mixed
            .get(&format!(
                "/rest/getArtist?u=web&id=band&f={format}&c=artist-test-duplicate-other-group"
            ))
            .await;
        let original =
            artist_fixture("/rest/getArtist", "band", "duplicate-other-group", json).unwrap();
        assert!(
            body.contains("art-other") && !body.contains("other-part"),
            "{body}"
        );
        assert!(preserved(&body) == preserved(&original), "{body}");
    }
}

#[tokio::test]
async fn artist_checks_all_visible_and_live_release_aliases() {
    let mock = Mock::new(false, None).await;
    for json in [true, false] {
        for case in ["mbid-pair-visible", "mbid-self-visible"] {
            assert_artist_passthrough(&mock, case, json, 1).await;
        }
        let format = if json { "json" } else { "xml" };
        for case in ["mbid-pair-absent", "mbid-self-absent"] {
            let body = mock
                .get(&format!(
                    "/rest/getAlbum?u=web&id=part&f={format}&c=artist-test-{case}&musicFolderId=1"
                ))
                .await;
            assert_eq!(
                body,
                artist_fixture("/rest/getAlbum", "part", case, json).unwrap(),
                "{case} ({format})"
            );
            assert_artist_passthrough(&mock, case, json, 2).await;
        }
    }
}

#[tokio::test]
async fn artist_and_album_detail_reject_live_release_conflicts() {
    let mock = Mock::new(false, None).await;
    for json in [true, false] {
        for (case, calls) in [("mbid-visible", 1), ("mbid-absent", 2)] {
            assert_artist_passthrough(&mock, case, json, calls).await;
        }
        let format = if json { "json" } else { "xml" };
        let body = mock
            .get(&format!(
                "/rest/getAlbum?u=web&id=part&f={format}&c=artist-test-mbid-visible"
            ))
            .await;
        assert_eq!(
            body,
            artist_fixture("/rest/getAlbum", "part", "mbid-visible", json).unwrap()
        );
        let body = mock
            .get(&format!(
                "/rest/getArtist?u=web&id=band&f={format}&c=artist-test-mbid-match"
            ))
            .await;
        assert!(
            !body.contains("Original part") && body.contains("art-main"),
            "{body}"
        );
    }
}

#[tokio::test]
async fn artist_unready_and_upstream_errors_pass_through() {
    struct Unready(Arc<AlbumIndex>);
    impl Control for Unready {
        type Lease = ();
        fn albums(&self) -> Option<Arc<AlbumIndex>> {
            Some(self.0.clone())
        }
        fn acquire(&self) -> Option<()> {
            None
        }
        async fn commit(&self, _: ()) -> bool {
            unreachable!()
        }
    }
    let cold = Mock::with_control(false, None, Unready(Arc::new(discs()))).await;
    let mock = Mock::new(false, None).await;
    for format in ["json", "xml"] {
        let body = cold
            .get(&format!("/rest/getArtist.view?u=web&id=band&f={format}"))
            .await;
        assert!(body.contains("part") && body.contains("small"));
    }
    for (query, expected) in [
        ("u=web&id=failed", 200),
        ("u=web&id=band&fail_all=1", 503),
        ("id=band", 403),
    ] {
        let request = || {
            Request::get(format!("/rest/getArtist?{query}"))
                .body(Body::empty())
                .unwrap()
        };
        let response = mock.call(request()).await;
        assert_eq!(response.0, expected);
        assert_eq!(response, cold.call(request()).await);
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

mod physical {
    use super::*;
    use directory::Store;
    use search_runtime::{
        isolation::Record, journal::Manifest, AuthEpoch, DeletionEpoch, LogicalRevision,
        PhysicalRevision, ReadStamp, VisibleSeq,
    };
    use std::{fs, path::PathBuf};

    fn manifest(generation: &str) -> Manifest {
        Manifest {
            stamp: ReadStamp {
                source_key: "library".into(),
                source_instance: "instance".into(),
                owner_fingerprint: "owner".into(),
                generation: generation.into(),
                logical_revision: LogicalRevision(0),
                physical_revision: PhysicalRevision(0),
                visible_seq: VisibleSeq(0),
                authorization_epoch: AuthEpoch(0),
                deletion_epoch: DeletionEpoch(0),
                policy_version: "v3".into(),
                kb_version: "none".into(),
                bindings_digest: String::new(),
                alias_version: String::new(),
            },
            source_digest: String::new(),
            chain_digest: String::new(),
            shadow_digest: String::new(),
        }
    }
    struct Library {
        root: PathBuf,
        rows: Vec<Member>,
        facts: HashMap<String, Value>,
        hints: Hints,
        store: Store,
    }
    impl Drop for Library {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.root).unwrap()
        }
    }
    impl Library {
        fn new() -> Self {
            let root =
                std::env::temp_dir().join(format!("sonara-leaf-{:x}", getrandom::u64().unwrap()));
            fs::create_dir(&root).unwrap();
            Self {
                store: Store::new(&root),
                root,
                rows: vec![],
                facts: HashMap::new(),
                hints: Hints::default(),
            }
        }
        fn add(&mut self, id: &str, name: &str, leaf: &str, tracks: std::ops::RangeInclusive<u32>) {
            let edge = |kind, id: &str, role| Edge {
                to: Key {
                    kind,
                    id: id.into(),
                },
                role,
                relation: id.into(),
            };
            let mut album = member(Kind::Album, id, name);
            album.public.as_mut().unwrap().edges.push(edge(
                Kind::Artist,
                "justice",
                EdgeRole::AlbumArtist,
            ));
            self.rows.push(album);
            self.facts.insert(
                id.into(),
                json!({
                    "albumArtist":"Justice", "imageHash":"cover", "minYear":2025,
                    "maxYear":2025, "songCount":tracks.clone().count()
                }),
            );
            for n in tracks {
                let song = format!("{id}-{n}");
                let mut s = member(Kind::Song, &song, "track");
                s.public
                    .as_mut()
                    .unwrap()
                    .edges
                    .push(edge(Kind::Album, id, EdgeRole::Album));
                self.rows.push(s);
                self.facts.insert(
                    song,
                    json!({
                        "path":format!("Justice/{leaf}/{n}.flac"), "folderId":"folder",
                        "trackNumber":n, "discNumber":0, "imageHash":"cover"
                    }),
                );
            }
        }
        fn sample(leaf: &str) -> Self {
            let mut lib = Self::new();
            lib.add("a", leaf, leaf, 1..=6);
            lib.add("b", "Fragment", leaf, 7..=7);
            lib
        }
        fn feed(&mut self, id: &str) {
            let m = self.rows.iter().find(|m| m.identity.id == id).unwrap();
            let record = Record {
                doc: m.public.clone().unwrap(),
                updated_at: 1,
                copies: vec![],
            };
            if record.doc.key.kind == Kind::Album {
                self.hints
                    .observe(id, &record.doc.library, 1, &self.facts[id]);
            }
            self.store.observe(&record, &self.facts[id], &self.hints)
        }
        fn full(&mut self) -> AlbumIndex {
            self.rows.sort_by(|a, b| a.identity.cmp(&b.identity));
            self.store.begin(true, true);
            for id in self.facts.keys().cloned().collect::<Vec<_>>() {
                self.feed(&id)
            }
            self.index("g1")
        }
        fn index(&mut self, g: &str) -> AlbumIndex {
            let leaves = self.store.install(&manifest(g), &self.rows);
            let mut builder =
                Builder::with_leaves(&self.rows, &self.hints, leaves, Some(&self.store));
            for doc in self.rows.iter().filter_map(|r| r.public.as_ref()) {
                builder.count(doc)
            }
            builder.finish_with(&self.store)
        }
    }

    impl Library {
        fn dated(leaf: &str, counts: &[u32]) -> Self {
            let mut lib = Self::new();
            let mut start = 1;
            for (i, &count) in counts.iter().enumerate() {
                lib.add(
                    &format!("p{i}"),
                    &format!("Piece {i}"),
                    leaf,
                    start..=start + count - 1,
                );
                start += count;
            }
            lib.date(2025);
            lib
        }

        fn date(&mut self, year: u32) {
            for row in self.facts.values_mut() {
                if row.get("path").is_some() {
                    row["year"] = json!(year);
                } else {
                    row["minYear"] = json!(year);
                    row["maxYear"] = json!(year);
                }
            }
        }

        fn doc(&mut self, id: &str) -> &mut Doc {
            self.rows
                .iter_mut()
                .find(|m| m.identity.id == id)
                .unwrap()
                .public
                .as_mut()
                .unwrap()
        }

        fn credit(&mut self, id: &str, artist: &str) {
            self.doc(id).edges[0].to.id = artist.into();
            self.facts.get_mut(id).unwrap()["albumArtist"] = json!(artist);
        }
    }

    #[test]
    fn nearly_one_release_per_track_keeps_every_member() {
        for (leaf, count, last) in [
            ("THE BEST 2007-2012 俺たちの明日", 12, 15),
            ("昇れる太陽", 7, 11),
        ] {
            let mut counts = vec![1; count];
            counts[1] = 2;
            let mut lib = Library::dated(leaf, &counts);
            lib.date(2012);
            let id = format!("p{}-{}", count - 1, count + 1);
            lib.facts.get_mut(&id).unwrap()["trackNumber"] = json!(last);
            let index = lib.full();
            let group = index.get("p0").unwrap();
            assert_eq!(group.member_ids.len(), count);
            assert_eq!(group.total_songs, count as u64 + 1);
            assert_eq!(group.representative_id, "p1");
            for n in 0..count {
                assert!(Arc::ptr_eq(group, index.get(&format!("p{n}")).unwrap()));
            }
        }
    }

    #[test]
    fn normalized_title_beats_larger_fragments_even_after_restart() {
        for (leaf, title) in [
            ("自选作品集 EMI 胎动记", "自選作品集 ＥＭＩ 胎動記"),
            (
                "Anniversary Mini Album -Bonsoir-",
                "Anniversary Mini Album ～Bonsoir～",
            ),
        ] {
            let mut lib = Library::dated(leaf, &[6, 5, 4, 4, 3, 3, 2, 1]);
            lib.doc("p7").name = title.into();
            lib.facts.get_mut("p7-28").unwrap()["trackNumber"] = json!(31);
            let index = lib.full();
            lib.store = Store::new(&lib.root);
            lib.store.recover(&manifest("g1"));
            lib.hints.clear();
            for view in [index, lib.index("g1")] {
                let group = view.get("p0").unwrap();
                assert_eq!(group.representative_id, "p7");
                assert_eq!(group.display_name, title);
                assert_eq!(group.total_songs, 28);
            }
        }
    }

    #[test]
    fn generic_compilations_require_a_valid_physical_proposal() {
        for credit in ["Various Artists", "V.A.", "群星", "オムニバス", "VA"] {
            assert!(fixture(2, |_| "Greatest Hits".into(), |_| credit.into(), 8).is_empty());
        }
        let mut split = Library::new();
        split.add("a", "Greatest Hits", "One/Greatest Hits", 1..=4);
        split.add("b", "Greatest Hits", "Two/Greatest Hits", 5..=8);
        for id in ["a", "b"] {
            split.credit(id, "Various Artists");
            assert!(split.doc(id).mbid.is_none());
        }
        split.date(2025);
        assert!(split.full().is_empty());

        for title in ["Greatest Hits", "THE BEST 2007-2012"] {
            let mut lib = Library::new();
            lib.add("a", title, title, 1..=4);
            lib.add("b", title, title, 5..=8);
            lib.add("c", title, "Elsewhere", 1..=4);
            for id in ["a", "b", "c"] {
                lib.credit(id, "Various Artists");
            }
            lib.date(2012);
            let index = lib.full();
            assert_eq!(index.get("a").unwrap().member_ids, ["a", "b"]);
            assert_eq!(index.get("b").unwrap().total_songs, 8);
            assert!(index.get("c").is_none());
            // Even within one leaf, duplicate positions void the proposal.
            lib.facts.get_mut("b-5").unwrap()["trackNumber"] = json!(1);
            assert!(lib.full().is_empty());
        }
    }

    #[test]
    fn best_titles_stay_local_to_their_physical_leaf() {
        for leaf in ["Best", "Best Album", "精选", "Greatest Hits"] {
            let mut lib = Library::new();
            lib.add("a", leaf, &format!("One/{leaf}"), 1..=4);
            lib.add("b", "First part", &format!("One/{leaf}"), 5..=8);
            lib.add("c", leaf, &format!("Two/{leaf}"), 1..=4);
            lib.add("d", "Second part", &format!("Two/{leaf}"), 5..=8);
            for id in ["c", "d"] {
                lib.credit(id, "Other");
            }
            lib.date(2025);
            let index = lib.full();
            assert_eq!(index.get("b").unwrap().member_ids, ["a", "b"]);
            assert_eq!(index.get("d").unwrap().member_ids, ["c", "d"]);
        }
    }

    #[test]
    fn artist_majority_counts_tracks_and_accepts_mixed_scripts() {
        for (a, b) in [(19, 1), (6, 2), (5, 3)] {
            let mut lib = Library::dated("Best Album", &[a, b]);
            lib.credit("p0", "The Band");
            lib.credit(
                "p1",
                if b == 1 {
                    "Unrelated"
                } else {
                    "ザ・バンド"
                },
            );
            assert!(!lib.full().is_empty());
            lib.facts.get_mut("p0-1").unwrap()["year"] = json!(1999);
            assert_eq!(!lib.full().is_empty(), b <= 2);
        }
        let mut lib = Library::dated("Best Album", &[4, 3, 3]);
        lib.credit("p1", "Second");
        lib.credit("p2", "Third");
        assert_eq!(lib.full().get("p1").unwrap().total_songs, 10);
        lib.credit("p0", "Various Artists");
        assert_eq!(lib.full().get("p1").unwrap().total_songs, 10);
    }

    #[test]
    fn compilation_majority_requires_consistent_years() {
        for credit in [
            "VA",
            "V.A",
            "Various",
            "Various Artists",
            "V.A.",
            "群星",
            "オムニバス",
        ] {
            let mut lib = Library::dated("Best Album", &[3, 1]);
            lib.credit("p0", credit);
            lib.doc("p0").edges[0].to.id = "compilation".into();
            lib.credit("p1", "Other");
            lib.facts.get_mut("p1-4").unwrap()["year"] = json!(1999);
            assert!(lib.full().is_empty(), "{credit}");
            lib.date(2025);
            assert_eq!(lib.full().get("p0").unwrap().member_ids, ["p0", "p1"]);
        }
    }

    fn cross_year_with_track_artist(id: &str, name: Option<&str>) -> Library {
        let mut lib = Library::dated("Best Album", &[3, 1]);
        lib.credit("p1", "Other");
        if let Some(name) = name {
            lib.rows.push(member(Kind::Artist, id, name));
            lib.facts.insert(id.into(), json!({}));
        }
        for n in 1..=3 {
            lib.doc(&format!("p0-{n}")).edges.push(Edge {
                to: Key {
                    kind: Kind::Artist,
                    id: id.into(),
                },
                role: EdgeRole::AlbumArtist,
                relation: id.into(),
            });
        }
        lib.facts.get_mut("p1-4").unwrap()["year"] = json!(1999);
        lib
    }

    #[test]
    fn track_only_compilation_identity_cannot_exempt_conflicting_years() {
        for (id, name) in [("V.A", None), ("artist-42", Some("Various"))] {
            let mut lib = cross_year_with_track_artist(id, name);
            assert!(lib.full().is_empty(), "{id}");
            lib.date(2025);
            assert_eq!(lib.full().get("p0").unwrap().total_songs, 4);
        }
    }

    #[test]
    fn track_only_artist_rename_revokes_cross_year_proposal_incrementally() {
        let mut lib = cross_year_with_track_artist("artist-42", Some("The Band"));
        assert_eq!(lib.full().get("p0").unwrap().member_ids, ["p0", "p1"]);

        lib.doc("artist-42").name = "VA".into();
        lib.store.begin(false, false);
        lib.feed("artist-42");
        assert!(lib.store.pending());
        assert!(lib.index("g2").is_empty());

        lib.doc("artist-42").name = "The Band".into();
        lib.store.begin(false, false);
        lib.feed("artist-42");
        assert_eq!(lib.index("g3").get("p0").unwrap().total_songs, 4);
    }

    #[test]
    fn song_artist_overrides_album_summary_on_incremental_scan() {
        let mut lib = Library::dated("Album", &[4, 4]);
        lib.facts.get_mut("p0-1").unwrap()["year"] = json!(1999);
        assert_eq!(lib.full().get("p1").unwrap().representative_id, "p0");
        for i in 1..=3 {
            let id = format!("p0-{i}");
            lib.doc(&id).edges.push(Edge {
                to: Key {
                    kind: Kind::Artist,
                    id: "other".into(),
                },
                role: EdgeRole::AlbumArtist,
                relation: "other".into(),
            });
            lib.store.begin(false, false);
            lib.feed(&id);
            assert!(lib.store.pending());
            assert_eq!(lib.index("g2").is_empty(), i == 3);
        }
    }

    #[test]
    fn dense_tracks_required_on_each_disc() {
        let mut lib = Library::dated("All Time Best Album", &[4, 3, 3, 2, 2]);
        for n in 8..=14 {
            let i = if n <= 10 {
                2
            } else if n <= 12 {
                3
            } else {
                4
            };
            let row = lib.facts.get_mut(&format!("p{i}-{n}")).unwrap();
            row["discNumber"] = json!(2);
            row["trackNumber"] = json!(n - 7);
        }
        assert_eq!(lib.full().get("p0").unwrap().total_songs, 14);
        lib.facts.get_mut("p4-14").unwrap()["trackNumber"] = json!(12);
        assert!(lib.full().is_empty());
        for (last, ok) in [(5, true), (6, false), (2, false), (0, false)] {
            let mut lib = Library::dated("Best", &[1, 1, 1]);
            lib.facts.get_mut("p2-3").unwrap()["trackNumber"] = json!(last);
            assert_eq!(!lib.full().is_empty(), ok);
        }
        let mut pair = Library::dated("Best", &[1, 1]);
        assert_eq!(pair.full().get("p0").unwrap().total_songs, 2);
        for invalid in [0, 1, 3] {
            pair.facts.get_mut("p1-2").unwrap()["trackNumber"] = json!(invalid);
            assert!(pair.full().is_empty());
        }
        let mut lib = Library::dated("Best", &[1, 1, 1]);
        for n in 1..=3 {
            let row = lib.facts.get_mut(&format!("p{}-{n}", n - 1)).unwrap();
            row["discNumber"] = json!(n);
            row["trackNumber"] = json!(1);
        }
        assert!(lib.full().is_empty());
    }

    #[test]
    fn artist_root_vetoes_same_year_cover_and_contiguous_tracks() {
        let mut lib = Library::dated("Justice", &[1, 1, 1, 1]);
        for row in lib.facts.values_mut().filter(|r| r.get("path").is_some()) {
            row["path"] = json!(format!("France/Justice/{}.flac", row["trackNumber"]));
            row["discNumber"] = json!(1);
        }
        assert!(lib.full().is_empty());
        for row in lib.facts.values_mut().filter(|r| r.get("path").is_some()) {
            row["path"] = json!(format!("France/Justice/Cross/{}.flac", row["trackNumber"]));
        }
        let index = lib.full();
        assert_eq!(index.get("p0").unwrap().member_ids.len(), 4);
    }

    #[test]
    fn recovery_rechecks_legacy_artist_roots_and_keeps_valid_compilations() {
        let mut lib = Library::dated("Justice", &[1, 1, 1]);
        let title = "THE BEST 2007-2012";
        lib.add("a", title, title, 1..=4);
        lib.add("b", title, title, 5..=8);
        for id in ["a", "b"] {
            lib.credit(id, "Various Artists");
        }
        lib.date(2012);
        assert!(lib.full().get("a").is_some());
        lib.store = Store::default();
        let db = rusqlite::Connection::open(lib.root.join("album-directories-v1.sqlite")).unwrap();
        db.pragma_update(None, "user_version", 0).unwrap();
        assert_eq!(
            db.execute(
                "INSERT INTO proposals SELECT id,? FROM folders WHERE path='Justice/Justice'",
                [r#"["p0","p1","p2"]"#],
            )
            .unwrap(),
            1
        );
        lib.hints.clear();
        lib.store = Store::new(&lib.root);
        lib.store.recover(&manifest("g1"));
        let index = lib.index("g1");
        assert!(index.get("p0").is_none());
        assert_eq!(index.get("a").unwrap().member_ids, ["a", "b"]);
        assert_eq!(
            db.query_row("SELECT count(*) FROM proposals", [], |r| r
                .get::<_, usize>(0))
                .unwrap(),
            1
        );
    }

    #[test]
    fn v1_recovery_discovers_rejected_leaves_then_resumes_incremental_updates() {
        let mut lib = Library::dated("Best", &[2, 1, 1]);
        lib.doc("p2").name = "Best".into();
        lib.facts.get_mut("p0-1").unwrap()["year"] = json!(2000);
        lib.facts.get_mut("p0-2").unwrap()["imageHash"] = json!("embedded");
        lib.full();
        lib.store = Store::default();
        lib.hints.clear();
        let db = rusqlite::Connection::open(lib.root.join("album-directories-v1.sqlite")).unwrap();
        db.execute_batch("DELETE FROM proposals; PRAGMA user_version=1")
            .unwrap();
        let version = || {
            db.pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
                .unwrap()
        };
        lib.store = Store::new(&lib.root);
        lib.store.recover(&manifest("wrong"));
        assert!(lib.index("wrong").is_empty());
        assert_eq!(version(), 1);
        lib.store.recover(&manifest("g1"));
        let view = lib.index("g1");
        assert_eq!(version(), 3);
        assert_eq!(view.get("p0").unwrap().representative_id, "p2");
        assert!(!lib.store.pending());
        lib.store.begin(false, false);
        lib.facts.get_mut("p0-1").unwrap()["trackNumber"] = json!(2);
        lib.feed("p0-1");
        assert!(lib.index("g2").is_empty());
        lib.store = Store::new(&lib.root);
        lib.store.recover(&manifest("g2"));
        assert!(lib.index("g2").is_empty());
    }

    #[test]
    fn v2_recovery_rebuilds_both_stale_and_missing_proposals_locally() {
        let mut lib = cross_year_with_track_artist("artist-42", Some("Various Artists"));
        lib.add("a", "First", "Encore", 1..=1);
        lib.add("b", "Second", "Encore", 2..=2);
        for id in ["a-1", "b-2"] {
            lib.facts.get_mut(id).unwrap()["year"] = json!(2025);
        }
        assert_eq!(lib.full().get("a").unwrap().member_ids, ["a", "b"]);
        lib.store = Store::default();
        lib.hints.clear();
        let db = rusqlite::Connection::open(lib.root.join("album-directories-v1.sqlite")).unwrap();
        db.execute_batch("PRAGMA user_version=2; DELETE FROM proposals;")
            .unwrap();
        assert_eq!(
            db.execute(
                "INSERT INTO proposals SELECT id,? FROM folders WHERE path='Justice/Best Album'",
                [r#"["p0","p1"]"#],
            )
            .unwrap(),
            1
        );

        lib.store = Store::new(&lib.root);
        lib.store.recover(&manifest("g1"));
        let view = lib.index("g1");
        assert!(view.get("p0").is_none());
        assert_eq!(view.get("a").unwrap().member_ids, ["a", "b"]);
        assert_eq!(
            db.pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
                .unwrap(),
            3
        );
    }

    #[test]
    fn v1_upgrade_is_atomic_and_refuses_partial_replaced_or_read_only_inputs() {
        use std::os::unix::fs::PermissionsExt;
        let mut lib = Library::dated("Best", &[2, 2]);
        lib.full();
        lib.store = Store::default();
        let path = lib.root.join("album-directories-v1.sqlite");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA user_version=1;
            CREATE TRIGGER fail BEFORE INSERT ON proposals BEGIN SELECT RAISE(ABORT,'reject'); END;").unwrap();
        let unchanged = || {
            assert_eq!(
                db.pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
                    .unwrap(),
                1
            );
            assert_eq!(
                db.query_row("SELECT count(*) FROM proposals", [], |r| r
                    .get::<_, usize>(0))
                    .unwrap(),
                1
            );
        };
        lib.store = Store::new(&lib.root);
        lib.store.recover(&manifest("g1"));
        assert!(lib.index("g1").is_empty());
        unchanged();
        db.execute_batch("DROP TRIGGER fail").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
        lib.store = Store::new(&lib.root);
        lib.store.recover(&manifest("g1"));
        assert!(lib.index("g1").is_empty());
        unchanged();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        lib.store = Store::new(&lib.root);
        lib.store.recover(&manifest("g1"));
        let stamp: String = db
            .query_row("SELECT stamp FROM binding", [], |r| r.get(0))
            .unwrap();
        db.execute_batch("UPDATE binding SET stamp='replaced'")
            .unwrap();
        assert!(lib.index("g1").is_empty());
        unchanged();
        db.execute("UPDATE binding SET stamp=?", [stamp]).unwrap();
        db.execute_batch("DELETE FROM songs WHERE id='p0-1'")
            .unwrap();
        lib.store = Store::new(&lib.root);
        lib.store.recover(&manifest("g1"));
        assert!(lib.index("g1").is_empty());
        unchanged();
    }

    #[test]
    fn mixed_folders_and_shallow_paths_never_qualify() {
        for leaf in [
            "单曲",
            "單曲",
            "追更",
            "Ｓｉｎｇｌｅｓ",
            "The First Take",
            "THE-FIRST_TAKE",
            "Misc",
            "Unknown",
        ] {
            assert!(Library::dated(leaf, &[4, 4]).full().is_empty(), "{leaf}");
        }
        let mut counts = [1; 176];
        counts[..8].fill(2);
        let mut lib = Library::dated("Area/Artist/单曲", &counts);
        for (i, row) in lib
            .facts
            .values_mut()
            .filter(|r| r.get("path").is_some())
            .enumerate()
        {
            row["trackNumber"] = json!(1);
            row["imageHash"] = json!(format!("art-{i}"));
            row["year"] = json!([0, 2023, 2024, 2025][i % 4]);
        }
        assert!(lib.full().is_empty());
        let mut lib = Library::dated("Best", &[1, 2]);
        for row in lib.facts.values_mut().filter(|r| r.get("path").is_some()) {
            row["path"] = json!(format!("Best/{}.flac", row["trackNumber"]));
        }
        assert!(lib.full().is_empty());
    }

    #[test]
    fn embedded_or_absent_art_does_not_constrain_a_release() {
        for (leaf, members, songs, years) in [
            ("NYE 2025 (DJ Mix)", 18, 30, 1),
            ("Yuzuiroha 1997-2017", 25, 48, 1),
            ("Howling!!", 3, 11, 1),
            ("我們相愛6年", 19, 52, 7),
            ("All Delicious Collection", 18, 34, 13),
            ("一百個我", 12, 31, 8),
            ("爱情万岁", 2, 12, 2),
            ("自定义", 2, 18, 2),
        ] {
            let mut counts = vec![1; members];
            counts[0] += songs - members as u32;
            let mut lib = Library::dated(leaf, &counts);
            for (id, row) in &mut lib.facts {
                row["imageHash"] = json!(id);
                if let Some(track) = row["trackNumber"].as_u64() {
                    row["year"] = json!(2000 + track % years);
                } else {
                    row["minYear"] = json!(2000);
                    row["maxYear"] = json!(2000 + years - 1);
                }
            }
            assert_eq!(lib.full().get("p0").unwrap().member_ids.len(), members);
            for row in lib.facts.values_mut() {
                row["imageHash"] = Value::Null;
            }
            assert_eq!(lib.full().get("p0").unwrap().total_songs, u64::from(songs));
        }
    }

    #[test]
    fn many_credits_require_consistent_nonzero_years() {
        let mut counts = [1; 14];
        counts[0] = 2;
        let mut lib = Library::dated("Death Row Summer 2022", &counts);
        for i in 0..14 {
            lib.credit(&format!("p{i}"), &format!("Artist {i}"));
        }
        lib.date(2022);
        lib.facts.get_mut("p0-1").unwrap()["year"] = json!(0);
        assert_eq!(lib.full().get("p1").unwrap().member_ids.len(), 14);
        lib.facts.get_mut("p0-1").unwrap()["year"] = json!(2021);
        assert!(lib.full().is_empty());
        lib.date(0);
        assert!(lib.full().is_empty());
    }

    #[test]
    fn a_titled_single_is_distinct_from_a_singles_bin() {
        let mut lib = Library::dated("Love Parade - Single", &[1, 1]);
        assert!(lib.full().is_empty());
        lib.doc("p1").name = "Love Parade - Single".into();
        assert_eq!(lib.full().get("p0").unwrap().representative_id, "p1");
        for leaf in ["Single", "Singles", "Artist - Singles", "單曲", "追更"] {
            let mut lib = Library::dated(leaf, &[1, 1]);
            lib.doc("p1").name = "Love Parade - Single".into();
            assert!(lib.full().is_empty());
        }
    }

    #[test]
    fn cross_year_or_release_conflicts_veto_the_whole_leaf() {
        for (id, field, value) in [
            ("p1-4", "year", json!(2024)),
            ("p1", "minYear", json!(2024)),
            ("p1", "mbzAlbumId", json!("other")),
            ("p1-4", "albumMbid", json!("other")),
            ("p1-4", "path", json!("Another/Leaf/song.flac")),
            ("p1-4", "folderId", json!("other")),
            ("p1", "songCount", json!(5)),
        ] {
            let mut lib = Library::dated("Best", &[3, 2]);
            lib.credit("p1", "Other");
            lib.facts.get_mut("p0").unwrap()["mbzAlbumId"] = json!("Release");
            lib.facts.get_mut("p0-1").unwrap()["albumMbid"] = json!("release");
            lib.facts.get_mut("p0-2").unwrap()["year"] = json!(0);
            assert!(!lib.full().is_empty());
            lib.store.begin(false, false);
            lib.facts.get_mut(id).unwrap()[field] = value;
            lib.feed(id);
            assert!(lib.index("g2").is_empty(), "{id} {field}");
        }
    }

    #[test]
    fn complete_dated_leaves_take_precedence_without_bridging_namesakes() {
        let mut lib = Library::new();
        lib.add("a", "Fighting Man", "Fighting Man", 1..=6);
        lib.add("b", "Piece", "Fighting Man", 7..=7);
        lib.add("c", "THE BEST", "THE BEST", 1..=4);
        lib.add("d", "Fighting Man", "THE BEST", 5..=5);
        lib.add("e", "Piece", "Elsewhere", 1..=1);
        lib.date(2017);
        let index = lib.full();
        assert_eq!(index.get("a").unwrap().member_ids, ["a", "b"]);
        assert_eq!(index.get("d").unwrap().member_ids, ["c", "d"]);
        assert!(index.get("e").is_none());
        lib.store = Store::new(&lib.root);
        lib.store.recover(&manifest("g1"));
        lib.hints.clear();
        assert_eq!(lib.index("g1").get("b").unwrap().member_ids, ["a", "b"]);
        lib.add("outside", "Other", "Outside", 1..=1);
        lib.doc("outside-1").edges[0].to.id = "b".into();
        lib.full();
        assert!(!lib
            .store
            .install(&manifest("g1"), &lib.rows)
            .iter()
            .flatten()
            .any(|id| id == "b"));
    }

    #[test]
    fn native_disc_numbers_are_distinct_but_repeated_positions_are_rejected() {
        let mut lib = Library::dated("自定义", &[9, 9]);
        for n in 10..=18 {
            let row = lib.facts.get_mut(&format!("p1-{n}")).unwrap();
            row["discNumber"] = json!(1);
            row["trackNumber"] = json!(n - 9);
            row["year"] = json!(2009);
        }
        assert_eq!(lib.full().get("p0").unwrap().total_songs, 18);
        lib.facts.get_mut("p1-10").unwrap()["trackNumber"] = json!(2);
        assert!(lib.full().is_empty());
    }

    #[test]
    fn only_a_matched_main_with_an_internal_gap_can_exceed_visible_count() {
        let mut lib = Library::dated("Howling!!", &[8, 2, 1]);
        lib.doc("p0").name = "Howling!!".into();
        lib.facts.get_mut("p0").unwrap()["songCount"] = json!(9);
        assert!(lib.full().is_empty());
        lib.facts.get_mut("p0-6").unwrap()["trackNumber"] = json!(12);
        assert_eq!(lib.full().get("p0").unwrap().total_songs, 11);
        lib.facts.get_mut("p1").unwrap()["songCount"] = json!(3);
        assert!(lib.full().is_empty());
        lib.facts.get_mut("p1").unwrap()["songCount"] = json!(2);
        lib.facts.get_mut("p0").unwrap()["songCount"] = json!(10);
        assert!(lib.full().is_empty());
    }

    #[test]
    fn continuous_mix_can_include_a_tagged_source_but_no_alternate_mix_or_clean() {
        let name = "NYE 2025 (DJ Mix)";
        let mut lib = Library::dated(name, &[4, 1, 1]);
        lib.doc("p0").name = name.into();
        lib.doc("p1").name = "Source [Explicit]".into();
        lib.doc("p2").name = "Another (Deluxe Edition)".into();
        assert_eq!(lib.full().get("p2").unwrap().total_songs, 6);
        for title in ["Source [Clean]", "NYE 2025 (DJ Mix) [Explicit]"] {
            lib.doc("p1").name = title.into();
            assert!(lib.full().is_empty());
        }
    }

    #[test]
    fn gta_deluxe_edition_folds_path_punctuation_without_clean() {
        let mut lib = Library::dated("GTA VI_ The Album", &[26, 5, 2, 1]);
        for (i, tag) in [
            "",
            " (Deluxe Edition) [Explicit]",
            " (Explicit)",
            " (Deluxe Edition)",
        ]
        .iter()
        .enumerate()
        {
            lib.doc(&format!("p{i}")).name = format!("GTA VI: The Album{tag}");
        }
        assert_eq!(lib.full().get("p1").unwrap().total_songs, 34);
        lib.doc("p3").name = "GTA VI: The Album (Clean)".into();
        assert!(lib.full().is_empty());
    }

    #[test]
    fn strong_tracks_cannot_bypass_edition_guards() {
        for title in ["Album (Clean)", "Album [Explicit]", "Album Deluxe"] {
            let mut lib = Library::dated("Album", &[4, 4]);
            lib.doc("p0").name = "Album".into();
            lib.doc("p1").name = title.into();
            assert!(lib.full().is_empty());
        }
    }

    #[test]
    fn streamed_native_rows_intern_paths_and_images() {
        // Set SONARA_DIRECTORY_RSS in a single-test process for the full budget check.
        let scale = std::env::var_os("SONARA_DIRECTORY_RSS").is_some();
        let rss = || {
            fs::read_to_string("/proc/self/status")
                .unwrap()
                .lines()
                .find(|s| s.starts_with("VmRSS:"))
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<usize>()
                .unwrap()
        };
        let baseline = scale.then(rss);
        let mut lib = Library::sample("Hyperdrama");
        let mut record = Record {
            doc: lib.rows[1].public.clone().unwrap(),
            updated_at: 1,
            copies: vec![],
        };
        let mut row = lib.facts["a-1"].clone();
        lib.store.begin(true, true);
        let count = if scale { 620_000 } else { 500 };
        for i in 0..count {
            let album = i / 10;
            record.doc.key.id = format!("{i:032x}");
            record.doc.edges[0].to.id = format!("{album:032x}");
            row["path"] = json!(format!("Artist/Album-{album:032x}/{i}.flac"));
            row["imageHash"] = json!(format!("{album:032x}"));
            row["trackNumber"] = json!(i % 10 + 1);
            lib.store.observe(&record, &row, &lib.hints);
        }
        assert_eq!(lib.store.cardinality(), (count, count / 10, count / 10));
        if let Some(before) = baseline {
            let delta = rss().saturating_sub(before);
            eprintln!("streamed {count} Native songs, directory RSS increase {delta} KiB");
            assert!(delta <= 20 * 1024);
        }
        lib.store.rollback(&mut lib.hints);
        assert_eq!(lib.store.cardinality(), (0, 0, 0));
    }

    #[test]
    fn justice_six_leaves() {
        let mut lib = Library::new();
        let examples = [
            ("NYE 2025", 18),
            ("Woman Worldwide", 2),
            ("Hyperdrama", 2),
            ("Audio, Video, Disco", 2),
            ("†", 6),
            ("A Cross Live", 3),
        ];
        for (i, (name, count)) in examples.into_iter().enumerate() {
            lib.add(&format!("a{i}"), name, name, 1..=8);
            for j in 1..count {
                lib.add(
                    &format!("f{i}-{j}"),
                    &format!("Piece {i} {j}"),
                    name,
                    8 + j..=8 + j,
                );
            }
        }
        let index = lib.full();
        for (i, (name, count)) in examples.into_iter().enumerate() {
            let group = index.get(&format!("a{i}")).unwrap();
            assert_eq!(group.member_ids.len(), count as usize);
            assert_eq!(group.total_songs, u64::from(7 + count));
            assert_eq!(group.display_name, name);
        }
    }

    #[test]
    fn gta_deluxe_explicit_release_is_complete() {
        let mut lib = Library::new();
        let name = "GTA VI The Album";
        lib.add("a", name, name, 1..=6);
        for (i, tag) in ["Deluxe", "Deluxe [Explicit]", "(Explicit)"]
            .into_iter()
            .enumerate()
        {
            let id = format!("b{i}");
            let n = i as u32 + 7;
            lib.add(&id, &format!("{name} {tag}"), name, n..=n);
            lib.facts.get_mut(&id).unwrap()["imageHash"] = json!(id);
        }
        for separate in ["GTA VI The Score", "Flower"] {
            lib.add(separate, separate, separate, 1..=12);
        }
        let idx = lib.full();
        assert_eq!(idx.get("a").unwrap().member_ids.len(), 4);
        assert!(idx.get("GTA VI The Score").is_none() && idx.get("Flower").is_none());
        lib.facts.get_mut("b2-9").unwrap()["trackNumber"] = json!(10);
        assert!(lib.full().is_empty());
    }

    #[test]
    fn independent_explicit_only_no_clean_or_repeated_tracks() {
        for title in ["evermore", "Eminem"] {
            for tag in [
                " (Explicit)",
                " [Explicit]",
                " Explicit",
                "(Explicit)",
                " [Explicit] Bonus",
                " (Clean)",
                " (Clean) [Explicit]",
            ] {
                let mut lib = Library::new();
                lib.add("a", title, title, 1..=6);
                lib.add("b", &format!("{title}{tag}"), title, 7..=7);
                assert_eq!(
                    !lib.full().is_empty(),
                    matches!(tag, " (Explicit)" | " [Explicit]"),
                    "{tag}"
                );
                lib.facts.get_mut("b-7").unwrap()["trackNumber"] = json!(1);
                assert!(lib.full().is_empty());
            }
        }
    }

    #[test]
    fn mixed_bins_and_clean_explicit_pairs_never_form_a_release() {
        for leaf in ["音乐大杂烩", "雜燴", "Misc", "Various Artists", "群星"] {
            assert!(Library::sample(leaf).full().is_empty(), "{leaf}");
        }
        let mut lib = Library::new();
        let leaf = "Hyperdrama (Clean)";
        lib.add("a", leaf, leaf, 1..=6);
        lib.add("b", "Hyperdrama [Explicit]", leaf, 7..=7);
        assert!(lib.full().is_empty());
    }

    #[test]
    fn roots_mixed_and_non_leaf_directories() {
        for leaf in [
            "Justice",
            "单曲",
            "追更合集",
            "Single",
            "Downloads",
            "unknown",
            "Greatest Hits",
            "Live",
        ] {
            assert!(Library::sample(leaf).full().is_empty(), "{leaf}");
        }
        let mut lib = Library::sample("Hyperdrama");
        lib.add("c", "Other", "Hyperdrama/Child", 1..=2);
        assert!(lib.full().is_empty());
        for path in [
            "file.flac",
            "../Justice/Hyperdrama/t",
            "/Music/Hyperdrama/t",
            "D:\\Music\\Hyperdrama\\t",
        ] {
            assert!(crate::native::physical::parent(path).is_none())
        }
        assert_eq!(
            crate::native::physical::parent("./Artist\\Album//t").as_deref(),
            Some("Artist/Album")
        );
    }

    #[test]
    fn sparse_score_does_not_join_a_complete_namesake_or_single_directories() {
        let mut lib = Library::new();
        lib.add("main", "Night Drive", "Night Drive", 1..=26);
        lib.add(
            "bonus",
            "Night Drive (Deluxe Edition)",
            "Night Drive",
            27..=34,
        );
        lib.add("same", "Night Drive", "Night Drive_ Original Score", 1..=1);
        lib.add(
            "score",
            "Night Drive: Original Score",
            "Night Drive_ Original Score",
            18..=18,
        );
        lib.add(
            "preview",
            "Night Drive Preview",
            "Night Drive_ Original Score",
            7..=9,
        );
        for (song, track) in [("preview-8", 12), ("preview-9", 36)] {
            lib.facts.get_mut(song).unwrap()["trackNumber"] = json!(track);
        }
        for number in 0..200 {
            let title = format!("Night Drive Theme {number}");
            lib.add(
                &format!("single{number}"),
                &title,
                &format!("{title} - Single"),
                1..=1,
            );
        }
        lib.date(2026);
        let index = lib.full();
        assert_eq!(index.get("main").unwrap().total_songs, 34);
        assert_eq!(index.by_id.len(), 2);
    }

    #[test]
    fn conflicting_evidence_and_track_coverage() {
        for (id, k, v) in [
            ("b-7", "folderId", json!("")),
            ("b", "minYear", json!(2024)),
            ("b", "maxYear", json!(0)),
            ("b-7", "trackNumber", json!(0)),
            ("b-7", "trackNumber", json!(9)),
            ("b-7", "trackNumber", json!(6)),
            ("b-7", "folderId", json!("another")),
            ("a-2", "path", json!("Elsewhere/f")),
            ("a-2", "path", Value::Null),
        ] {
            let mut lib = Library::sample("Hyperdrama");
            lib.facts.get_mut(id).unwrap()[k] = v;
            assert!(lib.full().is_empty(), "{id} {k}");
        }
        let mut lib = Library::sample("Hyperdrama");
        lib.facts.get_mut("b-7").unwrap()["trackNumber"] = json!(8);
        assert!(!lib.full().is_empty());
        for id in ["a", "b"] {
            lib.facts.get_mut(id).unwrap()["mbzAlbumId"] = json!(id)
        }
        assert!(lib.full().is_empty());
    }

    #[test]
    fn old_groups_cannot_bridge_singles_to_an_album() {
        let mut lib = Library::sample("Hyperdrama");
        lib.add("c", "Fragment", "エレファントカシマシ 单曲", 1..=1);
        let idx = lib.full();
        assert!(idx.get("a").is_none());
        assert_eq!(idx.get("c").unwrap().member_ids.len(), 2);
    }

    #[test]
    fn narrow_old_collision_split() {
        let mut lib = Library::new();
        lib.add("a", "Music Box", "Music Box", 1..=6);
        lib.add("b", "Music Box", "Singles", 1..=1);
        lib.facts.get_mut("b").unwrap()["imageHash"] = json!("other");
        assert!(!lib.full().is_empty());
        for k in ["minYear", "maxYear"] {
            lib.facts.get_mut("b").unwrap()[k] = json!(1995)
        }
        assert!(lib.full().is_empty());
        lib.facts.get_mut("b-1").unwrap()["discNumber"] = json!(1);
        assert!(!lib.full().is_empty());
    }

    #[test]
    fn leaf_member_cap_and_dominant_album_are_strict() {
        let name = "Hyperdrama";
        let mut lib = Library::new();
        lib.add("a", name, name, 1..=4);
        for n in 5..=67 {
            lib.add(&format!("b{n}"), &format!("Piece {n}"), name, n..=n);
        }
        assert_eq!(lib.full().get("a").unwrap().member_ids.len(), 64);
        lib.add("extra", "One more", name, 68..=68);
        assert!(lib.full().is_empty());
        for suffix in ["Part B", "Hyperdrama Deluxe"] {
            let mut lib = Library::new();
            lib.add("a", name, name, 1..=6);
            lib.add("b", suffix, name, 7..=10);
            assert!(lib.full().is_empty());
        }
    }

    #[test]
    fn different_artist_ids_need_a_substantial_va_main_and_no_explicit() {
        let mut lib = Library::sample("Hyperdrama");
        let fragment = lib.rows.iter_mut().find(|r| r.identity.id == "b").unwrap();
        fragment.public.as_mut().unwrap().edges[0].to.id = "different".into();
        assert!(lib.full().is_empty());
        lib.facts.get_mut("b").unwrap()["albumArtist"] = json!("Various Artists");
        assert!(lib.full().is_empty());
        lib.facts.get_mut("a").unwrap()["albumArtist"] = json!("Various Artists");
        assert!(!lib.full().is_empty());
        lib.rows
            .iter_mut()
            .find(|r| r.identity.id == "b")
            .unwrap()
            .public
            .as_mut()
            .unwrap()
            .name = "Hyperdrama [Explicit]".into();
        assert!(lib.full().is_empty());
    }

    #[test]
    fn moves_into_and_out_of_a_child_invalidate_the_parent() {
        let mut lib = Library::sample("Hyperdrama");
        lib.add("c", "Elsewhere", "Elsewhere", 1..=1);
        assert!(lib.full().get("a").is_some());
        for (i, path) in ["Justice/Hyperdrama/Bonus/t", "Justice/Elsewhere/t"]
            .into_iter()
            .enumerate()
        {
            lib.store.begin(false, false);
            lib.facts.get_mut("c-1").unwrap()["path"] = json!(path);
            lib.feed("c-1");
            assert_eq!(lib.index(&format!("next{i}")).get("a").is_some(), i == 1);
        }
        lib.store.begin(false, false);
        lib.facts.get_mut("b-7").unwrap()["trackNumber"] = json!(1);
        lib.feed("b-7");
        lib.store.rollback(&mut lib.hints);
        assert!(lib.index("next1").get("a").is_some());
    }

    #[test]
    fn each_disc_starts_at_one_and_every_member_must_be_visible() {
        let mut lib = Library::sample("Hyperdrama");
        lib.facts.get_mut("b-7").unwrap()["discNumber"] = json!(2);
        assert!(lib.full().is_empty());
        lib.facts.get_mut("b-7").unwrap()["trackNumber"] = json!(1);
        assert!(!lib.full().is_empty());
        lib.store.begin(false, false);
        lib.facts.get_mut("a").unwrap()["imageHash"] = json!("different");
        lib.feed("a");
        assert!(lib.index("g2").get("a").is_some());
        lib.facts.get_mut("a").unwrap()["imageHash"] = json!("cover");
        lib.store.begin(false, false);
        lib.feed("a");
        lib.rows
            .iter_mut()
            .find(|r| r.identity.id == "b-7")
            .unwrap()
            .public = None;
        assert!(lib.index("g3").is_empty());
    }

    #[test]
    fn recovery_is_bound_and_moves_update_both_leaves() {
        let mut lib = Library::sample("Hyperdrama");
        lib.add("c", "Woman Worldwide", "Woman Worldwide", 1..=6);
        assert!(lib.full().get("a").is_some());
        lib.store = Store::new(&lib.root);
        lib.hints.clear();
        lib.store.recover(&manifest("other"));
        assert!(lib.index("other").is_empty());
        lib.store.recover(&manifest("g1"));
        assert!(lib.index("g1").get("a").is_some());
        lib.store.begin(false, false);
        lib.feed("b-7");
        assert!(!lib.store.pending());
        lib.store.idle();
        lib.store.begin(false, false);
        lib.facts.get_mut("b-7").unwrap()["path"] = json!("Justice/Woman Worldwide/f");
        lib.feed("b-7");
        let idx = lib.index("g2");
        assert!(idx.get("a").is_none());
        assert_eq!(idx.get("b").unwrap().representative_id, "c");
    }
}

mod pagination {
    use super::*;
    use std::sync::Mutex;

    async fn service() -> (Mock, Arc<Mutex<Vec<usize>>>, Arc<AlbumIndex>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = Config {
            upstream: format!("http://{}", listener.local_addr().unwrap())
                .parse()
                .unwrap(),
            ..Default::default()
        };
        let log = Arc::new(Mutex::new(vec![]));
        let calls = log.clone();
        async fn origin(req: Request, calls: Arc<Mutex<Vec<usize>>>) -> axum::response::Response {
            let mut q = form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes())
                .into_owned()
                .collect::<HashMap<_, _>>();
            let post = req.method() == axum::http::Method::POST;
            let form = to_bytes(req.into_body(), 65536).await.unwrap();
            if post && form.is_empty() {
                return StatusCode::BAD_REQUEST.into_response();
            }
            q.extend(form_urlencoded::parse(&form).into_owned());
            let offset: usize = q["offset"].parse().unwrap();
            let size: usize = q["size"].parse().unwrap();
            calls.lock().unwrap().push(offset);
            if q.get("genre").map(String::as_str) != Some("A & B") || size > 500 {
                return StatusCode::BAD_REQUEST.into_response();
            }
            if q["u"] == "denied" || q["u"] == "expire" && offset > 0 {
                return StatusCode::FORBIDDEN.into_response();
            }
            if q["type"] == "large" {
                let rows = (offset..offset + size)
                    .map(|i| json!({"id":i.to_string()}))
                    .collect::<Vec<_>>();
                return json!({"subsonic-response":{"status":"ok","albumList2":{"album":rows}}})
                    .to_string()
                    .into_response();
            }
            let ids = ["part", "main", "solo", "main", "other", "last", "tail"];
            let start = if q["type"] == "repeat" { 0 } else { offset };
            let page = ids.iter().skip(start).take(size);
            if q["f"] == "xml" {
                let rows = page.map(|id| format!(
                    r#"<album id="{id}" name="A &amp; &quot;B&quot; &lt;C&gt;" sonaraMergedCount="7"/>"#
                )).collect::<String>();
                format!(r#"<subsonic-response status="ok"><albumList2>{rows}</albumList2></subsonic-response>"#).into_response()
            } else {
                let rows = page.map(|id| json!({"id":id})).collect::<Vec<_>>();
                json!({"subsonic-response":{"status":"ok","albumList2":{"album":rows}}})
                    .to_string()
                    .into_response()
            }
        }
        let app = Router::new().fallback(move |req: Request| origin(req, calls.clone()));
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let index = Arc::new(discs());
        (
            Mock {
                app: managed_router(cfg, Forward, Active(index.clone())).unwrap(),
                task,
                calls: Default::default(),
            },
            log,
            index,
        )
    }
    fn url(user: &str, offset: usize, sort: &str) -> String {
        format!("/rest/getAlbumList2.view?u={user}&f=json&type={sort}&genre=A+%26+B&size=2&offset={offset}")
    }
    fn ids(raw: &str) -> Vec<String> {
        json_body(raw)["subsonic-response"]["albumList2"]["album"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["id"].as_str().unwrap().into())
            .collect()
    }
    #[tokio::test]
    async fn far_offset_is_bounded_by_32_raw_pages() {
        let (mock, log, _) = service().await;
        assert!(ids(&mock.get(&url("web", 20_000, "large")).await).is_empty());
        assert_eq!(
            *log.lock().unwrap(),
            (0..32).map(|i| i * 500).collect::<Vec<_>>()
        );
    }
    #[tokio::test]
    async fn fills_across_batches_and_resumes_without_duplicates() {
        let (mock, log, _) = service().await;
        let first = mock.get(&url("web", 0, "newest")).await;
        assert_eq!(ids(&first), ["main", "solo"]);
        assert_eq!(
            json_body(&first)["subsonic-response"]["albumList2"]["album"][0]["sonaraMergedCount"],
            2
        );
        assert_eq!(
            ids(&mock.get(&url("web", 2, "newest")).await),
            ["other", "last"]
        );
        assert_eq!(ids(&mock.get(&url("web", 4, "newest")).await), ["tail"]);
        assert_eq!(*log.lock().unwrap(), [0, 2, 3, 5, 6]);
    }
    #[tokio::test]
    async fn credentials_filters_and_generation_are_isolated() {
        let (mock, log, index) = service().await;
        for next in [
            url("other", 2, "newest"),
            url("web", 2, "byYear"),
            format!("{}&p=second", url("web", 2, "newest")),
            format!("{}&musicFolderId=2", url("web", 2, "newest")),
            url("web", 2, "newest"),
        ] {
            mock.get(&url("web", 0, "newest")).await;
            if next == url("web", 2, "newest") {
                index.invalidate_cursors()
            }
            log.lock().unwrap().clear();
            assert_eq!(ids(&mock.get(&next).await), ["other", "last"]);
            assert_eq!(log.lock().unwrap()[0], 0);
        }
        for u in ["denied", "expire"] {
            let (code, _) = mock
                .call(
                    Request::get(url(u, 0, "newest"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await;
            assert_eq!(code, 403);
        }
    }
    #[tokio::test]
    async fn post_xml_and_random_or_repeating_pages() {
        let (mock, log, _) = service().await;
        let (status, xml) = mock
            .call(
                Request::post("/rest/getAlbumList2?u=web")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(Body::from(
                        "genre=A+%26+B&size=2&offset=0&f=xml&type=newest",
                    ))
                    .unwrap(),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(xml.matches("<album ").count(), 2);
        assert!(!xml.contains("sonara"));
        assert!(xml.contains("A &amp; &quot;B&quot; &lt;C&gt;"));
        log.lock().unwrap().clear();
        assert_eq!(ids(&mock.get(&url("web", 0, "random")).await), ["main"]);
        assert_eq!(*log.lock().unwrap(), [0]);
        log.lock().unwrap().clear();
        assert_eq!(ids(&mock.get(&url("web", 0, "repeat")).await), ["main"]);
        assert_eq!(*log.lock().unwrap(), [0, 2]);
    }
}
