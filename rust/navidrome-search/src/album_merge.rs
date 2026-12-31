//! The checkpoint is ordered by kind (album, artist, song). Only duplicates
//! and physical candidates survive the first pass. Count songs at view installation.
use search_runtime::{
    isolation::Member,
    search_sidecar::{
        analysis::normalized,
        wire::{Doc, EdgeRole},
    },
    Kind,
};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

pub(crate) mod directory;

pub(crate) fn norm(raw: &str) -> String {
    // Precomposed kana, unified Han and plain ASCII need no compatibility
    // decomposition, case expansion or composition across codepoints.
    if !raw.contains("  ")
        && raw
            .chars()
            .all(|c| matches!(c,' '..='~'|'·'|'ぁ'..='ゖ'|'ァ'..='ヺ'|'ー'|'・'|'一'..='鿿'))
    {
        raw.trim().to_ascii_lowercase()
    } else {
        normalized(raw)
    }
}
fn disc(raw: &str) -> Option<(&str, u32)> {
    let s = raw.trim_end();
    let (body, open) = if let Some(t) = s.strip_suffix(']') {
        (t, Some('['))
    } else if let Some(t) = s.strip_suffix(')') {
        (t, Some('('))
    } else {
        (s, None)
    };
    let body = body.trim_end();
    let letters = body.trim_end_matches(|c: char| c.is_ascii_digit());
    let n = body[letters.len()..]
        .parse::<u32>()
        .ok()
        .filter(|n| *n > 0)?;
    let letters = letters.trim_end();
    let prefix = ["disc", "cd"].into_iter().find_map(|tag| {
        let (before, tail) = letters.split_at_checked(letters.len().checked_sub(tag.len())?)?;
        tail.eq_ignore_ascii_case(tag).then_some(before)
    })?;
    let before = match open {
        Some(bracket) => prefix.trim_end().strip_suffix(bracket)?,
        None if prefix.ends_with([' ', '-', ':', '–', '—']) => prefix,
        _ => return None,
    };
    let base = before.trim_end_matches([' ', '-', ':', '–', '—']);
    (!base.is_empty()).then_some((base, n))
}

#[derive(Default)]
pub(crate) struct Hints(HashMap<String, Hint>);
#[derive(serde::Serialize, serde::Deserialize)]
struct Hint {
    updated: i64,
    library: String,
    artist: String,
    mbid: String,
    cover: String,
    count: u64,
    seconds: u64,
    #[serde(default)]
    complete_year: bool,
}
impl Hints {
    pub fn clear(&mut self) {
        self.0.clear()
    }
    pub fn observe(&mut self, id: &str, library: &str, updated: i64, row: &serde_json::Value) {
        let field = |keys: &[&str]| {
            keys.iter()
                .find_map(|k| row[k].as_str().map(str::trim).filter(|s| !s.is_empty()))
                .unwrap_or_default()
                .to_owned()
        };
        let artist = field(&["albumArtist", "album_artist", "artist"]);
        let cover = field(&["coverArt", "cover_art", "coverArtId", "cover_art_id"]);
        let mbid = field(&[
            "mbzAlbumId",
            "mbid",
            "musicBrainzId",
            "mbz_album_id",
            "albumMbid",
            "album_mbid",
        ]);
        let count = row["songCount"]
            .as_u64()
            .or_else(|| row["song_count"].as_u64())
            .unwrap_or_default();
        let seconds = row["duration"].as_f64().unwrap_or_default().round() as u64;
        self.0.insert(
            id.to_owned(),
            Hint {
                updated,
                library: library.to_owned(),
                artist,
                cover,
                mbid,
                count,
                seconds,
                complete_year: crate::native::physical::year(row) != 0,
            },
        );
    }
}
fn words(s: &str) -> impl Iterator<Item = &str> {
    s.split(|c: char| !c.is_alphanumeric())
        .flat_map(|mut word| {
            std::iter::from_fn(move || {
                let first = word.chars().next()?;
                let end = word
                    .find(|c: char| {
                        c.is_ascii() != first.is_ascii()
                            || c.is_ascii_digit() != first.is_ascii_digit()
                    })
                    .unwrap_or(word.len());
                let (token, rest) = word.split_at(end);
                word = rest;
                Some(token)
            })
        })
}
fn edition_word(word: &str) -> bool {
    matches!(
        word,
        "remaster"
            | "remastered"
            | "deluxe"
            | "edition"
            | "expanded"
            | "anniversary"
            | "special"
            | "bonus"
            | "version"
            | "reissue"
            | "limited"
            | "standard"
            | "mono"
            | "stereo"
            | "explicit"
            | "clean"
    )
}
fn title_modifier(word: &str) -> bool {
    edition_word(word)
        || matches!(
            word,
            "disc"
                | "cd"
                | "box"
                | "set"
                | "complete"
                | "ultimate"
                | "original"
                | "the"
                | "a"
                | "an"
                | "of"
                | "and"
                | "my"
                | "golden"
                | "super"
                | "very"
                | "digitally"
                | "years"
                | "year"
                | "tracks"
                | "track"
        )
}
// Packaging, disc numbering and regional/edition brackets are metadata, not
// part of the title core. Dropping them symmetrically keeps single-word
// generic roots working for every parenthetical spelling.
fn title_words(mut title: &str) -> Vec<&str> {
    let mut tokens = Vec::new();
    while let Some(start) = title.find(['(', '[']) {
        let close = if title.as_bytes()[start] == b'(' {
            ')'
        } else {
            ']'
        };
        let Some((_, tail)) = title[start + 1..].split_once(close) else {
            break;
        };
        tokens.extend(words(&title[..start]));
        title = tail;
    }
    tokens.extend(words(title));
    tokens
}
fn roman_number(word: &str) -> bool {
    matches!(
        word,
        "i" | "ii"
            | "iii"
            | "iv"
            | "v"
            | "vi"
            | "vii"
            | "viii"
            | "ix"
            | "x"
            | "xi"
            | "xii"
            | "xiii"
            | "xiv"
            | "xv"
            | "xvi"
            | "xvii"
            | "xviii"
            | "xix"
            | "xx"
    )
}
fn volume_number(s: &str) -> bool {
    !s.is_empty()
        && (s.bytes().all(|b| b.is_ascii_digit()) || s.bytes().all(|b| b"ivxlcdm".contains(&b)))
}
fn disc_pack_number(word: &str) -> bool {
    let unit = word.trim_start_matches(|c: char| c.is_ascii_digit());
    unit.len() < word.len() && (unit.is_empty() || disc_pack_unit(unit))
}
fn disc_pack_unit(unit: &str) -> bool {
    matches!(unit, "s" | "st" | "nd" | "rd" | "th" | "cd" | "disc")
}
// Rule A: compilation roots are hard generic markers.
// Any packaging, volume, edition, remaster, year, region or disc annotation
// around them is irrelevant; cross-artist merging must never see these titles.
fn hard_generic_root(title: &str) -> bool {
    const PHRASES: &[&[&str]] = &[
        &["greatest", "hits"],
        &["best", "hits"],
        &["best", "of"],
        &["best", "album"],
        &["the", "best"],
        &["love", "songs"],
        &["top", "hits"],
        &["super", "hits"],
        &["singles", "collection"],
        &["platinum", "collection"],
        &["ultimate", "collection"],
        &["complete", "collection"],
        // Both soundtrack phrases also cover the "Original" variants.
        &["motion", "picture", "soundtrack"],
        &["game", "soundtrack"],
        &["anthology"],
    ];
    const CJK: &[&str] = &[
        "精选",
        "精选集",
        "新歌精选",
        "新曲精选",
        "ベストアルバム",
        "ゴールデンベスト",
        "スーパーベスト",
        "ベスト",
        "精選",
        "精選集",
        "新歌精選",
        "新曲精選",
    ];
    let matches_root = |tokens: &[&str]| {
        let compact = tokens.concat();
        CJK.iter().any(|root| compact.contains(root))
            || PHRASES
                .iter()
                .any(|phrase| tokens.windows(phrase.len()).any(|w| w == *phrase))
    };
    // Check inside brackets first, then catch phrases split by edition notes.
    matches_root(&words(title).collect::<Vec<_>>())
        || title.contains(['(', '[']) && matches_root(&title_words(title))
}
// Take the longest suffix first so "Essential Singles" cannot be split as
// "Essentials" + "ingles".
const GENERIC_ROOTS: &[&str] = &[
    "greatest",
    "bestof",
    "best",
    "tophits",
    "hits",
    "collection",
    "anthology",
    "essentials",
    "essential",
    "singles",
    "lovesongs",
    "love",
    "ballads",
    "ost",
    "originalsoundtrack",
    "soundtrack",
    "live",
    "unplugged",
    "demos",
    "demo",
    "ep",
    "untitled",
    "新歌精选集",
    "新曲精选集",
    "新歌精选",
    "新曲精选",
    "精选集",
    "精选",
    "原声带",
    "原声大碟",
    "新歌精選集",
    "新曲精選集",
    "新歌精選",
    "新曲精選",
    "精選集",
    "精選",
    "原聲帶",
    "原聲大碟",
    "ベストアルバム",
    "ベスト",
];
fn is_generic_title(title: &str) -> bool {
    hard_generic_root(title)
        || title
            .split_once([':', '：'])
            .is_some_and(|(core, _)| generic_core(core))
        || generic_core(title)
}
fn generic_core(title: &str) -> bool {
    const VOLUME: [&str; 4] = ["vol", "volume", "part", "pt"];
    let mut words = title_words(title).into_iter().peekable();
    let mut core = String::new();
    while let Some(word) = words.next() {
        // Number and suffix now arrive separately, including 25th and 80s.
        if disc_pack_number(word) {
            words.next_if(|unit| disc_pack_unit(unit));
            continue;
        }
        if title_modifier(word)
            || roman_number(word)
            || word == "all" && words.next_if_eq(&"time").is_some()
            || VOLUME.contains(&word) && words.next_if(|n| volume_number(n)).is_some()
            || VOLUME
                .iter()
                .any(|v| word.strip_prefix(v).is_some_and(volume_number))
        {
            continue;
        }
        core.push_str(word);
    }
    // Ignore separators within O.S.T. and 新歌+精选.
    let mut rest = core.as_str();
    while !rest.is_empty() {
        let Some(prefix) = GENERIC_ROOTS
            .iter()
            .find_map(|root| rest.strip_suffix(root))
        else {
            return false;
        };
        rest = prefix;
    }
    true
}
// Evidence for one complete physical album membership, never a tag path.
struct ReleasePart {
    id: String,
    title: String,
    artist: String,
    credit: String,
    mbid: String,
    group: String,
    // None records conflicting nonzero album bounds, Some(0) an unknown year.
    year: Option<u64>,
    songs: usize,
    declared: u64,
    artist_leaf: bool,
    complete_year: bool,
}

fn forbidden(leaf: &str) -> bool {
    let compact: String = leaf.chars().filter(|c| c.is_alphanumeric()).collect();
    leaf.is_empty()
        || matches!(
            compact.as_str(),
            "misc" | "miscellaneous" | "variousartists" | "群星"
        )
        || [
            "单曲",
            "單曲",
            "singles",
            "downloads",
            "unknown",
            "追更",
            "杂烩",
            "雜燴",
            "thefirsttake",
        ]
        .iter()
        .any(|s| compact.contains(s))
}

// Only compare names within a proven leaf. Never fold physical path identity
// or apply this looser comparison to the cross-directory title index.
fn title_key(normalized: &str) -> String {
    use search_runtime::search_sidecar::analysis::{analyze, han};
    let mut key = if normalized.chars().any(han) {
        analyze(normalized).simple
    } else {
        normalized.to_owned()
    };
    key.retain(char::is_alphanumeric);
    if key.is_empty() {
        return normalized.to_owned();
    }
    key
}

fn edition_root(title: &str) -> Option<(&str, bool)> {
    let explicit = [" (explicit)", " [explicit]"]
        .into_iter()
        .find_map(|tag| title.strip_suffix(tag));
    let base = explicit.unwrap_or(title);
    let root = [
        " (deluxe)",
        " [deluxe]",
        " deluxe",
        " (deluxe edition)",
        " [deluxe edition]",
    ]
    .into_iter()
    .find_map(|tag| base.strip_suffix(tag))
    .unwrap_or(base);
    (!root.is_empty() && !words(root).any(|w| matches!(w, "clean" | "explicit" | "deluxe")))
        .then_some((root, explicit.is_some()))
}

#[derive(Default)]
struct TrackEvidence {
    positions: HashMap<u32, HashSet<u32>>,
    years: HashSet<u64>,
    artists: HashMap<String, usize>,
    mbid: String,
}

impl TrackEvidence {
    fn covers(&self, total: usize, percent: usize, require_first: bool) -> bool {
        self.positions.values().map(HashSet::len).sum::<usize>() == total
            && self.positions.values().all(|tracks| {
                let max = tracks.iter().max().copied().unwrap_or_default() as usize;
                (!require_first || tracks.contains(&1)) && tracks.len() * 100 >= max * percent
            })
    }
}

fn release(leaf: &str, mut parts: Vec<ReleasePart>, tracks: TrackEvidence) -> Option<Vec<String>> {
    if !(2..=64).contains(&parts.len())
        || parts
            .iter()
            .any(|p| p.artist_leaf || disc(&p.title).is_some())
    {
        return None;
    }
    for values in [
        parts
            .iter()
            .map(|p| &p.mbid)
            .chain([&tracks.mbid])
            .collect::<HashSet<_>>(),
        parts.iter().map(|p| &p.group).collect(),
    ] {
        if values.iter().filter(|v| !v.is_empty()).count() > 1 {
            return None;
        }
    }
    let total = parts.iter().map(|p| p.songs).sum::<usize>();
    if !tracks.covers(total, 60, false)
        || !tracks.positions.values().flatten().any(|&n| n >= 2)
        || total == 2
            && !tracks
                .positions
                .values()
                .any(|t| t.contains(&1) && t.contains(&2))
    {
        return None;
    }
    // Embedded artwork IDs can be unique per recording. A coherent track
    // sequence and track-weighted credits are independent of those IDs.
    let dominant = tracks.artists.values().any(|&n| n * 4 >= total * 3);
    if !dominant && !tracks.years.is_empty() {
        let year = *tracks.years.iter().next()?;
        if tracks.years.len() != 1
            || parts
                .iter()
                .any(|p| !matches!(p.year, Some(y) if y == 0 || y == year))
        {
            return None;
        }
    }
    let key = title_key(leaf);
    parts.sort_unstable_by(|a, b| b.songs.cmp(&a.songs).then(a.id.cmp(&b.id)));
    // A named release ending in " - Single" is distinct from a singles bin.
    // Require a matching titled member, including for artist-prefixed paths.
    if key.contains("single")
        && !parts.iter().any(|p| {
            p.title
                .strip_suffix(" - single")
                .is_some_and(|base| !base.is_empty() && key.contains(&title_key(&p.title)))
        })
    {
        return None;
    }
    let main = &parts[0];
    // A Native album summary may still include a missing recording. Accept
    // one internal gap only for the matching main release. Every visible
    // member is still checked against the bound inventory at installation.
    for p in &parts {
        if p.declared != 0
            && p.declared != p.songs as u64
            && !(p.id == main.id
                && title_key(&p.title) == key
                && dominant
                && !tracks.years.is_empty()
                && p.declared == p.songs as u64 + 1
                && tracks.positions.len() == 1
                && tracks
                    .positions
                    .values()
                    .any(|t| t.contains(&1) && t.iter().max().copied() == Some(total as u32 + 1)))
        {
            return None;
        }
    }
    let (root, _) = edition_root(leaf)?;
    // In a continuous DJ mix, a source single can carry its own edition
    // suffix. Never exempt Clean, or an alternate edition of the mix itself.
    let mix = leaf.ends_with("(dj mix)")
        && main.title == leaf
        && tracks.years.len() == 1
        && tracks.covers(total, 100, true);
    let mut edition = false;
    let mut explicit = false;
    let mut same_root = true;
    for p in &parts {
        let (base, tag) = edition_root(&p.title)?;
        if mix && base != p.title {
            if p.songs != 1 || title_key(base) == key {
                return None;
            }
            continue;
        }
        edition |= base != p.title;
        explicit |= tag;
        same_root &= title_key(base) == title_key(root);
    }
    // No dated tracks, or explicit edition labels: require the original
    // dominant title and complete, consistent album summaries as well.
    if tracks.years.is_empty() || edition || root != leaf {
        let va = main.songs >= 4 && compilation_credit(&main.credit) && !explicit;
        let year = main.year?;
        if year == 0
            || tracks.years.iter().any(|&y| y != year)
            || title_key(&main.title) != key
            || main.songs == parts[1].songs
            || parts.iter().any(|p| {
                !p.complete_year
                    || p.year != main.year
                    || p.artist.is_empty()
                    || !va && p.artist != main.artist
                    || p.title != "†" && is_generic_title(&p.title)
            })
            || !tracks.covers(total, if edition { 100 } else { 80 }, true)
        {
            return None;
        }
        if edition {
            if !same_root || main.songs * 3 < total * 2 {
                return None;
            }
        } else if main.songs < 4 || parts[1..].iter().any(|p| p.songs > 3) {
            return None;
        }
    }
    if let Some(i) = parts.iter().position(|p| title_key(&p.title) == key) {
        parts[..=i].rotate_right(1);
    }
    Some(parts.into_iter().map(|p| p.id).collect())
}

fn compilation_credit(name: &str) -> bool {
    matches!(name, "various artists" | "v.a." | "群星" | "オムニバス")
}

fn various_credit(name: &str) -> bool {
    compilation_credit(name) || matches!(name, "various" | "v.a" | "va")
}

#[derive(Default, Clone)]
struct Album {
    id: String,
    library: String,
    title: String,
    artist: String,
    aa: String,
    core: Vec<String>,
    composers: Vec<String>,
    mbid: String,
    cover: String,
    disc_num: Option<u32>,
    songs: u64,
    ms: u64,
    fallback: (u64, u64),
}
#[derive(Clone, Copy)]
enum DiscEvidence {
    None,
    Partial,
    ExplicitSet,
}
impl DiscEvidence {
    fn for_group(group: &[Album]) -> Self {
        let numbers: HashSet<_> = group.iter().filter_map(|a| a.disc_num).collect();
        if numbers.is_empty() {
            return Self::None;
        }
        // Rule B: a Various Artists entry is a compilation anchor only when
        // it is itself a substantial disc. One-to-three-song VA fragments
        // must never bridge complete albums by different artists.
        if numbers.len() >= 2
            && group.iter().all(|a| a.disc_num.is_some())
            && group.iter().any(|a| a.songs >= 4 && a.compilation_credit())
        {
            Self::ExplicitSet
        } else {
            Self::Partial
        }
    }
}
impl Album {
    fn artist(&mut self, artist: &str) {
        self.artist = artist.to_owned();
        self.aa = norm(artist);
        if !self.various() {
            let end = [" feat.", " featuring ", " ft.", "(cv:"]
                .iter()
                .filter_map(|s| self.aa.find(s))
                .min()
                .unwrap_or(self.aa.len());
            self.core = self.aa[..end]
                .split(['&', '×', ',', '、', ';'])
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
        }
    }
    fn compilation_credit(&self) -> bool {
        compilation_credit(&self.aa)
    }
    fn various(&self) -> bool {
        various_credit(&self.aa)
    }
    fn compatible(&self, b: &Self, discs: DiscEvidence, short: bool) -> bool {
        if self.aa == b.aa {
            return true;
        }
        // Complete albums with different credits must identify distinct discs.
        if self.songs >= 4
            && b.songs >= 4
            && !matches!((self.disc_num, b.disc_num), (Some(x), Some(y)) if x != y)
        {
            return false;
        }
        // The full-album guard above still applies to every pair on one disc.
        if matches!(discs, DiscEvidence::ExplicitSet)
            || self.core.iter().any(|a| b.core.contains(a))
        {
            return true;
        }
        if matches!(discs, DiscEvidence::Partial) {
            return self.composers.iter().any(|id| b.composers.contains(id));
        }
        short
            || [self, b].iter().any(|x| {
                x.various()
                    || x.aa.is_empty()
                    || x.aa.contains("cv:")
                    || x.aa.contains("feat.")
                    || x.core.len() > 1
            })
    }
}
#[derive(Default)]
pub struct AlbumIndex {
    cursor_epoch: std::sync::atomic::AtomicU64,
    by_id: HashMap<String, Arc<Group>>,
    single_library: Option<String>,
}
pub(crate) struct Group {
    pub representative_id: String,
    pub library: String,
    pub display_name: String,
    pub display_artist: String,
    pub cover: String,
    pub member_ids: Vec<String>,
    pub discs: HashMap<String, u32>,
    pub total_songs: u64,
    pub total_duration: u64,
}
impl AlbumIndex {
    pub(crate) fn with_single_library(mut self, library: Option<String>) -> Self {
        self.single_library = library;
        self
    }
    pub(crate) fn single_library(&self) -> Option<&str> {
        self.single_library.as_deref()
    }
    pub(crate) fn invalidate_cursors(&self) {
        self.cursor_epoch
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }
    pub(crate) fn cursor_epoch(&self) -> u64 {
        self.cursor_epoch.load(std::sync::atomic::Ordering::Acquire)
    }
    pub(crate) fn get(&self, id: &str) -> Option<&Arc<Group>> {
        self.by_id.get(id)
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
    fn insert(&mut self, members: Vec<Album>) {
        self.insert_group(members, false)
    }
    fn insert_group(&mut self, mut members: Vec<Album>, physical: bool) {
        if !(2..=64).contains(&members.len()) {
            return;
        }
        // Physical proposals already carry their representative first.
        if !physical {
            members.sort_unstable_by(|a, b| {
                a.cover
                    .is_empty()
                    .cmp(&b.cover.is_empty())
                    .then(b.songs.cmp(&a.songs))
                    .then(a.id.cmp(&b.id))
            });
        }
        let rep = &members[0];
        if members.iter().any(|album| album.library != rep.library) {
            return;
        }
        let group = Arc::new(Group {
            representative_id: rep.id.clone(),
            library: rep.library.clone(),
            display_name: rep.title.clone(),
            display_artist: rep.artist.clone(),
            cover: rep.cover.clone(),
            member_ids: members.iter().map(|a| a.id.clone()).collect(),
            discs: members
                .iter()
                .filter_map(|a| Some((a.id.clone(), a.disc_num?)))
                .collect(),
            total_songs: members.iter().map(|a| a.songs).fold(0, u64::saturating_add),
            total_duration: members.iter().map(|a| a.ms).fold(500, u64::saturating_add) / 1000,
        });
        for id in &group.member_ids {
            self.by_id.insert(id.clone(), group.clone());
        }
    }
    fn cluster(&mut self, title: &str, albums: Vec<Album>) {
        // Unknown MBIDs must never bridge two distinct known releases.
        let multiple = albums
            .iter()
            .filter(|a| !a.mbid.is_empty())
            .map(|a| &a.mbid)
            .collect::<HashSet<_>>()
            .len()
            > 1;
        let mut releases = HashMap::new();
        for album in albums {
            releases
                .entry(if multiple {
                    album.mbid.clone()
                } else {
                    String::new()
                })
                .or_insert_with(Vec::new)
                .push(album);
        }
        let generic_title = is_generic_title(title);
        for group in releases.into_values() {
            let discs = DiscEvidence::for_group(&group);
            let short = group.iter().filter(|a| a.songs <= 3).count() * 2 >= group.len();
            let compatible = group.len() <= 64
                && !generic_title
                && group
                    .iter()
                    .enumerate()
                    .all(|(i, a)| group[..i].iter().all(|b| a.compatible(b, discs, short)));
            if compatible {
                self.insert(group)
            } else {
                let mut artists = HashMap::new();
                for album in group {
                    // A compilation credit cannot identify a generic release.
                    // Valid physical proposals are installed separately.
                    if generic_title && (album.aa.is_empty() || album.various()) {
                        continue;
                    }
                    artists
                        .entry(album.aa.clone())
                        .or_insert_with(Vec::new)
                        .push(album);
                }
                for members in artists.into_values() {
                    self.insert(members)
                }
            }
        }
    }
}
#[derive(Default)]
pub(crate) struct Builder {
    leaves: Vec<Vec<String>>,
    buckets: Vec<(String, Vec<Album>)>,
    lookup: HashMap<String, (usize, usize)>,
}
impl Builder {
    #[cfg(test)]
    pub fn new(rows: &[Member], hints: &Hints) -> Self {
        Self::with_leaves(rows, hints, vec![], None)
    }
    pub fn with_leaves(
        rows: &[Member],
        hints: &Hints,
        leaves: Vec<Vec<String>>,
        store: Option<&directory::Store>,
    ) -> Self {
        let required: HashSet<_> = leaves.iter().flatten().collect();
        let end = rows.partition_point(|r| r.identity.kind == "album");
        let mut titles = HashMap::with_capacity(end);
        let mut duplicates: Vec<Vec<_>> = vec![];
        for (i, row) in rows[..end].iter().enumerate() {
            let Some(d) = &row.public else { continue };
            if i > 0 && rows[i - 1].identity.id == d.key.id
                || rows
                    .get(i + 1)
                    .is_some_and(|r| r.identity.kind == "album" && r.identity.id == d.key.id)
            {
                continue;
            }
            let mut title = norm(&d.name);
            let number = disc(&title).map(|(base, n)| (base.len(), n));
            if let Some((len, _)) = number {
                title.truncate(len)
            }
            if title.is_empty() {
                continue;
            }
            let candidate = (d, row.updated_at, number.map(|(_, n)| n));
            // Most titles are unique. Avoid a heap allocation for each of them.
            use std::collections::hash_map::Entry;
            match titles.entry((&d.library, title)) {
                Entry::Vacant(slot) => {
                    slot.insert((candidate, None));
                }
                Entry::Occupied(mut entry) => {
                    let (first, slot) = entry.get_mut();
                    let position = *slot.get_or_insert_with(|| {
                        duplicates.push(vec![*first]);
                        duplicates.len() - 1
                    });
                    duplicates[position].push(candidate);
                }
            }
        }
        let mut result = Self::default();
        let mut need = HashMap::new();
        for ((library, title), (first, slot)) in titles {
            let docs = match slot {
                Some(slot) => std::mem::take(&mut duplicates[slot]),
                None if required.contains(&first.0.key.id) => vec![first],
                None => continue,
            };
            let bucket = result.buckets.len();
            let mut albums = Vec::with_capacity(docs.len());
            for (d, updated, disc_num) in docs {
                let id = &d.key.id;
                let current = hints.0.get(id);
                let stored = store.filter(|_| current.is_none()).and_then(|s| s.hint(id));
                let hint = current
                    .or(stored.as_ref())
                    .filter(|h| h.updated == updated && h.library == *library);
                let name = disc(&d.name)
                    .map(|(base, _)| base)
                    .unwrap_or(if disc_num.is_some() { &title } else { &d.name });
                let mut album = Album {
                    id: id.clone(),
                    library: library.clone(),
                    title: name.into(),
                    disc_num,
                    composers: d
                        .edges
                        .iter()
                        .filter(|e| e.role == EdgeRole::Artist)
                        .map(|e| e.to.id.clone())
                        .collect(),
                    mbid: d
                        .mbid
                        .as_deref()
                        .unwrap_or_default()
                        .trim()
                        .to_ascii_lowercase(),
                    ..Default::default()
                };
                if let Some(h) = hint {
                    if !h.mbid.is_empty() {
                        album.mbid = h.mbid.to_ascii_lowercase()
                    }
                    if crate::native::metadata(&h.cover) {
                        album.cover = h.cover.clone()
                    }
                    album.fallback = (h.count, h.seconds.saturating_mul(1000));
                    if crate::native::metadata(&h.artist) {
                        album.artist(&h.artist)
                    }
                }
                let slot = (bucket, albums.len());
                if album.artist.is_empty() {
                    if let Some(edge) = d.edges.iter().find(|e| e.role == EdgeRole::AlbumArtist) {
                        album.aa = format!("id:{}", edge.to.id);
                        need.entry((library, &edge.to.id))
                            .or_insert_with(Vec::new)
                            .push(slot);
                    }
                }
                result.lookup.insert(id.clone(), slot);
                albums.push(album);
            }
            result.buckets.push((title, albums));
        }
        for member in rows[end..]
            .iter()
            .take_while(|r| r.identity.kind == "artist")
        {
            if need.is_empty() {
                break;
            }
            if let Some(d) = &member.public {
                if let Some(slots) = need.remove(&(&d.library, &d.key.id)) {
                    for (bucket, i) in slots {
                        result.buckets[bucket].1[i].artist(&d.name)
                    }
                }
            }
        }
        result.leaves = leaves;
        result
    }
    pub fn count(&mut self, d: &Doc) {
        if d.key.kind != Kind::Song || self.lookup.is_empty() {
            return;
        }
        if let Some(edge) = d.edges.iter().find(|e| e.role == EdgeRole::Album) {
            if let Some(&(bucket, i)) = self.lookup.get(&edge.to.id) {
                let a = &mut self.buckets[bucket].1[i];
                if a.library != d.library {
                    return;
                }
                a.songs += 1;
                a.ms = a.ms.saturating_add(d.duration_ms.unwrap_or_default());
            }
        }
    }
    #[cfg(test)]
    pub fn finish(self) -> AlbumIndex {
        self.build(None)
    }
    pub fn finish_with(self, store: &directory::Store) -> AlbumIndex {
        self.build(Some(store))
    }
    fn build(self, store: Option<&directory::Store>) -> AlbumIndex {
        let mut proposals = Vec::new();
        let mut reserved = HashSet::new();
        for ids in self.leaves {
            let mut dated = false;
            let members: Option<Vec<_>> = ids
                .iter()
                .map(|id| {
                    let &(bucket, i) = self.lookup.get(id)?;
                    let album = &self.buckets[bucket].1[i];
                    // Count actual checkpoint edges, not the album summary.
                    dated |= store?.validate_member(id, album.songs)?;
                    let mut member = album.clone();
                    if member.ms == 0 {
                        member.ms = member.fallback.1;
                    }
                    Some(member)
                })
                .collect();
            if let Some(members) = members {
                // Never let title clustering consume a fragment of a proven
                // release, even if another leaf uses that very same title.
                if dated {
                    reserved.extend(ids);
                }
                proposals.push(members)
            }
        }
        let mut index = AlbumIndex::default();
        for (title, mut albums) in self.buckets {
            albums.retain(|a| !reserved.contains(&a.id));
            for a in &mut albums {
                if a.songs == 0 {
                    a.songs = a.fallback.0;
                }
                if a.ms == 0 {
                    a.ms = a.fallback.1;
                }
            }
            if albums.len() > 1 {
                index.cluster(&title, albums)
            }
        }
        if let Some(store) = store {
            let split: Vec<_> = index
                .by_id
                .iter()
                .filter(|(id, g)| **id == g.representative_id && store.collision(g))
                .map(|(_, g)| g.clone())
                .collect();
            for group in split {
                for id in &group.member_ids {
                    index.by_id.remove(id);
                }
            }
        }
        // Undated proposals still yield to conflicting legacy groups.
        // Never union overlapping components.
        for members in proposals {
            if members.iter().all(|a| {
                index.get(&a.id).is_none_or(|g| {
                    g.member_ids
                        .iter()
                        .all(|id| members.iter().any(|b| b.id == *id))
                })
            }) {
                index.insert_group(members, true)
            }
        }
        index
    }
}
use crate::subsonic::codec::{Obj, V};
impl Group {
    pub(crate) fn project(&self, row: &mut Obj, json: bool) {
        let name = if row.contains_key("title") && !row.contains_key("name") {
            "title"
        } else {
            "name"
        };
        row.insert("id".into(), V::Str(self.representative_id.clone()));
        row.insert(name.into(), V::Str(self.display_name.clone()));
        if !self.display_artist.is_empty() {
            row.insert("artist".into(), V::Str(self.display_artist.clone()));
        }
        if !self.cover.is_empty() {
            row.insert("coverArt".into(), V::Str(self.cover.clone()));
        }
        row.insert("songCount".into(), V::Atom(self.total_songs.to_string()));
        row.insert("duration".into(), V::Atom(self.total_duration.to_string()));
        if json {
            row.insert(
                "sonaraMergedCount".into(),
                V::Atom(self.member_ids.len().to_string()),
            );
        }
    }
    pub(crate) fn add_refs(&self, refs: &mut Vec<search_runtime::EntityRef>) {
        refs.extend(self.member_ids.iter().map(|id| search_runtime::EntityRef {
            kind: Kind::Album,
            id: id.clone(),
        }));
    }
}
impl AlbumIndex {
    pub(crate) fn project<'a>(&'a self, row: &mut Obj, json: bool) -> Option<&'a Group> {
        let group = self.get(row.get("id")?.string()?)?;
        group.project(row, json);
        Some(group)
    }
}
#[cfg(test)]
#[path = "album_merge_tests.rs"]
pub(crate) mod tests;
