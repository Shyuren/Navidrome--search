//! Evidence stays private to the search lease. Only caller-approved proof indices score.
use crate::{analysis::Span, wire::*};
use regex::Regex;
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    sync::LazyLock,
};
pub(crate) struct Row {
    pub hit: Hit,
    pub doc: Doc,
    pub points: Vec<Option<i32>>,
    pub base: String,
    pub versions: Vec<Version>,
}
pub(crate) struct Context {
    pub rows: Vec<Row>,
    pub required: Vec<Span>,
    pub intent: Option<Version>,
}
pub fn version(s: &str) -> Option<Version> {
    Some(match s {
        "现场" | "現場" | "live" => Version::Live,
        "instrumental" | "伴奏" | "karaoke" | "卡拉ok" | "卡拉 ok" => Version::Instrumental,
        "cover" | "翻唱" => Version::Cover,
        "remix" | "混音" => Version::Remix,
        _ => return None,
    })
}
static SUFFIX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\s*(?:\(([^()]*)\)|\[([^\[\]]*)\]| - (.+))\s*$").unwrap());
static MB: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
        .unwrap()
});
static ISRC: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Z]{2}[A-Z0-9]{3}[0-9]{7}$").unwrap());
pub(crate) fn features(simple: &str, v: Version) -> (String, Vec<Version>) {
    let mut base = simple;
    let mut versions = vec![v];
    if let Some(m) = SUFFIX.captures(simple) {
        if let Some(tag) = m
            .iter()
            .skip(1)
            .flatten()
            .next()
            .and_then(|t| version(t.as_str()))
        {
            base = simple[..m.get(0).unwrap().start()].trim();
            if matches!(v, Version::Studio | Version::Unknown) {
                versions.clear()
            }
            if !versions.contains(&tag) {
                versions.push(tag)
            }
        }
    }
    (base.into(), versions)
}
#[derive(Clone, Default)]
struct Alignment {
    coverage: usize,
    tier: i32,
    points: i32,
    items: Vec<usize>,
}
impl Alignment {
    fn key(&self) -> (usize, i32, i32) {
        (self.coverage, self.tier, self.points)
    }
}
fn alignment(row: &Row, proof: &[u64], required: &[Span]) -> Alignment {
    let mut best = HashMap::new();
    let ev = &row.hit.evidence;
    for &i in proof {
        let i = i as usize;
        let Some(p) = row.points[i] else { continue };
        let e = &ev[i];
        let key = (p, e.related.is_none(), e.confidence, Reverse(i));
        let entry = best.entry((e.end, e.start)).or_insert(key);
        *entry = (*entry).max(key);
    }
    let mut sorted: Vec<_> = best.into_iter().collect();
    sorted.sort_unstable();
    let total: usize = required.iter().map(|(a, b)| b - a).sum();
    let mut opt = vec![Alignment {
        tier: -1,
        ..Default::default()
    }];
    for (j, &((end, start), (p, _, _, Reverse(i)))) in sorted.iter().enumerate() {
        let prev = sorted[..j].partition_point(|((e, _), _)| *e <= start);
        let mut take = opt[prev].clone();
        take.items.push(i);
        take.points += p;
        take.coverage += required
            .iter()
            .map(|&(a, b)| b.min(end as usize).saturating_sub(a.max(start as usize)))
            .sum::<usize>();
        let complete = take.coverage == total;
        let matches = || {
            take.items
                .iter()
                .map(|&k| &ev[k])
                .filter(|e| e.role != Role::Version)
        };
        take.tier = if matches().all(|e| e.role == Role::Writer) {
            -1
        } else if complete && matches().all(|e| e.confidence == 3 && e.role != Role::Writer) {
            3
        } else if matches().any(|e| e.confidence >= 2 && e.role != Role::Writer) {
            if complete {
                2
            } else {
                1
            }
        } else if matches().any(|e| e.related.is_none() || e.role == Role::Main) {
            0
        } else {
            -1
        };
        let skip = opt.last().unwrap();
        opt.push(if take.key() >= skip.key() {
            take
        } else {
            skip.clone()
        });
    }
    opt.pop().unwrap()
}
pub(crate) fn provisional(row: &Row, required: &[Span]) -> i32 {
    let a = alignment(
        row,
        &(0..row.points.len() as u64).collect::<Vec<_>>(),
        required,
    );
    a.tier * 10000 + a.points
}
pub(crate) fn high(row: &Row, required: &[Span]) -> bool {
    alignment(
        row,
        &(0..row.points.len() as u64).collect::<Vec<_>>(),
        required,
    )
    .tier
        == 3
}
#[derive(Eq, PartialEq, Hash)]
struct Family {
    artists: Vec<String>,
    title: String,
    versions: Vec<Version>,
    instance: String,
}
struct Score<'a> {
    index: u64,
    row: &'a Row,
    intent: bool,
    tier: i32,
    points: i32,
    preference: i32,
    family: Option<Family>,
    mb: Option<String>,
    isrc: Option<String>,
}
impl Score<'_> {
    fn key(&self) -> (bool, i32, i32, i32, &str, &str, &str) {
        (
            !self.intent,
            -self.tier,
            -self.points,
            -self.preference,
            &self.row.doc.key.id,
            crate::index::kind(self.row.doc.key.kind),
            &self.row.doc.library,
        )
    }
    fn compatible(&self, b: &Self) -> bool {
        let (Some(x), Some(y)) = (self.row.doc.duration_ms, b.row.doc.duration_ms) else {
            return false;
        };
        if x.min(y) == 0 || x.abs_diff(y) > 2000.max(x.min(y) / 50) {
            return false;
        }
        let mut shared = false;
        for (a, b) in [(&self.mb, &b.mb), (&self.isrc, &b.isrc)] {
            if let (Some(a), Some(b)) = (a, b) {
                if a != b {
                    return false;
                }
                shared = true
            }
        }
        shared
    }
}
fn score<'a>(ctx: &'a Context, a: &Accepted) -> Result<Option<Score<'a>>, Error> {
    let row = ctx.rows.get(a.hit as usize).ok_or(Error::Invalid)?;
    let doc = &row.doc;
    let ev = &row.hit.evidence;
    let mut seen = HashSet::new();
    if a.proof.len() > ev.len()
        || a.proof
            .iter()
            .any(|&i| i as usize >= ev.len() || !seen.insert(i))
    {
        return Err(Error::Invalid);
    }
    let align = alignment(row, &a.proof, &ctx.required);
    if align.tier < 0 {
        return Ok(None);
    }
    let selected = || align.items.iter().map(|&i| &ev[i]);
    let complete = align.coverage == ctx.required.iter().map(|(a, b)| b - a).sum::<usize>();
    let album = complete && selected().any(|e| e.role == Role::Album && e.related.is_some());
    let explicit = ctx.intent.is_some_and(|v| row.versions.contains(&v));
    let intent = explicit || album;
    let mut points = align.points;
    let fields: HashSet<_> = selected()
        .filter_map(|e| match e.role {
            Role::Version | Role::Writer => None,
            Role::Title | Role::Album => Some(e.role),
            _ => Some(Role::Artist),
        })
        .collect();
    if complete && fields.len() > 1 {
        points += 45;
        if fields.contains(&Role::Title) {
            points += if selected().any(|e| e.role == Role::Main) {
                35
            } else if fields.contains(&Role::Album) {
                28
            } else {
                0
            }
        }
    }
    if doc.key.kind == Kind::Song && !intent {
        points -= row
            .versions
            .iter()
            .map(|v| match v {
                Version::Live => 22,
                Version::Instrumental => 45,
                Version::Cover => 30,
                Version::Remix => 20,
                _ => 0,
            })
            .max()
            .unwrap_or(0);
        if row.versions == [Version::Studio] {
            points += 18
        }
    }
    let allowed = || a.proof.iter().map(|&i| &ev[i as usize]);
    let mut artists = vec![];
    let mut verified = a.primary_complete;
    for edge in doc.edges.iter().filter(|e| e.role == EdgeRole::Primary) {
        if allowed().any(|e| {
            e.role == Role::Main
                && e.related.as_ref() == Some(&edge.to)
                && e.relation.as_ref() == Some(&edge.relation)
        }) {
            artists.push(edge.to.id.clone())
        } else {
            verified = false
        }
    }
    if !artists.is_empty() && allowed().any(|e| e.role == Role::Album && e.related.is_some()) {
        points += 10
    }
    artists.sort();
    artists.dedup();
    let family =
        (verified && !artists.is_empty() && doc.key.kind == Kind::Song && !row.base.is_empty())
            .then(|| Family {
                artists,
                title: row.base.clone(),
                versions: row.versions.clone(),
                instance: doc.instance.clone(),
            });
    let mb = doc
        .mbid
        .as_ref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| MB.is_match(s));
    let isrc = doc
        .isrc
        .as_ref()
        .map(|s| s.trim().to_ascii_uppercase().replace('-', ""))
        .filter(|s| ISRC.is_match(s));
    let preference = if explicit {
        3
    } else if row.versions == [Version::Studio] {
        2
    } else if row.versions == [Version::Unknown] {
        1
    } else {
        0
    };
    Ok(Some(Score {
        index: a.hit,
        row,
        intent,
        tier: align.tier,
        points,
        preference,
        family,
        mb,
        isrc,
    }))
}
pub(crate) fn run(
    ctx: Context,
    req: Rank,
    check: impl Fn() -> Result<(), Error>,
) -> Result<RankReply, Error> {
    let mut scores = vec![];
    let mut seen = HashSet::new();
    for a in &req.accepted {
        check()?;
        if !seen.insert(a.hit) {
            return Err(Error::Invalid);
        }
        if let Some(s) = score(&ctx, a)? {
            scores.push(s)
        }
    }
    scores.sort_by(|a, b| a.key().cmp(&b.key()));
    let mut unique = HashSet::new();
    scores.retain(|s| unique.insert((s.row.doc.key.kind, &s.row.doc.key.id)));
    let mut groups: HashMap<Family, Vec<Vec<usize>>> = HashMap::new();
    let mut weak = HashMap::new();
    let mut folded = vec![];
    let mut order = vec![];
    let skip = ctx.intent.is_some() || scores.iter().any(|s| s.intent);
    'outer: for i in 0..scores.len() {
        check()?;
        if !skip {
            if let Some(f) = scores[i].family.take() {
                if scores[i].mb.is_none() && scores[i].isrc.is_none() {
                    let penalty = weak.entry(f).or_insert(0);
                    scores[i].points -= *penalty;
                    *penalty = 8.min(*penalty + 2);
                } else {
                    let families = groups.entry(f).or_default();
                    for group in families.iter_mut() {
                        check()?;
                        if group.iter().all(|&j| scores[i].compatible(&scores[j])) {
                            folded.push(Pair {
                                kept: scores[group[0]].index,
                                dropped: scores[i].index,
                            });
                            group.push(i);
                            continue 'outer;
                        }
                    }
                    families.push(vec![i]);
                }
            }
        }
        order.push(i);
    }
    order.sort_by(|&a, &b| scores[a].key().cmp(&scores[b].key()));
    check()?;
    Ok(RankReply {
        v: 1,
        rid: req.rid,
        order: order.into_iter().map(|i| scores[i].index).collect(),
        folded,
    })
}
