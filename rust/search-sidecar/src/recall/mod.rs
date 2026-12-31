#[cfg(test)]
mod dense_filter;
#[cfg(test)]
#[path = "../work_kb/engine_checks.rs"]
mod engine_checks;
#[cfg(test)]
mod native_cap;
#[cfg(test)]
mod partial_series;
mod projections;
#[cfg(test)]
pub(crate) mod soft_budget;
mod typo;
use crate::{
    analysis::{self as text, analyze, compact, short, Analysis, Span},
    index::{self, Record},
    rank::{self, Context, Row},
    wire::*,
    Retrieval,
};
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, HashSet},
    ops::Bound::*,
    sync::{atomic::AtomicBool, Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
#[cfg(test)]
use tantivy::TantivyDocument;
use tantivy::{
    query::{
        BooleanQuery, ConstScoreQuery, EnableScoring, Query, RangeQuery, TermQuery, TermSetQuery,
    },
    schema::IndexRecordOption,
    DocAddress, DocSet, Index, Searcher, Term, TERMINATED,
};
// In-process only. The synchronous search returns wire hits unchanged. Keep
// metadata scoped to the calling search, including on unwind or nested calls.
pub type Recordings = HashMap<String, (String, bool)>;
thread_local! {
    static CAPTURE: std::cell::RefCell<Option<Recordings>> = const {std::cell::RefCell::new(None)};
}
pub fn with_recordings<T>(search: impl FnOnce() -> T) -> (T, Recordings) {
    struct Restore(Option<Recordings>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CAPTURE.set(self.0.take());
        }
    }
    let _restore = Restore(CAPTURE.replace(Some(Recordings::new())));
    let result = search();
    (result, CAPTURE.take().unwrap_or_default())
}
pub const QUOTAS: [(usize, usize); 5] = [(100, 128), (80, 128), (60, 112), (40, 96), (30, 48)];
const KINDS: [Kind; 3] = [Kind::Album, Kind::Artist, Kind::Song];
const LANES: [Lane; 5] = [
    Lane::Literal,
    Lane::Combination,
    Lane::Pinyin,
    Lane::Typo,
    Lane::Longtail,
];
fn quota(n: usize, kb: bool) -> (usize, usize) {
    let (candidates, forms) = QUOTAS[n];
    if kb && n >= 3 {
        (candidates - 15, forms - 8)
    } else {
        (candidates, forms)
    }
}

/// An immutable generation. The server issues leases, expires them and releases them on disconnect.
pub struct Engine {
    kb_window: Duration,
    work_kb: crate::work_kb::WorkKbHandle,
    searcher: Searcher,
    entities: index::EntityPostings,
    kinds: typo::Kinds,
    projections: OnceLock<projections::Projections>,
    gen: String,
    rev: u64,
    seq: u64,
    contexts: Mutex<HashMap<String, Slot>>,
}
// A released in-flight lookup must never overwrite a replacement lease.
enum Slot {
    Searching(Arc<()>),
    Ready(Context),
}
struct Clock<'a> {
    now: &'a dyn Fn() -> Instant,
    cancel: &'a dyn crate::QueryControl,
    end: Instant,
    soft: Instant,
}
impl Clock<'_> {
    fn check(&self) -> Result<(), Error> {
        if self.cancel.cancelled() || (self.now)() >= self.end {
            Err(Error::Deadline)
        } else {
            Ok(())
        }
    }
}
struct Part {
    a: Analysis,
    span: Span,
    c: String,
    py: String,
}
impl Part {
    fn new(s: &str, span: Span) -> Self {
        let a = analyze(s);
        let c = compact(&a.simple);
        let py = compact(&a.syllables.concat());
        Self { a, span, c, py }
    }
}
struct Plan {
    truncated: bool,
    whole: Part,
    parts: Vec<Vec<Part>>,
    required: Vec<Span>,
    intent: Option<Version>,
}
impl Plan {
    fn new(q: &str) -> Option<Self> {
        let (ts, truncated) = text::query_terms(q);
        if ts.is_empty() {
            return None;
        }
        let join = |v: &[text::Term]| {
            Part::new(
                &v.iter()
                    .map(|t| t.text.as_str())
                    .collect::<Vec<_>>()
                    .join(" "),
                (v[0].span.0, v.last().unwrap().span.1),
            )
        };
        let whole = join(&ts);
        let mut parts = vec![];
        if ts.len() > 1 {
            let mut cuts = vec![1, ts.len() - 1, ts.len().div_ceil(2)];
            cuts.sort();
            cuts.dedup();
            for i in cuts {
                parts.push(vec![join(&ts[..i]), join(&ts[i..])])
            }
            if ts.len() > 2 {
                parts.push(ts.iter().map(|t| Part::new(&t.text, t.span)).collect())
            }
        } else {
            let chars: Vec<_> = whole.a.simple.chars().collect();
            let n = chars.len();
            let han = (4..=16).contains(&n) && chars.iter().copied().all(text::han);
            if han || ((4..=24).contains(&n) && chars.iter().all(char::is_ascii_alphabetic)) {
                for i in [n / 2, n / 2 + 1, n / 2 - 1] {
                    if i > 1 && i < n - 1 && (han || i >= n / 2) {
                        let cut = whole.span.0 + whole.a.spans[i].0;
                        if cut < whole.span.1 {
                            parts.push(vec![
                                Part::new(
                                    &chars[..i].iter().collect::<String>(),
                                    (whole.span.0, cut),
                                ),
                                Part::new(
                                    &chars[i..].iter().collect::<String>(),
                                    (cut, whole.span.1),
                                ),
                            ])
                        }
                    }
                }
            }
        }
        let intent = ts.iter().find_map(|t| rank::version(&t.text));
        Some(Self {
            truncated,
            whole,
            parts,
            required: ts.iter().map(|t| t.span).collect(),
            intent,
        })
    }
    fn probes(&self, lane: Lane) -> Vec<(&'static str, String)> {
        let mut out = vec![];
        let mut seen = HashSet::new();
        let mut add = |field, s: &str| {
            let v = (field, short(s));
            if !s.is_empty() && seen.insert(v.clone()) {
                out.push(v)
            }
        };
        let p = &self.whole;
        match lane {
            Lane::WorkKb | Lane::Semantic => {}
            Lane::Literal => {
                add("literal", &p.a.original);
                add("alias", &p.c);
                add("compact", &p.c);
                add("prefix", &p.c);
            }
            Lane::Combination => {
                add("related", &p.c);
                add("related", &p.py);
                for v in &self.parts {
                    for t in v {
                        for k in [&t.c, &t.py] {
                            for f in ["compact", "related", "initial", "pinyin", "alias"] {
                                add(f, k)
                            }
                        }
                    }
                }
            }
            Lane::Pinyin => {
                if p.c.chars().count() >= 2 && !p.c.chars().all(text::han) {
                    add("pinyin", &p.py);
                    add("initial", &p.c);
                    add("prefix", &p.py);
                    if p.c.len() >= 3 {
                        for v in text::fuzzy(&short(&p.c)) {
                            add("pinyin", &v)
                        }
                    }
                }
            }
            Lane::Typo => {
                let n = p.c.chars().count();
                if (3..=64).contains(&n) {
                    for tri in &p.a.tri {
                        add("tri", tri)
                    }
                    if n <= 8 {
                        for c in p.c.chars() {
                            add("short", &c.to_string())
                        }
                    }
                }
            }
            Lane::Longtail => {
                add("alias", &p.c);
                add("alias", &p.py);
                if let Some(t) = p.a.tri.first() {
                    add("tri", t)
                } else {
                    add("short", &p.c.chars().take(1).collect::<String>())
                }
            }
        }
        out
    }
}
fn distance(a: &str, b: &str) -> Option<i32> {
    let x: Vec<_> = a.chars().collect();
    let n = x.len();
    if !(3..=64).contains(&n) {
        return None;
    }
    let limit = if n >= 6 { 2 } else { 1 };
    let y: Vec<_> = b.chars().take(n + limit + 1).collect();
    if n.abs_diff(y.len()) > limit {
        return None;
    }
    let mut prev: Vec<_> = (0..=n).collect();
    for (i, c) in y.iter().enumerate() {
        let mut cur = vec![limit + 1; n + 1];
        cur[0] = i + 1;
        for j in 1.max((i + 1).saturating_sub(limit))..=n.min(i + 1 + limit) {
            cur[j] = (prev[j] + 1)
                .min(cur[j - 1] + 1)
                .min(prev[j - 1] + usize::from(*c != x[j - 1]));
        }
        prev = cur;
    }
    (0 < prev[n] && prev[n] <= limit).then_some(prev[n] as i32)
}
#[derive(Clone, Copy)]
struct Match {
    i: i32,
    confidence: u64,
    exact: bool,
}
impl Match {
    fn new(i: i32, confidence: u64) -> Self {
        Self {
            i,
            confidence,
            exact: i >= 96,
        }
    }
}
fn matches(p: &Part, a: &Analysis, lane: Lane) -> Option<Match> {
    let comb = lane == Lane::Combination;
    let c = compact(&a.simple);
    if comb || lane == Lane::Literal {
        if p.a.original == a.original {
            return Some(Match::new(100, 3));
        }
        if p.c == c {
            return Some(Match::new(
                if p.c.chars().any(text::han) { 96 } else { 60 },
                3,
            ));
        }
        if c.starts_with(&p.c) {
            return Some(Match::new(60, 3));
        }
    }
    if (comb || lane == Lane::Pinyin)
        && p.c.chars().count() >= 2
        && p.c.chars().all(char::is_alphabetic)
        && !p.c.chars().all(text::han)
    {
        if p.c != c && p.c == compact(&a.initials) {
            return Some(Match::new(34, 2));
        }
        if text::aligned(&p.c, a, false)
            && (p.py.len() >= 3 || p.py == compact(&a.syllables.concat()))
        {
            return Some(Match::new(
                if p.py == compact(&a.syllables.concat()) {
                    54
                } else {
                    50
                },
                2,
            ));
        }
        if p.c.len() >= 3 && text::aligned(&p.c, a, true) {
            return Some(Match::new(44, 2));
        }
    }
    if comb || lane == Lane::Typo {
        if let Some(d) = distance(&p.c, &c) {
            let same = p.py == compact(&a.syllables.concat());
            return Some(Match::new(
                if same { 32 } else { 38 } - 4 * d,
                if same { 1 } else { 2 },
            ));
        }
    }
    if lane == Lane::Longtail && c.contains(&p.c) && !c.starts_with(&p.c) {
        return Some(Match::new(12, 1));
    }
    None
}
fn aliases(p: &Part, names: &[Analysis]) -> Option<Match> {
    names
        .iter()
        .any(|a| {
            a.forms.iter().any(|(_, v)| compact(v) == p.c) || compact(&a.simple).starts_with(&p.c)
        })
        .then_some(Match::new(78, 3))
}
fn role(edge: &Edge) -> Role {
    match edge.role {
        EdgeRole::Primary => Role::Main,
        EdgeRole::Album => Role::Album,
        EdgeRole::Featured => Role::Featured,
        EdgeRole::AlbumArtist => Role::AlbumArtist,
        EdgeRole::Artist => Role::Artist,
    }
}
type Proof = (Evidence, Option<i32>);
fn proof(lane: Lane, span: Span, r: Role, edge: Option<&Edge>, m: Option<Match>) -> Proof {
    let points = m.map(|m| {
        let penalty = if m.exact {
            match r {
                Role::Album => 10,
                Role::Title => 0,
                _ => 8,
            }
        } else {
            0
        };
        let bonus = match r {
            Role::Main => 12,
            Role::Featured => 6,
            Role::AlbumArtist => 2,
            Role::Artist if edge.is_some() => -18,
            _ => 0,
        };
        m.i - penalty + bonus
    });
    (
        Evidence {
            lane,
            start: span.0 as u64,
            end: span.1 as u64,
            role: r,
            related: edge.map(|e| e.to.clone()),
            relation: edge.map(|e| e.relation.clone()),
            confidence: m.map_or(0, |m| m.confidence),
        },
        points,
    )
}
fn evaluate(rec: &Record, plan: &Plan, lane: Lane, clock: &Clock) -> Result<Vec<Proof>, Error> {
    let own = match rec.doc.key.kind {
        Kind::Artist => Role::Artist,
        Kind::Album => Role::Album,
        Kind::Song => Role::Title,
    };
    let whole = &plan.whole;
    if lane != Lane::Combination {
        let found = if lane == Lane::Longtail {
            aliases(whole, &rec.aliases)
                .map(|_| Match::new(30, 1))
                .or_else(|| matches(whole, &rec.name, lane))
        } else if lane == Lane::Literal && own != Role::Title {
            matches(whole, &rec.name, lane).or_else(|| aliases(whole, &rec.aliases))
        } else {
            matches(whole, &rec.name, lane)
        };
        return Ok(found
            .map(|m| vec![proof(lane, whole.span, own, None, Some(m))])
            .unwrap_or_default());
    }
    if own == Role::Artist {
        return Ok(vec![]);
    }
    let mut related = vec![];
    for (i, name, names) in &rec.related {
        clock.check()?;
        related.push((
            &rec.doc.edges[*i],
            analyze(name),
            names.iter().map(|a| analyze(a)).collect::<Vec<_>>(),
        ))
    }
    let mut results = vec![];
    let part = |p: &Part, allow_own: bool| -> Result<Vec<Proof>, Error> {
        let mut items = vec![];
        if allow_own {
            if let Some(m) = matches(p, &rec.name, lane).or_else(|| aliases(p, &rec.aliases)) {
                items.push(proof(lane, p.span, own, None, Some(m)))
            }
            if rank::version(&p.a.simple).is_some_and(|v| {
                rank::features(&rec.name.simple, rec.doc.version)
                    .1
                    .contains(&v)
            }) {
                items.push(proof(
                    lane,
                    p.span,
                    Role::Version,
                    None,
                    Some(Match::new(28, 3)),
                ))
            }
        }
        for (edge, name, names) in &related {
            clock.check()?;
            if let Some(m) = matches(p, name, lane).or_else(|| aliases(p, names)) {
                items.push(proof(lane, p.span, role(edge), Some(edge), Some(m)))
            }
        }
        Ok(items)
    };
    results.extend(part(whole, false)?);
    for partition in &plan.parts {
        let mut evidence = vec![];
        let mut full = true;
        for p in partition {
            let v = part(p, true)?;
            full &= !v.is_empty();
            evidence.extend(v)
        }
        let fields: HashSet<_> = evidence
            .iter()
            .map(|(e, _)| match e.role {
                Role::Main | Role::AlbumArtist | Role::Featured => Role::Artist,
                r => r,
            })
            .collect();
        if full && fields.len() >= 2 {
            results.extend(evidence)
        } else if own == Role::Album && plan.required.len() > 1 {
            results.extend(
                evidence
                    .into_iter()
                    .filter(|(e, m)| e.role == Role::Album && m.is_some_and(|v| v >= 86)),
            )
        }
    }
    Ok(results)
}
// The pinned Tantivy 0.25 store encodes our sole stored field as
// VInt(1), little-endian Field, Bytes, VInt(length), payload. Borrow the
// payload instead of deserializing Vec<u8> byte by byte into a temporary
// TantivyDocument. Accept only an exact frame, including canonical length.
fn record_payload(raw: &[u8], field: tantivy::schema::Field) -> Result<&[u8], Error> {
    let mut rest = raw
        .strip_prefix(&[0x81])
        .and_then(|r| r.strip_prefix(&field.field_id().to_le_bytes()))
        .and_then(|r| r.strip_prefix(&[4]))
        .ok_or(Error::Corrupt)?;
    let mut len = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, tail) = rest.split_first().ok_or(Error::Corrupt)?;
        rest = tail;
        if shift == 63 && byte != 0x81 {
            return Err(Error::Corrupt);
        }
        len |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 != 0 {
            if len != rest.len() as u64 || (shift != 0 && byte == 0x80) {
                return Err(Error::Corrupt);
            }
            return Ok(rest);
        }
    }
    Err(Error::Corrupt)
}

fn keep_best<T: Ord>(heap: &mut BinaryHeap<Reverse<T>>, cap: usize, item: T) {
    // Broad typo postings can consume the soft deadline before longtail runs.
    // Compare the full key (including the address tie-break) before sifting.
    if heap.len() < cap {
        heap.push(Reverse(item));
    } else if let Some(mut worst) = heap.peek_mut() {
        if item > worst.0 {
            *worst = Reverse(item);
        }
    }
}

type CandidateHeap = BinaryHeap<Reverse<(u32, Reverse<DocAddress>)>>;
fn ordered(heap: CandidateHeap) -> Vec<DocAddress> {
    heap.into_sorted_vec()
        .into_iter()
        .map(|Reverse((_, Reverse(addr)))| addr)
        .collect()
}

type BoxQuery = Box<dyn Query>;
impl Engine {
    pub fn memory(docs: Vec<Doc>) -> Result<Self, Error> {
        let index = Index::create_in_ram(index::schema());
        index::build(&index, docs)?;
        Self::open(&index, "g".into(), 0, 0)
    }
    pub fn open(index: &Index, gen: String, rev: u64, seq: u64) -> Result<Self, Error> {
        if index.schema() != index::schema() {
            return Err(Error::Schema);
        }
        analyze("warm");
        rank::features("", Version::Unknown);
        let searcher = index.reader().map_err(|_| Error::Unready)?.searcher();
        Ok(Self {
            kinds: typo::Kinds::load(&searcher)?,
            entities: index::EntityPostings::open(&searcher)?,
            kb_window: Duration::from_millis(4),
            work_kb: crate::work_kb::WorkKbHandle::disabled(),
            projections: Default::default(),
            searcher,
            gen,
            rev,
            seq,
            contexts: Mutex::new(HashMap::new()),
        })
    }
    pub(crate) fn open_recovered(
        index: &Index,
        gen: String,
        rev: u64,
        seq: u64,
    ) -> Result<Self, Error> {
        let engine = Self::open(index, gen, rev, seq)?;
        // Open each query field's cached dictionary and posting handles now.
        // This loads metadata; posting lists are still read on demand.
        for name in [
            "literal", "alias", "compact", "prefix", "related", "initial", "pinyin", "tri",
            "short", "library", "id", "genre",
        ] {
            let field = engine.searcher.schema().get_field(name).unwrap();
            for segment in engine.searcher.segment_readers() {
                segment.inverted_index(field).map_err(|_| Error::Corrupt)?;
            }
        }
        Ok(engine)
    }
    pub(crate) fn contains(&self, rev: u64, refs: &[Key]) -> Result<bool, Error> {
        if rev != self.rev {
            return Err(Error::Stale);
        }
        Ok(self.entities.contains(refs))
    }
    pub(crate) fn active_contexts(&self) -> Result<usize, Error> {
        Ok(self.contexts.lock().map_err(|_| Error::Corrupt)?.len())
    }
    pub fn release(&self, lease: &str) {
        if let Ok(mut c) = self.contexts.lock() {
            c.remove(lease);
        }
    }
    pub fn attach_work_kb(self, handle: crate::work_kb::WorkKbHandle) -> Result<Self, Error> {
        let engine = self.bind_work_kb(handle)?;
        engine
            .projections
            .get_or_init(|| projections::build(&engine.searcher, &engine.work_kb));
        Ok(engine)
    }
    pub(crate) fn bind_work_kb(
        mut self,
        handle: crate::work_kb::WorkKbHandle,
    ) -> Result<Self, Error> {
        if handle.identity().is_some_and(|i| {
            i.generation != self.gen || i.revision != self.rev || i.sequence != self.seq
        }) {
            return Err(Error::Stale);
        }
        self.projections = OnceLock::new();
        self.work_kb = handle;
        Ok(self)
    }
    /// Catalog readers resolve and integrate cold mmap rows on demand.
    /// Standalone attach_work_kb keeps its eager projection latency contract.
    pub(crate) fn online_work_window(mut self) -> Self {
        self.kb_window = Duration::from_millis(32);
        self
    }
    pub(crate) fn handle(&self) -> &crate::work_kb::WorkKbHandle {
        &self.work_kb
    }
    pub(crate) fn prepare_projections(
        &self,
        identity: &crate::work_kb::Identity,
    ) -> Option<impl FnOnce() + '_> {
        if self.work_kb.identity() != Some(identity) || self.projections.get().is_some() {
            return None;
        }
        let cache = projections::build(&self.searcher, &self.work_kb);
        Some(move || {
            let _ = self.projections.set(cache);
        })
    }
    pub fn search_cancel(
        &self,
        r: Search,
        cancel: &dyn crate::QueryControl,
    ) -> Result<SearchReply, Error> {
        self.search_at(r, cancel, &Instant::now)
    }
    fn search_at(
        &self,
        r: Search,
        cancel: &dyn crate::QueryControl,
        time: &dyn Fn() -> Instant,
    ) -> Result<SearchReply, Error> {
        let now = time();
        let clock = Clock {
            now: time,
            cancel,
            end: now + Duration::from_millis(100.min(r.budget_ms)),
            soft: now + Duration::from_millis(60),
        };
        clock.check()?;
        if r.gen != self.gen || r.min_seq > self.seq {
            return Err(Error::Stale);
        }
        if r.kinds.is_empty() || r.libraries.is_empty() || r.limit == 0 {
            return Err(Error::Invalid);
        }
        let token = Arc::new(());
        {
            let mut c = self.contexts.lock().map_err(|_| Error::Corrupt)?;
            if c.contains_key(&r.lease) {
                return Err(Error::Conflict);
            }
            if c.len() >= 256 {
                return Err(Error::Busy);
            }
            c.insert(r.lease.clone(), Slot::Searching(token.clone()));
        }
        let result = self.retrieve(&r, &clock).map(|(ctx, cut)| {
            let hits = ctx.rows.iter().map(|row| row.hit.clone()).collect();
            (ctx, cut, hits)
        });
        let mut c = self.contexts.lock().map_err(|_| Error::Corrupt)?;
        if !matches!(c.get(&r.lease),Some(Slot::Searching(t)) if Arc::ptr_eq(t,&token)) {
            return Err(Error::Stale);
        }
        if cancel.cancelled() {
            c.remove(&r.lease);
            return Err(Error::Deadline);
        }
        match result {
            Ok((ctx, cut, hits)) => {
                CAPTURE.with_borrow_mut(|slot| {
                    if let Some(map) = slot {
                        for row in &ctx.rows {
                            if let Some(kb) = &row.kb {
                                let rid = kb.recording_rid.as_ref().map_or_else(
                                    || format!("file:{}", row.hit.key.id),
                                    |id| format!("known:{id}"),
                                );
                                map.insert(row.hit.key.id.clone(), (rid, kb.code == 3));
                            }
                        }
                    }
                });
                *c.get_mut(&r.lease).ok_or(Error::Stale)? = Slot::Ready(ctx);
                Ok(SearchReply {
                    v: 1,
                    rid: r.rid,
                    gen: self.gen.clone(),
                    rev: self.rev,
                    seq: self.seq,
                    hits,
                    cut,
                })
            }
            Err(e) => {
                c.remove(&r.lease);
                Err(e)
            }
        }
    }
    pub fn rank_cancel(
        &self,
        r: Rank,
        cancel: &dyn crate::QueryControl,
    ) -> Result<RankReply, Error> {
        let now = Instant::now();
        let clock = Clock {
            now: &Instant::now,
            cancel,
            end: now + Duration::from_millis(20.min(r.budget_ms)),
            soft: now,
        };
        let ctx = {
            let mut c = self.contexts.lock().map_err(|_| Error::Corrupt)?;
            if matches!(c.get(&r.lease), Some(Slot::Searching(_))) {
                return Err(Error::Stale);
            }
            match c.remove(&r.lease) {
                Some(Slot::Ready(ctx)) => ctx,
                _ => return Err(Error::Stale),
            }
        };
        rank::run(ctx, r, &self.work_kb, || clock.check())
    }
    fn probe_query(&self, r: &Search, probes: &[(&str, String)]) -> (Vec<BoxQuery>, BooleanQuery) {
        let s = self.searcher.schema();
        let f = |name| s.get_field(name).unwrap();
        let term = |name, v: &str| Term::from_field_text(f(name), v);
        let query = |n, v: &str| {
            Box::new(TermQuery::new(term(n, v), IndexRecordOption::WithFreqs)) as BoxQuery
        };
        let mut filters: Vec<BoxQuery> = vec![];
        for (name, values) in [
            ("library", &r.libraries),
            ("id", &r.filters.ids),
            ("genre", &r.filters.genres),
        ] {
            // TermSetQuery materializes a bitset of the entire library for
            // every kind and lane. A single posting list can seek directly
            // to matches and contributes the same constant filter score.
            if let [value] = values.as_slice() {
                filters.push(Box::new(ConstScoreQuery::new(query(name, value), 1.0)));
            } else if !values.is_empty() {
                filters.push(Box::new(TermSetQuery::new(
                    values.iter().map(|v| term(name, v)),
                )))
            }
        }
        let year = |v| Included(Term::from_field_u64(f("year"), v));
        if r.filters.year_min.is_some() || r.filters.year_max.is_some() {
            filters.push(Box::new(RangeQuery::new(
                r.filters.year_min.map_or(Unbounded, year),
                r.filters.year_max.map_or(Unbounded, year),
            )))
        }
        let union = BooleanQuery::union(probes.iter().map(|(n, v)| query(n, v)).collect());
        (filters, union)
    }
    fn candidates(
        &self,
        r: &Search,
        k: Kind,
        probes: &[(&str, String)],
        cap: usize,
        clock: &Clock,
    ) -> Result<Vec<DocAddress>, Error> {
        let (mut filters, union) = self.probe_query(r, probes);
        let term = |name, v: &str| {
            Term::from_field_text(self.searcher.schema().get_field(name).unwrap(), v)
        };
        filters.insert(
            0,
            Box::new(TermQuery::new(
                term("kind", index::kind(k)),
                IndexRecordOption::WithFreqs,
            )),
        );
        // Only the single-library, unfiltered short-character union has two
        // simple posting filters. Other shapes retain Tantivy's intersection.
        let scoring = EnableScoring::enabled_from_searcher(&self.searcher);
        let dense = if filters.len() == 2
            && r.libraries.len() == 1
            && probes.iter().any(|(field, _)| *field == "short")
        {
            let kind = term("kind", index::kind(k));
            let bm25 =
                tantivy::query::Bm25Weight::for_terms(&self.searcher, std::slice::from_ref(&kind))
                    .map_err(|_| Error::Corrupt)?;
            Some((
                kind,
                term("library", &r.libraries[0]),
                bm25,
                union.weight(scoring).map_err(|_| Error::Corrupt)?,
            ))
        } else {
            None
        };
        filters.push(Box::new(union));
        let weight = BooleanQuery::intersection(filters)
            .weight(EnableScoring::enabled_from_searcher(&self.searcher))
            .map_err(|_| Error::Corrupt)?;
        let mut heap = BinaryHeap::with_capacity(cap);
        for (ord, seg) in self.searcher.segment_readers().iter().enumerate() {
            clock.check()?;
            let mut collect = |id, score: f32| {
                if !seg.is_deleted(id) {
                    keep_best(
                        &mut heap,
                        cap,
                        (score.to_bits(), Reverse(DocAddress::new(ord as u32, id))),
                    );
                }
                Ok(())
            };
            if let Some((kind, library, bm25, union)) = &dense {
                let mut probes = union.scorer(seg, 1.).map_err(|_| Error::Corrupt)?;
                if scan_dense(
                    seg,
                    probes.as_mut(),
                    kind,
                    library,
                    bm25,
                    clock,
                    &mut collect,
                )? {
                    continue;
                }
            }
            let mut scorer = weight.scorer(seg, 1.).map_err(|_| Error::Corrupt)?;
            while scorer.doc() != TERMINATED {
                clock.check()?;
                collect(scorer.doc(), scorer.score())?;
                scorer.advance();
            }
        }
        Ok(ordered(heap))
    }
    fn knowledge_row(
        &self,
        pk: &str,
        store: &mut Option<(usize, tantivy::store::StoreReader)>,
        request: &Search,
        clock: &Clock,
    ) -> Result<Option<Row>, Error> {
        let projections::Base { doc, name } =
            if let Some(bytes) = self.projections.get().and_then(|cache| cache.get(pk)) {
                serde_json::from_slice(bytes).map_err(|_| Error::Corrupt)?
            } else {
                let Some(addr) = projections::address(&self.searcher, pk, || clock.check())? else {
                    return Ok(None);
                };
                clock.check()?;
                projections::read(&self.searcher, addr, store)?
            };
        let filters = &request.filters;
        if (!filters.genres.is_empty()
            && !doc
                .genres
                .iter()
                .any(|genre| filters.genres.contains(genre)))
            || filters
                .year_min
                .is_some_and(|min| doc.year.is_none_or(|year| year < min))
            || filters
                .year_max
                .is_some_and(|max| doc.year.is_none_or(|year| year > max))
        {
            return Ok(None);
        }
        let (base, versions) = rank::features(&name.simple, doc.version);
        Ok(Some(Row {
            hit: Hit {
                key: doc.key.clone(),
                library: doc.library.clone(),
                score: 0,
                mask: 0,
                evidence: vec![],
            },
            doc,
            base,
            versions,
            points: vec![],
            kb: None,
            kb_ordinal: 0,
        }))
    }
    fn retrieve(&self, r: &Search, clock: &Clock) -> Result<(Context, Vec<Cut>), Error> {
        let mut ctx = Context {
            rows: vec![],
            required: vec![],
            intent: None,
        };
        let mut cuts = vec![];
        let Some(plan) = Plan::new(&r.q) else {
            return Ok((ctx, cuts));
        };
        if plan.truncated || plan.whole.c.chars().count() > 64 {
            cuts.push(Cut::Forms)
        }
        if matches!((r.filters.year_min,r.filters.year_max),(Some(a),Some(b)) if a>b) {
            return Ok((ctx, cuts));
        }
        ctx.required = plan.required.clone();
        ctx.intent = plan.intent;
        let field = self.searcher.schema().get_field("record").unwrap();
        // Reuse one decompressed block per active segment within a request.
        let mut stores = HashMap::new();
        let mut total = 0;
        let mut lookup: HashMap<String, usize> = HashMap::new();
        let mut kb_triggered = false;
        let mut kb_timed_out = false;
        let mut run = || -> Result<(), Error> {
            for (n, lane) in LANES.into_iter().enumerate() {
                clock.check()?;
                if n == 1
                    && self.work_kb.identity().is_some()
                    && r.kinds.contains(&Kind::Song)
                    && (clock.now)() < clock.soft
                {
                    // One deadline covers intent resolution, table reads and base integration.
                    let kb_clock = Clock {
                        end: ((clock.now)() + self.kb_window)
                            .min(clock.soft)
                            .min(clock.end),
                        ..*clock
                    };
                    let mut integrate = || -> Result<(), Error> {
                        let filtered = !r.filters.genres.is_empty()
                            || r.filters.year_min.is_some()
                            || r.filters.year_max.is_some();
                        let mut eligible = HashMap::new();
                        let mut store = None;
                        let (candidates, more) = self.work_kb.lookup_filtered(
                            &r.q,
                            &r.libraries,
                            &r.filters.ids,
                            (clock.cancel, r.limit as usize),
                            || kb_clock.check(),
                            |key| {
                                if !filtered
                                    || lookup.contains_key(key)
                                    || eligible.contains_key(key)
                                {
                                    return Ok(true);
                                }
                                let Some(row) =
                                    self.knowledge_row(key, &mut store, r, &kb_clock)?
                                else {
                                    return Ok(false);
                                };
                                eligible.insert(key.to_owned(), row);
                                Ok(true)
                            },
                        )?;
                        if more && !cuts.contains(&Cut::Quota) {
                            cuts.push(Cut::Quota)
                        }
                        for (ordinal, candidate) in candidates.into_iter().enumerate() {
                            kb_clock.check()?;
                            let key = index::pk(&candidate.key, &candidate.library);
                            let previous = lookup.get(&key).copied();
                            let mut fresh = if filtered {
                                eligible.remove(&key)
                            } else if previous.is_none() {
                                self.knowledge_row(&key, &mut store, r, &kb_clock)?
                            } else {
                                None
                            };
                            let Some(row) =
                                previous.map(|pos| &mut ctx.rows[pos]).or(fresh.as_mut())
                            else {
                                continue;
                            };
                            if row.doc.instance != candidate.instance {
                                return Err(Error::Stale);
                            }
                            if row.doc.key != candidate.key || row.doc.library != candidate.library
                            {
                                return Err(Error::Corrupt);
                            }
                            row.hit.evidence.push(Evidence {
                                lane: Lane::WorkKb,
                                start: plan.whole.span.0 as u64,
                                end: plan.whole.span.1 as u64,
                                role: if candidate.code >= 16 {
                                    Role::Writer
                                } else {
                                    Role::Title
                                },
                                related: None,
                                relation: None,
                                confidence: if candidate.confidence >= 950 { 3 } else { 2 },
                            });
                            row.points.push(None);
                            row.hit.mask |= 32;
                            row.kb_ordinal = ordinal;
                            row.kb = Some(candidate);
                            if let Some(new_row) = fresh {
                                lookup.insert(key.clone(), ctx.rows.len());
                                ctx.rows.push(new_row);
                            }
                            if let Err(error) = kb_clock.check() {
                                if let Some(pos) = previous {
                                    let row = &mut ctx.rows[pos];
                                    row.hit.evidence.pop();
                                    row.points.pop();
                                    row.hit.mask &= !32;
                                    row.kb = None;
                                } else {
                                    ctx.rows.pop();
                                    lookup.remove(&key);
                                }
                                return Err(error);
                            }
                            kb_triggered = true;
                        }
                        Ok(())
                    };
                    match integrate() {
                        Ok(()) => (),
                        Err(Error::Deadline) => {
                            // Keep the validated prefix and continue cheaper lanes.
                            // The request may still have time after the KB slice expires.
                            clock.check()?;
                            kb_timed_out = true;
                        }
                        Err(error) => return Err(error),
                    }
                    if kb_triggered {
                        total += 16;
                    }
                }
                if n >= 3 && (clock.now)() >= clock.soft {
                    cuts.push(Cut::Soft);
                    break;
                }
                let (quota, forms) = quota(n, kb_triggered);
                let mut probes = plan.probes(lane);
                let allowed = forms.min(512 - total);
                if probes.len() > allowed {
                    probes.truncate(allowed);
                    if !cuts.contains(&Cut::Forms) {
                        cuts.push(Cut::Forms)
                    }
                }
                total += probes.len();
                if probes.is_empty() {
                    continue;
                }
                // A low-priority scorer may itself walk a high-frequency posting.
                let scan = Clock {
                    end: if n >= 3 {
                        clock.soft.min(clock.end)
                    } else {
                        clock.end
                    },
                    ..*clock
                };
                let mut lists = if lane == Lane::Typo {
                    self.typo_candidates(r, &probes, quota * 2, &scan)?
                } else {
                    let mut lists = vec![];
                    for k in KINDS {
                        if r.kinds.contains(&k) && !(lane == Lane::Combination && k == Kind::Artist)
                        {
                            lists.push(
                                self.candidates(r, k, &probes, quota * 2, &scan)?
                                    .into_iter(),
                            );
                        }
                    }
                    lists
                };
                let mut count = 0;
                'round: loop {
                    let mut found = false;
                    for list in &mut lists {
                        let Some(addr) = list.next() else { continue };
                        found = true;
                        clock.check()?;
                        scan.check()?;
                        if stores.len() >= 8 && !stores.contains_key(&addr.segment_ord) {
                            stores.clear();
                        }
                        let store = match stores.entry(addr.segment_ord) {
                            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                            std::collections::hash_map::Entry::Vacant(e) => e.insert(
                                self.searcher
                                    .segment_reader(addr.segment_ord)
                                    .get_store_reader(1)
                                    .map_err(|_| Error::Corrupt)?,
                            ),
                        };
                        let raw = store
                            .get_document_bytes(addr.doc_id)
                            .map_err(|_| Error::Corrupt)?;
                        let rec: Record = serde_json::from_slice(record_payload(&raw, field)?)
                            .map_err(|_| Error::Corrupt)?;
                        if rec
                            .related
                            .iter()
                            .any(|(i, _, _)| *i >= rec.doc.edges.len())
                        {
                            return Err(Error::Corrupt);
                        }
                        let mut proofs = evaluate(&rec, &plan, lane, &scan)?;
                        clock.check()?;
                        if proofs.is_empty() {
                            continue;
                        }
                        // A KB row can predate this lane; attach ordinary relationship proofs
                        // even when entry() below reuses that row.
                        let kb_existing = lookup
                            .get(&index::pk(&rec.doc.key, &rec.doc.library))
                            .is_some_and(|&i| ctx.rows[i].kb.is_some());
                        for (i, _, _) in rec.related.iter().filter(|_| kb_existing) {
                            let e = &rec.doc.edges[*i];
                            if matches!(e.role, EdgeRole::Primary | EdgeRole::Album)
                                && !proofs.iter().any(|(p, _)| {
                                    p.related.as_ref() == Some(&e.to)
                                        && p.relation.as_ref() == Some(&e.relation)
                                        && p.role == role(e)
                                })
                            {
                                proofs.push(proof(lane, plan.whole.span, role(e), Some(e), None));
                            }
                        }
                        let key = index::pk(&rec.doc.key, &rec.doc.library);
                        let i = *lookup.entry(key).or_insert_with(|| {
                            let (base, versions) =
                                rank::features(&rec.name.simple, rec.doc.version);
                            for (i, _, _) in &rec.related {
                                let e = &rec.doc.edges[*i];
                                if matches!(e.role, EdgeRole::Primary | EdgeRole::Album)
                                    && !proofs.iter().any(|(p, _)| {
                                        p.related.as_ref() == Some(&e.to)
                                            && p.relation.as_ref() == Some(&e.relation)
                                            && p.role == role(e)
                                    })
                                {
                                    proofs.push(proof(
                                        lane,
                                        plan.whole.span,
                                        role(e),
                                        Some(e),
                                        None,
                                    ))
                                }
                            }
                            let hit = Hit {
                                key: rec.doc.key.clone(),
                                library: rec.doc.library.clone(),
                                score: 0,
                                mask: 0,
                                evidence: vec![],
                            };
                            ctx.rows.push(Row {
                                hit,
                                doc: rec.doc,
                                base,
                                versions,
                                points: vec![],
                                kb: None,
                                kb_ordinal: 0,
                            });
                            ctx.rows.len() - 1
                        });
                        let row = &mut ctx.rows[i];
                        row.hit.mask |= 1 << n;
                        for (e, p) in proofs {
                            clock.check()?;
                            if !row.hit.evidence.contains(&e) {
                                row.hit.evidence.push(e);
                                row.points.push(p)
                            }
                        }
                        count += 1;
                        if count == quota {
                            if !cuts.contains(&Cut::Quota) {
                                cuts.push(Cut::Quota)
                            }
                            break 'round;
                        }
                    }
                    if !found {
                        break;
                    }
                }
            }
            Ok(())
        };
        let outcome = run().and_then(|_| clock.check());
        if clock.cancel.cancelled() {
            return Err(Error::Deadline);
        }
        match outcome {
            Err(Error::Deadline) if (clock.now)() < clock.end => cuts.push(Cut::Soft),
            Err(Error::Deadline) => {
                cuts.push(Cut::Hard);
                ctx.rows.retain(|row| rank::high(row, &ctx.required))
            }
            other => other?,
        }
        if kb_timed_out && !cuts.contains(&Cut::Soft) && !cuts.contains(&Cut::Hard) {
            cuts.push(Cut::Soft);
        }
        // Prefer a complete multi-field proof before cutting to the requested page.
        let mut rows: Vec<_> = ctx
            .rows
            .drain(..)
            .map(|mut row| {
                let (score, high) = rank::provisional(&row, &ctx.required, ctx.intent);
                row.hit.score = score;
                (high, row)
            })
            .collect();
        rows.sort_by(|(_, a), (_, b)| {
            let key = |x: &Row| (std::cmp::Reverse(x.hit.score), x.hit.mask.trailing_zeros());
            key(a)
                .cmp(&key(b))
                .then_with(|| a.doc.key.id.cmp(&b.doc.key.id))
                .then_with(|| index::kind(a.doc.key.kind).cmp(index::kind(b.doc.key.kind)))
                .then_with(|| a.doc.library.cmp(&b.doc.library))
        });
        let mut counts = HashMap::new();
        let floor = (r.limit as usize / r.kinds.len()).min(30);
        let mut reserved = vec![];
        let mut extra = vec![];
        for (high, row) in rows {
            let count = counts.entry(row.doc.key.kind).or_insert(0);
            if *count < floor && row.hit.mask != 32 {
                *count += 1;
                reserved.push((high, row))
            } else {
                extra.push((high, row))
            }
        }
        reserved.extend(extra);
        if kb_triggered {
            let after_exact = reserved
                .iter()
                .rposition(|(high, _)| *high)
                .map_or(0, |pos| pos + 1);
            let mut protected = HashMap::new();
            for (_, row) in &reserved[..after_exact] {
                *protected.entry(row.doc.key.kind).or_insert(0usize) += 1;
            }
            let mut tail = reserved.split_off(after_exact);
            tail.sort_by(|(_, left), (_, right)| match (&left.kb, &right.kb) {
                (Some(_), Some(_)) => left.kb_ordinal.cmp(&right.kb_ordinal),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                _ => std::cmp::Ordering::Equal,
            });
            let (minimum, rest): (Vec<_>, Vec<_>) = tail.into_iter().partition(|(_, row)| {
                let count = protected.entry(row.doc.key.kind).or_default();
                *count += 1;
                *count <= floor
            });
            reserved.extend(minimum);
            reserved.extend(rest);
        }
        let limit = r.limit.min(300) as usize;
        if reserved.len() > limit && !cuts.contains(&Cut::Quota) {
            cuts.push(Cut::Quota)
        }
        reserved.truncate(limit);
        ctx.rows = reserved.into_iter().map(|(_, row)| row).collect();
        Ok((ctx, cuts))
    }
}
impl Retrieval for Engine {
    fn search(&self, r: Search) -> Result<SearchReply, Error> {
        self.search_cancel(r, &AtomicBool::new(false))
    }
    fn rank(&self, r: Rank) -> Result<RankReply, Error> {
        self.rank_cancel(r, &AtomicBool::new(false))
    }
}

fn align_filter(filter: &mut impl DocSet, target: u32) -> u32 {
    // SegmentPostings::seek binary-searches a compressed block even for
    // adjacent IDs. Walk short gaps and retain skip data for longer jumps.
    if target - filter.doc() > 8 {
        return filter.seek(target);
    }
    while filter.doc() < target {
        filter.advance();
    }
    filter.doc()
}

fn scan_dense(
    segment: &tantivy::SegmentReader,
    probes: &mut dyn tantivy::query::Scorer,
    kind: &Term,
    library: &Term,
    bm25: &tantivy::query::Bm25Weight,
    clock: &Clock,
    mut collect: impl FnMut(u32, f32) -> Result<(), Error>,
) -> Result<bool, Error> {
    use tantivy::postings::Postings;
    let read = |term: &Term| {
        segment
            .inverted_index(term.field())
            .map_err(|_| Error::Corrupt)?
            .read_postings(term, IndexRecordOption::WithFreqs)
            .map_err(|_| Error::Corrupt)
    };
    let (Some(mut kinds), Some(mut libraries)) = (read(kind)?, read(library)?) else {
        return Ok(true);
    };
    // Tantivy 0.25 sorts stably by size_hint. When the library covers
    // the segment its posting cannot reject or move a candidate. Omit
    // those seeks, but keep its score at the original addition position.
    let all = libraries.size_hint() == segment.max_doc();
    let kind_first = kinds.size_hint() <= probes.size_hint();
    if !all && (kind_first || kinds.size_hint() > libraries.size_hint()) {
        return Ok(false);
    }
    let library_second = probes.size_hint() >= libraries.size_hint();
    let norms = segment
        .get_fieldnorms_reader(kind.field())
        .map_err(|_| Error::Corrupt)?;
    let start = probes.doc().max(kinds.doc()).max(libraries.doc());
    let mut id = if kind_first {
        align_filter(&mut kinds, start)
    } else {
        probes.seek(start)
    };
    // Time the private scan in small blocks, including rejected probes.
    // Cancellation stays per probe. Recheck the deadline before committing
    // any segment result, including the final partial block.
    let mut steps = 0u32;
    while id != TERMINATED {
        if steps.is_multiple_of(16) {
            clock.check()?;
        } else if clock.cancel.cancelled() {
            return Err(Error::Deadline);
        }
        steps += 1;
        // Preserve the union's seek targets and advance order. Reordering
        // the buffered union can change f32 ties when a posting ends.
        if kind_first {
            let next = probes.seek(id);
            if next > id {
                id = align_filter(&mut kinds, next);
                continue;
            }
        } else {
            let next = align_filter(&mut kinds, id);
            if next > id {
                id = probes.seek(next);
                continue;
            }
            if !all {
                let next = align_filter(&mut libraries, id);
                if next > id {
                    id = probes.seek(next);
                    continue;
                }
            }
        }
        let kind_score = bm25.score(norms.fieldnorm_id(id), kinds.term_freq());
        let score = if library_second {
            (kind_score + 1.0) + probes.score()
        } else {
            (probes.score() + kind_score) + 1.0
        };
        collect(id, score)?;
        id = if kind_first {
            kinds.advance()
        } else {
            probes.advance()
        };
    }
    clock.check()?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn knowledge_borrows_only_weak_lane_budgets() {
        for (lane, expected) in QUOTAS.into_iter().enumerate() {
            assert_eq!(quota(lane, false), expected);
        }
        let on: Vec<_> = (0..5).map(|n| quota(n, true)).collect();
        assert_eq!(on, [(100, 128), (80, 128), (60, 112), (25, 88), (15, 40)]);
        assert_eq!(on.iter().map(|(_, forms)| forms).sum::<usize>() + 16, 512);
        assert_eq!(
            on.iter().map(|(rows, _)| rows).sum::<usize>() + crate::work_kb::MAX_CANDIDATES,
            480
        );
    }
    #[test]
    fn shared_clock_checks_cancellation_soft_and_hard_boundaries() {
        let cancel = AtomicBool::new(false);
        let now = Instant::now();
        let clock = Clock {
            now: &Instant::now,
            cancel: &cancel,
            end: now + Duration::from_secs(1),
            soft: now,
        };
        assert!(clock.check().is_ok());
        let expired = Clock { end: now, ..clock };
        assert_eq!(expired.check(), Err(Error::Deadline));
        cancel.store(true, Ordering::Relaxed);
        assert_eq!(clock.check(), Err(Error::Deadline));
    }

    #[test]
    fn bounded_distance_counts_scalars() {
        assert_eq!(distance("晴天", "青天"), None);
        assert_eq!(distance("周结伦", "周杰伦"), Some(1));
        assert_eq!(distance("abcde", "axbdy"), None);
        assert_eq!(distance("abcdef", "axcdyf"), Some(2));
        assert_eq!(distance("abcdef", "axyzyf"), None);
    }

    fn request(q: &str) -> Search {
        serde_json::from_value(json!({"v":1,"rid":"0".repeat(32),"gen":"g","lease":"l",
             "budget_ms":100,"libraries":["one"],"kinds":["song"],"q":q,"min_seq":0,
             "filters":{"ids":[],"genres":[],"year_min":null,"year_max":null},"limit":300}))
        .unwrap()
    }
    fn song(id: &str) -> Doc {
        serde_json::from_value(
            json!({"key":{"kind":"song","id":id},"library":"one","instance":"i",
            "name":"abcdef","aliases":[],"genres":["g"],"year":2000,"duration_ms":100000,
            "version":"studio","mbid":null,"isrc":"USABC1234567","edges":[
            {"role":"primary","to":{"kind":"artist","id":"jay"},"relation":"edge"}]}),
        )
        .unwrap()
    }
    #[test]
    fn scoped_filters_and_partial_authorization() {
        let mut a = song("jay");
        a.key.kind = Kind::Artist;
        a.name = "周杰伦".into();
        a.edges.clear();
        let mut b = song("b");
        b.aliases.push("dub".into());
        let mut c = song("c");
        c.aliases.push("dub".into());
        let e = Engine::memory(vec![a, b, c]).unwrap();
        assert!(e.search(request("dub")).unwrap().hits.is_empty());
        e.release("l");
        let mut r = request("axcdyf");
        r.filters.ids = vec!["b".into()];
        r.filters.year_min = Some(2000);
        r.filters.genres = vec!["g".into()];
        let hits = e.search(r.clone()).unwrap().hits;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].key.id, "b");
        assert_eq!(hits[0].mask, 8);
        e.release("l");
        r.filters.year_min = Some(2001);
        assert!(e.search(r).unwrap().hits.is_empty());
        e.release("l");
        let hits = e.search(request("abcdef")).unwrap().hits;
        assert_eq!(hits.len(), 2);
        let accepted = hits
            .iter()
            .enumerate()
            .map(|(i, h)| Accepted {
                hit: i as u64,
                proof: h
                    .evidence
                    .iter()
                    .enumerate()
                    .filter_map(|(j, p)| p.related.is_none().then_some(j as u64))
                    .collect(),
                primary_complete: true,
            })
            .collect();
        let r = Rank {
            v: 1,
            rid: "0".repeat(32),
            budget_ms: 20,
            lease: "l".into(),
            accepted,
        };
        assert_eq!(e.rank(r.clone()).unwrap().order.len(), 2);
        assert_eq!(e.rank(r), Err(Error::Stale));
    }
}
