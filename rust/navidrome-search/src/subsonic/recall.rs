use super::*;
use search_runtime::knowledge::aliases::AliasSnapshot;
use search_runtime::search_sidecar::recall::{with_recordings, Recordings};
pub(super) struct Candidate {
    pub hit: Hit,
    pub index: Option<(usize, u64)>,
}
pub(super) struct Plan<'a> {
    pub items: Vec<&'a Candidate>,
    pub(super) required: Vec<(Kind, usize)>,
}
impl Plan<'_> {
    pub fn complete(&self, rows: &[Verified]) -> Flow<()> {
        if self
            .required
            .iter()
            .any(|(k, n)| rows.iter().filter(|v| v.kind == *k).count() < *n)
        {
            return Err(Incomplete);
        }
        Ok(())
    }
}
pub(super) struct Catalog<S> {
    pub stamp: ReadStamp,
    pub route: RoutingEpoch,
    pub aliases: Arc<AliasSnapshot>,
    sessions: Vec<S>,
    recordings: Recordings,
    budget: Budget,
    end: Instant,
    items: Vec<Candidate>,
    strict: bool,
    truncated: HashSet<Kind>,
}
fn engine(e: SearchError) -> Stop {
    match e {
        SearchError::Cancelled => Cancelled,
        SearchError::Stale => Stale,
        _ => Unavailable,
    }
}
// Optional leases have their own lifetime. Charge elapsed optional time to
// the total recall allowance, never to the primary lease's TTL.
pub(super) fn keep_extras(total: Duration, optional: Duration) -> Flow<bool> {
    if total.saturating_sub(optional) >= Budget::HARD {
        return Err(Unavailable);
    }
    Ok(total < Budget::HARD)
}
fn merge(
    mut main: Vec<Candidate>,
    extra: Vec<Hit>,
    pages: &[&Page],
    wide: bool,
    truncated: &mut HashSet<Kind>,
) -> Vec<Candidate> {
    let mut added = vec![];
    for mut hit in extra {
        hit.evidence
            .retain(|e| matches!(format!("{:?}", e.lane).as_str(), "Literal" | "WorkKb"));
        if hit.evidence.is_empty() || added.iter().any(|c: &Candidate| c.hit.key == hit.key) {
            continue;
        }
        if let Some(i) = main.iter().position(|c| c.hit.key == hit.key) {
            if main[i].hit.library != hit.library || !weak(&main[i].hit) {
                continue;
            }
            main.remove(i);
        }
        added.push(Candidate { hit, index: None })
    }
    if added.is_empty() {
        return main;
    }
    let (mut strong, weak): (Vec<_>, Vec<_>) = main.into_iter().partition(|c| !weak(&c.hit));
    strong.extend(added);
    strong.extend(weak);
    // Keep the ranked prefix for each entity independently, including verification spares.
    for page in pages {
        let limit = if wide
            || page.kind == Song
                && strong
                    .iter()
                    .any(|c| c.hit.key.kind == Song && c.hit.mask & 32 != 0)
        {
            WorkKbDiversityPolicy::MAX_LIMIT
        } else {
            (page.end() + 2).min(WorkKbDiversityPolicy::MAX_LIMIT)
        };
        let mut count = 0;
        strong.retain(|candidate| {
            if candidate.hit.key.kind != page.kind {
                return true;
            }
            count += 1;
            if count > limit {
                truncated.insert(page.kind);
                return false;
            }
            true
        });
    }
    Metric::extensions_merged.add(strong.iter().filter(|c| c.index.is_none()).count());
    strong
}
fn work_song(hit: &Hit) -> bool {
    hit.key.kind == Song && hit.mask & 32 != 0
}
fn weak(hit: &Hit) -> bool {
    hit.evidence
        .iter()
        .all(|e| format!("{:?}", e.lane) == "Typo")
}
impl<R: Runtime> Hook<R> {
    #[cfg(test)]
    pub(super) fn recall(
        &self,
        s: &Spec,
        scope: &Scope,
        wide: bool,
        end: Instant,
    ) -> Flow<Catalog<R::Session>> {
        self.recall_window(s, scope, wide, end, false)
    }
    pub(super) fn recall_window(
        &self,
        s: &Spec,
        scope: &Scope,
        wide: bool,
        end: Instant,
        merge_albums: bool,
    ) -> Flow<Catalog<R::Session>> {
        let (stamp, route) = self.runtime.current();
        if stamp.generation.trim().is_empty()
            || stamp.source_instance.trim().is_empty()
            || stamp.source_key.trim().is_empty()
        {
            return Err(Stale);
        }
        let aliases = self.expander.snapshot();
        let pages: Vec<_> = s
            .pages
            .iter()
            .filter(|p| p.count > 0 && (s.legacy() || p.offset < WIDE_WINDOW))
            .collect();
        let kinds: Vec<_> = pages.iter().map(|p| p.kind).collect();
        // Keep one overflow candidate for the widest WAN song window, as
        // Native does, so clipping still requires a full verified page.
        let wan_songs = wide && self.config.wan && kinds == [Song];
        let limit = if wan_songs {
            WIDE_WINDOW + 1
        } else if wide || kinds == [Song] || merge_albums && kinds.contains(&Album) {
            WorkKbDiversityPolicy::MAX_LIMIT
        } else {
            pages
                .iter()
                .map(|page| page.end().min(WIDE_WINDOW) + 2)
                .sum::<usize>()
                .clamp(1, WorkKbDiversityPolicy::MAX_LIMIT)
        };
        let recall_error = |e| match e {
            SearchError::Deadline => RecallDeadline,
            other => engine(other),
        };
        let fetch = |q: String, kinds: Vec<Kind>, budget: &Budget| {
            if Instant::now() >= end {
                return Err(Unavailable);
            }
            let session = self.runtime.acquire(budget).map_err(recall_error)?;
            if session.stamp() != stamp {
                return Err(Stale);
            }
            let (result, recordings) = with_recordings(|| {
                session.search(
                    SearchPlan {
                        q,
                        kinds: kinds.clone(),
                        libraries: scope.target.iter().map(ToString::to_string).collect(),
                        filters: Filter {
                            ids: vec![],
                            year_min: None,
                            year_max: None,
                            genres: vec![],
                        },
                        offset: 0,
                        limit,
                        semantic_mode: SemanticMode::Off,
                        diversity: Default::default(),
                    },
                    budget,
                )
            });
            let set = result.map_err(recall_error)?;
            budget.check(Instant::now()).map_err(recall_error)?;
            if Instant::now() >= end {
                return Err(Unavailable);
            }
            if set.stamp != stamp || self.runtime.current() != (stamp.clone(), route) {
                return Err(Stale);
            }
            require(
                set.hits.len() <= limit
                    && set.hits.iter().all(|h| {
                        kinds.contains(&h.key.kind)
                            && valid(&h.key.id)
                            && scope.target.iter().any(|n| n.to_string() == h.library)
                    }),
            )?;
            crate::http::diagnostics::recall(&set);
            Ok((session, set, recordings))
        };
        let start = Instant::now();
        // WAN alias reads are sequential. Bound all expansions together as
        // on the stock edge, retaining the engine's per-lease 100 ms cap.
        let allowance = if wan_songs {
            Duration::from_millis(150)
        } else {
            Budget::SOFT
        };
        let until = start
            + allowance.min(
                end.saturating_duration_since(start)
                    .saturating_sub(Duration::from_millis(150)),
            );
        let mut extra = vec![];
        let mut recordings = Recordings::new();
        let mut truncated = HashSet::new();
        let expansions = aliases.expand(&s.query, &kinds, &stamp).map_err(engine)?;
        let merging = !expansions.is_empty();
        for (q, k) in expansions {
            if until.saturating_duration_since(Instant::now()) < Duration::from_millis(12) {
                truncated.insert(k);
                continue;
            }
            let expand = || {
                fetch(
                    q.clone(),
                    vec![k],
                    &Budget::default().stage(until, allowance),
                )
            };
            let mut part = expand();
            if wan_songs
                && matches!(part, Err(RecallDeadline))
                && until.saturating_duration_since(Instant::now()) >= Duration::from_millis(12)
            {
                Metric::subsonic_recall_retry.record();
                part = expand();
            }
            let Ok((lease, set, metadata)) = part else {
                truncated.insert(k);
                continue;
            };
            if !set.cut.is_empty() {
                truncated.insert(k);
            }
            if set.cut.contains(&Cut::Hard) || lease.check(&[]).is_err() || Instant::now() >= until
            {
                truncated.insert(k);
                continue;
            }
            recordings.extend(metadata);
            extra.extend(set.hits);
        }
        let mut optional = start.elapsed();
        let mut budget = Budget::default().stage(end, Budget::HARD);
        let primary_search = |b: &Budget| fetch(s.query.clone(), kinds.clone(), b);
        let mut result = primary_search(&budget);
        // Retry cold IO once on a new lease. A cut never authorizes a row,
        // and no hit, recording or proof from the abandoned lease is reused.
        if wan_songs
            && end.saturating_duration_since(Instant::now()) > Duration::from_millis(800)
            && match &result {
                Err(RecallDeadline) => true,
                Ok((_, set, _)) => {
                    set.cut.contains(&Cut::Hard)
                        || set.cut.contains(&Cut::Soft)
                            && set.hits.len() < pages[0].end().min(WIDE_WINDOW)
                }
                _ => false,
            }
        {
            drop(result);
            if self.runtime.current() != (stamp.clone(), route)
                || !self.expander.is_current(&aliases)
            {
                return Err(Stale);
            }
            Metric::subsonic_recall_retry.record();
            optional = start.elapsed();
            budget = budget.stage(end, Budget::HARD);
            result = primary_search(&budget);
        }
        let (main, set, primary) = result?;
        if wan_songs && set.cut.contains(&Cut::Hard) {
            return Err(Unavailable);
        }
        recordings.extend(primary);
        // Aggregate exhaustion may discard speculative rows but never a
        // validated work/literal prefix. The primary deadline still fails closed.
        if !keep_extras(start.elapsed(), optional)? {
            extra.retain(|hit| {
                hit.evidence
                    .iter()
                    .any(|e| matches!(format!("{:?}", e.lane).as_str(), "Literal" | "WorkKb"))
            });
        }
        let quota = set.cut == [Cut::Quota];
        if quota {
            Metric::subsonic_quota.record()
        }
        let song_cap = if wide
            || self.config.batch.is_some()
            || !recordings.is_empty()
            || set.hits.iter().chain(&extra).any(work_song)
        {
            WIDE_WINDOW
        } else {
            STOCK_WINDOW
        };
        let song_end = |page: &Page| {
            if s.legacy() {
                page.end()
            } else {
                page.end().min(song_cap)
            }
        };
        let prefix = quota && kinds == [Song] && set.hits.len() >= song_end(pages[0]);
        let split_quota = quota && kinds.contains(&Song) && kinds.len() > 1;
        if !set.cut.is_empty() && (!wide || set.hits.is_empty()) && !prefix && !split_quota {
            return Err(Unavailable);
        }
        let mut strict = set
            .cut
            .iter()
            .any(|cut| !matches!(cut, Cut::Soft | Cut::Forms));
        if !set.cut.is_empty() && merging {
            strict = true;
        }
        let mut sessions = vec![main];
        let mut items = vec![];
        let mut append = |hits: Vec<Hit>, part| {
            items.extend(hits.into_iter().enumerate().map(|(i, hit)| Candidate {
                hit,
                index: Some((part, i as u64)),
            }))
        };
        if split_quota {
            for song in [true, false] {
                let (session, split, metadata) = fetch(
                    s.query.clone(),
                    kinds
                        .iter()
                        .copied()
                        .filter(|k| (*k == Song) == song)
                        .collect(),
                    &budget,
                )?;
                if song
                    && split.cut == [Cut::Quota]
                    && pages
                        .iter()
                        .any(|page| page.kind == Song && split.hits.len() >= song_end(page))
                {
                    truncated.insert(Song);
                } else if !split.cut.is_empty() {
                    return Err(Unavailable);
                }
                recordings.extend(metadata);
                append(split.hits, sessions.len());
                sessions.push(session)
            }
            if !set.hits.iter().all(|h| {
                items
                    .iter()
                    .any(|c| c.hit.key == h.key && c.hit.library == h.library)
            }) {
                return Err(Stale);
            }
            strict = false;
        } else {
            append(set.hits, 0);
        }
        if !extra.is_empty() {
            items = merge(items, extra, &pages, wide, &mut truncated);
        }
        let mut seen = HashSet::new();
        require(
            items
                .iter()
                .all(|c| seen.insert((c.hit.key.kind, &c.hit.key.id))),
        )?;
        let result = Catalog {
            stamp,
            route,
            aliases,
            sessions,
            recordings,
            budget,
            end,
            items,
            strict,
            truncated,
        };
        result.budget.check(Instant::now()).map_err(engine)?;
        result.check_sessions(&[])?;
        Ok(result)
    }
}
impl<S: SearchSession> Catalog<S> {
    pub fn check_primary(&self) -> Flow<()> {
        self.budget.check(Instant::now()).map_err(|_| Stale)
    }
    // Inside the commit guard even a deadline or cancellation is terminal.
    pub fn commit_budget(&self) -> Budget {
        self.budget.stage(self.end, Budget::HARD)
    }
    pub fn check_commit(
        &self,
        refs: &[EntityRef],
        commit: &Budget,
        trace: CommitTrace,
    ) -> Flow<()> {
        trace
            .engine(commit.check(Instant::now()), CommitReason::CommitBudget)
            .map_err(|_| Stale)?;
        for session in &self.sessions {
            trace
                .engine(session.check(refs), CommitReason::RetainedSession)
                .map_err(|_| Stale)?;
        }
        trace
            .engine(commit.check(Instant::now()), CommitReason::CommitBudget)
            .map_err(|_| Stale)
    }
    fn check_sessions(&self, refs: &[EntityRef]) -> Flow<()> {
        for session in &self.sessions {
            session.check(refs).map_err(|_| Stale)?
        }
        Ok(())
    }
    pub fn work_songs(&self) -> bool {
        !self.recordings.is_empty() || self.items.iter().any(|c| work_song(&c.hit))
    }
    #[cfg(test)]
    pub fn plan(&self, s: &Spec, cap: usize) -> Flow<Plan<'_>> {
        self.plan_albums(s, cap, None)
    }
    pub fn plan_albums(
        &self,
        s: &Spec,
        cap: usize,
        albums: Option<&crate::album_merge::AlbumIndex>,
    ) -> Flow<Plan<'_>> {
        let mut items = vec![];
        let mut required = vec![];
        let mut groups = vec![];
        let work = self.work_songs();
        for p in s
            .pages
            .iter()
            .filter(|p| p.count > 0 && (s.legacy() || p.offset < cap))
        {
            let end = if s.legacy() {
                p.end()
            } else {
                p.end().min(cap)
            };
            let rows: Vec<_> = self
                .items
                .iter()
                .filter(|c| c.hit.key.kind == p.kind)
                .collect();
            if (self.strict || self.truncated.contains(&p.kind)) && rows.len() < end {
                return Err(Unavailable);
            }
            let spare_end = if let Some(index) = albums.filter(|_| p.kind == Album) {
                // Spend only spare slots within the existing shared cap.
                let mut unique = HashSet::new();
                rows.iter()
                    .take(cap)
                    .position(|r| {
                        let id = &r.hit.key.id;
                        unique.insert(index.get(id).map_or(id, |g| &g.representative_id));
                        unique.len() >= end + 2
                    })
                    .map_or(cap, |i| i + 1)
            } else {
                end + 2
            };
            groups.push((p.kind, end, rows, 0usize, spare_end))
        }
        if groups.is_empty() {
            return Err(Unavailable);
        }
        for extra in [0, 2] {
            loop {
                let before = items.len();
                for (kind, end, rows, n, spare_end) in &mut groups {
                    let window = if extra > 0 && *kind == Song && work {
                        cap
                    } else if extra > 0 {
                        *spare_end
                    } else {
                        *end
                    };

                    if *n < rows.len().min(window) {
                        if items.len() == cap {
                            if extra == 0 && s.legacy() {
                                return Err(Unavailable);
                            }
                            break;
                        }
                        items.push(rows[*n]);
                        *n += 1
                    }
                }
                if before == items.len() {
                    break;
                }
            }
        }
        for (kind, end, rows, n, _) in groups {
            if self.strict || self.truncated.contains(&kind) || n < rows.len() {
                // Mixed requests share one bounded window. Verify every slot
                // granted to this kind before and after ranking.
                required.push((kind, end.min(n)))
            }
        }
        Ok(Plan { items, required })
    }
    pub fn rank(&self, mut rows: Vec<Verified>) -> Flow<Vec<Verified>> {
        let rank = self.budget.stage(self.end, Budget::RANK);
        let has_extras = rows.iter().any(|r| r.accepted.is_none());
        let mut strong = vec![];
        let mut weak = vec![];
        for (part, session) in self.sessions.iter().enumerate() {
            let accepted: Vec<_> = rows
                .iter()
                .filter_map(|r| {
                    r.accepted
                        .as_ref()
                        .filter(|(p, _)| *p == part)
                        .map(|(_, a)| a.clone())
                })
                .collect();
            if accepted.is_empty() {
                continue;
            }
            let result = session
                .rank(
                    VerifiedHits {
                        stamp: self.stamp.clone(),
                        accepted,
                    },
                    &rank,
                )
                .map_err(engine)?;
            require(result.folded.is_empty())?;
            for i in result.order {
                let pos = rows
                    .iter()
                    .position(|r| {
                        r.accepted
                            .as_ref()
                            .is_some_and(|(p, a)| *p == part && a.hit == i)
                    })
                    .ok_or(Unsafe)?;
                let row = rows.remove(pos);
                require(
                    row.accepted
                        .as_ref()
                        .is_some_and(|(_, a)| !a.proof.is_empty()),
                )?;
                if has_extras && row.weak {
                    weak.push(row)
                } else {
                    strong.push(row)
                }
            }
        }
        strong.extend(rows.into_iter().filter(|r| r.accepted.is_none()));
        strong.extend(weak);
        WorkKbDiversityPolicy::default()
            .interleave(&mut strong, &self.recordings, Verified::song_id)
            .ok_or(Unsafe)?;
        Ok(strong)
    }
}
