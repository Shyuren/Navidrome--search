use super::{verify::Candidate, Backend, NativeHook, NativeSpec, Stop};
use search_runtime::search_sidecar::recall::{with_recordings, Recordings};
use search_runtime::{
    knowledge::aliases::AliasSnapshot, Budget, CandidateSet, Cut, ReadStamp, SearchSession,
};
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::timeout_at;

use super::Event;
pub struct Cancel(pub Budget);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.cancel()
    }
}
fn usable(set: &CandidateSet, spec: &NativeSpec, libraries: &[String], term: &str) -> bool {
    let mut seen = HashSet::new();
    let length = term.chars().count() as u64;
    set.hits.len() <= super::RECALL_LIMIT
        && set.hits.iter().all(|hit| {
            hit.key.kind == spec.kind
                && libraries.contains(&hit.library)
                && super::spec::valid_id(&hit.key.id)
                && seen.insert(&hit.key.id)
                && hit
                    .evidence
                    .iter()
                    .all(|item| item.start < item.end && item.end <= length)
        })
}
pub(super) fn merge(
    mut hits: Vec<Candidate>,
    parts: Vec<CandidateSet>,
    truncated: &mut bool,
) -> Vec<Candidate> {
    let mut added = vec![];
    for part in parts {
        for mut hit in part.hits {
            hit.evidence
                .retain(|item| matches!(format!("{:?}", item.lane).as_str(), "Literal" | "WorkKb"));
            if hit.evidence.is_empty()
                || added
                    .iter()
                    .any(|candidate: &Candidate| candidate.hit.key == hit.key)
            {
                continue;
            }
            if let Some(index) = hits
                .iter()
                .position(|candidate| candidate.hit.key == hit.key)
            {
                if !hits[index].weak() || hits[index].hit.library != hit.library {
                    continue;
                }
                hits.remove(index);
            }
            added.push(Candidate { hit, index: None });
        }
    }
    if added.is_empty() {
        return hits;
    }
    let (mut strong, weak): (Vec<_>, Vec<_>) =
        hits.into_iter().partition(|candidate| !candidate.weak());
    Event::extensions_merged.add(
        added
            .len()
            .min(super::RECALL_LIMIT.saturating_sub(strong.len())),
    );
    strong.extend(added);
    strong.extend(weak);
    *truncated |= strong.len() > super::RECALL_LIMIT;
    strong.truncate(super::RECALL_LIMIT);
    strong
}

pub struct Recall<Session> {
    pub session: Arc<Session>,
    pub stamp: ReadStamp,
    pub hits: Vec<Candidate>,
    pub recordings: Recordings,
    pub truncated: bool,
    pub primary_only: bool,
    pub aliases: Arc<AliasSnapshot>,
}
impl<Source: Backend> NativeHook<Source> {
    async fn extensions(
        &self,
        spec: NativeSpec,
        libraries: Vec<String>,
        budget: Budget,
        deadline: Instant,
    ) -> (Vec<(CandidateSet, Recordings)>, bool) {
        let now = Instant::now();
        let stop = budget
            .soft_deadline()
            .min(deadline - Duration::from_millis(150));
        let minimum = Duration::from_millis(12);
        if stop.saturating_duration_since(now) < minimum {
            return (vec![], false);
        }
        let Ok(slot) = self.optional.clone().try_acquire_owned() else {
            return (vec![], false);
        };
        let source = self.source.clone();
        let timer = Cancel(Budget::default().stage(stop, Budget::SOFT));
        let child = timer.0.clone();
        let end = stop - Duration::from_millis(5);
        let (send, recv) = std::sync::mpsc::channel();
        let task = tokio::task::spawn_blocking(move || {
            let _slot = slot;

            let aliases = source.aliases();
            for (term, kind) in aliases.plan(&spec.term, &[spec.kind]).into_iter().take(4) {
                let now = Instant::now();
                if kind != spec.kind
                    || now >= budget.soft_deadline()
                    || stop.saturating_duration_since(now) < minimum
                    || budget.is_cancelled()
                    || child.is_cancelled()
                {
                    return false;
                }
                let Ok(session) = source.acquire(&child) else {
                    return false;
                };
                let stamp = session.stamp();
                if stamp.alias_version != aliases.alias_version || Instant::now() >= end {
                    return false;
                }
                let (result, metadata) =
                    with_recordings(|| session.search(spec.plan(&libraries, term.clone()), &child));
                let Ok(mut part) = result else {
                    return false;
                };
                if Instant::now() >= end
                    || part.stamp != stamp
                    || !usable(&part, &spec, &libraries, &term)
                {
                    return false;
                }
                crate::http::diagnostics::recall(&part);
                if session.check(&[]).is_err() || Instant::now() >= end {
                    return false;
                }
                if part.cut.contains(&Cut::Hard) {
                    part.hits.clear();
                }
                if send.send((part, metadata)).is_err() {
                    return false;
                }
            }
            Instant::now() < end
        });
        // A received prefix alone cannot prove the worker finished every expansion.
        let complete = matches!(timeout_at(end.into(), task).await, Ok(Ok(true)));
        (recv.try_iter().collect(), complete)
    }
    pub(super) async fn recall(
        &self,
        spec: &NativeSpec,
        libraries: Vec<String>,
        budget: &Budget,
        deadline: Instant,
    ) -> Result<Recall<Source::Session>, Stop> {
        let source = self.source.clone();
        let control = budget.clone();
        let plan = spec.plan(&libraries, spec.term.clone());
        let permit = self
            .workers
            .clone()
            .try_acquire_owned()
            .map_err(|_| Stop::Fallback)?;
        let main = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let session = source.acquire(&control)?;
            let aliases = source.aliases();
            let (set, metadata) = with_recordings(|| session.search(plan, &control));
            Ok::<_, search_runtime::SearchError>((session, aliases, set?, metadata))
        });
        let optional = self.extensions(spec.clone(), libraries.clone(), budget.clone(), deadline);
        let (result, (extensions, complete)) = tokio::join!(main, optional);
        let (session, aliases, set, primary) = result.map_err(|_| Stop::Unavailable)??;
        let mut recordings = Recordings::new();
        let mut parts = vec![];
        for (part, metadata) in extensions {
            if part.stamp == set.stamp && !part.hits.is_empty() {
                recordings.extend(metadata)
            }
            parts.push(part)
        }
        recordings.extend(primary);
        budget.check(Instant::now())?;
        if set.stamp.generation.is_empty() || set.cut.contains(&Cut::Hard) {
            return Err(Stop::Fallback);
        }
        if set.stamp != session.stamp()
            || aliases.alias_version != set.stamp.alias_version
            || !usable(&set, spec, &libraries, &spec.term)
        {
            return Err(Stop::Unavailable);
        }
        crate::http::diagnostics::recall(&set);
        let primary_only = !complete && parts.is_empty() && set.cut.is_empty();
        let mut truncated = truncated(&set, &mut parts) || !complete;
        let hits = set
            .hits
            .into_iter()
            .enumerate()
            .map(|(index, hit)| Candidate {
                hit,
                index: Some(index as u64),
            })
            .collect();
        Ok(Recall {
            session: Arc::new(session),
            stamp: set.stamp,
            recordings,
            hits: merge(hits, parts, &mut truncated),
            truncated,
            primary_only,
            aliases,
        })
    }
}

pub(super) fn truncated(set: &CandidateSet, parts: &mut Vec<CandidateSet>) -> bool {
    let received = parts.len();
    parts.retain(|part| part.stamp == set.stamp);
    parts.len() != received || !set.cut.is_empty() || parts.iter().any(|part| !part.cut.is_empty())
}
