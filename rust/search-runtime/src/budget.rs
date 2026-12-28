use crate::SearchError;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

pub type Budget = QueryBudget;

/// Clones share both the absolute request deadlines and cancellation.
#[derive(Debug, Clone)]
pub struct QueryBudget {
    start: Instant,
    hard: Duration,
    outer: Option<Instant>,
    cancelled: Arc<AtomicBool>,
}

impl Default for QueryBudget {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            hard: Self::HARD,
            outer: None,
            cancelled: Arc::default(),
        }
    }
}

fn capped_deadline(now: Instant, duration: Duration, cap: Instant) -> Instant {
    now.checked_add(duration).unwrap_or(cap).min(cap)
}

impl QueryBudget {
    pub const SOFT: Duration = Duration::from_millis(60);
    pub const HARD: Duration = Duration::from_millis(100);
    pub const RANK: Duration = Duration::from_millis(20);
    pub const EXPAND: Duration = Duration::from_millis(35);
    pub const RESERVE_MAIN: Duration = Duration::from_millis(40);

    /// A fresh local window sharing request cancellation and the outer cap.
    pub fn stage(&self, outer: Instant, limit: Duration) -> Self {
        let start = Instant::now();
        let end = self.outer.map_or(outer, |d| d.min(outer));
        Self {
            start,
            hard: limit
                .min(Self::HARD)
                .min(end.saturating_duration_since(start)),
            outer: Some(end),
            cancelled: self.cancelled.clone(),
        }
    }
    pub(crate) fn outer(&self) -> Option<Instant> {
        self.outer
    }
    pub(crate) fn publication() -> Self {
        Self {
            hard: Duration::from_secs(5),
            ..Self::default()
        }
    }
    pub(crate) fn acquire_ms(&self) -> u64 {
        self.hard.as_millis() as u64
    }
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub fn soft_deadline(&self) -> Instant {
        self.start + Self::SOFT
    }
    pub fn hard_deadline(&self) -> Instant {
        self.start + self.hard
    }
    pub fn rank_deadline(&self, now: Instant) -> Instant {
        capped_deadline(now, Self::RANK, self.hard_deadline())
    }
    pub fn expand_deadline(&self, now: Instant) -> Instant {
        capped_deadline(now, Self::EXPAND, self.hard_deadline() - Self::RESERVE_MAIN)
    }
    pub fn check(&self, now: Instant) -> Result<(), SearchError> {
        if self.is_cancelled() {
            Err(SearchError::Cancelled)
        } else if now >= self.hard_deadline() {
            Err(SearchError::Deadline)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stage_deadlines_and_shared_cancel() {
        let b = QueryBudget::default();
        let ms = |n| b.start + Duration::from_millis(n);
        assert_eq!(b.expand_deadline(ms(0)), ms(35));
        assert_eq!(b.expand_deadline(ms(50)), ms(60));
        assert_eq!(b.soft_deadline(), ms(60));
        assert_eq!(b.rank_deadline(ms(60)), ms(80));
        assert_eq!(b.rank_deadline(ms(90)), ms(100));
        assert_eq!(b.check(ms(99)), Ok(()));
        assert_eq!(b.check(ms(100)), Err(SearchError::Deadline));
        b.clone().cancel();
        assert_eq!(b.check(ms(1)), Err(SearchError::Cancelled));
    }

    #[test]
    fn maximum_duration_respects_cap() {
        let b = QueryBudget::default();
        let cap = b.hard_deadline();
        assert_eq!(capped_deadline(b.start, Duration::MAX, cap), cap);
        assert_eq!(b.rank_deadline(cap), cap);
        assert_eq!(b.expand_deadline(cap), cap - QueryBudget::RESERVE_MAIN);
    }

    #[test]
    fn extreme_instant_preserves_main_reserve() {
        let b = QueryBudget::default();
        // Find the platform's last reachable instant to within one millisecond.
        let mut now = b.start;
        let mut step = Duration::MAX;
        while step >= Duration::from_micros(500) {
            if let Some(next) = now.checked_add(step) {
                now = next;
            }
            step /= 2;
        }
        assert_eq!(b.rank_deadline(now), b.hard_deadline());
        assert_eq!(
            b.expand_deadline(now),
            b.hard_deadline() - QueryBudget::RESERVE_MAIN
        );
    }
}

#[test]
fn stage_resets_local_time_only() {
    let end = Instant::now() + Duration::from_secs(1);
    let expired = Budget::default().stage(end, Duration::ZERO);
    assert_eq!(expired.check(Instant::now()), Err(SearchError::Deadline));
    let rank = expired.stage(end + Duration::from_secs(2), Budget::RANK);
    assert_eq!(rank.hard_deadline(), rank.start + Budget::RANK);
    let commit = expired.stage(end, Duration::MAX);
    assert_eq!(
        commit.hard_deadline(),
        commit.start + Duration::from_millis(100)
    );
    assert_eq!(rank.outer(), Some(end));
    expired.cancel();
    assert!(rank.is_cancelled() && commit.is_cancelled());
}
