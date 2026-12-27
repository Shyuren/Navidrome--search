use std::collections::HashMap;
use std::num::NonZeroU8;

/// ADR-09. First-ranked copy of each recording before any second
/// copies. Each pass alternates non-insert and insert runs, preserving
/// input rank within each lane and borrowing unused capacity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkKbDiversityPolicy {
    pub other_quota: NonZeroU8,
    pub insert_quota: NonZeroU8,
}

impl Default for WorkKbDiversityPolicy {
    fn default() -> Self {
        Self {
            other_quota: NonZeroU8::MIN,
            insert_quota: NonZeroU8::MIN,
        }
    }
}

impl WorkKbDiversityPolicy {
    pub const MAX_LIMIT: usize = 200;

    pub fn limit(requested: usize) -> usize {
        requested.min(Self::MAX_LIMIT)
    }

    /// Quotas must both fit in one maximum-size page.
    pub fn validate(&self) -> bool {
        usize::from(self.other_quota.get()) + usize::from(self.insert_quota.get())
            <= Self::MAX_LIMIT
    }

    // Accept opaque local IDs and namespaced IDs with nonempty components.
    // The final component must not be a zero placeholder (including nil UUIDs).
    fn valid_rid(rid: &str) -> bool {
        let mut parts = rid.rsplit(':');
        let id = parts.next().unwrap_or_default();
        id.bytes().any(|b| !matches!(b, b'0' | b'-'))
            && parts.all(|part| !part.is_empty())
            && !rid.chars().any(|c| c.is_whitespace() || c.is_control())
    }

    /// Input is the full ranked stream of (canonical rid, is_insert).
    /// Return indices into that stream. Paginate only after interleaving.
    pub fn page(&self, ranked: &[(&str, bool)], offset: usize, limit: usize) -> Option<Vec<usize>> {
        if !self.validate() {
            return None;
        }
        let mut counts = HashMap::new();
        let mut passes = Vec::new();
        for (index, &(rid, insert)) in ranked.iter().enumerate() {
            if !Self::valid_rid(rid) {
                return None;
            }
            let pass = counts.entry(rid).or_insert(0);
            if *pass == passes.len() {
                passes.push([Vec::new(), Vec::new()]);
            }
            passes[*pass][usize::from(insert)].push(index);
            *pass += 1;
        }
        let mut order = Vec::with_capacity(ranked.len());
        for [other, insert] in passes {
            let mut other = other.into_iter();
            let mut insert = insert.into_iter();
            while other.len() + insert.len() > 0 {
                order.extend(other.by_ref().take(self.other_quota.get().into()));
                order.extend(insert.by_ref().take(self.insert_quota.get().into()));
            }
        }
        Some(
            order
                .into_iter()
                .skip(offset)
                .take(Self::limit(limit))
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn representatives_before_repeats_and_insert_gets_a_turn() {
        let p = WorkKbDiversityPolicy::default();
        let rows = [
            ("a", false),
            ("a", false),
            ("b", false),
            ("a", false),
            ("b", false),
            ("c", true),
        ];
        assert_eq!(p.page(&rows, 0, 2).unwrap(), [0, 5]);
        assert_eq!(p.page(&rows, 2, 8).unwrap(), [2, 1, 4, 3]);
        assert!(p.page(&rows, 0, 0).unwrap().is_empty());
        assert_eq!(p.page(&[("", false)], 0, 1), None);
        let invalid = WorkKbDiversityPolicy {
            other_quota: NonZeroU8::MAX,
            ..p
        };
        assert!(!invalid.validate());
    }

    #[test]
    fn no_thirty_hit_cutoff() {
        let rows = [("a", false); 201];
        let p = WorkKbDiversityPolicy::default();
        assert_eq!(p.page(&rows, 0, 80).unwrap().len(), 80);
        assert_eq!(p.page(&rows, 0, 201).unwrap().len(), 200);
        assert_eq!(p.page(&rows, 200, 201).unwrap(), [200]);
    }

    #[test]
    fn rejects_whitespace_and_controls_even_outside_page() {
        let p = WorkKbDiversityPolicy::default();
        for rid in [
            "",
            "   ",
            "\0",
            " a",
            "a ",
            "a b",
            "a\nb",
            "a\r",
            "\ta",
            "a\u{2003}b",
            "a\u{7f}",
        ] {
            assert_eq!(p.page(&[("a", false), (rid, true)], 0, 1), None, "{rid:?}");
        }
    }

    #[test]
    fn rejects_empty_components_and_zero_placeholders() {
        let p = WorkKbDiversityPolicy::default();
        for rid in [
            "prefix:",
            ":id",
            "a::id",
            "0",
            "prefix:000",
            "anisongdb:recording:0",
            "mb:recording:00000000-0000-0000-0000-000000000000",
        ] {
            assert_eq!(p.page(&[(rid, false)], 0, 1), None, "{rid:?}");
        }
    }

    #[test]
    fn accepts_work_kb_recordings() {
        let rows = [
            ("anisongdb:recording:5414", false),
            ("mb:recording:f3f2c5ae-10de-4c6f-b56d-0e4c716ec014", true),
        ];
        assert_eq!(
            WorkKbDiversityPolicy::default().page(&rows, 0, 2),
            Some(vec![0, 1])
        );
    }
}
