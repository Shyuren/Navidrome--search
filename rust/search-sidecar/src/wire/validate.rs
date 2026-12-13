use super::*;
impl Validate for Key {
    fn valid(&self) -> bool {
        id(&self.id)
    }
}
impl Validate for Edge {
    fn valid(&self) -> bool {
        self.to.valid() && id(&self.relation)
    }
}
impl Validate for WorkRef {
    fn valid(&self) -> bool {
        id(&self.work_id)
            && query(&self.title)
            && self.aliases.len() <= 16
            && self.aliases.iter().all(|a| query(a))
            && self.confidence <= 1000
    }
}
impl Validate for CreditRef {
    fn valid(&self) -> bool {
        query(&self.name) && self.aliases.len() <= 8 && self.aliases.iter().all(|a| query(a))
    }
}
impl Validate for EmbeddingRef {
    fn valid(&self) -> bool {
        id(&self.model_id) && id(&self.vector_id) && (1..=4096).contains(&self.dim)
    }
}
impl Validate for Doc {
    fn valid(&self) -> bool {
        self.key.valid()
            && id(&self.library)
            && id(&self.instance)
            && name(&self.name)
            && self.aliases.len() <= 64
            && self.aliases.iter().all(|item| name(item))
            && self.genres.len() <= 64
            && self.genres.iter().all(|item| name(item))
            && self
                .year
                .as_ref()
                .is_none_or(|value| *value <= i64::MAX as u64)
            && self
                .duration_ms
                .as_ref()
                .is_none_or(|value| *value <= i64::MAX as u64)
            && self.mbid.as_ref().is_none_or(|value| id(value))
            && self.isrc.as_ref().is_none_or(|value| id(value))
            && self.works.len() <= 32
            && self.works.iter().all(Validate::valid)
            && self.credits.len() <= 32
            && self.credits.iter().all(Validate::valid)
            && self.embedding_ref.as_ref().is_none_or(Validate::valid)
            && self.edges.len() <= 512
            && self.edges.iter().all(|item| item.valid())
    }
}
impl Validate for Evidence {
    fn valid(&self) -> bool {
        self.start <= i64::MAX as u64
            && self.end <= i64::MAX as u64
            && self.relation.as_ref().is_none_or(|value| id(value))
            && self.related.as_ref().is_none_or(|value| value.valid())
            && self.confidence <= 3
            && self.start < self.end
            && self.end <= 256
            && self.relation.is_some() == self.related.is_some()
    }
}
impl Validate for Hit {
    fn valid(&self) -> bool {
        self.key.valid()
            && id(&self.library)
            && self.mask <= 127
            && [(32, Lane::WorkKb), (64, Lane::Semantic)]
                .into_iter()
                .all(|(bit, lane)| {
                    (self.mask & bit != 0) == self.evidence.iter().any(|e| e.lane == lane)
                })
            && self.evidence.iter().all(|item| item.valid())
    }
}
impl Validate for Accepted {
    fn valid(&self) -> bool {
        self.hit <= i64::MAX as u64 && self.proof.iter().all(|item| *item <= i64::MAX as u64)
    }
}
impl Validate for Pair {
    fn valid(&self) -> bool {
        self.kept <= i64::MAX as u64 && self.dropped <= i64::MAX as u64 && self.kept != self.dropped
    }
}
impl Validate for Filter {
    fn valid(&self) -> bool {
        self.ids.iter().all(|item| id(item))
            && self
                .year_min
                .as_ref()
                .is_none_or(|value| *value <= i64::MAX as u64)
            && self
                .year_max
                .as_ref()
                .is_none_or(|value| *value <= i64::MAX as u64)
            && self.genres.iter().all(|item| id(item))
            && self.year_min.zip(self.year_max).is_none_or(|(a, b)| a <= b)
    }
}
impl Validate for Event {
    fn valid(&self) -> bool {
        self.seq <= i64::MAX as u64
            && self.key.valid()
            && self.doc.as_ref().is_none_or(|value| {
                (1..=2048).contains(&value.len()) && value.iter().all(|item| item.valid())
            })
            && (self.op == Op::Delete) == self.doc.is_none()
            && self
                .doc
                .as_ref()
                .is_none_or(|docs| docs.iter().all(|doc| doc.key == self.key))
    }
}
impl Validate for Failure {
    fn valid(&self) -> bool {
        self.v == 1 && self.rid.as_ref().is_none_or(|value| is_hex(value, 32))
    }
}
impl Validate for Ready {
    fn valid(&self) -> bool {
        self.v == 1
            && self.gen.as_ref().is_none_or(|value| id(value))
            && self.seq <= i64::MAX as u64
            && self.lag_ms <= i64::MAX as u64
            && is_hex(&self.schema, 64)
            && self.kb_version.as_deref().is_none_or(public)
            && self.embedding_model.as_deref().is_none_or(public)
            && self.ready == (self.reason == Reason::Ok)
    }
}
impl Validate for Acquire {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32) && self.budget_ms <= i64::MAX as u64 && id(&self.gen)
    }
}
impl Validate for AcquireReply {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && id(&self.lease)
            && id(&self.gen)
            && self.rev <= i64::MAX as u64
            && self.seq <= i64::MAX as u64
            && self.ttl_ms <= i64::MAX as u64
    }
}
impl Validate for Search {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.budget_ms <= i64::MAX as u64
            && id(&self.lease)
            && id(&self.gen)
            && self.min_seq <= i64::MAX as u64
            && (1..=256).contains(&self.libraries.len())
            && self.libraries.iter().all(|item| id(item))
            && (1..=3).contains(&self.kinds.len())
            && query(&self.q)
            && self.filters.valid()
            && (1..=300).contains(&self.limit)
            && sorted_scope(&self.libraries)
            && self
                .kinds
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
                == self.kinds.len()
    }
}
impl Validate for SearchReply {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && id(&self.gen)
            && self.rev <= i64::MAX as u64
            && self.seq <= i64::MAX as u64
            && self.hits.len() <= 300
            && self.hits.iter().all(|item| item.valid())
    }
}
impl Validate for Rank {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.budget_ms <= i64::MAX as u64
            && id(&self.lease)
            && self.accepted.iter().all(|item| item.valid())
    }
}
impl Validate for RankReply {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.order.iter().all(|item| *item <= i64::MAX as u64)
            && self.folded.iter().all(|item| item.valid())
    }
}
impl Validate for Check {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.budget_ms <= i64::MAX as u64
            && id(&self.lease)
            && self.rev <= i64::MAX as u64
            && self.refs.iter().all(|item| item.valid())
    }
}
impl Validate for CheckReply {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32) && self.epoch <= i64::MAX as u64
    }
}
impl Validate for Release {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32) && self.budget_ms <= i64::MAX as u64 && id(&self.lease)
    }
}
impl Validate for ReleaseReply {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32)
    }
}
impl Validate for Begin {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.budget_ms <= i64::MAX as u64
            && id(&self.gen)
            && self.parent.as_ref().is_none_or(|value| id(value))
            && self.base_seq <= i64::MAX as u64
            && is_hex(&self.schema, 64)
            && is_hex(&self.owner, 64)
    }
}
impl Validate for BeginReply {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32) && id(&self.tx)
    }
}
impl Validate for Batch {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.budget_ms <= i64::MAX as u64
            && id(&self.tx)
            && self.part <= i64::MAX as u64
            && is_hex(&self.sha256, 64)
            && (1..=2048).contains(&self.rows.len())
            && self.rows.iter().all(|item| item.valid())
            && batch_hash(&self.rows).is_ok_and(|hash| hex(&hash) == self.sha256)
    }
}
impl Validate for BatchReply {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32) && self.next_part <= i64::MAX as u64
    }
}
impl Validate for Delta {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.budget_ms <= i64::MAX as u64
            && id(&self.gen)
            && self.rev <= i64::MAX as u64
            && self.from <= i64::MAX as u64
            && (1..=512).contains(&self.events.len())
            && self.events.iter().all(|item| item.valid())
            && self
                .events
                .iter()
                .enumerate()
                .all(|(i, event)| self.from.checked_add(i as u64) == Some(event.seq))
    }
}
impl Validate for DeltaReply {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.applied <= i64::MAX as u64
            && self.visible <= i64::MAX as u64
    }
}
impl Validate for Publish {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.budget_ms <= i64::MAX as u64
            && id(&self.tx)
            && self.parent.as_ref().is_none_or(|value| id(value))
            && self.through <= i64::MAX as u64
            && (3..=3).contains(&self.counts.len())
            && self.counts.iter().all(|item| *item <= i64::MAX as u64)
            && is_hex(&self.digest, 64)
    }
}
impl Validate for PublishReply {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32) && id(&self.gen) && self.visible <= i64::MAX as u64
    }
}
impl Validate for Status {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32) && self.budget_ms <= i64::MAX as u64 && id(&self.tx)
    }
}
impl Validate for StatusReply {
    fn valid(&self) -> bool {
        self.v == 1
            && is_hex(&self.rid, 32)
            && self.next_part <= i64::MAX as u64
            && is_hex(&self.digest, 64)
    }
}
impl Validate for Abort {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32) && self.budget_ms <= i64::MAX as u64 && id(&self.tx)
    }
}
impl Validate for AbortReply {
    fn valid(&self) -> bool {
        self.v == 1 && is_hex(&self.rid, 32)
    }
}
