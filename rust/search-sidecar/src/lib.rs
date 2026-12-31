pub mod analysis;
pub mod index;
pub mod ingest;
pub mod rank;
pub mod recall;
pub mod store;
pub mod wire;
pub mod work_kb;
use wire::*;

pub trait Retrieval {
    fn search(&self, request: Search) -> Result<SearchReply, Error>;
    fn rank(&self, request: Rank) -> Result<RankReply, Error>;
}
pub trait Store {
    fn acquire(&self, request: Acquire) -> Result<AcquireReply, Error>;
    fn check(&self, request: Check) -> Result<CheckReply, Error>;
    fn release(&self, request: Release) -> Result<ReleaseReply, Error>;
    fn begin(&self, request: Begin) -> Result<BeginReply, Error>;
    fn batch(&self, request: Batch) -> Result<BatchReply, Error>;
    fn delta(&self, request: Delta) -> Result<DeltaReply, Error>;
    fn publish(&self, request: Publish) -> Result<PublishReply, Error>;
    fn status(&self, request: Status) -> Result<StatusReply, Error>;
    fn abort(&self, request: Abort) -> Result<AbortReply, Error>;
}
pub trait Monitoring {
    fn ready(&self) -> Ready;
    fn metrics(&self) -> String;
}
pub mod server;

/// Synchronous request hooks shared by socket and in-process callers.
pub trait QueryControl: Sync {
    fn cancelled(&self) -> bool;
    fn page(&self, rows: &[(&str, bool)], limit: usize) -> Result<Vec<usize>, Error> {
        // Socket clients use equal quotas for both result groups.
        let mut counts = std::collections::HashMap::new();
        let mut passes = Vec::new();
        for (i, &(rid, insert)) in rows.iter().enumerate() {
            let pass = counts.entry(rid).or_insert(0);
            if *pass == passes.len() {
                passes.push([Vec::new(), Vec::new()]);
            }
            passes[*pass][insert as usize].push(i);
            *pass += 1;
        }
        let mut order = Vec::new();
        for [a, b] in passes {
            for i in 0..a.len().max(b.len()) {
                order.extend(a.get(i).copied());
                order.extend(b.get(i).copied());
            }
            if order.len() >= limit {
                break;
            }
        }
        order.truncate(limit);
        Ok(order)
    }
}
impl QueryControl for std::sync::atomic::AtomicBool {
    fn cancelled(&self) -> bool {
        self.load(std::sync::atomic::Ordering::Acquire)
    }
}
