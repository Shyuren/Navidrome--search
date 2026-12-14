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
