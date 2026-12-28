//! Process totals. Closed field names only, no request-derived labels.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
macro_rules! counters {
    ($($id:ident),*)=>{
        #[allow(non_camel_case_types)]
        #[derive(Copy,Clone)]
        pub(crate) enum Event { $($id),* }
        impl Event {
            fn counter(self)-> &'static AtomicU64 {
                match self { $(Self::$id=>{static TOTAL:AtomicU64=AtomicU64::new(0);&TOTAL}),* }
            }
            pub(crate) fn record(self){self.add(1)}
            pub(crate) fn add(self,n:usize){self.counter().fetch_add(n as u64,Relaxed);}
        }
        pub(crate) fn snapshot()->serde_json::Value{
            serde_json::json!({$(stringify!($id): Event::$id.counter().load(Relaxed)),*})
        }
    }
}
pub(crate) fn recall(set: &search_runtime::CandidateSet) {
    Event::recall_cuts.add(set.cut.len());
    Event::work_candidates.add(
        set.hits
            .iter()
            .filter(|h| {
                h.evidence
                    .iter()
                    .any(|e| format!("{:?}", e.lane) == "WorkKb")
            })
            .count(),
    );
}
counters!(
    native_enhanced,
    native_fallback,
    native_503_recall,
    native_503_decode,
    native_503_library,
    native_503_projection,
    native_503_rank,
    native_503_second,
    native_503_commit,
    native_503_fallback,
    subsonic_enhanced,
    subsonic_fallback,
    subsonic_502_auth,
    subsonic_502_decode,
    subsonic_502_verify,
    subsonic_502_fallback,
    subsonic_502_http,
    subsonic_incomplete,
    outer_503_acquire,
    outer_503_commit,
    work_candidates,
    recall_cuts,
    extensions_merged
);
