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
            serde_json::Value::Object([$( (stringify!($id).into(), Event::$id.counter().load(Relaxed).into()) ),*].into_iter().collect())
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
    subsonic_502_verify_key,
    subsonic_502_verify_text,
    subsonic_502_verify_title,
    subsonic_502_verify_library,
    subsonic_502_verify_instance,
    subsonic_502_verify_relation,
    subsonic_502_verify_shape,
    subsonic_502_verify_echo,
    subsonic_502_verify_rank,
    subsonic_503_auth,
    subsonic_503_recall,
    subsonic_503_hydrate,
    subsonic_503_rank,
    subsonic_503_commit,
    subsonic_fallback_recall,
    subsonic_fallback_window,
    subsonic_fallback_rank,
    subsonic_fallback_hydrate,
    subsonic_recall_retry,
    subsonic_extension_unproven,
    subsonic_502_fallback,
    subsonic_502_http,
    subsonic_incomplete,
    outer_503_acquire,
    outer_503_commit,
    work_candidates,
    recall_cuts,
    subsonic_stock_unset,
    subsonic_stock_mismatch,
    subsonic_atomic_acl,
    subsonic_scope,
    subsonic_unsupported,
    subsonic_quota,
    subsonic_502_fallback_read,
    subsonic_502_fallback_status,
    subsonic_502_fallback_decode,
    subsonic_502_fallback_envelope,
    subsonic_502_fallback_key,
    subsonic_502_fallback_value,
    subsonic_502_fallback_echo,
    native_503_library_conflict,
    native_503_library_instance,
    native_503_library_scope,
    native_503_library_missing,
    native_503_projection_title,
    native_503_projection_optional_text,
    native_503_projection_nested,
    native_503_projection_key,
    native_503_projection_album_copy,
    native_503_projection_relation_id,
    native_503_projection_artist_role,
    native_503_projection_evidence,
    extensions_merged
);
