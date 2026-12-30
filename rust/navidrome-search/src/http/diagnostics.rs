//! Process totals. Closed field names only, no request-derived labels.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::{sync::Mutex, time::Instant};

/// Closed labels only: never format an engine error or request data here.
#[derive(Clone, Copy)]
pub(crate) enum CommitReason {
    PrimaryDeadline,
    CommitBudget,
    RuntimeGuard,
    RetainedSession,
    EncodeDeadline,
    AliasChanged,
    RouteStampChanged,
    ApprovalChanged,
    SessionStampChanged,
    RequestDeadline,
    Cancelled,
    ProofInsert,
    WorkerCapacity,
    WorkerJoin,
}
impl CommitReason {
    fn label(self) -> &'static str {
        match self {
            Self::PrimaryDeadline => "primary_deadline",
            Self::CommitBudget => "commit_budget_expired",
            Self::RuntimeGuard => "runtime_guard",
            Self::RetainedSession => "retained_session_check_commit",
            Self::EncodeDeadline => "encode_deadline",
            Self::AliasChanged => "alias_changed",
            Self::RouteStampChanged => "route_stamp_changed",
            Self::ApprovalChanged => "approval_changed",
            Self::SessionStampChanged => "session_stamp_changed",
            Self::RequestDeadline => "request_deadline",
            Self::Cancelled => "cancelled",
            Self::ProofInsert => "proof_insert",
            Self::WorkerCapacity => "commit_worker_capacity",
            Self::WorkerJoin => "commit_worker_join",
        }
    }
}
static SUBSONIC_COMMIT: Mutex<Option<serde_json::Value>> = Mutex::new(None);
static NATIVE_COMMIT: Mutex<Option<serde_json::Value>> = Mutex::new(None);
#[derive(Clone, Copy)]
pub(crate) struct CommitTrace {
    native: bool,
    start: Instant,
}
impl CommitTrace {
    pub(crate) fn subsonic() -> Self {
        Self {
            native: false,
            start: Instant::now(),
        }
    }
    pub(crate) fn native() -> Self {
        Self {
            native: true,
            start: Instant::now(),
        }
    }
    pub(crate) fn fail(self, reason: CommitReason) {
        self.failure(reason, None);
    }
    fn failure(self, reason: CommitReason, error_kind: Option<&'static str>) {
        let protocol = if self.native { "native" } else { "subsonic" };
        let reason = reason.label();
        let elapsed_ms = self.start.elapsed().as_secs_f64() * 1000.0;
        eprintln!("search_commit_failed protocol={protocol} reason={reason} error_kind={} elapsed_ms={elapsed_ms:.3}", error_kind.unwrap_or("none"));
        let slot = if self.native {
            &NATIVE_COMMIT
        } else {
            &SUBSONIC_COMMIT
        };
        *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(
            serde_json::json!({"reason":reason,"elapsed_ms":elapsed_ms,"error_kind":error_kind}),
        );
    }
    pub(crate) fn observe<T, E>(self, result: Result<T, E>, reason: CommitReason) -> Result<T, E> {
        result.inspect_err(|_| self.fail(reason))
    }
    pub(crate) fn engine<T>(
        self,
        result: Result<T, search_runtime::SearchError>,
        reason: CommitReason,
    ) -> Result<T, search_runtime::SearchError> {
        result.inspect_err(|error| self.failure(reason, Some(error_kind(error))))
    }
}
pub(crate) fn last_commit(native: bool) -> serde_json::Value {
    let slot = if native {
        &NATIVE_COMMIT
    } else {
        &SUBSONIC_COMMIT
    };
    slot.lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .unwrap_or(serde_json::Value::Null)
}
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

// Exhaustive matching prevents request-derived error text from reaching logs.
pub(crate) fn error_kind(error: &search_runtime::SearchError) -> &'static str {
    match error {
        search_runtime::SearchError::Deadline => "deadline",
        search_runtime::SearchError::Cancelled => "cancelled",
        search_runtime::SearchError::Stale => "stale",
        search_runtime::SearchError::Engine(error) => {
            use search_runtime::search_sidecar::wire::Error;
            match error {
                Error::Invalid => "engine_invalid",
                Error::Denied => "engine_denied",
                Error::Stale => "engine_stale",
                Error::Conflict => "engine_conflict",
                Error::Size => "engine_size",
                Error::Schema => "engine_schema",
                Error::Busy => "engine_busy",
                Error::Unready => "engine_unready",
                Error::Corrupt => "engine_corrupt",
                Error::Deadline => "engine_deadline",
            }
        }
    }
}
