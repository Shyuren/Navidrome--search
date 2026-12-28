use std::{sync::Mutex, time::Instant};
#[derive(Default, Clone, Copy, serde::Serialize)]
pub struct Diagnostic {
    #[serde(skip)]
    pub stage: &'static str,
    #[serde(skip)]
    pub subcode: &'static str,
    pub publish_phase_elapsed_ms: u64,
    pub publish_readback_docs: usize,
    pub publish_expected_docs: usize,
    pub publish_compare_checked: usize,
    pub publish_reader_acquire_ms: u64,
    pub publish_observation: &'static str,
    pub publish_catalog_applied: bool,
    pub publish_finish_written: bool,
}
#[derive(Default)]
pub(crate) struct Trace(Mutex<(Option<Instant>, Diagnostic)>);
impl Trace {
    pub(super) fn phase(&self, stage: &'static str, subcode: &'static str) {
        let mut t = self.0.lock().unwrap();
        if t.1.stage != stage {
            t.0 = Some(Instant::now());
        }
        t.1.stage = stage;
        t.1.subcode = subcode;
    }
    pub(super) fn update(&self, f: impl FnOnce(&mut Diagnostic)) {
        f(&mut self.0.lock().unwrap().1);
    }
    pub(super) fn finish(&self, code: &'static str) {
        self.phase("publish.finish", code);
        if code == "activate" {
            self.update(|d| d.publish_finish_written = true);
        }
    }
}
pub enum Install {
    Checkpoint,
    View,
    Refresh,
}
impl super::PublishAuthority {
    pub fn installing(&self, step: Install) {
        self.trace.phase(
            "publish.install",
            match step {
                Install::Checkpoint => "checkpoint",
                Install::View => "view",
                Install::Refresh => "refresh",
            },
        );
    }
    pub fn reset_diagnostic(&self) {
        *self.trace.0.lock().unwrap() = (
            None,
            Diagnostic {
                publish_observation: "none",
                ..Default::default()
            },
        );
    }
    pub fn diagnostic(&self) -> Diagnostic {
        let (start, mut d) = *self.trace.0.lock().unwrap();
        if let Some(start) = start {
            d.publish_phase_elapsed_ms = start.elapsed().as_millis() as u64;
        }
        d
    }
}
