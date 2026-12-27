use crate::{
    control::CoordinatorControl,
    publish::PublishAuthority,
    session::{InProcessSession, SessionFence},
    Budget, SearchError,
};
use search_sidecar::store::Catalog;
use std::sync::Arc;

pub struct OnlineReader {
    control: Arc<CoordinatorControl>,
    catalog: Arc<Catalog>,
}
impl PublishAuthority {
    pub fn online_reader(&self) -> OnlineReader {
        OnlineReader {
            control: self.control.clone(),
            catalog: self.catalog.clone(),
        }
    }
}
impl OnlineReader {
    pub fn control(&self) -> &CoordinatorControl {
        &self.control
    }
    pub fn open(
        &self,
        fence: SessionFence,
        budget: &Budget,
    ) -> Result<InProcessSession, SearchError> {
        let enhanced = (fence.current)().0.kb_version != "none";
        InProcessSession::acquire(self.catalog.clone(), fence, enhanced, budget)
    }
}
