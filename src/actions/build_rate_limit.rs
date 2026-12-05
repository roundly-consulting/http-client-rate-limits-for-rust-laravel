use std::sync::Arc;

use crate::{Deferrer, Limit, RateLimit, Recorder, Store};

/// Builds a rate limit of one window over the given store and deferrer (the PHP `make()`).
#[derive(Clone)]
pub struct BuildRateLimit {
    store: Arc<dyn Store>,
    deferrer: Arc<dyn Deferrer>,
    recorder: Option<Recorder>,
}

impl BuildRateLimit {
    /// Builds over `store`, waiting through `deferrer`, handing every event to `recorder`.
    pub fn new(store: Arc<dyn Store>, deferrer: Arc<dyn Deferrer>, recorder: Option<Recorder>) -> Self {
        Self {
            store,
            deferrer,
            recorder,
        }
    }

    /// The rate limit of `limit`.
    pub fn execute(&self, limit: Limit) -> RateLimit {
        let rate_limit = RateLimit::new(limit, Arc::clone(&self.store), Arc::clone(&self.deferrer));
        match &self.recorder {
            Some(recorder) => rate_limit.recording_to(Arc::clone(recorder)),
            None => rate_limit,
        }
    }
}
