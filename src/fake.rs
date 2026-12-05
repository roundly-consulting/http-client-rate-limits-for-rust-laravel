use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use http::HeaderMap;

use crate::actions::ReadRetryAfter;
use crate::clock::now_ms;
use crate::{
    Deferrer, InMemoryStore, Limit, LimitSpec, RateLimit, RateLimitError, RateLimitEvent, RateLimitManager,
    RateLimitReset, RateLimitsApi, Recorder, RecordingDeferrer, ReleaseDeferrer, RequestAllowed, RequestDeferred,
    Store,
};

/// A test double for the crate's API: every rate limit it builds shares one in-memory store and
/// one [`RecordingDeferrer`] (which records waits instead of sleeping), and the fake records the
/// allowed, deferred and reset events straight from the limits, whether or not events are on.
///
/// ```ignore
/// let fake = RateLimitsFake::install(&app);
/// // … run the code under test …
/// fake.assert_deferred(Some("github")).assert_allowed(None);
/// ```
#[derive(Debug, Clone)]
pub struct RateLimitsFake {
    store: Arc<InMemoryStore>,
    deferrer: Arc<RecordingDeferrer>,
    records: Arc<Mutex<Records>>,
}

#[derive(Debug, Default)]
struct Records {
    allowed: Vec<RequestAllowed>,
    deferred: Vec<RequestDeferred>,
    reset: Vec<RateLimitReset>,
}

impl Default for RateLimitsFake {
    fn default() -> Self {
        Self::new()
    }
}

impl RateLimitsFake {
    /// A fake with an empty store, on Laravel's clock.
    pub fn new() -> Self {
        Self {
            store: Arc::new(InMemoryStore::new()),
            deferrer: Arc::new(RecordingDeferrer::new()),
            records: Arc::default(),
        }
    }

    /// Swap a new fake into `app` in place of the manager, and return it.
    pub fn install(app: &laravel::Application) -> Arc<Self> {
        let fake = Arc::new(Self::new());
        app.swap_as(Arc::clone(&fake) as Arc<dyn RateLimitsApi>);
        fake
    }

    /// The shared in-memory store.
    pub fn memory_store(&self) -> Arc<InMemoryStore> {
        Arc::clone(&self.store)
    }

    /// The shared recording deferrer.
    pub fn recording_deferrer(&self) -> Arc<RecordingDeferrer> {
        Arc::clone(&self.deferrer)
    }

    /// The requests allowed so far.
    pub fn allowed(&self) -> Vec<RequestAllowed> {
        self.records().allowed.clone()
    }

    /// The requests deferred so far.
    pub fn deferred(&self) -> Vec<RequestDeferred> {
        self.records().deferred.clone()
    }

    /// The rate limits reset so far.
    pub fn resets(&self) -> Vec<RateLimitReset> {
        self.records().reset.clone()
    }

    /// How many requests were allowed.
    pub fn allowed_count(&self) -> usize {
        self.records().allowed.len()
    }

    /// How many requests were deferred.
    pub fn deferred_count(&self) -> usize {
        self.records().deferred.len()
    }

    /// Asserts a request was deferred (for the key `key`, when given).
    ///
    /// # Panics
    ///
    /// When none was.
    #[track_caller]
    pub fn assert_deferred(&self, key: Option<&str>) -> &Self {
        let keys: Vec<String> = self.deferred().into_iter().map(|event| event.key).collect();
        assert_seen(&keys, key, "Expected a request to be deferred, but none were.", |key| {
            format!("Expected a request for [{key}] to be deferred, but it was not.")
        });
        self
    }

    /// Asserts no request was deferred.
    ///
    /// # Panics
    ///
    /// When one was.
    #[track_caller]
    pub fn assert_nothing_deferred(&self) -> &Self {
        let count = self.deferred_count();
        assert!(count == 0, "Expected no requests to be deferred, but {count} were.");
        self
    }

    /// Asserts a request was allowed (for the key `key`, when given).
    ///
    /// # Panics
    ///
    /// When none was.
    #[track_caller]
    pub fn assert_allowed(&self, key: Option<&str>) -> &Self {
        let keys: Vec<String> = self.allowed().into_iter().map(|event| event.key).collect();
        assert_seen(&keys, key, "Expected a request to be allowed, but none were.", |key| {
            format!("Expected a request for [{key}] to be allowed, but it was not.")
        });
        self
    }

    /// Asserts no request was allowed.
    ///
    /// # Panics
    ///
    /// When one was.
    #[track_caller]
    pub fn assert_nothing_allowed(&self) -> &Self {
        let count = self.allowed_count();
        assert!(count == 0, "Expected no requests to be allowed, but {count} were.");
        self
    }

    /// Asserts a rate limit was reset (the one keyed `key`, when given).
    ///
    /// # Panics
    ///
    /// When none was.
    #[track_caller]
    pub fn assert_reset(&self, key: Option<&str>) -> &Self {
        let keys: Vec<String> = self.resets().into_iter().map(|event| event.key).collect();
        assert_seen(&keys, key, "Expected a rate limit to be reset, but none was.", |key| {
            format!("Expected the rate limit [{key}] to be reset, but it was not.")
        });
        self
    }

    /// Asserts no rate limit was reset.
    ///
    /// # Panics
    ///
    /// When one was.
    #[track_caller]
    pub fn assert_nothing_reset(&self) -> &Self {
        let count = self.resets().len();
        assert!(count == 0, "Expected no rate limit to be reset, but {count} were.");
        self
    }

    fn records(&self) -> std::sync::MutexGuard<'_, Records> {
        self.records.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn recorder(&self) -> Recorder {
        let records = Arc::clone(&self.records);
        Arc::new(move |event: &RateLimitEvent| {
            let mut records = records.lock().unwrap_or_else(PoisonError::into_inner);
            match event {
                RateLimitEvent::Allowed(event) => records.allowed.push(event.clone()),
                RateLimitEvent::Deferred(event) => records.deferred.push(event.clone()),
                RateLimitEvent::Reset(event) => records.reset.push(event.clone()),
            }
        })
    }

    fn manager(&self) -> RateLimitManager {
        RateLimitManager::new()
            .with_store(Arc::clone(&self.store) as Arc<dyn Store>)
            .with_deferrer(Arc::clone(&self.deferrer) as Arc<dyn Deferrer>)
            .with_recorder(self.recorder())
    }
}

#[track_caller]
fn assert_seen(keys: &[String], key: Option<&str>, none: &str, missing: impl FnOnce(&str) -> String) {
    match key {
        None => assert!(!keys.is_empty(), "{none}"),
        Some(key) => assert!(keys.iter().any(|seen| seen == key), "{}", missing(key)),
    }
}

impl RateLimitsApi for RateLimitsFake {
    fn make(&self, limit: Limit) -> RateLimit {
        self.manager().make(limit)
    }

    fn per_second(&self, max_attempts: u32) -> RateLimit {
        self.manager().per_second(max_attempts)
    }

    fn per_minute(&self, max_attempts: u32) -> RateLimit {
        self.manager().per_minute(max_attempts)
    }

    fn per_hour(&self, max_attempts: u32) -> RateLimit {
        self.manager().per_hour(max_attempts)
    }

    fn per_day(&self, max_attempts: u32) -> RateLimit {
        self.manager().per_day(max_attempts)
    }

    fn profile(&self, name: &str) -> Result<RateLimit, RateLimitError> {
        self.manager().profile(name)
    }

    fn compound(&self, limits: Vec<Limit>) -> Result<RateLimit, RateLimitError> {
        self.manager().compound(limits)
    }

    fn resolve(&self, spec: LimitSpec, by: Option<String>) -> Result<RateLimit, RateLimitError> {
        self.manager().resolve(spec, by)
    }

    fn retry_after(&self, headers: &HeaderMap) -> Option<Duration> {
        ReadRetryAfter.execute(headers, now_ms())
    }

    fn store(&self) -> Arc<dyn Store> {
        Arc::clone(&self.store) as Arc<dyn Store>
    }

    fn deferrer(&self) -> Arc<dyn Deferrer> {
        Arc::clone(&self.deferrer) as Arc<dyn Deferrer>
    }

    fn using_store(&self, store: Arc<dyn Store>) -> Arc<dyn RateLimitsApi> {
        Arc::new(self.manager().with_store(store))
    }

    fn using_deferrer(&self, deferrer: Arc<dyn Deferrer>) -> Arc<dyn RateLimitsApi> {
        Arc::new(self.manager().with_deferrer(deferrer))
    }

    fn releasing_job(&self) -> Arc<dyn RateLimitsApi> {
        self.using_deferrer(Arc::new(ReleaseDeferrer::new()))
    }

    fn recording_to(&self, recorder: Recorder) -> Arc<dyn RateLimitsApi> {
        let mine = self.recorder();
        Arc::new(self.manager().with_recorder(Arc::new(move |event: &RateLimitEvent| {
            mine(event);
            recorder(event);
        })))
    }
}
