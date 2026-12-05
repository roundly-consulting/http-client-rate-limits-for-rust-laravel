use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use http::HeaderMap;

use crate::actions::{BuildRateLimit, CompoundLimits, ReadRetryAfter, ResolveLimitSpec, ResolveProfile};
use crate::clock::now_ms;
use crate::{
    CacheStore, DatabaseStore, Deferrer, DeferrerDriver, HttpClientRateLimitsConfig, InMemoryStore, Limit, LimitSpec,
    RateLimit, RateLimitError, RateLimitsApi, Recorder, RecordingDeferrer, ReleaseDeferrer, SleepDeferrer, Store,
    StoreDriver,
};

/// The crate's API: thin methods that run an action each, over the configured store and
/// deferrer.
///
/// The configured store is built once per configuration and shared by every rate limit the
/// manager builds (and by its `using_*` copies), so limits accumulate across calls.
#[derive(Clone, Default)]
pub struct RateLimitManager {
    store: Option<Arc<dyn Store>>,
    deferrer: Option<Arc<dyn Deferrer>>,
    recorder: Option<Recorder>,
    resolved: Arc<Mutex<HashMap<String, Arc<dyn Store>>>>,
}

impl fmt::Debug for RateLimitManager {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RateLimitManager")
            .field("store", &self.store)
            .field("deferrer", &self.deferrer)
            .field("recorder", &self.recorder.is_some())
            .finish_non_exhaustive()
    }
}

impl RateLimitManager {
    /// A manager on the configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// This manager over `store` instead of the configured one: how a host plugs in a store of
    /// its own (rebind the manager after the provider).
    #[must_use]
    pub fn with_store(mut self, store: Arc<dyn Store>) -> Self {
        self.store = Some(store);
        self
    }

    /// This manager waiting through `deferrer` instead of the configured one.
    #[must_use]
    pub fn with_deferrer(mut self, deferrer: Arc<dyn Deferrer>) -> Self {
        self.deferrer = Some(deferrer);
        self
    }

    /// This manager handing every event to `recorder` too.
    #[must_use]
    pub fn with_recorder(mut self, recorder: Recorder) -> Self {
        self.recorder = Some(recorder);
        self
    }

    fn build(&self) -> BuildRateLimit {
        BuildRateLimit::new(self.store(), self.deferrer(), self.recorder.clone())
    }

    fn resolve_profile() -> ResolveProfile {
        ResolveProfile::new(HttpClientRateLimitsConfig::current().limiters)
    }

    fn resolve_store(&self) -> Arc<dyn Store> {
        let config = HttpClientRateLimitsConfig::current();
        let key = match config.store {
            StoreDriver::Memory => "memory".to_owned(),
            StoreDriver::Cache => format!("cache|{:?}|{}", config.cache_store, config.cache_prefix),
            StoreDriver::Redis => format!("redis|{}", config.redis_connection),
            StoreDriver::Database => format!("database|{:?}", config.database_connection),
        };
        let mut resolved = self.resolved.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(resolved.entry(key).or_insert_with(|| store_for(&config)))
    }
}

fn store_for(config: &HttpClientRateLimitsConfig) -> Arc<dyn Store> {
    match config.store {
        StoreDriver::Memory => Arc::new(InMemoryStore::new()),
        StoreDriver::Cache => Arc::new(CacheStore::new(config.cache_store.clone(), config.cache_prefix.clone())),
        StoreDriver::Database => Arc::new(DatabaseStore::new(config.database_connection.clone())),
        #[cfg(feature = "redis")]
        StoreDriver::Redis => Arc::new(crate::RedisStore::new(config.redis_connection.clone())),
        #[cfg(not(feature = "redis"))]
        StoreDriver::Redis => Arc::new(crate::store::UnavailableStore::redis()),
    }
}

impl RateLimitsApi for RateLimitManager {
    fn make(&self, limit: Limit) -> RateLimit {
        self.build().execute(limit)
    }

    fn per_second(&self, max_attempts: u32) -> RateLimit {
        self.build().execute(Limit::per_second(max_attempts))
    }

    fn per_minute(&self, max_attempts: u32) -> RateLimit {
        self.build().execute(Limit::per_minute(max_attempts))
    }

    fn per_hour(&self, max_attempts: u32) -> RateLimit {
        self.build().execute(Limit::per_hour(max_attempts))
    }

    fn per_day(&self, max_attempts: u32) -> RateLimit {
        self.build().execute(Limit::per_day(max_attempts))
    }

    fn profile(&self, name: &str) -> Result<RateLimit, RateLimitError> {
        Ok(self.build().execute(Self::resolve_profile().execute(name)?))
    }

    fn compound(&self, limits: Vec<Limit>) -> Result<RateLimit, RateLimitError> {
        CompoundLimits::new(self.build()).execute(limits)
    }

    fn resolve(&self, spec: LimitSpec, by: Option<String>) -> Result<RateLimit, RateLimitError> {
        let build = self.build();
        ResolveLimitSpec::new(build.clone(), Self::resolve_profile(), CompoundLimits::new(build)).execute(spec, by)
    }

    fn retry_after(&self, headers: &HeaderMap) -> Option<Duration> {
        ReadRetryAfter.execute(headers, now_ms())
    }

    fn store(&self) -> Arc<dyn Store> {
        self.store.clone().unwrap_or_else(|| self.resolve_store())
    }

    fn deferrer(&self) -> Arc<dyn Deferrer> {
        self.deferrer
            .clone()
            .unwrap_or_else(|| match HttpClientRateLimitsConfig::current().deferrer {
                DeferrerDriver::Sleep => Arc::new(SleepDeferrer),
                DeferrerDriver::Recording => Arc::new(RecordingDeferrer::new()),
            })
    }

    fn using_store(&self, store: Arc<dyn Store>) -> Arc<dyn RateLimitsApi> {
        Arc::new(self.clone().with_store(store))
    }

    fn using_deferrer(&self, deferrer: Arc<dyn Deferrer>) -> Arc<dyn RateLimitsApi> {
        Arc::new(self.clone().with_deferrer(deferrer))
    }

    fn releasing_job(&self) -> Arc<dyn RateLimitsApi> {
        self.using_deferrer(Arc::new(ReleaseDeferrer::new()))
    }

    fn recording_to(&self, recorder: Recorder) -> Arc<dyn RateLimitsApi> {
        Arc::new(self.clone().with_recorder(recorder))
    }
}
