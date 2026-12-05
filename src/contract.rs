use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use http::HeaderMap;

use crate::{Deferrer, Limit, LimitSpec, RateLimit, RateLimitError, Recorder, Store};

/// Everything the crate offers an application: building rate limits over the configured store
/// and deferrer. [`rate_limits()`](crate::rate_limits) resolves it; tests swap in
/// [`RateLimitsFake`](crate::RateLimitsFake).
pub trait RateLimitsApi: Send + Sync + fmt::Debug {
    /// A rate limit of the window `limit`.
    fn make(&self, limit: Limit) -> RateLimit;

    /// `max_attempts` requests a second, keyed `global` (re-key with [`RateLimit::by`]).
    fn per_second(&self, max_attempts: u32) -> RateLimit;

    /// `max_attempts` requests a minute.
    fn per_minute(&self, max_attempts: u32) -> RateLimit;

    /// `max_attempts` requests an hour.
    fn per_hour(&self, max_attempts: u32) -> RateLimit;

    /// `max_attempts` requests a day.
    fn per_day(&self, max_attempts: u32) -> RateLimit;

    /// The rate limit of the named profile under the `limiters` setting.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::UnknownProfile`] when no profile has the name.
    fn profile(&self, name: &str) -> Result<RateLimit, RateLimitError>;

    /// One rate limit of several windows, the first the primary one.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::EmptyLimits`] for no window.
    fn compound(&self, limits: Vec<Limit>) -> Result<RateLimit, RateLimitError>;

    /// The rate limit of what a caller passed to `rate_limit(..)`, re-keyed to `by` when given.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::UnknownProfile`] or [`RateLimitError::EmptyLimits`].
    fn resolve(&self, spec: LimitSpec, by: Option<String>) -> Result<RateLimit, RateLimitError>;

    /// The wait a response's `Retry-After` header asks for, or `None` when it is absent or
    /// unreadable.
    fn retry_after(&self, headers: &HeaderMap) -> Option<Duration>;

    /// The store the rate limits record in.
    fn store(&self) -> Arc<dyn Store>;

    /// The deferrer the rate limits wait through.
    fn deferrer(&self) -> Arc<dyn Deferrer>;

    /// The same API over `store` (the shared one stays as it is).
    fn using_store(&self, store: Arc<dyn Store>) -> Arc<dyn RateLimitsApi>;

    /// The same API waiting through `deferrer`.
    fn using_deferrer(&self, deferrer: Arc<dyn Deferrer>) -> Arc<dyn RateLimitsApi>;

    /// The same API for a queued job: instead of waiting, a request fails with
    /// [`RateLimitError::JobReleased`], which the
    /// [`handles_rate_limit_release`](crate::jobs::handles_rate_limit_release) job middleware
    /// turns into a release.
    fn releasing_job(&self) -> Arc<dyn RateLimitsApi>;

    /// The same API, handing every event its rate limits raise to `recorder` too.
    fn recording_to(&self, recorder: Recorder) -> Arc<dyn RateLimitsApi>;
}
