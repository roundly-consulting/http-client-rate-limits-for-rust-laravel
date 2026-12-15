//! A rate limit: one or more windows over a store, ready to limit requests.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use http::HeaderMap;
use laravel::context::Context;
use laravel::http::client::{PendingRequest, Response, StreamedResponse};

use crate::actions::acquire_slot::AcquireSlot;
use crate::actions::adapt_to_response::AdaptToResponse;
use crate::{
    Deferrer, HttpClientRateLimitsConfig, Limit, RandomRandomizer, Randomizer, RateLimitError, RateLimitEvent,
    RateLimitReset, Store, Timespan, windows,
};

/// Called with every event a rate limit raises, whether or not events are dispatched. The fake
/// records through it.
pub type Recorder = Arc<dyn Fn(&RateLimitEvent) + Send + Sync>;

/// One or more windows over a store, ready to limit requests: the first window is the primary
/// one (its key names the limit), the rest were added with [`alongside`](Self::alongside).
///
/// A request takes its slot in every window as one atomic step on the store, waits (through the
/// deferrer) while any window is full or a server penalty is in force, and then goes. An
/// [adaptive](Self::adaptive) limit reads the response's backoff headers and holds every
/// adaptive window's key until the server's time is up.
///
/// Cloning copies the windows; the store, deferrer and randomizer stay shared.
///
/// ```ignore
/// use http_client_rate_limits_for_rust_laravel::{Limit, rate_limits};
/// use laravel::http::client;
///
/// let github = rate_limits().await?.make(Limit::per_minute(60).by("github")).adaptive(true);
/// let response = github.send(client::get("https://api.github.com/user").token(&token)).await?;
/// ```
#[derive(Clone)]
pub struct RateLimit {
    limits: Vec<Limit>,
    store: Arc<dyn Store>,
    deferrer: Arc<dyn Deferrer>,
    randomizer: Arc<dyn Randomizer>,
    recorder: Option<Recorder>,
}

impl fmt::Debug for RateLimit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RateLimit")
            .field("limits", &self.limits)
            .field("store", &self.store)
            .field("deferrer", &self.deferrer)
            .field("randomizer", &self.randomizer)
            .field("recorder", &self.recorder.is_some())
            .finish()
    }
}

/// Windows a rate limit can be combined with: a [`Limit`], another [`RateLimit`] (all its
/// windows), or a list of either.
pub trait IntoLimits {
    /// The windows.
    fn into_limits(self) -> Vec<Limit>;
}

impl IntoLimits for Limit {
    fn into_limits(self) -> Vec<Limit> {
        vec![self]
    }
}

impl IntoLimits for RateLimit {
    fn into_limits(self) -> Vec<Limit> {
        self.limits
    }
}

impl IntoLimits for &RateLimit {
    fn into_limits(self) -> Vec<Limit> {
        self.limits.clone()
    }
}

impl<T: IntoLimits> IntoLimits for Vec<T> {
    fn into_limits(self) -> Vec<Limit> {
        self.into_iter().flat_map(IntoLimits::into_limits).collect()
    }
}

impl RateLimit {
    /// A rate limit of the one window `limit` over `store`, waiting through `deferrer`.
    pub fn new(limit: Limit, store: Arc<dyn Store>, deferrer: Arc<dyn Deferrer>) -> Self {
        Self {
            limits: vec![limit],
            store,
            deferrer,
            randomizer: Arc::new(RandomRandomizer),
            recorder: None,
        }
    }

    /// Add the windows of `limits`; a request then needs room in every one of them. Copies are
    /// added: the caller's values stay as they are.
    #[must_use]
    pub fn alongside(mut self, limits: impl IntoLimits) -> Self {
        self.limits.extend(limits.into_limits());
        self
    }

    /// Re-key every window: the limit then counts the requests of `key`.
    #[must_use]
    pub fn by(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.limits = self.limits.into_iter().map(|limit| limit.by(key.clone())).collect();
        self
    }

    /// Fail with [`RateLimitError::RateLimitExceeded`] instead of waiting longer than `wait`
    /// (the primary window's setting; the tightest of all windows applies).
    #[must_use]
    pub fn max_wait(self, wait: Duration) -> Self {
        self.map_primary(|limit| limit.max_wait(wait))
    }

    /// Lengthen every wait by a random amount up to `jitter` (the primary window's setting; the
    /// largest of all windows applies).
    #[must_use]
    pub fn jitter(self, jitter: Duration) -> Self {
        self.map_primary(|limit| limit.jitter(jitter))
    }

    /// Back off when a response says so (the primary window).
    #[must_use]
    pub fn adaptive(self, adaptive: bool) -> Self {
        self.map_primary(|limit| limit.adaptive(adaptive))
    }

    /// Drop expired hits on every request (the primary window).
    #[must_use]
    pub fn trim(self, trim: bool) -> Self {
        self.map_primary(|limit| limit.trim(trim))
    }

    /// Record in `store` instead.
    #[must_use]
    pub fn with_store(mut self, store: Arc<dyn Store>) -> Self {
        self.store = store;
        self
    }

    /// Wait through `deferrer` instead.
    #[must_use]
    pub fn with_deferrer(mut self, deferrer: Arc<dyn Deferrer>) -> Self {
        self.deferrer = deferrer;
        self
    }

    /// Draw jitter from `randomizer` instead.
    #[must_use]
    pub fn with_randomizer(mut self, randomizer: Arc<dyn Randomizer>) -> Self {
        self.randomizer = randomizer;
        self
    }

    /// Also hand every event to `recorder`.
    #[must_use]
    pub fn recording_to(mut self, recorder: Recorder) -> Self {
        self.recorder = Some(recorder);
        self
    }

    /// The primary window.
    pub fn limit(&self) -> &Limit {
        // `limits` is never empty: `new` puts the primary window in, nothing takes it out.
        &self.limits[0]
    }

    /// Every window, the primary one first.
    pub fn limits(&self) -> &[Limit] {
        &self.limits
    }

    /// The primary window's key.
    pub fn key(&self) -> &str {
        self.limit().key()
    }

    /// The primary window's budget.
    pub fn max_attempts(&self) -> u32 {
        self.limit().max_attempts()
    }

    /// The primary window.
    pub fn timespan(&self) -> Timespan {
        self.limit().timespan()
    }

    /// Whether `attempt` is over the primary window's budget.
    pub fn is_over_max_attempts(&self, attempt: u32) -> bool {
        self.limit().is_over_max_attempts(attempt)
    }

    /// Whether `attempt` is under the primary window's budget.
    pub fn is_under_max_attempts(&self, attempt: u32) -> bool {
        self.limit().is_under_max_attempts(attempt)
    }

    /// The store.
    pub fn store(&self) -> &Arc<dyn Store> {
        &self.store
    }

    /// The deferrer.
    pub fn deferrer(&self) -> &Arc<dyn Deferrer> {
        &self.deferrer
    }

    /// The randomizer.
    pub fn randomizer(&self) -> &Arc<dyn Randomizer> {
        &self.randomizer
    }

    /// Take a slot (waiting for one as long as the limits allow), then run `work`. The work isn't
    /// inspected: use [`send`](Self::send) or [`stream`](Self::stream) for a request an adaptive
    /// limit should learn from, or call [`adapt`](Self::adapt) with its response headers.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::RateLimitExceeded`] past the max wait, [`RateLimitError::JobReleased`]
    /// from a releasing deferrer, [`RateLimitError::InvalidLimit`] for a budget of zero,
    /// [`RateLimitError::Store`] when the store fails (nothing runs), and
    /// [`RateLimitError::Listener`] when an event listener fails.
    pub async fn handle<F: Future>(&self, work: F) -> Result<F::Output, RateLimitError> {
        AcquireSlot.execute(self).await?;
        Ok(work.await)
    }

    /// Take a slot, send `request`, and learn the server's backoff from the response (or from the
    /// response of a status error) when the limit is adaptive.
    ///
    /// # Errors
    ///
    /// As [`handle`](Self::handle), plus [`RateLimitError::Http`] when the request fails. A
    /// backoff the store can't record after sending is reported, not returned.
    pub async fn send(&self, request: PendingRequest) -> Result<Response, RateLimitError> {
        AcquireSlot.execute(self).await?;
        match request.send().await {
            Ok(response) => {
                self.adapt_after_sending(response.headers()).await;
                Ok(response)
            }
            Err(error) => {
                if let Some(response) = error.response() {
                    self.adapt_after_sending(response.headers()).await;
                }
                Err(error.into())
            }
        }
    }

    /// [`send`](Self::send), returning the response as soon as it begins.
    ///
    /// # Errors
    ///
    /// As [`send`](Self::send).
    pub async fn stream(&self, request: PendingRequest) -> Result<StreamedResponse, RateLimitError> {
        AcquireSlot.execute(self).await?;
        match request.stream().await {
            Ok(response) => {
                self.adapt_after_sending(response.headers()).await;
                Ok(response)
            }
            Err(error) => {
                if let Some(response) = error.response() {
                    self.adapt_after_sending(response.headers()).await;
                }
                Err(error.into())
            }
        }
    }

    /// Learn the server's backoff from response `headers` (`Retry-After`, or
    /// `X-RateLimit-Remaining: 0` with `X-RateLimit-Reset`): every adaptive window's key is held
    /// until then. Does nothing when no window is adaptive.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::Store`] when the penalty can't be recorded.
    pub async fn adapt(&self, headers: &HeaderMap) -> Result<(), RateLimitError> {
        self.adapt_when_adaptive(headers).await
    }

    /// Adapts after the request went out. A store that can't record the backoff is reported,
    /// never returned: the response (or HTTP error) of a request the server already took must
    /// reach the caller, or it retries a non-idempotent request.
    async fn adapt_after_sending(&self, headers: &HeaderMap) {
        if let Err(error) = self.adapt_when_adaptive(headers).await {
            laravel::report(error);
        }
    }

    async fn adapt_when_adaptive(&self, headers: &HeaderMap) -> Result<(), RateLimitError> {
        if !self.is_adaptive() {
            return Ok(());
        }
        AdaptToResponse.execute(self, headers).await
    }

    /// Whether any window is adaptive.
    pub fn is_adaptive(&self) -> bool {
        self.limits.iter().any(Limit::is_adaptive)
    }

    /// The requests the primary window has left now (0 while a server penalty holds it).
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidLimit`] or [`RateLimitError::Store`].
    pub async fn remaining(&self) -> Result<u32, RateLimitError> {
        self.remaining_for(self.limit()).await
    }

    /// The requests `limit` has left now (0 while a server penalty holds it).
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidLimit`] or [`RateLimitError::Store`].
    pub async fn remaining_for(&self, limit: &Limit) -> Result<u32, RateLimitError> {
        limit.validate()?;
        let now = self.deferrer.timestamp();
        if windows::penalty_delay(self.store.penalized_until(limit.key()).await?, now) > 0 {
            return Ok(0);
        }
        let used = self
            .store
            .hits_since(&limit.store_key(), windows::since(limit, now))
            .await?
            .len();
        Ok(u32::try_from(used).map_or(0, |used| limit.max_attempts().saturating_sub(used)))
    }

    /// How long until the primary window has room (zero when it has now).
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidLimit`] or [`RateLimitError::Store`].
    pub async fn available_in(&self) -> Result<Duration, RateLimitError> {
        Ok(Duration::from_millis(
            u64::try_from(self.available_in_ms().await?).unwrap_or(0),
        ))
    }

    /// [`available_in`](Self::available_in) in milliseconds.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidLimit`] or [`RateLimitError::Store`].
    pub async fn available_in_ms(&self) -> Result<i64, RateLimitError> {
        self.delay_for(self.limit(), self.deferrer.timestamp()).await
    }

    /// Whether the primary window is full (or held by a server penalty) now.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidLimit`] or [`RateLimitError::Store`].
    pub async fn too_many_attempts(&self) -> Result<bool, RateLimitError> {
        Ok(self.available_in_ms().await? > 0)
    }

    /// Milliseconds the primary window would make a request at `at` (ms) wait.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidLimit`] or [`RateLimitError::Store`].
    pub async fn delay_until_next_request_ms(&self, at: i64) -> Result<i64, RateLimitError> {
        self.delay_for(self.limit(), at).await
    }

    /// The longest wait any window would impose on a request at `at` (ms), with jitter added
    /// when there is a wait, and the window that imposes it (the primary one when none does).
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidLimit`] or [`RateLimitError::Store`].
    pub async fn strictest_delay(&self, at: i64) -> Result<(i64, Limit), RateLimitError> {
        let mut strictest = self.limit().clone();
        let mut longest = 0;
        for limit in &self.limits {
            let delay = self.delay_for(limit, at).await?;
            if delay > longest {
                longest = delay;
                strictest = limit.clone();
            }
        }
        if longest > 0 {
            longest = self.apply_jitter(longest);
        }
        Ok((longest, strictest))
    }

    /// Milliseconds `limit` would make a request at `at` wait: for its window, or for a server
    /// penalty on its key, whichever is longer.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidLimit`] or [`RateLimitError::Store`].
    pub async fn delay_for(&self, limit: &Limit, at: i64) -> Result<i64, RateLimitError> {
        limit.validate()?;
        let hits = self
            .store
            .hits_since(&limit.store_key(), windows::since(limit, at))
            .await?;
        let penalty = self.store.penalized_until(limit.key()).await?;
        Ok(windows::delay(limit, &hits, at).max(windows::penalty_delay(penalty, at)))
    }

    /// Forget every window's recorded requests (a server penalty stays) and raise
    /// [`RateLimitReset`].
    ///
    /// # Errors
    ///
    /// [`RateLimitError::Store`] or [`RateLimitError::Listener`].
    pub async fn reset(&self) -> Result<(), RateLimitError> {
        for store_key in windows::store_keys(&self.limits) {
            self.store.clear(&store_key, i64::MAX).await?;
        }
        self.emit(RateLimitEvent::Reset(RateLimitReset {
            key: self.key().to_owned(),
        }))
        .await
    }

    /// `delay` plus a random amount up to the largest jitter of any window; never shorter.
    pub(crate) fn apply_jitter(&self, delay: i64) -> i64 {
        let jitter = self.limits.iter().map(Limit::jitter_ms).max().unwrap_or(0);
        if jitter <= 0 {
            return delay;
        }
        delay.saturating_add(self.randomizer.between(0, jitter).max(0))
    }

    /// Hand `event` to the recorder and, when events are on inside an application, dispatch it.
    pub(crate) async fn emit(&self, event: RateLimitEvent) -> Result<(), RateLimitError> {
        if let Some(recorder) = &self.recorder {
            recorder(&event);
        }
        if Context::current().is_none() || !HttpClientRateLimitsConfig::current().events_enabled {
            return Ok(());
        }
        match event {
            RateLimitEvent::Allowed(event) => event.dispatch().await,
            RateLimitEvent::Deferred(event) => event.dispatch().await,
            RateLimitEvent::Reset(event) => event.dispatch().await,
        }
        .map_err(RateLimitError::listener)
    }

    fn map_primary(mut self, change: impl FnOnce(Limit) -> Limit) -> Self {
        let primary = self.limits.remove(0);
        self.limits.insert(0, change(primary));
        self
    }
}
