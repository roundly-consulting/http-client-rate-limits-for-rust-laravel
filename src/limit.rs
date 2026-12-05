//! One window of a rate limit: its owner key, budget and options.

use std::time::Duration;

use crate::{RateLimitError, Timespan};

/// One window of a rate limit: `max_attempts` requests per [`Timespan`] for the owner `key`.
///
/// A new limit is keyed `global` and allows 60 requests a second, as in PHP. The builders never
/// fail: a budget below one is kept and refused with [`RateLimitError::InvalidLimit`] by the
/// first operation that uses the limit.
///
/// ```
/// use std::time::Duration;
/// use http_client_rate_limits_for_rust_laravel::{Limit, Timespan};
///
/// let limit = Limit::per_minute(100).by("github").max_wait(Duration::from_secs(5));
/// assert_eq!(limit.store_key(), "github:minute");
/// assert_eq!(limit.timespan(), Timespan::Minute);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limit {
    key: String,
    max_attempts: u32,
    timespan: Timespan,
    trim: bool,
    max_wait_ms: Option<i64>,
    jitter_ms: i64,
    adaptive: bool,
}

impl Default for Limit {
    fn default() -> Self {
        Self {
            key: "global".to_owned(),
            max_attempts: 60,
            timespan: Timespan::Second,
            trim: false,
            max_wait_ms: None,
            jitter_ms: 0,
            adaptive: false,
        }
    }
}

impl Limit {
    /// `max_attempts` requests per `timespan`, keyed `global`.
    pub fn new(max_attempts: u32, timespan: Timespan) -> Self {
        Self::default().with_max_attempts(max_attempts, timespan)
    }

    /// `max_attempts` requests a second.
    pub fn per_second(max_attempts: u32) -> Self {
        Self::new(max_attempts, Timespan::Second)
    }

    /// `max_attempts` requests a minute.
    pub fn per_minute(max_attempts: u32) -> Self {
        Self::new(max_attempts, Timespan::Minute)
    }

    /// `max_attempts` requests an hour.
    pub fn per_hour(max_attempts: u32) -> Self {
        Self::new(max_attempts, Timespan::Hour)
    }

    /// `max_attempts` requests a day.
    pub fn per_day(max_attempts: u32) -> Self {
        Self::new(max_attempts, Timespan::Day)
    }

    /// The budget and the window.
    #[must_use]
    pub fn with_max_attempts(mut self, max_attempts: u32, timespan: Timespan) -> Self {
        self.max_attempts = max_attempts;
        self.timespan = timespan;
        self
    }

    /// Counts the requests of the owner `key` (an account, a token, an API).
    #[must_use]
    pub fn by(mut self, key: impl Into<String>) -> Self {
        self.key = key.into();
        self
    }

    /// Drop the hits that have left the window whenever a request is recorded.
    #[must_use]
    pub fn trim(mut self, trim: bool) -> Self {
        self.trim = trim;
        self
    }

    /// Fail with [`RateLimitError::RateLimitExceeded`] instead of waiting longer than `wait`
    /// (millisecond precision).
    #[must_use]
    pub fn max_wait(mut self, wait: Duration) -> Self {
        self.max_wait_ms = Some(millis(wait));
        self
    }

    /// Lengthen every wait by a random amount up to `jitter` (millisecond precision), so workers
    /// that were held together don't send together.
    #[must_use]
    pub fn jitter(mut self, jitter: Duration) -> Self {
        self.jitter_ms = millis(jitter);
        self
    }

    /// Back off when a response says so (`Retry-After`, `X-RateLimit-Remaining: 0` +
    /// `X-RateLimit-Reset`).
    #[must_use]
    pub fn adaptive(mut self, adaptive: bool) -> Self {
        self.adaptive = adaptive;
        self
    }

    /// The owner key.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The budget per window.
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    /// The window.
    pub fn timespan(&self) -> Timespan {
        self.timespan
    }

    /// The window's length in milliseconds.
    pub fn timespan_length_in_ms(&self) -> i64 {
        self.timespan.length_in_ms()
    }

    /// The key this window's hits are recorded under: `{key}:{window}`. Windows of one owner
    /// with different lengths count each request once and never erase each other's history;
    /// limits sharing key and window share one budget.
    pub fn store_key(&self) -> String {
        format!("{}:{}", self.key, self.timespan.as_str())
    }

    /// Whether recording a request drops the hits that left the window.
    pub fn should_trim(&self) -> bool {
        self.trim
    }

    /// The longest wait, in milliseconds, or `None` for no ceiling.
    pub fn max_wait_ms(&self) -> Option<i64> {
        self.max_wait_ms
    }

    /// Whether a wait of `delay_ms` exceeds the ceiling.
    pub fn exceeds_max_wait(&self, delay_ms: i64) -> bool {
        self.max_wait_ms.is_some_and(|ceiling| delay_ms > ceiling)
    }

    /// The jitter, in milliseconds (0 when off).
    pub fn jitter_ms(&self) -> i64 {
        self.jitter_ms
    }

    /// Whether the limit backs off when a response says so.
    pub fn is_adaptive(&self) -> bool {
        self.adaptive
    }

    /// Whether `attempt` is over the budget.
    pub fn is_over_max_attempts(&self, attempt: u32) -> bool {
        attempt > self.max_attempts
    }

    /// Whether `attempt` is under the budget.
    pub fn is_under_max_attempts(&self, attempt: u32) -> bool {
        attempt < self.max_attempts
    }

    /// The limit, when its budget lets at least one request through.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidLimit`] for a budget of zero, which could never send.
    pub fn validate(&self) -> Result<&Self, RateLimitError> {
        if self.max_attempts < 1 {
            return Err(RateLimitError::InvalidLimit {
                max_attempts: i64::from(self.max_attempts),
            });
        }
        Ok(self)
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}
