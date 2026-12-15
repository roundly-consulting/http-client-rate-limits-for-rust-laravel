//! The crate's error.
//!
//! The messages are the PHP twin's exception messages, word for word where the meaning is the
//! same (pinned by the `errors.json` golden). They are operator-facing, so they stay English.

use std::time::Duration;

use package_toolkit_for_rust_laravel::config::ConfigError;
use package_toolkit_for_rust_laravel::retry_after::RetryAfter;

/// A failure from Laravel (a cache, Redis, database or listener error).
pub type BoxedError = Box<dyn std::error::Error + Send + Sync>;

/// Everything that can go wrong while limiting a request.
#[derive(Debug, thiserror::Error, laravel::errors::Status)]
pub enum RateLimitError {
    /// A limit's budget lets no request through.
    #[error("A rate limit must allow at least 1 attempt per window, got [{max_attempts}].")]
    #[status(500)]
    InvalidLimit {
        /// The budget given.
        max_attempts: i64,
    },
    /// A window name that isn't `second`, `minute`, `hour` or `day`.
    #[error("Timespan [{value}] is not supported. Use one of: second, minute, hour, day.")]
    #[status(500)]
    InvalidTimespan {
        /// The name given.
        value: String,
    },
    /// No profile of this name under the `limiters` setting.
    #[error("No limiter profile named [{name}] is defined in [http-client-rate-limits.limiters].")]
    #[status(500)]
    UnknownProfile {
        /// The profile name.
        name: String,
    },
    /// A list of limits with nothing in it.
    #[error("rate_limit() needs at least one limit in its list.")]
    #[status(500)]
    EmptyLimits,
    /// A setting the crate can't use.
    #[error(transparent)]
    #[status(500)]
    InvalidConfiguration(#[from] ConfigError),
    /// Waiting for a slot would take longer than the limit's max wait.
    #[error("Rate limit for [{key}] would defer for {delay_ms}ms, exceeding the max wait of {max_wait_ms}ms.")]
    #[status(429)]
    RateLimitExceeded {
        /// The key of the window that forced the wait.
        key: String,
        /// The whole wait it would take, in milliseconds (what was already waited plus the next
        /// delay).
        delay_ms: i64,
        /// The ceiling, in milliseconds.
        max_wait_ms: i64,
        /// How long until the window has room, in milliseconds: the next delay alone, which
        /// [`RetryAfter::retry_after`] returns.
        retry_in_ms: i64,
    },
    /// The queued job was handed back to the queue instead of waiting (`releasing_job()`). The
    /// `handles_rate_limit_release` job middleware turns this into a release.
    #[error("Released job for [{key}] back onto the queue with a {delay_seconds}s delay.")]
    #[status(429)]
    JobReleased {
        /// The delay the job is released with, in seconds (rounded up).
        delay_seconds: u64,
        /// The key of the window that forced the wait.
        key: String,
    },
    /// The store could not be read or written (cache, Redis or database down, a lock not free
    /// in time). Nothing was sent: the limit fails closed.
    #[error("The rate limit store failed: {0}")]
    #[status(503)]
    Store(#[source] BoxedError),
    /// The crate's API could not be resolved (no running application, or the provider isn't
    /// registered).
    #[error("The rate limits API is unavailable: {0}")]
    #[status(500)]
    Unavailable(#[source] BoxedError),
    /// A listener of the crate's events failed.
    #[error("A rate limit event listener failed: {0}")]
    #[status(500)]
    Listener(#[source] BoxedError),
    /// The HTTP client refused or failed the request.
    #[error(transparent)]
    #[status(500)]
    Http(#[from] laravel::http::client::Error),
}

impl RateLimitError {
    pub(crate) fn store(error: impl Into<laravel::Error>) -> Self {
        Self::Store(error.into().into())
    }

    pub(crate) fn unavailable(error: impl Into<laravel::Error>) -> Self {
        Self::Unavailable(error.into().into())
    }

    pub(crate) fn listener(error: impl Into<laravel::Error>) -> Self {
        Self::Listener(error.into().into())
    }
}

impl RetryAfter for RateLimitError {
    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimitExceeded { retry_in_ms, .. } => {
                Some(Duration::from_millis(u64::try_from(*retry_in_ms).unwrap_or(0)))
            }
            Self::JobReleased { delay_seconds, .. } => Some(Duration::from_secs(*delay_seconds)),
            _ => None,
        }
    }
}
