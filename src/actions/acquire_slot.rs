//! Waiting for, and taking, a slot in every window.

use crate::{Limit, RateLimit, RateLimitError, RateLimitEvent, RequestAllowed, RequestDeferred, windows};

/// Takes a slot in every window of a rate limit as one atomic store step, waiting through its
/// deferrer while any window is full or a server penalty holds it, then raises `RequestAllowed`.
/// The PHP twin's `Limiter::acquire()`, pinned by the `limiter.json` golden.
pub(crate) struct AcquireSlot;

impl AcquireSlot {
    /// The timestamp (ms) the slot was taken at.
    pub(crate) async fn execute(&self, rate_limit: &RateLimit) -> Result<i64, RateLimitError> {
        let limits = rate_limit.limits();
        for limit in limits {
            limit.validate()?;
        }
        let deferrer = rate_limit.deferrer();
        let mut now = deferrer.timestamp();
        let mut waited: i64 = 0;

        loop {
            let attempt = rate_limit.store().attempt(limits, now).await?;
            if attempt.allowed {
                break;
            }
            let window = attempt.limit.unwrap_or_else(|| rate_limit.limit().clone());
            // A store that refuses without a wait would spin; step on by at least 1ms.
            let delay = rate_limit.apply_jitter(attempt.delay_ms.max(1));
            guard_max_wait(rate_limit, window.key(), waited, delay)?;
            rate_limit
                .emit(RateLimitEvent::Deferred(RequestDeferred {
                    key: window.key().to_owned(),
                    delay_ms: delay,
                    hits_in_window: attempt.hits_in_window,
                    timespan: window.timespan(),
                }))
                .await?;
            deferrer.defer(delay, window.key()).await?;
            waited = waited.saturating_add(delay);
            // A deferrer whose clock did not move on by the wait (a simulated sleep) is taken at
            // its word; a real one that overslept is read as it is.
            now = deferrer.timestamp().max(now.saturating_add(delay));
        }

        let primary = rate_limit.limit();
        let hits = rate_limit
            .store()
            .hits_since(&primary.store_key(), windows::since(primary, now))
            .await?;
        rate_limit
            .emit(RateLimitEvent::Allowed(RequestAllowed {
                key: primary.key().to_owned(),
                hits_in_window: hits.len(),
                timespan: primary.timespan(),
            }))
            .await?;

        Ok(now)
    }
}

/// Refuse a whole wait (`waited` ms so far plus the next `delay`) past the tightest max wait of
/// any window.
fn guard_max_wait(rate_limit: &RateLimit, key: &str, waited: i64, delay: i64) -> Result<(), RateLimitError> {
    let ceiling = rate_limit.limits().iter().filter_map(Limit::max_wait_ms).min();
    let total = waited.saturating_add(delay);
    match ceiling {
        Some(max_wait_ms) if total > max_wait_ms => Err(RateLimitError::RateLimitExceeded {
            key: key.to_owned(),
            delay_ms: total,
            max_wait_ms,
            retry_in_ms: delay,
        }),
        _ => Ok(()),
    }
}
