//! Learning a server's backoff from its response.

use http::HeaderMap;

use crate::{RateLimit, RateLimitError, retry_after};

/// Holds every adaptive window's key until the time a response asks for (`Retry-After`, or
/// `X-RateLimit-Remaining: 0` with `X-RateLimit-Reset`). The PHP twin's `Limiter::adaptFrom()`,
/// pinned by the `backoff.json` golden.
pub(crate) struct AdaptToResponse;

impl AdaptToResponse {
    pub(crate) async fn execute(&self, rate_limit: &RateLimit, headers: &HeaderMap) -> Result<(), RateLimitError> {
        let now = rate_limit.deferrer().timestamp();
        let Some(seconds) = retry_after::server_backoff_seconds(headers, now) else {
            return Ok(());
        };
        if seconds <= 0 {
            return Ok(());
        }
        let until = now.saturating_add(retry_after::cap(seconds).saturating_mul(1_000));
        for limit in rate_limit.limits().iter().filter(|limit| limit.is_adaptive()) {
            rate_limit.store().penalize_until(limit.key(), until).await?;
        }
        Ok(())
    }
}
