use std::time::Duration;

use http::HeaderMap;

use crate::retry_after;

/// Reads a response's `Retry-After` header: delta-seconds or an HTTP-date, capped at a day, a
/// past date read as no wait (the PHP `retryAfter()`).
#[derive(Debug, Clone, Copy, Default)]
pub struct ReadRetryAfter;

impl ReadRetryAfter {
    /// The wait `headers` ask for at `now_ms`, or `None` when the header is absent or
    /// unreadable.
    pub fn execute(&self, headers: &HeaderMap, now_ms: i64) -> Option<Duration> {
        retry_after::seconds(headers, now_ms).map(|seconds| Duration::from_secs(seconds.unsigned_abs()))
    }
}
