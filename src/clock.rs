//! The time the limiter measures windows on.

use std::time::{SystemTime, UNIX_EPOCH};

use laravel::context::Context;

/// The current time in milliseconds: Laravel's clock inside an application (so a test's
/// `travel` moves it), the system clock outside one. Never panics.
pub(crate) fn now_ms() -> i64 {
    if Context::current().is_some() {
        return laravel::now().timestamp().as_millisecond();
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| i64::try_from(since.as_millis()).unwrap_or(i64::MAX))
}
