//! Values the stores and the limiter hand back.

use crate::Limit;

/// The outcome of one atomic [`Store::attempt`](crate::Store::attempt): either the request was
/// recorded in every window, or nothing was recorded and `delay_ms` says how long until it could
/// be, with the window that forced the wait and the number of hits it held at that moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptResult {
    /// Whether the request was recorded and may go.
    pub allowed: bool,
    /// How long until it may go, in milliseconds (0 when allowed).
    pub delay_ms: i64,
    /// The window that forced the wait.
    pub limit: Option<Limit>,
    /// The hits that window held (0 when a server penalty alone forced the wait).
    pub hits_in_window: usize,
}

impl AttemptResult {
    /// An allowed attempt.
    pub fn allowed() -> Self {
        Self {
            allowed: true,
            delay_ms: 0,
            limit: None,
            hits_in_window: 0,
        }
    }

    /// A refused attempt: wait `delay_ms` for `limit`, which held `hits_in_window` hits.
    pub fn deferred(delay_ms: i64, limit: Limit, hits_in_window: usize) -> Self {
        Self {
            allowed: false,
            delay_ms,
            limit: Some(limit),
            hits_in_window,
        }
    }
}
