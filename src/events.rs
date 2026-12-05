//! Events the limiter dispatches when `events_enabled` is on (the default), so a host can log,
//! meter or alert on throttling.

use laravel::event::Event;
use serde::Serialize;

use crate::Timespan;

/// A request was recorded and allowed through.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Event)]
pub struct RequestAllowed {
    /// The primary window's key.
    pub key: String,
    /// The requests in the primary window right after this one was recorded.
    pub hits_in_window: usize,
    /// The primary window.
    pub timespan: Timespan,
}

/// A request is about to wait because a window is full (or a server penalty is in force).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Event)]
pub struct RequestDeferred {
    /// The key of the window that forced the wait.
    pub key: String,
    /// The wait, in milliseconds.
    pub delay_ms: i64,
    /// The requests that window held (0 when a server penalty alone forced the wait).
    pub hits_in_window: usize,
    /// That window.
    pub timespan: Timespan,
}

/// A limit's recorded hits were cleared with [`RateLimit::reset`](crate::RateLimit::reset).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Event)]
pub struct RateLimitReset {
    /// The primary window's key.
    pub key: String,
}

/// Any of the three events, as a fake or a recorder sees them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RateLimitEvent {
    /// [`RequestAllowed`].
    Allowed(RequestAllowed),
    /// [`RequestDeferred`].
    Deferred(RequestDeferred),
    /// [`RateLimitReset`].
    Reset(RateLimitReset),
}
