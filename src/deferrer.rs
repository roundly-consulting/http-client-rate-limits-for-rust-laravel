//! How the limiter reads the time and waits for a slot.

use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use package_toolkit_for_rust_laravel::async_trait;

use crate::RateLimitError;
use crate::clock::now_ms;

/// The clock every window is measured on, and the wait before a request may go.
#[async_trait]
pub trait Deferrer: Send + Sync + fmt::Debug {
    /// The current time in milliseconds.
    fn timestamp(&self) -> i64;

    /// Wait `delay_ms` before the request for limit `key` may go. The limiter then checks the
    /// store again; a deferrer whose clock did not move on by the wait (a simulated wait) is
    /// taken at its word, as if the time had passed.
    ///
    /// # Errors
    ///
    /// A deferrer may refuse to wait: [`ReleaseDeferrer`] returns
    /// [`RateLimitError::JobReleased`].
    async fn defer(&self, delay_ms: i64, key: &str) -> Result<(), RateLimitError>;
}

/// Sleeps (without blocking the thread) until the slot frees. Its clock is Laravel's, so a
/// test's `travel` moves it.
#[derive(Debug, Clone, Copy, Default)]
pub struct SleepDeferrer;

#[async_trait]
impl Deferrer for SleepDeferrer {
    fn timestamp(&self) -> i64 {
        now_ms()
    }

    async fn defer(&self, delay_ms: i64, _key: &str) -> Result<(), RateLimitError> {
        tokio::time::sleep(Duration::from_millis(u64::try_from(delay_ms).unwrap_or(0))).await;
        Ok(())
    }
}

/// Records every wait instead of sleeping, and moves its own clock on by it, so windows still
/// progress deterministically. The fake's deferrer.
///
/// Built with [`new`](Self::new), it follows Laravel's clock (a test's `travel` moves it) and
/// never runs behind the time its waits simulated; [`starting_at`](Self::starting_at) keeps it
/// on its own clock alone.
#[derive(Debug)]
pub struct RecordingDeferrer {
    now: Mutex<i64>,
    follows_now: bool,
    defers: Mutex<Vec<i64>>,
}

impl Default for RecordingDeferrer {
    fn default() -> Self {
        Self::new()
    }
}

impl RecordingDeferrer {
    /// A deferrer on Laravel's clock.
    pub fn new() -> Self {
        Self {
            now: Mutex::new(now_ms()),
            follows_now: true,
            defers: Mutex::new(Vec::new()),
        }
    }

    /// A deferrer on its own clock, starting at `now` milliseconds.
    pub fn starting_at(now: i64) -> Self {
        Self {
            now: Mutex::new(now),
            follows_now: false,
            defers: Mutex::new(Vec::new()),
        }
    }

    /// Every wait recorded, in milliseconds.
    pub fn defers(&self) -> Vec<i64> {
        self.defers
            .lock()
            .map_or_else(|poisoned| poisoned.into_inner().clone(), |defers| defers.clone())
    }

    /// How many waits were recorded.
    pub fn defer_count(&self) -> usize {
        self.defers().len()
    }

    fn own_now(&self) -> i64 {
        *self.now.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[async_trait]
impl Deferrer for RecordingDeferrer {
    fn timestamp(&self) -> i64 {
        let own = self.own_now();
        if self.follows_now { now_ms().max(own) } else { own }
    }

    async fn defer(&self, delay_ms: i64, _key: &str) -> Result<(), RateLimitError> {
        let moved = self.timestamp().saturating_add(delay_ms);
        self.defers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(delay_ms);
        *self.now.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = moved;
        Ok(())
    }
}

/// Inside a queued job, handing the job back to the queue is far cheaper than holding the
/// worker. Instead of waiting, this deferrer fails the call with
/// [`RateLimitError::JobReleased`] (the wait rounded up to whole seconds), and the
/// [`handles_rate_limit_release`](crate::jobs::handles_rate_limit_release) job middleware
/// releases the job with that delay.
///
/// The first wait fixes the delay: a retried call that waits again fails with the same one, so
/// the job is released once.
#[derive(Debug, Default)]
pub struct ReleaseDeferrer {
    released: Mutex<Option<u64>>,
}

impl ReleaseDeferrer {
    /// A deferrer that has not released yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// The delay the job was released with, once it was.
    pub fn released_seconds(&self) -> Option<u64> {
        *self.released.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[async_trait]
impl Deferrer for ReleaseDeferrer {
    fn timestamp(&self) -> i64 {
        now_ms()
    }

    async fn defer(&self, delay_ms: i64, key: &str) -> Result<(), RateLimitError> {
        // The queue's release delay is in seconds: round up so the job never runs early.
        let delay_seconds = *self
            .released
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert_with(|| u64::try_from(delay_ms).unwrap_or(0).div_ceil(1_000));
        Err(RateLimitError::JobReleased {
            delay_seconds,
            key: key.to_owned(),
        })
    }
}
