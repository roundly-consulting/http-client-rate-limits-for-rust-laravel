//! Where hits and server penalties are kept.
//!
//! Every store checks and records a request as **one atomic step**
//! ([`attempt`](Store::attempt)), so two workers can never both take the last free slot. The
//! window arithmetic lives in [`windows`](crate::windows); a store only makes the reads and the
//! write indivisible (a lock, a transaction, a server-side script).
//!
//! A store that can't be reached fails the request with [`RateLimitError::Store`]: nothing is
//! sent (fail closed).

mod cache;
mod database;
mod memory;
#[cfg(feature = "redis")]
mod redis;

use std::fmt;

use package_toolkit_for_rust_laravel::async_trait;

pub use cache::CacheStore;
pub use database::DatabaseStore;
pub use memory::InMemoryStore;
#[cfg(feature = "redis")]
pub use redis::{ATTEMPT_SCRIPT, PENALIZE_SCRIPT, RedisStore};

use crate::{AttemptResult, Limit, RateLimitError};

/// One day (the largest window) plus an hour of margin, in milliseconds: how long a hit is kept.
pub const RETENTION_MS: i64 = (86_400 + 3_600) * 1_000;

/// Keeps the hits (request timestamps, in milliseconds) of every window series
/// (`{limit key}:{window}`) and the server penalties of every limit key.
#[async_trait]
pub trait Store: Send + Sync + fmt::Debug {
    /// Check every window at `timestamp` and, only when none is full and no penalty is active,
    /// record one hit per distinct store key (then trim the windows that ask for it), as one
    /// atomic step. When the request may not go yet, record nothing and say how long to wait.
    async fn attempt(&self, limits: &[Limit], timestamp: i64) -> Result<AttemptResult, RateLimitError>;

    /// Record a hit unconditionally (no check).
    async fn hit(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError>;

    /// Every recorded hit, oldest first.
    async fn hits(&self, owner: &str) -> Result<Vec<i64>, RateLimitError>;

    /// The hits at or after `timestamp`, oldest first.
    async fn hits_since(&self, owner: &str, timestamp: i64) -> Result<Vec<i64>, RateLimitError>;

    /// Forget the hits at or before `timestamp`.
    async fn clear(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError>;

    /// Record a server-imposed "do not send before" timestamp (ms) for the limit key `owner`,
    /// keeping the later of an existing penalty and this one.
    async fn penalize_until(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError>;

    /// The penalty timestamp (ms) of the limit key `owner`, or `None` when none is set.
    async fn penalized_until(&self, owner: &str) -> Result<Option<i64>, RateLimitError>;
}

/// Stands in for a store the build can't provide (the Redis store without the `redis` feature):
/// every operation fails closed, naming the cause.
#[cfg(not(feature = "redis"))]
#[derive(Debug)]
pub(crate) struct UnavailableStore {
    reason: &'static str,
}

#[cfg(not(feature = "redis"))]
impl UnavailableStore {
    pub(crate) fn redis() -> Self {
        Self {
            reason: "the redis store needs the crate's `redis` feature",
        }
    }

    fn fail<T>(&self) -> Result<T, RateLimitError> {
        Err(RateLimitError::store(laravel::Error::msg(self.reason)))
    }
}

#[cfg(not(feature = "redis"))]
#[async_trait]
impl Store for UnavailableStore {
    async fn attempt(&self, _limits: &[Limit], _timestamp: i64) -> Result<AttemptResult, RateLimitError> {
        self.fail()
    }

    async fn hit(&self, _owner: &str, _timestamp: i64) -> Result<(), RateLimitError> {
        self.fail()
    }

    async fn hits(&self, _owner: &str) -> Result<Vec<i64>, RateLimitError> {
        self.fail()
    }

    async fn hits_since(&self, _owner: &str, _timestamp: i64) -> Result<Vec<i64>, RateLimitError> {
        self.fail()
    }

    async fn clear(&self, _owner: &str, _timestamp: i64) -> Result<(), RateLimitError> {
        self.fail()
    }

    async fn penalize_until(&self, _owner: &str, _timestamp: i64) -> Result<(), RateLimitError> {
        self.fail()
    }

    async fn penalized_until(&self, _owner: &str) -> Result<Option<i64>, RateLimitError> {
        self.fail()
    }
}
