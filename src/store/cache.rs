use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use laravel::cache::Repository;
use laravel::context::Context;
use package_toolkit_for_rust_laravel::async_trait;
use serde_json::Value;

use crate::store::RETENTION_MS;
use crate::{AttemptResult, Limit, RateLimitError, Store, windows};

/// How long a cached hit list and penalty live (the retention), in seconds.
const TTL: Duration = Duration::from_hours(25);

type Boxed<'a, T> = Pin<Box<dyn Future<Output = laravel::Result<T>> + Send + 'a>>;

/// Shares rate-limit state across processes through whatever cache store the application
/// already runs (database, Redis, memory), without needing Redis itself.
///
/// Every read-modify-write, and [`attempt`](Store::attempt)'s whole check-then-record, runs under
/// the cache's atomic locks: one lock per window key (`{prefix}:{owner}:lock`), taken one by one
/// in sorted order so two writers locking overlapping sets can never deadlock. Each lock is waited
/// for at most 5 seconds (a lock not free in time fails the request with
/// [`RateLimitError::Store`]) and held at most 5 seconds per key in the set, plus 5 for the work. Values are kept as JSON under `{prefix}:{owner}` and
/// `{prefix}:{owner}:penalty`, the PHP twin's keys.
#[derive(Debug, Clone)]
pub struct CacheStore {
    store: Option<String>,
    prefix: String,
    lock_for: Duration,
}

impl Default for CacheStore {
    fn default() -> Self {
        Self::new(None, "http-client-rate-limits")
    }
}

impl CacheStore {
    /// A store on the cache store `store` (`None`: the default one), its keys under `prefix`.
    pub fn new(store: Option<String>, prefix: impl Into<String>) -> Self {
        Self {
            store,
            prefix: prefix.into(),
            lock_for: Duration::from_secs(5),
        }
    }

    /// How long each window lock is waited for at most (5 seconds by default). A lock is held at
    /// most this long per key in the set, plus once more for the work.
    #[must_use]
    pub fn lock_for(mut self, wait: Duration) -> Self {
        self.lock_for = wait;
        self
    }

    /// The cache key of a window series: `{prefix}:{owner}`.
    pub fn key(&self, owner: &str) -> String {
        format!("{}:{owner}", self.prefix)
    }

    /// The cache key of a limit key's penalty: `{prefix}:{owner}:penalty`.
    pub fn penalty_key(&self, owner: &str) -> String {
        format!("{}:{owner}:penalty", self.prefix)
    }

    fn repository(&self) -> Result<Repository, RateLimitError> {
        if Context::current().is_none() {
            return Err(RateLimitError::store(laravel::Error::msg(
                "the cache store needs a running application",
            )));
        }
        let manager = laravel::cache::manager();
        match &self.store {
            Some(name) => manager.store(name),
            None => manager.default_store(),
        }
        .map_err(RateLimitError::store)
    }

    /// How long each lock of a set of `keys` locks is held at most: past every later key's wait
    /// (up to `lock_for` each) and the body, so no lock lapses while it is still needed.
    fn lock_ttl(&self, keys: usize) -> Duration {
        self.lock_for
            .saturating_mul(u32::try_from(keys.saturating_add(1)).unwrap_or(u32::MAX))
    }

    /// Runs `body` holding the lock of every key, taken one by one in the given (sorted) order.
    fn locked<'a, T: Send + 'a>(
        &'a self,
        repository: &'a Repository,
        keys: &'a [String],
        body: impl FnOnce() -> Boxed<'a, T> + Send + 'a,
    ) -> Boxed<'a, T> {
        self.locked_for(repository, keys, self.lock_ttl(keys.len()), body)
    }

    fn locked_for<'a, T: Send + 'a>(
        &'a self,
        repository: &'a Repository,
        keys: &'a [String],
        ttl: Duration,
        body: impl FnOnce() -> Boxed<'a, T> + Send + 'a,
    ) -> Boxed<'a, T> {
        Box::pin(async move {
            match keys.split_first() {
                None => body().await,
                Some((first, rest)) => {
                    let lock = repository.lock(&format!("{first}:lock"), ttl);
                    lock.block(self.lock_for)
                        .get(|| self.locked_for(repository, rest, ttl, body))
                        .await
                }
            }
        })
    }
}

/// The hits a cached value holds, sorted; anything unreadable is no hits (as in PHP).
fn hit_list(value: Option<Value>) -> Vec<i64> {
    let mut hits: Vec<i64> = match value {
        Some(Value::Array(items)) => items.iter().filter_map(integer).collect(),
        _ => Vec::new(),
    };
    hits.sort_unstable();
    hits
}

fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(text) => text.trim().parse().ok(),
        _ => None,
    }
}

async fn read_hits(repository: &Repository, key: &str) -> laravel::Result<Vec<i64>> {
    Ok(hit_list(repository.get::<Value>(key).await?))
}

async fn read_penalty(repository: &Repository, key: &str) -> laravel::Result<Option<i64>> {
    Ok(repository.get::<Value>(key).await?.as_ref().and_then(integer))
}

/// Appends a hit and drops the ones older than the retention. The caller holds the key's lock.
async fn record(repository: &Repository, key: &str, timestamp: i64) -> laravel::Result<()> {
    let oldest = timestamp.saturating_sub(RETENTION_MS);
    let mut hits = read_hits(repository, key).await?;
    hits.push(timestamp);
    hits.retain(|hit| *hit >= oldest);
    repository.put(key, hits, TTL).await
}

/// Drops the hits at or before `timestamp`. The caller holds the key's lock.
async fn forget(repository: &Repository, key: &str, timestamp: i64) -> laravel::Result<()> {
    let kept: Vec<i64> = read_hits(repository, key)
        .await?
        .into_iter()
        .filter(|hit| *hit > timestamp)
        .collect();
    if kept.is_empty() {
        repository.forget(key).await?;
        return Ok(());
    }
    repository.put(key, kept, TTL).await
}

#[async_trait]
impl Store for CacheStore {
    async fn attempt(&self, limits: &[Limit], timestamp: i64) -> Result<AttemptResult, RateLimitError> {
        let repository = self.repository()?;
        let store_keys = windows::store_keys(limits);
        let lock_keys: Vec<String> = store_keys.iter().map(|owner| self.key(owner)).collect();

        self.locked(&repository, &lock_keys, || {
            Box::pin(async {
                let mut hits = std::collections::HashMap::new();
                for owner in &store_keys {
                    hits.insert(owner.clone(), read_hits(&repository, &self.key(owner)).await?);
                }
                let mut penalties = std::collections::HashMap::new();
                for owner in windows::owner_keys(limits) {
                    let penalty = read_penalty(&repository, &self.penalty_key(&owner)).await?;
                    penalties.insert(owner, penalty);
                }

                let result = windows::evaluate(
                    limits,
                    timestamp,
                    |owner, since| {
                        hits.get(owner).map_or_else(Vec::new, |list: &Vec<i64>| {
                            list.iter().copied().filter(|hit| *hit >= since).collect()
                        })
                    },
                    |owner| penalties.get(owner).copied().flatten(),
                );
                if !result.allowed {
                    return Ok(result);
                }
                for owner in &store_keys {
                    record(&repository, &self.key(owner), timestamp).await?;
                }
                for limit in limits.iter().filter(|limit| limit.should_trim()) {
                    forget(
                        &repository,
                        &self.key(&limit.store_key()),
                        timestamp.saturating_sub(limit.timespan_length_in_ms()),
                    )
                    .await?;
                }
                Ok(result)
            })
        })
        .await
        .map_err(RateLimitError::store)
    }

    async fn hit(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        let repository = self.repository()?;
        let key = self.key(owner);
        let keys = [key.clone()];
        self.locked(&repository, &keys, || Box::pin(record(&repository, &key, timestamp)))
            .await
            .map_err(RateLimitError::store)
    }

    async fn hits(&self, owner: &str) -> Result<Vec<i64>, RateLimitError> {
        read_hits(&self.repository()?, &self.key(owner))
            .await
            .map_err(RateLimitError::store)
    }

    async fn hits_since(&self, owner: &str, timestamp: i64) -> Result<Vec<i64>, RateLimitError> {
        let mut hits = self.hits(owner).await?;
        hits.retain(|hit| *hit >= timestamp);
        Ok(hits)
    }

    async fn clear(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        let repository = self.repository()?;
        let key = self.key(owner);
        let keys = [key.clone()];
        self.locked(&repository, &keys, || Box::pin(forget(&repository, &key, timestamp)))
            .await
            .map_err(RateLimitError::store)
    }

    async fn penalize_until(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        let repository = self.repository()?;
        let key = self.penalty_key(owner);
        let keys = [key.clone()];
        self.locked(&repository, &keys, || {
            Box::pin(async {
                let until = read_penalty(&repository, &key).await?.unwrap_or(0).max(timestamp);
                repository.put(&key, until, TTL).await
            })
        })
        .await
        .map_err(RateLimitError::store)
    }

    async fn penalized_until(&self, owner: &str) -> Result<Option<i64>, RateLimitError> {
        read_penalty(&self.repository()?, &self.penalty_key(owner))
            .await
            .map_err(RateLimitError::store)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lock_outlives_every_wait_behind_it() {
        let store = CacheStore::default().lock_for(Duration::from_secs(2));
        for keys in 1..=4_u32 {
            // Each later key may be waited for up to `lock_for`, then the body runs.
            assert!(store.lock_ttl(keys as usize) > store.lock_for * keys, "{keys} keys");
        }
    }
}
