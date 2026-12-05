use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use package_toolkit_for_rust_laravel::async_trait;

use crate::store::RETENTION_MS;
use crate::{AttemptResult, Limit, RateLimitError, Store, windows};

/// How often (by hit time, ms) a hit sweeps the whole store.
const SWEEP_INTERVAL_MS: i64 = 60_000;

/// Keeps hits in process memory. One instance is shared by every rate limit the manager builds,
/// so limits accumulate across calls within a process, but never between processes: use the
/// [`CacheStore`](crate::CacheStore), the [`DatabaseStore`](crate::DatabaseStore) or the Redis
/// store when several workers share a budget.
///
/// [`attempt`](Store::attempt) is atomic by construction: it runs under one mutex, without an
/// await. The store stays bounded in a long-running worker: at most once a minute (by hit time) a
/// hit sweeps the owners whose newest hit, and the penalties whose end, lie further back than the
/// retention.
#[derive(Debug, Default)]
pub struct InMemoryStore {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    timestamps: HashMap<String, Vec<i64>>,
    penalties: HashMap<String, i64>,
    next_sweep_at: i64,
}

impl InMemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn hits_since(&self, owner: &str, timestamp: i64) -> Vec<i64> {
        self.timestamps.get(owner).map_or_else(Vec::new, |hits| {
            hits.iter().copied().filter(|hit| *hit >= timestamp).collect()
        })
    }

    fn hit(&mut self, owner: &str, timestamp: i64) {
        let hits = self.timestamps.entry(owner.to_owned()).or_default();
        hits.push(timestamp);
        // Keep the list oldest first even when a hit arrives out of order (another clock).
        if hits.len() > 1 && hits[hits.len() - 2] > timestamp {
            hits.sort_unstable();
        }
        // Drop entries older than the largest window so a long-lived store stays bounded.
        let oldest = timestamp.saturating_sub(RETENTION_MS);
        if hits.first().is_some_and(|first| *first < oldest) {
            hits.retain(|hit| *hit >= oldest);
        }
        self.sweep(timestamp);
    }

    fn clear(&mut self, owner: &str, timestamp: i64) {
        if let Some(hits) = self.timestamps.get_mut(owner) {
            hits.retain(|hit| *hit > timestamp);
            if hits.is_empty() {
                self.timestamps.remove(owner);
            }
        }
    }

    fn sweep(&mut self, timestamp: i64) {
        if timestamp < self.next_sweep_at {
            return;
        }
        self.next_sweep_at = timestamp.saturating_add(SWEEP_INTERVAL_MS);
        let oldest = timestamp.saturating_sub(RETENTION_MS);
        // Oldest first, so the last hit is the newest.
        self.timestamps
            .retain(|_, hits| hits.last().is_some_and(|newest| *newest >= oldest));
        self.penalties.retain(|_, until| *until >= oldest);
    }
}

#[async_trait]
impl Store for InMemoryStore {
    async fn attempt(&self, limits: &[Limit], timestamp: i64) -> Result<AttemptResult, RateLimitError> {
        let mut state = self.state();
        let result = {
            let state = &*state;
            windows::evaluate(
                limits,
                timestamp,
                |owner, since| state.hits_since(owner, since),
                |owner| state.penalties.get(owner).copied(),
            )
        };
        if !result.allowed {
            return Ok(result);
        }
        for store_key in windows::store_keys(limits) {
            state.hit(&store_key, timestamp);
        }
        for limit in limits.iter().filter(|limit| limit.should_trim()) {
            state.clear(
                &limit.store_key(),
                timestamp.saturating_sub(limit.timespan_length_in_ms()),
            );
        }
        Ok(result)
    }

    async fn hit(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        self.state().hit(owner, timestamp);
        Ok(())
    }

    async fn hits(&self, owner: &str) -> Result<Vec<i64>, RateLimitError> {
        Ok(self.state().timestamps.get(owner).cloned().unwrap_or_default())
    }

    async fn hits_since(&self, owner: &str, timestamp: i64) -> Result<Vec<i64>, RateLimitError> {
        Ok(self.state().hits_since(owner, timestamp))
    }

    async fn clear(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        self.state().clear(owner, timestamp);
        Ok(())
    }

    async fn penalize_until(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        let mut state = self.state();
        let until = state.penalties.entry(owner.to_owned()).or_insert(0);
        *until = (*until).max(timestamp);
        Ok(())
    }

    async fn penalized_until(&self, owner: &str) -> Result<Option<i64>, RateLimitError> {
        Ok(self.state().penalties.get(owner).copied())
    }
}
