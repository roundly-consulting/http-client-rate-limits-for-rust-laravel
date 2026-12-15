use std::collections::HashMap;

use crypto_for_rust_laravel::hash::{Digest, HashAlgorithm};
use laravel::context::Context;
use laravel::db::{self, AnyConnection, Builder, Driver, col, values};
use laravel::time::Timestamp;
use package_toolkit_for_rust_laravel::async_trait;

use crate::store::RETENTION_MS;
use crate::{AttemptResult, Limit, RateLimitError, Store, windows};

const HITS: &str = "http_client_rate_limits";
const OWNERS: &str = "http_client_rate_limit_owners";

/// How often a penalty write re-creates an owner row a concurrent sweep deleted.
const PENALTY_ATTEMPTS: usize = 3;

/// Retries when the engine picks this transaction as a deadlock victim.
const TRANSACTION_ATTEMPTS: u32 = 3;

/// The length of both `owner` columns (`string()`: varchar(255)).
const OWNER_MAX_LENGTH: usize = 255;

/// Marks a key stored as its hash.
const HASHED_OWNER_PREFIX: &str = "sha256:";

/// Shares rate-limit state through two database tables (the crate's migration, run with
/// `HTTP_CLIENT_RATE_LIMITS_RUN_MIGRATIONS=true`), for apps without Redis. Runs on the default
/// connection, or the one named in `database_connection`. The tables are the PHP twin's, so PHP
/// and Rust workers can share one budget.
///
/// [`attempt`](Store::attempt) runs in a transaction that first writes the owner row of every
/// limit key it touches (sorted, one at a time): that write takes the row lock on
/// MySQL/MariaDB and PostgreSQL and the database write lock on SQLite, so a second worker's
/// attempt on the same key waits until the first has checked and recorded. Owner rows are
/// created race-free through their unique `owner` column. On MySQL/MariaDB the attempt reads
/// with locking reads, since REPEATABLE READ would otherwise answer from an older snapshot.
///
/// Keys are stored as given while they fit the 255-byte `owner` columns. A longer one (or one
/// that starts like the hashed form) is stored as `sha256:` + its SHA-256, the same way for hits
/// and owner rows, so it neither overflows the column nor shares a row with another key.
#[derive(Debug, Clone, Default)]
pub struct DatabaseStore {
    connection: Option<String>,
}

impl DatabaseStore {
    /// A store on the connection `connection` (`None`: the default one).
    pub fn new(connection: Option<String>) -> Self {
        Self { connection }
    }

    /// The value a key is stored under in an `owner` column: the key while it fits and cannot be
    /// mistaken for a hash, else `sha256:` + its SHA-256 (71 characters).
    pub fn column(owner: &str) -> String {
        if owner.len() <= OWNER_MAX_LENGTH && !owner.starts_with(HASHED_OWNER_PREFIX) {
            return owner.to_owned();
        }
        format!(
            "{HASHED_OWNER_PREFIX}{}",
            Digest::new(HashAlgorithm::Sha256).hex(owner.as_bytes())
        )
    }

    fn connection(&self) -> laravel::Result<AnyConnection> {
        if Context::current().is_none() {
            return Err(laravel::Error::msg("the database store needs a running application"));
        }
        match &self.connection {
            Some(name) => db::connection(name),
            None => db::default_connection(),
        }
    }

    fn table(&self, table: &str) -> Builder {
        let query = db::table(table);
        match &self.connection {
            Some(name) => query.connection(name.clone()),
            None => query,
        }
    }

    async fn read_hits(&self, owner: &str, since: i64, locking: bool) -> laravel::Result<Vec<i64>> {
        self.table(HITS)
            .filter(col("owner").eq(Self::column(owner)))
            .filter(col("hit_at").ge(since))
            .filter(col("deleted_at").is_null())
            .when(locking, Builder::shared_lock)
            .order_by(col("hit_at").asc())
            .pluck::<i64>("hit_at")
            .await
    }

    async fn insert_hit(&self, owner: &str, timestamp: i64) -> laravel::Result<()> {
        let now = laravel_now();
        self.table(HITS)
            .insert(values! {
                owner: Self::column(owner),
                hit_at: timestamp,
                created_at: now,
                updated_at: now,
            })
            .await?;
        Ok(())
    }

    async fn delete_hits(&self, owner: &str, timestamp: i64) -> laravel::Result<()> {
        self.table(HITS)
            .filter(col("owner").eq(Self::column(owner)))
            .filter(col("hit_at").le(timestamp))
            .delete()
            .await?;
        Ok(())
    }

    async fn touch(&self, owner: &str, timestamp: i64) -> laravel::Result<u64> {
        self.table(OWNERS)
            .filter(col("owner").eq(Self::column(owner)))
            .update(values! { touched_at: timestamp, updated_at: laravel_now() })
            .await
    }

    async fn ensure_owner(&self, owner: &str, touched_at: i64) -> laravel::Result<()> {
        let now = laravel_now();
        self.table(OWNERS)
            .insert_or_ignore(values! {
                owner: Self::column(owner),
                touched_at: touched_at,
                created_at: now,
                updated_at: now,
            })
            .await?;
        Ok(())
    }

    /// Records the penalty so a concurrent sweep can't drop it: a new row is created holding it
    /// (a penalised row is never swept), and an existing row gets one conditional UPDATE, which
    /// keeps the later penalty without a read-modify-write race. When a sweep deletes the row
    /// between the two statements, the UPDATE matches nothing and the insert runs again.
    async fn write_penalty(&self, owner: &str, timestamp: i64) -> laravel::Result<()> {
        let column = Self::column(owner);
        for _ in 0..PENALTY_ATTEMPTS {
            let now = laravel_now();
            let inserted = self
                .table(OWNERS)
                .insert_or_ignore(values! {
                    owner: column.clone(),
                    penalized_until: timestamp,
                    touched_at: 0_i64,
                    created_at: now,
                    updated_at: now,
                })
                .await?;
            if inserted > 0 {
                return Ok(());
            }
            let updated = self
                .table(OWNERS)
                .filter(col("owner").eq(column.clone()))
                .filter(col("penalized_until").is_null() | col("penalized_until").lt(timestamp))
                .update(values! { penalized_until: timestamp, updated_at: laravel_now() })
                .await?;
            let held = updated > 0
                || self
                    .table(OWNERS)
                    .filter(col("owner").eq(column.clone()))
                    .filter(col("penalized_until").ge(timestamp))
                    .exists()
                    .await?;
            if held {
                return Ok(());
            }
        }
        // Swept again and again: only a penalty already in the past can be, so nothing is lost.
        Ok(())
    }

    async fn read_penalty(&self, owner: &str, locking: bool) -> laravel::Result<Option<i64>> {
        self.table(OWNERS)
            .filter(col("owner").eq(Self::column(owner)))
            .when(locking, Builder::shared_lock)
            .value::<i64>("penalized_until")
            .await
    }

    /// Take the lock on each owner row, in the given (sorted) order so overlapping attempts can
    /// never deadlock, and return the penalties read under it.
    async fn lock_owners(
        &self,
        owners: &[String],
        timestamp: i64,
        locking: bool,
    ) -> laravel::Result<HashMap<String, Option<i64>>> {
        let mut penalties = HashMap::new();
        for owner in owners {
            if self.touch(owner, timestamp).await? == 0 {
                // First use of this key: create its row (a concurrent creator loses on the unique
                // index and touches ours), then write it to hold the lock.
                self.ensure_owner(owner, timestamp).await?;
                self.touch(owner, timestamp).await?;
            }
            penalties.insert(owner.clone(), self.read_penalty(owner, locking).await?);
        }
        Ok(penalties)
    }

    /// Drop hits (of any owner) older than the largest window, and owner rows nothing has used
    /// for as long and whose penalty has passed, so both tables stay bounded.
    /// Sweeps, reporting a failure instead of returning it: the hit is already committed, so
    /// the slot is taken and the caller must hear it was allowed (as in PHP).
    async fn sweep_quietly(&self, timestamp: i64) {
        if let Err(error) = self.sweep(timestamp).await {
            laravel::report(error);
        }
    }

    async fn sweep(&self, timestamp: i64) -> laravel::Result<()> {
        let oldest = timestamp.saturating_sub(RETENTION_MS);
        self.table(HITS).filter(col("hit_at").lt(oldest)).delete().await?;
        self.table(OWNERS)
            .filter(col("touched_at").lt(oldest))
            .filter(col("penalized_until").is_null() | col("penalized_until").lt(timestamp))
            .delete()
            .await?;
        Ok(())
    }

    async fn run_attempt(&self, limits: &[Limit], timestamp: i64, locking: bool) -> laravel::Result<AttemptResult> {
        let penalties = self
            .lock_owners(&windows::owner_keys(limits), timestamp, locking)
            .await?;

        let mut hits = HashMap::new();
        for limit in limits {
            let store_key = limit.store_key();
            let since = windows::since(limit, timestamp);
            if !hits.contains_key(&(store_key.clone(), since)) {
                let read = self.read_hits(&store_key, since, locking).await?;
                hits.insert((store_key, since), read);
            }
        }

        let result = windows::evaluate(
            limits,
            timestamp,
            |owner, since| hits.get(&(owner.to_owned(), since)).cloned().unwrap_or_default(),
            |owner| penalties.get(owner).copied().flatten(),
        );
        if !result.allowed {
            return Ok(result);
        }
        for store_key in windows::store_keys(limits) {
            self.insert_hit(&store_key, timestamp).await?;
        }
        for limit in limits.iter().filter(|limit| limit.should_trim()) {
            self.delete_hits(
                &limit.store_key(),
                timestamp.saturating_sub(limit.timespan_length_in_ms()),
            )
            .await?;
        }
        Ok(result)
    }
}

/// The wall-clock time for the `created_at`/`updated_at` columns.
fn laravel_now() -> Timestamp {
    laravel::now().timestamp()
}

#[async_trait]
impl Store for DatabaseStore {
    async fn attempt(&self, limits: &[Limit], timestamp: i64) -> Result<AttemptResult, RateLimitError> {
        let connection = self.connection().map_err(RateLimitError::store)?;
        let locking = matches!(connection.driver(), Driver::MySql | Driver::MariaDb);
        let result = connection
            .transaction_with_attempts(TRANSACTION_ATTEMPTS, async |_| {
                self.run_attempt(limits, timestamp, locking).await
            })
            .await
            .map_err(RateLimitError::store)?;
        if result.allowed {
            // Outside the transaction: the sweep touches other keys' rows and must never wait on
            // a lock while holding ours.
            self.sweep_quietly(timestamp).await;
        }
        Ok(result)
    }

    async fn hit(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        self.connection().map_err(RateLimitError::store)?;
        self.insert_hit(owner, timestamp).await.map_err(RateLimitError::store)?;
        self.sweep_quietly(timestamp).await;
        Ok(())
    }

    async fn hits(&self, owner: &str) -> Result<Vec<i64>, RateLimitError> {
        self.hits_since(owner, 0).await
    }

    async fn hits_since(&self, owner: &str, timestamp: i64) -> Result<Vec<i64>, RateLimitError> {
        self.connection().map_err(RateLimitError::store)?;
        self.read_hits(owner, timestamp, false)
            .await
            .map_err(RateLimitError::store)
    }

    async fn clear(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        self.connection().map_err(RateLimitError::store)?;
        self.delete_hits(owner, timestamp).await.map_err(RateLimitError::store)
    }

    async fn penalize_until(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        self.connection().map_err(RateLimitError::store)?;
        self.write_penalty(owner, timestamp)
            .await
            .map_err(RateLimitError::store)
    }

    async fn penalized_until(&self, owner: &str) -> Result<Option<i64>, RateLimitError> {
        self.connection().map_err(RateLimitError::store)?;
        self.read_penalty(owner, false).await.map_err(RateLimitError::store)
    }
}
