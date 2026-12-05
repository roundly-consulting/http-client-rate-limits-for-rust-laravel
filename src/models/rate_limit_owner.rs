use laravel::db::{Condition, col};
use laravel::model::{Faker, IntoCreate, create, factory, model};
use laravel::time::Timestamp;

/// One limit key in the [`DatabaseStore`](crate::DatabaseStore): the row an attempt locks, and
/// the adaptive penalty. `RateLimitOwner::query()` sees every row; the store counts soft-deleted
/// rows too, as PHP does (the lock must hold regardless).
#[model(table = "http_client_rate_limit_owners")]
pub struct RateLimitOwner {
    /// The key.
    pub id: i64,
    /// The limit key (or `sha256:` + its hash when it is longer than 255 bytes).
    pub owner: String,
    /// The server-imposed "do not send before" timestamp, in milliseconds.
    pub penalized_until: Option<i64>,
    /// The last attempt, in milliseconds.
    pub touched_at: i64,
    /// When the row was created.
    pub created_at: Option<Timestamp>,
    /// When it last changed.
    pub updated_at: Option<Timestamp>,
    /// When it was soft-deleted.
    pub deleted_at: Option<Timestamp>,
}

impl RateLimitOwner {
    /// The live rows: `deleted_at IS NULL` (the PHP `SoftDeletes` scope).
    pub fn not_trashed() -> Condition {
        col("http_client_rate_limit_owners.deleted_at").is_null()
    }

    /// The soft-deleted rows only.
    pub fn only_trashed() -> Condition {
        col("http_client_rate_limit_owners.deleted_at").is_not_null()
    }

    /// Whether the row was soft-deleted.
    pub fn trashed(&self) -> bool {
        self.deleted_at.is_some()
    }
}

/// Builds owner rows: a random `owner-N` key, touched now, no penalty.
#[factory(RateLimitOwner)]
pub struct RateLimitOwnerFactory;

impl RateLimitOwnerFactory {
    fn definition(fake: &mut Faker) -> impl IntoCreate<RateLimitOwner> {
        create!(RateLimitOwner {
            owner: format!("owner-{}", fake.number(1_i64..=1_000_000)),
            touched_at: crate::clock::now_ms(),
        })
    }

    /// For the limit key `owner`.
    #[must_use]
    pub fn for_owner(self, owner: impl Into<String>) -> Self {
        let owner = owner.into();
        self.state(move |row, _| row.owner(&owner))
    }

    /// Penalized until `until` milliseconds.
    #[must_use]
    pub fn penalized_until(self, until: i64) -> Self {
        self.state(move |row, _| row.penalized_until(until))
    }
}
