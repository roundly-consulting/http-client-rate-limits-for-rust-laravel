use laravel::db::{Condition, col};
use laravel::model::{Faker, IntoCreate, create, factory, model};
use laravel::time::Timestamp;

/// One recorded request in the [`DatabaseStore`](crate::DatabaseStore), under its window series
/// (`owner`, `{limit key}:{window}`). `RateLimitHit::query()` sees every row;
/// [`RateLimitHit::not_trashed`] is the live-rows filter.
#[model(table = "http_client_rate_limits")]
pub struct RateLimitHit {
    /// The key.
    pub id: i64,
    /// The window series (or `sha256:` + its hash when it is longer than 255 bytes).
    pub owner: String,
    /// The request's timestamp, in milliseconds.
    pub hit_at: i64,
    /// When the row was created.
    pub created_at: Option<Timestamp>,
    /// When it last changed.
    pub updated_at: Option<Timestamp>,
    /// When it was soft-deleted.
    pub deleted_at: Option<Timestamp>,
}

impl RateLimitHit {
    /// The live rows: `deleted_at IS NULL` (the PHP `SoftDeletes` scope).
    pub fn not_trashed() -> Condition {
        col("http_client_rate_limits.deleted_at").is_null()
    }

    /// The soft-deleted rows only.
    pub fn only_trashed() -> Condition {
        col("http_client_rate_limits.deleted_at").is_not_null()
    }

    /// Whether the row was soft-deleted.
    pub fn trashed(&self) -> bool {
        self.deleted_at.is_some()
    }
}

/// Builds hits: `global:second`, now.
#[factory(RateLimitHit)]
pub struct RateLimitHitFactory;

impl RateLimitHitFactory {
    fn definition(_fake: &mut Faker) -> impl IntoCreate<RateLimitHit> {
        create!(RateLimitHit {
            owner: "global:second",
            hit_at: crate::clock::now_ms(),
        })
    }

    /// Under the window series `owner`.
    #[must_use]
    pub fn for_owner(self, owner: impl Into<String>) -> Self {
        let owner = owner.into();
        self.state(move |hit, _| hit.owner(&owner))
    }

    /// At `hit_at` milliseconds.
    #[must_use]
    pub fn at(self, hit_at: i64) -> Self {
        self.state(move |hit, _| hit.hit_at(hit_at))
    }
}
