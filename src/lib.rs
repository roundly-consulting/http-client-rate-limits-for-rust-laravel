//! Rate limits for the outgoing requests of Laravel Rust's HTTP client.
//!
//! Limit a request by name, budget or window, and it waits for its slot instead of tripping the
//! server's limit:
//!
//! ```ignore
//! use http_client_rate_limits_for_rust_laravel::RateLimitRequest;
//! use laravel::http::client;
//!
//! let user = client::get("https://api.github.com/user").token(&token).rate_limit("github").await?;
//! ```
//!
//! Windows slide (a request holds its slot for exactly one window length), several windows
//! combine into one compound limit, a max wait refuses instead of stalling, jitter spreads
//! workers out, and an adaptive limit backs off when a response says so (`Retry-After`,
//! `X-RateLimit-Remaining` + `X-RateLimit-Reset`). Budgets live in process memory, any cache
//! store, Redis (the `redis` feature) or the database, and every store checks and records a
//! request as one atomic step, so workers never both take the last slot.
//!
//! The API comes in three layers that run the same code:
//!
//! - [`rate_limits()`]: the facade stand-in, resolving the [`RateLimitsApi`] contract from the
//!   container (a test can swap in [`RateLimitsFake`]);
//! - [`RateLimitManager`]: the contract's implementation, for dependency injection;
//! - [`actions`]: the use cases themselves.
//!
//! Register [`HttpClientRateLimitsServiceProvider`] in your application:
//!
//! ```ignore
//! Application::configure().with_providers(|providers| {
//!     providers.add(http_client_rate_limits_for_rust_laravel::HttpClientRateLimitsServiceProvider);
//! });
//! ```

use laravel::container::Inject;

pub mod actions;
mod clock;
mod config;
mod contract;
mod data;
mod deferrer;
mod error;
mod events;
mod fake;
mod jitter;
pub mod jobs;
mod limit;
mod manager;
mod models;
mod provider;
mod rate_limit;
mod request;
pub mod retry_after;
mod store;
mod timespan;
pub mod windows;

pub use config::{DeferrerDriver, HttpClientRateLimitsConfig, LimiterProfile, StoreDriver};
pub use contract::RateLimitsApi;
pub use data::AttemptResult;
pub use deferrer::{Deferrer, RecordingDeferrer, ReleaseDeferrer, SleepDeferrer};
pub use error::{BoxedError, RateLimitError};
pub use events::{RateLimitEvent, RateLimitReset, RequestAllowed, RequestDeferred};
pub use fake::RateLimitsFake;
pub use jitter::{FixedRandomizer, RandomRandomizer, Randomizer};
pub use limit::Limit;
pub use manager::RateLimitManager;
pub use models::{RateLimitHit, RateLimitHitFactory, RateLimitOwner, RateLimitOwnerFactory};
pub use provider::HttpClientRateLimitsServiceProvider;
pub use rate_limit::{IntoLimits, RateLimit, Recorder};
pub use request::{LimitSpec, RateLimitRequest, RateLimitedRequest};
#[cfg(feature = "redis")]
pub use store::RedisStore;
#[cfg(feature = "redis")]
#[doc(hidden)]
pub use store::{ATTEMPT_SCRIPT, PENALIZE_SCRIPT};
pub use store::{CacheStore, DatabaseStore, InMemoryStore, RETENTION_MS, Store};
pub use timespan::Timespan;

// Hosts implement `Store` and `Deferrer` (`async_trait`), read `RateLimitError::retry_after()`
// (`RetryAfter`) and call `Timespan::label()` (`Helpers`) without adding the toolkit or the enums
// crate themselves.
pub use enums_for_rust_laravel::Helpers;
pub use package_toolkit_for_rust_laravel::async_trait;
pub use package_toolkit_for_rust_laravel::retry_after::RetryAfter;

/// The crate's API, as registered in the container: the manager, or a fake in tests.
///
/// # Errors
///
/// [`NoApplication`](package_toolkit_for_rust_laravel::app::NoApplication) outside a running
/// application (never a panic), or the container's error when the provider isn't registered.
pub async fn rate_limits() -> laravel::Result<Inject<dyn RateLimitsApi>> {
    package_toolkit_for_rust_laravel::app::resolve::<dyn RateLimitsApi>().await
}
