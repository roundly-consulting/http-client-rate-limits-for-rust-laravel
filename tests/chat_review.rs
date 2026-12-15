//! Fixes from the claude.ai chat review (2026-12-15).

mod common;

use std::sync::Arc;
use std::time::Duration;

use http_client_rate_limits_for_rust_laravel::{
    AttemptResult, DatabaseStore, Deferrer, InMemoryStore, Limit, RateLimit, RateLimitError, RecordingDeferrer, Store,
};
use laravel::db;
use laravel::http::client;
use laravel::testing::prelude::*;
use package_toolkit_for_rust_laravel::async_trait;
use package_toolkit_for_rust_laravel::retry_after::RetryAfter;

/// An in-memory store whose penalty write fails.
#[derive(Debug, Default)]
struct PenaltyFails(InMemoryStore);

#[async_trait]
impl Store for PenaltyFails {
    async fn attempt(&self, limits: &[Limit], timestamp: i64) -> Result<AttemptResult, RateLimitError> {
        self.0.attempt(limits, timestamp).await
    }
    async fn hit(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        self.0.hit(owner, timestamp).await
    }
    async fn hits(&self, owner: &str) -> Result<Vec<i64>, RateLimitError> {
        self.0.hits(owner).await
    }
    async fn hits_since(&self, owner: &str, timestamp: i64) -> Result<Vec<i64>, RateLimitError> {
        self.0.hits_since(owner, timestamp).await
    }
    async fn clear(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        self.0.clear(owner, timestamp).await
    }
    async fn penalize_until(&self, _owner: &str, _timestamp: i64) -> Result<(), RateLimitError> {
        Err(RateLimitError::Store(Box::new(std::io::Error::other("store down"))))
    }
    async fn penalized_until(&self, owner: &str) -> Result<Option<i64>, RateLimitError> {
        self.0.penalized_until(owner).await
    }
}

fn adaptive_over_failing_penalty() -> RateLimit {
    RateLimit::new(
        Limit::per_minute(5).by("api").adaptive(true),
        Arc::new(PenaltyFails::default()),
        Arc::new(RecordingDeferrer::starting_at(1_000)),
    )
}

// F1: a sent request's response is never replaced by a failure to record the server's backoff.
#[laravel::test(app = common::create)]
async fn a_failed_backoff_write_keeps_the_response(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let http = client::fake().with(
        "*",
        client::response()
            .status(201)
            .header("X-RateLimit-Remaining", "0")
            .header("X-RateLimit-Reset", "30"),
    );
    let limit = adaptive_over_failing_penalty();

    let response = limit.send(client::post("https://api.test/orders")).await;
    assert!(response.is_ok_and(|response| response.status() == 201));
    let streamed = limit.stream(client::post("https://api.test/orders")).await;
    assert!(streamed.is_ok(), "{streamed:?}");
    http.assert_sent_count(2);
    Ok(())
}

// F1: a status error keeps its HTTP error when the backoff can't be recorded.
#[laravel::test(app = common::create)]
async fn a_failed_backoff_write_keeps_the_http_error(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let _http = client::fake().with("*", client::response().status(429).header("Retry-After", "30"));
    let limit = adaptive_over_failing_penalty();

    let error = limit
        .send(client::post("https://api.test/orders").ensure_successful())
        .await
        .unwrap_err();
    assert!(matches!(error, RateLimitError::Http(_)), "{error:?}");
    let error = limit
        .stream(client::post("https://api.test/orders").ensure_successful())
        .await
        .unwrap_err();
    assert!(matches!(error, RateLimitError::Http(_)), "{error:?}");
    Ok(())
}
