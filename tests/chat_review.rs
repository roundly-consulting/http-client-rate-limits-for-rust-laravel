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

// F2: the sweep after a committed attempt is best effort, so a failing sweep never turns a
// consumed slot into a refusal.
#[laravel::test(app = common::create)]
async fn a_failing_sweep_keeps_the_attempt_allowed(app: Application) -> laravel::Result<()> {
    let _ = &app;
    if !matches!(db::default_connection()?.driver(), db::Driver::Sqlite) {
        return Ok(());
    }
    let store = DatabaseStore::default();
    assert!(
        store
            .attempt(&[Limit::per_second(5).by("old")], 1_000)
            .await
            .unwrap()
            .allowed
    );
    db::default_connection()?
        .query(db::sqlx::AssertSqlSafe(
            "CREATE TRIGGER no_sweep BEFORE DELETE ON http_client_rate_limits \
             BEGIN SELECT RAISE(ABORT, 'locked'); END"
                .to_owned(),
        ))
        .unprepared()
        .await?;

    let later = 1_000 + http_client_rate_limits_for_rust_laravel::RETENTION_MS + 1;
    let result = store.attempt(&[Limit::per_second(5).by("new")], later).await;
    assert!(result.as_ref().is_ok_and(|result| result.allowed), "{result:?}");
    assert_eq!(store.hits("new:second").await.unwrap(), vec![later]);

    let hit = store.hit("plain", later).await;
    assert!(hit.is_ok(), "{hit:?}");
    assert_eq!(store.hits("plain").await.unwrap(), vec![later]);
    Ok(())
}

/// A deferrer whose wait lets a competing worker take the slot it was waiting for.
#[derive(Debug)]
struct Competing {
    clock: RecordingDeferrer,
    store: Arc<dyn Store>,
}

#[async_trait]
impl Deferrer for Competing {
    fn timestamp(&self) -> i64 {
        self.clock.timestamp()
    }

    async fn defer(&self, delay_ms: i64, key: &str) -> Result<(), RateLimitError> {
        self.clock.defer(delay_ms, key).await?;
        self.store.hit(&format!("{key}:second"), self.clock.timestamp()).await
    }
}

// F4: `retry_after()` is how long until the slot frees, not the whole wait so far.
#[tokio::test]
async fn retry_after_is_the_current_delay_not_the_total_wait() {
    let store: Arc<dyn Store> = Arc::new(InMemoryStore::default());
    store.hit("api:second", 1_000).await.unwrap();
    let limit = RateLimit::new(
        Limit::per_second(1).by("api").max_wait(Duration::from_millis(1_500)),
        Arc::clone(&store),
        Arc::new(Competing {
            clock: RecordingDeferrer::starting_at(1_000),
            store: Arc::clone(&store),
        }),
    );

    let error = limit.handle(async {}).await.unwrap_err();
    assert!(
        matches!(
            error,
            RateLimitError::RateLimitExceeded {
                delay_ms: 2_000,
                max_wait_ms: 1_500,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "Rate limit for [api] would defer for 2000ms, exceeding the max wait of 1500ms."
    );
    assert_eq!(limit.available_in_ms().await.unwrap(), 1_000);
    assert_eq!(error.retry_after(), Some(Duration::from_millis(1_000)));
}
