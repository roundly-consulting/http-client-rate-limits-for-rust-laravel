//! The Redis store, against a real Redis (`REDIS_URL`; skipped when it isn't set).

#![cfg(feature = "redis")]

mod common;

use std::sync::Arc;

use futures_util::future::join_all;
use http_client_rate_limits_for_rust_laravel::{Limit, RateLimitError, RedisStore, Store};
use laravel::redis;
use laravel::testing::prelude::*;

fn available() -> bool {
    std::env::var("REDIS_URL").is_ok_and(|url| !url.is_empty())
}

async fn flush() {
    let () = redis::connection("default").unwrap().command("FLUSHDB").await.unwrap();
}

#[laravel::test(app = common::create)]
async fn the_redis_store_keeps_the_windows_atomically(app: Application) -> laravel::Result<()> {
    let _ = &app;
    if !available() {
        return Ok(());
    }
    common::assert_windows_golden(async |_| {
        flush().await;
        Arc::new(RedisStore::default()) as Arc<dyn Store>
    })
    .await;

    flush().await;
    let store: Arc<dyn Store> = Arc::new(RedisStore::new("default"));
    let limits = [Limit::per_minute(7).by("race"), Limit::per_hour(100).by("race")];
    let attempts = join_all((0..40).map(|_| {
        let store = Arc::clone(&store);
        let limits = limits.clone();
        async move { store.attempt(&limits, 1_000_000).await.unwrap().allowed }
    }))
    .await;
    assert_eq!(attempts.iter().filter(|allowed| **allowed).count(), 7);
    assert_eq!(store.hits("race:minute").await.unwrap(), vec![1_000_000; 7]);

    // The PHP twin's keys: a sorted set per window, the penalty under the hash tag.
    let members: Vec<String> = redis::connection("default")?
        .command("ZRANGE")
        .arg("http-client-rate-limits:{race}:minute")
        .arg(0)
        .arg(-1)
        .await?;
    assert_eq!(members.len(), 7);
    assert!(members.iter().all(|member| member.len() == "1000000:".len() + 12));
    store.penalize_until("race", 9_000).await.unwrap();
    store.penalize_until("race", 4_000).await.unwrap();
    assert_eq!(
        redis::get("http-client-rate-limits:{race}:penalty").await?,
        Some("9000".to_owned())
    );
    assert_eq!(store.penalized_until("race").await.unwrap(), Some(9_000));
    let ttl: i64 = redis::connection("default")?
        .command("TTL")
        .arg("http-client-rate-limits:{race}:penalty")
        .await?;
    assert!(ttl > 89_000);

    store.hit("plain", 5).await.unwrap();
    store.clear("plain", 5).await.unwrap();
    assert_eq!(store.hits("plain").await.unwrap(), Vec::<i64>::new());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_unknown_redis_connection_fails_closed(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let error = RedisStore::new("nowhere")
        .attempt(&[Limit::per_second(1)], 1)
        .await
        .unwrap_err();
    assert!(matches!(error, RateLimitError::Store(_)), "{error:?}");
    Ok(())
}

#[tokio::test]
async fn the_redis_store_needs_a_running_application() {
    let error = RedisStore::default().hits("a").await.unwrap_err();
    assert!(matches!(error, RateLimitError::Store(_)), "{error:?}");
}
