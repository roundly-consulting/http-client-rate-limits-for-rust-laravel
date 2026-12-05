//! The test application and helpers.

#![allow(dead_code)]

use http_client_rate_limits_for_rust_laravel::{HttpClientRateLimitsServiceProvider, Limit, Timespan};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use std::sync::Arc;

use http_client_rate_limits_for_rust_laravel::{RateLimit, RecordingDeferrer, Store};
use serde_json::{Value, json};
use testing_for_rust_laravel::goldens;

pub const DIR: &str = env!("CARGO_MANIFEST_DIR");

/// The test application with extra environment: SQLite in memory unless the CI leg names
/// another database, the database store's migration on.
pub fn configure_with(envs: &[(&str, &str)]) -> ApplicationBuilder {
    let mut all = vec![
        (
            "DB_CONNECTION".to_owned(),
            std::env::var("DB_CONNECTION").unwrap_or_else(|_| "sqlite".to_owned()),
        ),
        (
            "DATABASE_URL".to_owned(),
            std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite::memory:".to_owned()),
        ),
        ("HTTP_CLIENT_RATE_LIMITS_RUN_MIGRATIONS".to_owned(), "true".to_owned()),
    ];
    all.extend(envs.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())));
    testing_for_rust_laravel::app::configure(DIR, HttpClientRateLimitsServiceProvider)
        .with_envs(all)
        .refresh_database()
}

pub fn create() -> Application {
    configure_with(&[]).create()
}

/// A limit from a golden's spec: `{key, max, per, trim?, max_wait?, jitter?, adaptive?}`.
pub fn limit(spec: &Value) -> Limit {
    let per = Timespan::from_value(spec["per"].as_str().unwrap_or("second")).unwrap();
    let mut limit = Limit::new(u32::try_from(spec["max"].as_u64().unwrap()).unwrap(), per)
        .by(spec["key"].as_str().unwrap())
        .trim(spec["trim"].as_bool().unwrap_or(false))
        .adaptive(spec["adaptive"].as_bool().unwrap_or(false));
    if let Some(wait) = spec["max_wait"].as_u64() {
        limit = limit.max_wait(std::time::Duration::from_millis(wait));
    }
    if let Some(jitter) = spec["jitter"].as_u64() {
        limit = limit.jitter(std::time::Duration::from_millis(jitter));
    }
    limit
}

pub fn limits(specs: &Value) -> Vec<Limit> {
    specs.as_array().unwrap().iter().map(limit).collect()
}

pub fn rate_limit(limits: &[Limit], store: &Arc<dyn Store>, at: i64) -> RateLimit {
    let mut windows = limits.iter().cloned();
    RateLimit::new(
        windows.next().unwrap(),
        Arc::clone(store),
        Arc::new(RecordingDeferrer::starting_at(at)),
    )
    .alongside(windows.collect::<Vec<_>>())
}

pub async fn window_step(step: &Value, store: &Arc<dyn Store>, limits: &[Limit]) -> Value {
    let at = step["at"].as_i64().unwrap_or(0);
    let owner = step["owner"].as_str().unwrap_or("");
    let key = step["key"].as_str().unwrap_or("");
    match step["op"].as_str().unwrap() {
        "attempt" => {
            let result = store.attempt(limits, at).await.unwrap();
            json!({
                "allowed": result.allowed,
                "delay_ms": result.delay_ms,
                "window": result.limit.map(|limit| limit.store_key()),
                "hits_in_window": result.hits_in_window,
            })
        }
        "hit" => {
            store.hit(owner, at).await.unwrap();
            Value::Null
        }
        "penalize" => {
            store
                .penalize_until(key, step["until"].as_i64().unwrap())
                .await
                .unwrap();
            Value::Null
        }
        "penalized_until" => json!(store.penalized_until(key).await.unwrap()),
        "remaining" => json!(rate_limit(limits, store, at).remaining().await.unwrap()),
        "available_in" => json!(rate_limit(limits, store, at).available_in_ms().await.unwrap()),
        "reset" => {
            rate_limit(limits, store, at).reset().await.unwrap();
            Value::Null
        }
        "clear" => {
            store.clear(owner, at).await.unwrap();
            Value::Null
        }
        "hits" => json!(store.hits(owner).await.unwrap()),
        _ => json!(store.hits_since(owner, at).await.unwrap()),
    }
}

/// Runs the `windows.json` golden against stores `fresh` builds, an empty one per scenario.
pub async fn assert_windows_golden(fresh: impl AsyncFn(usize) -> Arc<dyn Store>) {
    let golden = goldens::json(DIR, "contract/windows.json");
    let mut actual = golden.clone();
    for (index, scenario) in actual["scenarios"].as_array_mut().unwrap().iter_mut().enumerate() {
        let limits = limits(&scenario["limits"]);
        let store = fresh(index).await;
        for step in scenario["steps"].as_array_mut().unwrap() {
            step["result"] = window_step(step, &store, &limits).await;
        }
    }
    assert_eq!(actual, golden);
}
