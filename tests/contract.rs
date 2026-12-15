//! The PHP twin's contract fixtures: the sliding windows, the limiter, the backoff readings, the
//! keys, the error messages and the schema.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::{HeaderMap, HeaderName, HeaderValue};
use http_client_rate_limits_for_rust_laravel::{
    DatabaseStore, FixedRandomizer, InMemoryStore, Limit, RETENTION_MS, RateLimit, RateLimitError, RateLimitEvent,
    RecordingDeferrer, Store, Timespan, retry_after, windows,
};
use laravel::testing::prelude::*;
use serde_json::{Value, json};
use testing_for_rust_laravel::goldens;

#[laravel::test(app = common::create)]
async fn the_schema_matches_the_php_twin(app: Application) -> laravel::Result<()> {
    let _ = &app;
    // The golden is the PHP twin's SQLite schema; the PostgreSQL leg checks behaviour only.
    if laravel::db::default_connection()?.driver() != laravel::db::Driver::Sqlite {
        return Ok(());
    }
    testing_for_rust_laravel::schema::assert_matches_golden(
        common::DIR,
        "contract/schema.sqlite.json",
        &["http_client_rate_limits", "http_client_rate_limit_owners"],
    )
    .await
}

#[tokio::test]
async fn the_sliding_windows_match_the_php_twin() {
    common::assert_windows_golden(async |_| Arc::new(InMemoryStore::new()) as Arc<dyn Store>).await;
}

fn event_json(event: &RateLimitEvent) -> Value {
    match event {
        RateLimitEvent::Allowed(event) => json!({
            "event": "request_allowed",
            "key": event.key,
            "hits_in_window": event.hits_in_window,
            "timespan": event.timespan,
        }),
        RateLimitEvent::Deferred(event) => json!({
            "event": "request_deferred",
            "key": event.key,
            "delay_ms": event.delay_ms,
            "hits_in_window": event.hits_in_window,
            "timespan": event.timespan,
        }),
        RateLimitEvent::Reset(event) => json!({"event": "rate_limit_reset", "key": event.key}),
    }
}

#[tokio::test]
async fn the_limiter_matches_the_php_twin() {
    let golden = goldens::json(common::DIR, "contract/limiter.json");
    let mut actual = golden.clone();
    for scenario in actual["scenarios"].as_array_mut().unwrap() {
        let limits = common::limits(&scenario["limits"]);
        let store = Arc::new(InMemoryStore::new());
        let deferrer = Arc::new(RecordingDeferrer::starting_at(scenario["start"].as_i64().unwrap()));
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&events);
        let mut windows = limits.iter().cloned();
        let mut limiter = RateLimit::new(
            windows.next().unwrap(),
            Arc::clone(&store) as Arc<dyn Store>,
            Arc::clone(&deferrer) as _,
        )
        .alongside(windows.collect::<Vec<_>>())
        .recording_to(Arc::new(move |event: &RateLimitEvent| {
            recorded.lock().unwrap().push(event_json(event));
        }));
        if let Some(jitter) = scenario["jitter"].as_i64() {
            limiter = limiter.with_randomizer(Arc::new(FixedRandomizer(jitter)));
        }

        for step in scenario["steps"].as_array_mut().unwrap() {
            let (result, error) = match step["op"].as_str().unwrap() {
                "handle" => match limiter.handle(async { "sent" }).await {
                    Ok(sent) => (json!(sent), Value::Null),
                    Err(RateLimitError::RateLimitExceeded {
                        ref key,
                        delay_ms,
                        max_wait_ms,
                        ..
                    }) => {
                        let message = limiter_error_message(key, delay_ms, max_wait_ms);
                        (
                            Value::Null,
                            json!({"message": message, "key": key, "delay_ms": delay_ms, "max_wait_ms": max_wait_ms}),
                        )
                    }
                    Err(error) => panic!("unexpected error: {error}"),
                },
                "penalize" => {
                    store
                        .penalize_until(step["key"].as_str().unwrap(), step["until"].as_i64().unwrap())
                        .await
                        .unwrap();
                    (Value::Null, Value::Null)
                }
                "remaining" => (json!(limiter.remaining().await.unwrap()), Value::Null),
                "available_in" => (json!(limiter.available_in_ms().await.unwrap()), Value::Null),
                "reset" => {
                    limiter.reset().await.unwrap();
                    (Value::Null, Value::Null)
                }
                _ => {
                    use http_client_rate_limits_for_rust_laravel::Deferrer;
                    deferrer.defer(step["ms"].as_i64().unwrap(), "clock").await.unwrap();
                    (Value::Null, Value::Null)
                }
            };
            step["result"] = result;
            step["error"] = error;
            step["events"] = Value::Array(std::mem::take(&mut *events.lock().unwrap()));
            step["clock"] = json!(http_client_rate_limits_for_rust_laravel::Deferrer::timestamp(
                &*deferrer
            ));
        }
    }
    assert_eq!(actual, golden);
}

fn limiter_error_message(key: &str, delay_ms: i64, max_wait_ms: i64) -> String {
    RateLimitError::RateLimitExceeded {
        key: key.to_owned(),
        delay_ms,
        max_wait_ms,
        retry_in_ms: 0,
    }
    .to_string()
}

fn header_map(headers: &Value) -> HeaderMap {
    let mut map = HeaderMap::new();
    if let Some(headers) = headers.as_object() {
        for (name, value) in headers {
            map.append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value.as_str().unwrap()).unwrap(),
            );
        }
    }
    map
}

#[tokio::test]
async fn the_backoff_readings_match_the_php_twin() {
    let golden = goldens::json(common::DIR, "contract/backoff.json");
    let now_ms = golden["now_ms"].as_i64().unwrap();
    assert_eq!(golden["max_seconds"], json!(retry_after::MAX_SECONDS));

    let mut actual = golden.clone();
    for vector in actual["retry_after"].as_array_mut().unwrap() {
        let mut headers = HeaderMap::new();
        if let Some(header) = vector["header"].as_str() {
            headers.insert("retry-after", HeaderValue::from_str(header).unwrap());
        }
        vector["seconds"] = json!(retry_after::seconds(&headers, now_ms));
    }
    for vector in actual["adaptive"].as_array_mut().unwrap() {
        let store = Arc::new(InMemoryStore::new());
        let limit = http_client_rate_limits_for_rust_laravel::Limit::per_minute(100)
            .by("adapt")
            .adaptive(true);
        let rate_limit = RateLimit::new(
            limit,
            Arc::clone(&store) as Arc<dyn Store>,
            Arc::new(RecordingDeferrer::starting_at(now_ms)),
        );
        rate_limit.handle(async {}).await.unwrap();
        rate_limit.adapt(&header_map(&vector["headers"])).await.unwrap();
        let until = store.penalized_until("adapt").await.unwrap();
        vector["penalty_ms"] = json!(until.map(|until| until - now_ms));
    }
    assert_eq!(actual, golden);
}

#[test]
fn the_keys_match_the_php_twin() {
    let golden = goldens::json(common::DIR, "contract/keys.json");
    for vector in golden["database_owner_columns"].as_array().unwrap() {
        assert_eq!(
            DatabaseStore::column(vector["owner"].as_str().unwrap()),
            vector["column"].as_str().unwrap(),
            "{vector}"
        );
    }
    let cache = http_client_rate_limits_for_rust_laravel::CacheStore::default();
    assert_eq!(cache.key("github:minute"), golden["cache"]["key"].as_str().unwrap());
    assert_eq!(
        cache.penalty_key("github"),
        golden["cache"]["penalty_key"].as_str().unwrap()
    );
    assert_eq!(
        format!("{}:lock", cache.key("github:minute")),
        golden["cache"]["lock"].as_str().unwrap()
    );
    assert_eq!(golden["retention_ms"], json!(RETENTION_MS));

    // Both twins take locks in the same (byte) order, numeric-looking keys included.
    let limits: Vec<Limit> = golden["sorted"]["keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|key| Limit::per_second(1).by(key.as_str().unwrap()))
        .collect();
    assert_eq!(json!(windows::owner_keys(&limits)), golden["sorted"]["owner_keys"]);
    assert_eq!(json!(windows::store_keys(&limits)), golden["sorted"]["store_keys"]);
}

#[test]
fn the_error_messages_match_the_php_twin() {
    let golden = goldens::json(common::DIR, "contract/errors.json");
    let message = |key: &str| golden[key].as_str().unwrap().to_owned();
    assert_eq!(
        RateLimitError::InvalidLimit { max_attempts: 0 }.to_string(),
        message("invalid_limit")
    );
    assert_eq!(
        RateLimitError::InvalidLimit { max_attempts: -3 }.to_string(),
        message("invalid_limit_negative")
    );
    assert_eq!(
        Timespan::from_value("week").unwrap_err().to_string(),
        message("invalid_timespan")
    );
    assert_eq!(
        RateLimitError::UnknownProfile { name: "github".into() }.to_string(),
        message("unknown_profile")
    );
    assert_eq!(limiter_error_message("api", 1200, 500), message("rate_limit_exceeded"));
    assert_eq!(
        RateLimitError::JobReleased {
            delay_seconds: 3,
            key: "api".into()
        }
        .to_string(),
        message("job_released")
    );
    let _ = Duration::ZERO;
}

#[cfg(feature = "redis")]
#[test]
fn the_redis_calls_match_the_php_twin() {
    use http_client_rate_limits_for_rust_laravel::{ATTEMPT_SCRIPT, Limit, PENALIZE_SCRIPT, RedisStore};

    let golden = goldens::json(common::DIR, "contract/redis.json");
    assert_eq!(ATTEMPT_SCRIPT, golden["attempt_script"].as_str().unwrap());
    assert_eq!(PENALIZE_SCRIPT, golden["penalize_script"].as_str().unwrap());

    let limits = [
        Limit::per_second(5).by("acct-1").trim(true),
        Limit::per_minute(100).by("acct-1"),
        Limit::per_hour(1000).by("global"),
    ];
    let (keys, arguments) = RedisStore::attempt_call(
        &limits,
        1_790_000_000_123,
        "1790000000123:{12 random letters and digits}".to_owned(),
    );
    assert_eq!(json!({"keys": keys, "arguments": arguments}), golden["attempt"]);

    let (keys, arguments) = RedisStore::penalize_call("acct-1", 1_790_000_030_000);
    assert_eq!(json!({"keys": keys, "arguments": arguments}), golden["penalize"]);

    for vector in golden["keys"].as_array().unwrap() {
        assert_eq!(
            RedisStore::key(vector["owner"].as_str().unwrap()),
            vector["key"].as_str().unwrap(),
            "{vector}"
        );
    }
    assert_eq!(
        RedisStore::penalty_key("acct-1"),
        golden["penalty_key"].as_str().unwrap()
    );
}
