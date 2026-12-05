//! Rate-limited requests on Laravel Rust's HTTP client: waiting, refusing, adapting, events.

mod common;

use std::sync::Arc;
use std::time::Duration;

use http_client_rate_limits_for_rust_laravel::{
    HttpClientRateLimitsConfig, InMemoryStore, Limit, LimiterProfile, RateLimit, RateLimitError, RateLimitRequest,
    RateLimitsFake, RecordingDeferrer, RequestAllowed, RequestDeferred, Store, Timespan, rate_limits,
};
use laravel::event;
use laravel::http::client;
use laravel::testing::prelude::*;
use package_toolkit_for_rust_laravel::retry_after::RetryAfter;

fn with_profiles() -> Application {
    common::configure_with(&[])
        .with_config(|config, _| {
            let section = config.section_mut::<HttpClientRateLimitsConfig>();
            section
                .limiters
                .insert("github".into(), LimiterProfile::new(2, Timespan::Minute).adaptive(true));
            section
                .limiters
                .insert("search".into(), LimiterProfile::new(1, Timespan::Second).by("github"));
        })
        .create()
}

#[laravel::test(app = with_profiles)]
async fn requests_wait_for_their_slot(app: Application) -> laravel::Result<()> {
    app.freeze_time();
    let fake = RateLimitsFake::install(&app);
    let http = client::fake();

    for _ in 0..3 {
        client::get("https://api.example.com/a").rate_limit(2).await?;
    }
    http.assert_sent_count(3);
    fake.assert_allowed(Some("global")).assert_deferred(Some("global"));
    assert_eq!((fake.allowed_count(), fake.deferred_count()), (3, 1));
    // The third request waited a whole minute (simulated by the recording deferrer).
    assert_eq!(fake.recording_deferrer().defers(), vec![60_000]);
    Ok(())
}

#[laravel::test(app = with_profiles)]
async fn profiles_and_compound_limits_resolve(app: Application) -> laravel::Result<()> {
    let fake = RateLimitsFake::install(&app);
    let _http = client::fake();

    client::get("https://api.github.com/a").rate_limit("github").await?;
    client::get("https://api.github.com/b").rate_limit("search").await?;
    fake.assert_allowed(Some("github"));
    // Both profiles keyed `github`, windows of different lengths: one hit each.
    let store = fake.memory_store();
    assert_eq!(store.hits("github:minute").await.unwrap().len(), 1);
    assert_eq!(store.hits("github:second").await.unwrap().len(), 1);

    let error = client::get("https://api.github.com/c")
        .rate_limit("nope")
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "No limiter profile named [nope] is defined in [http-client-rate-limits.limiters]."
    );

    client::get("https://x.test/")
        .rate_limit(vec![Limit::per_second(5).by("x"), Limit::per_hour(9).by("x")])
        .await?;
    assert_eq!(store.hits("x:hour").await.unwrap().len(), 1);
    let empty: Vec<Limit> = Vec::new();
    let error = client::get("https://x.test/").rate_limit(empty).await.unwrap_err();
    assert!(matches!(error, RateLimitError::EmptyLimits));
    Ok(())
}

#[laravel::test(app = with_profiles)]
async fn rate_limit_by_rekeys_a_copy(app: Application) -> laravel::Result<()> {
    let fake = RateLimitsFake::install(&app);
    let _http = client::fake();
    let shared = rate_limits().await?.per_minute(5).alongside(Limit::per_hour(50));

    client::get("https://x.test/")
        .rate_limit_by(&shared, "tenant-1")
        .await?;
    assert_eq!(shared.key(), "global");
    let store = fake.memory_store();
    assert_eq!(store.hits("tenant-1:minute").await.unwrap().len(), 1);
    assert_eq!(store.hits("tenant-1:hour").await.unwrap().len(), 1);
    assert_eq!(store.hits("global:minute").await.unwrap(), Vec::<i64>::new());
    Ok(())
}

#[laravel::test(app = with_profiles)]
async fn a_max_wait_refuses_before_sending(app: Application) -> laravel::Result<()> {
    app.freeze_time();
    let _fake = RateLimitsFake::install(&app);
    let http = client::fake();
    let limit = rate_limits()
        .await?
        .per_minute(1)
        .by("slow")
        .max_wait(Duration::from_millis(500));

    limit.send(client::get("https://x.test/1")).await?;
    let error = limit.send(client::get("https://x.test/2")).await.unwrap_err();
    assert!(
        matches!(error, RateLimitError::RateLimitExceeded { max_wait_ms: 500, .. }),
        "{error:?}"
    );
    assert_eq!(error.retry_after(), Some(Duration::from_secs(60)));
    assert_eq!(laravel::Error::from(error).status(), 429);
    http.assert_sent_count(1);
    Ok(())
}

#[laravel::test(app = with_profiles)]
async fn a_zero_budget_never_sends(app: Application) -> laravel::Result<()> {
    let _fake = RateLimitsFake::install(&app);
    let http = client::fake();
    let error = client::get("https://x.test/").rate_limit(0).await.unwrap_err();
    assert!(matches!(error, RateLimitError::InvalidLimit { max_attempts: 0 }));
    let zero = rate_limits().await?.per_second(0);
    assert!(zero.remaining().await.is_err() && zero.available_in().await.is_err());
    http.assert_nothing_sent();
    Ok(())
}

#[laravel::test(app = with_profiles)]
async fn an_adaptive_limit_obeys_retry_after(app: Application) -> laravel::Result<()> {
    app.freeze_time();
    let fake = RateLimitsFake::install(&app);
    let http = client::fake().with(
        "api.github.com/*",
        client::sequence()
            .push(client::response().status(429).header("Retry-After", "30"))
            .push(200)
            .push(client::response().status(429).header("Retry-After", "5"))
            .when_empty(200),
    );

    client::get("https://api.github.com/1").rate_limit("github").await?;
    let penalty = fake.memory_store().penalized_until("github").await.unwrap().unwrap();
    let now = laravel::now().timestamp().as_millisecond();
    assert_eq!(penalty - now, 30_000);

    client::get("https://api.github.com/2").rate_limit("github").await?;
    fake.assert_deferred(Some("github"));
    assert_eq!(fake.recording_deferrer().defers(), vec![30_000]);

    // A status error carries the response, so it adapts as well.
    let error = client::get("https://api.github.com/3")
        .ensure_successful()
        .rate_limit("github")
        .await
        .unwrap_err();
    assert!(matches!(error, RateLimitError::Http(_)));
    http.assert_sent_count(3);
    Ok(())
}

#[laravel::test(app = with_profiles)]
async fn streams_adapt_too(app: Application) -> laravel::Result<()> {
    let fake = RateLimitsFake::install(&app);
    let _http = client::fake().with(
        "*",
        client::response()
            .status(200)
            .header("X-RateLimit-Remaining", "0")
            .header("X-RateLimit-Reset", "12"),
    );
    let response = client::get("https://api.github.com/s")
        .rate_limit("github")
        .stream()
        .await?;
    assert_eq!(response.status(), 200);
    assert!(fake.memory_store().penalized_until("github").await.unwrap().is_some());

    // A limit that isn't adaptive ignores the headers.
    let plain = rate_limits().await?.per_minute(9).by("plain");
    plain.send(client::get("https://x.test/")).await?;
    assert_eq!(fake.memory_store().penalized_until("plain").await.unwrap(), None);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn events_are_dispatched_when_enabled(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let events = event::fake();
    let _http = client::fake();
    let limit = rate_limits()
        .await?
        .per_second(1)
        .by("evt")
        .with_deferrer(Arc::new(RecordingDeferrer::new()));
    limit.send(client::get("https://x.test/1")).await?;
    limit.send(client::get("https://x.test/2")).await?;
    limit.reset().await?;
    events.assert_dispatched_times::<RequestAllowed>(2);
    events.assert_dispatched_where::<RequestDeferred>(|event| event.key == "evt" && event.hits_in_window == 1);
    events.assert_dispatched::<http_client_rate_limits_for_rust_laravel::RateLimitReset>();
    Ok(())
}

fn events_off() -> Application {
    common::configure_with(&[("HTTP_CLIENT_RATE_LIMITS_EVENTS_ENABLED", "false")]).create()
}

#[laravel::test(app = events_off)]
async fn events_can_be_turned_off(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let events = event::fake();
    let _http = client::fake();
    rate_limits()
        .await?
        .per_second(5)
        .send(client::get("https://x.test/"))
        .await?;
    events.assert_nothing_dispatched();
    Ok(())
}

fn database_store() -> Application {
    common::configure_with(&[("HTTP_CLIENT_RATE_LIMITS_STORE", "database")]).create()
}

#[laravel::test(app = database_store)]
async fn a_failing_store_sends_nothing(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let http = client::fake();
    laravel::db::default_connection()?
        .schema()
        .drop("http_client_rate_limit_owners")
        .await?;
    let error = client::get("https://x.test/").rate_limit(5).await.unwrap_err();
    assert!(matches!(error, RateLimitError::Store(_)), "{error:?}");
    http.assert_nothing_sent();
    Ok(())
}

#[laravel::test(app = database_store)]
async fn the_configured_store_is_shared(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let _http = client::fake();
    let api = rate_limits().await?;
    assert!(format!("{:?}", api.store()).contains("DatabaseStore"));
    api.per_minute(5)
        .by("shared")
        .send(client::get("https://x.test/"))
        .await?;
    api.per_minute(5)
        .by("shared")
        .send(client::get("https://x.test/"))
        .await?;
    assert_eq!(api.per_minute(5).by("shared").remaining().await?, 3);
    Ok(())
}

#[tokio::test]
async fn a_rate_limited_request_needs_an_application() {
    let error = client::get("https://x.test/").rate_limit(5).await.unwrap_err();
    assert!(matches!(error, RateLimitError::Unavailable(_)), "{error:?}");
}

#[test]
fn debug_output_never_shows_credentials() {
    let request = client::get("https://x.test/?api_key=query-secret")
        .token("bearer-secret")
        .header("X-Api-Key", "header-secret")
        .rate_limit("github");
    let debug = format!("{request:?}");
    for secret in ["query-secret", "bearer-secret", "header-secret"] {
        assert!(!debug.contains(secret), "{debug}");
    }
}

#[tokio::test]
async fn a_rate_limit_works_without_an_application() {
    let store: Arc<dyn Store> = Arc::new(InMemoryStore::new());
    let deferrer = Arc::new(RecordingDeferrer::starting_at(1_000));
    let limit = RateLimit::new(Limit::per_second(1).by("bare"), store, deferrer.clone());
    assert_eq!(limit.handle(async { 1 }).await.unwrap(), 1);
    assert_eq!(limit.handle(async { 2 }).await.unwrap(), 2);
    assert_eq!(deferrer.defers(), vec![1_000]);
    assert!(limit.too_many_attempts().await.unwrap());
    assert_eq!(limit.available_in().await.unwrap(), Duration::from_secs(1));
}

#[tokio::test]
async fn outside_an_application_the_api_is_an_error_not_a_panic() {
    let error = http_client_rate_limits_for_rust_laravel::rate_limits()
        .await
        .err()
        .unwrap_or_else(|| panic!("resolved"));
    assert!(
        error.to_string().contains("needs a running Laravel Rust application"),
        "{error}"
    );
}
