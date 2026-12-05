//! The manager, the fake, the settings and the job middleware.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::HeaderMap;
use http_client_rate_limits_for_rust_laravel::jobs::handles_rate_limit_release;
use http_client_rate_limits_for_rust_laravel::{
    CacheStore, Deferrer, DeferrerDriver, HttpClientRateLimitsConfig, HttpClientRateLimitsServiceProvider,
    InMemoryStore, Limit, LimitSpec, LimiterProfile, RateLimitError, RateLimitEvent, RateLimitManager, RateLimitsFake,
    RecordingDeferrer, ReleaseDeferrer, Store, StoreDriver, Timespan, rate_limits,
};
use laravel::queue::{IntoMiddleware, Queueable, job};
use laravel::testing::prelude::*;
use package_toolkit_for_rust_laravel::retry_after::RetryAfter;

#[derive(Debug, Queueable)]
struct CallApi {
    calls: u32,
}

#[job(name = "tests.call-api")]
impl CallApi {
    #[allow(clippy::unused_self)]
    fn middleware(&self) -> impl IntoMiddleware {
        handles_rate_limit_release
    }

    async fn handle(self) -> laravel::Result<()> {
        let limit = rate_limits().await?.releasing_job().per_minute(1).by("job");
        for _ in 0..self.calls {
            limit.handle(async {}).await?;
        }
        Ok(())
    }
}

#[derive(Debug, Queueable)]
struct CallApiUnguarded;

#[job(name = "tests.call-api-unguarded")]
impl CallApiUnguarded {
    async fn handle(self) -> laravel::Result<()> {
        let limit = rate_limits().await?.releasing_job().per_minute(1).by("unguarded");
        limit.handle(async {}).await?;
        limit.handle(async {}).await?;
        Ok(())
    }
}

#[laravel::test(app = common::create)]
async fn a_limited_job_is_released_instead_of_waiting(app: Application) -> laravel::Result<()> {
    app.freeze_time();
    app.job(CallApi { calls: 1 }).await.assert_succeeded();
    app.job(CallApi { calls: 1 }).await.assert_released_after(60.seconds());
    app.job(CallApiUnguarded).await.assert_failed_with::<RateLimitError>();
    Ok(())
}

#[tokio::test]
async fn a_release_deferrer_releases_once() {
    let deferrer = ReleaseDeferrer::new();
    assert_eq!(deferrer.released_seconds(), None);
    let error = deferrer.defer(2_001, "api").await.unwrap_err();
    assert!(matches!(error, RateLimitError::JobReleased { delay_seconds: 3, ref key } if key == "api"));
    let error = deferrer.defer(60_000, "api").await.unwrap_err();
    assert!(matches!(error, RateLimitError::JobReleased { delay_seconds: 3, .. }));
    assert_eq!(deferrer.released_seconds(), Some(3));
    assert_eq!(error.retry_after(), Some(Duration::from_secs(3)));
}

#[laravel::test(app = common::create)]
async fn the_manager_builds_every_shape(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let api = rate_limits().await?;
    assert_eq!(api.per_second(1).timespan(), Timespan::Second);
    assert_eq!(api.per_minute(1).timespan(), Timespan::Minute);
    assert_eq!(api.per_hour(1).timespan(), Timespan::Hour);
    assert_eq!(api.per_day(3).max_attempts(), 3);
    assert_eq!(api.make(Limit::per_hour(4).by("made")).key(), "made");
    let compound = api.compound(vec![Limit::per_second(2), Limit::per_day(9)])?;
    assert_eq!(compound.limits().len(), 2);
    assert!(matches!(api.compound(Vec::new()), Err(RateLimitError::EmptyLimits)));
    assert!(matches!(
        api.profile("none"),
        Err(RateLimitError::UnknownProfile { .. })
    ));
    let resolved = api.resolve(
        LimitSpec::from([LimitSpec::from(3), LimitSpec::from(Limit::per_day(5))]),
        Some("k".into()),
    )?;
    assert_eq!(
        resolved.limits().iter().map(Limit::store_key).collect::<Vec<_>>(),
        ["k:minute", "k:day"]
    );

    let mut headers = HeaderMap::new();
    headers.insert("retry-after", "7".parse().unwrap());
    assert_eq!(api.retry_after(&headers), Some(Duration::from_secs(7)));
    assert_eq!(api.retry_after(&HeaderMap::new()), None);

    // The configured store is built once and shared, also by the `using_*` copies' builds.
    assert!(Arc::ptr_eq(&api.store(), &api.store()));
    let deferrer = format!("{:?}", api.deferrer());
    assert!(deferrer.contains("SleepDeferrer"), "{deferrer}");

    let own: Arc<dyn Store> = Arc::new(InMemoryStore::new());
    let over_own = api.using_store(Arc::clone(&own));
    over_own.per_second(5).by("own").handle(async {}).await?;
    assert_eq!(own.hits("own:second").await.unwrap().len(), 1);

    let recording = Arc::new(RecordingDeferrer::new());
    let waiting = api.using_deferrer(recording.clone());
    let limit = waiting.per_second(1).by("waits");
    limit.handle(async {}).await?;
    limit.handle(async {}).await?;
    assert_eq!(recording.defer_count(), 1);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    api.recording_to(Arc::new(move |event: &RateLimitEvent| {
        sink.lock().unwrap().push(event.clone());
    }))
    .per_second(5)
    .by("rec")
    .handle(async {})
    .await?;
    assert!(matches!(seen.lock().unwrap().as_slice(), [RateLimitEvent::Allowed(event)] if event.key == "rec"));

    let manager = RateLimitManager::new().with_store(Arc::clone(&own));
    assert!(format!("{manager:?}").contains("InMemoryStore"));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_fake_records_and_asserts(app: Application) -> laravel::Result<()> {
    app.freeze_time();
    let fake = RateLimitsFake::install(&app);
    fake.assert_nothing_allowed()
        .assert_nothing_deferred()
        .assert_nothing_reset();

    let api = rate_limits().await?;
    let limit = api.per_second(1).by("fk");
    limit.handle(async {}).await?;
    limit.handle(async {}).await?;
    limit.reset().await?;
    fake.assert_allowed(None)
        .assert_allowed(Some("fk"))
        .assert_deferred(None)
        .assert_deferred(Some("fk"))
        .assert_reset(None)
        .assert_reset(Some("fk"));
    assert_eq!(
        (fake.allowed_count(), fake.deferred_count(), fake.resets().len()),
        (2, 1, 1)
    );
    assert_eq!(fake.deferred()[0].delay_ms, 1_000);
    assert_eq!(fake.allowed()[1].hits_in_window, 1);

    // Its copies keep recording, over their own store or deferrer.
    let own: Arc<dyn Store> = Arc::new(InMemoryStore::new());
    api.using_store(Arc::clone(&own))
        .per_second(1)
        .by("copy")
        .handle(async {})
        .await?;
    fake.assert_allowed(Some("copy"));
    assert_eq!(own.hits("copy:second").await.unwrap().len(), 1);
    let released = api.releasing_job().per_second(1).by("fk2");
    released.handle(async {}).await?;
    assert!(matches!(
        released.handle(async {}).await,
        Err(RateLimitError::JobReleased { .. })
    ));
    let extra = Arc::new(Mutex::new(0));
    let count = Arc::clone(&extra);
    api.recording_to(Arc::new(move |_| *count.lock().unwrap() += 1))
        .per_second(5)
        .handle(async {})
        .await?;
    assert_eq!(*extra.lock().unwrap(), 1);
    assert!(api.retry_after(&HeaderMap::new()).is_none());
    assert!(format!("{:?}", api.store()).contains("InMemoryStore"));
    assert!(format!("{:?}", api.deferrer()).contains("RecordingDeferrer"));
    assert!(api.profile("nope").is_err());
    assert!(api.compound(vec![Limit::per_day(1)]).is_ok());
    assert!(api.resolve(LimitSpec::from(4), None).is_ok());
    assert_eq!(api.per_minute(1).timespan(), Timespan::Minute);
    assert_eq!(api.per_hour(1).timespan(), Timespan::Hour);
    assert_eq!(api.per_day(1).timespan(), Timespan::Day);
    assert_eq!(api.make(Limit::per_day(1)).timespan(), Timespan::Day);
    Ok(())
}

#[test]
#[should_panic(expected = "Expected a request for [x] to be deferred, but it was not.")]
fn the_fake_names_a_missing_deferral() {
    RateLimitsFake::new().assert_deferred(Some("x"));
}

#[test]
#[should_panic(expected = "Expected a request to be allowed, but none were.")]
fn the_fake_names_a_missing_allowance() {
    RateLimitsFake::new().assert_allowed(None);
}

#[test]
#[should_panic(expected = "Expected the rate limit [x] to be reset, but it was not.")]
fn the_fake_names_a_missing_reset() {
    RateLimitsFake::default().assert_reset(Some("x"));
}

fn with_settings() -> Application {
    common::configure_with(&[
        (
            "HTTP_CLIENT_RATE_LIMITS_STORE",
            r"RoundlyConsulting\HttpClientRateLimits\Store\CacheStore",
        ),
        ("HTTP_CLIENT_RATE_LIMITS_DEFERRER", "recording"),
        ("HTTP_CLIENT_RATE_LIMITS_CACHE_PREFIX", ""),
        ("HTTP_CLIENT_RATE_LIMITS_CACHE_STORE", "memory"),
    ])
    .create()
}

#[laravel::test(app = with_settings)]
async fn the_settings_read_like_php(app: Application) -> laravel::Result<()> {
    let config = app.config().section::<HttpClientRateLimitsConfig>().clone();
    assert_eq!(config.store, StoreDriver::Cache);
    assert_eq!(config.deferrer, DeferrerDriver::Recording);
    assert_eq!(config.cache_prefix, "http-client-rate-limits");
    assert_eq!(config.cache_store.as_deref(), Some("memory"));
    assert_eq!(config.redis_connection, "default");
    assert!(config.events_enabled && config.database_connection.is_none());
    let api = rate_limits().await?;
    assert!(format!("{:?}", api.store()).contains("CacheStore"));
    assert!(format!("{:?}", api.deferrer()).contains("RecordingDeferrer"));
    Ok(())
}

#[test]
fn store_and_deferrer_names_parse() {
    for (name, driver) in [
        ("memory", StoreDriver::Memory),
        ("Cache", StoreDriver::Cache),
        ("redis", StoreDriver::Redis),
        (
            r"\RoundlyConsulting\HttpClientRateLimits\Store\DatabaseStore",
            StoreDriver::Database,
        ),
        ("InMemoryStore", StoreDriver::Memory),
    ] {
        assert_eq!(name.parse::<StoreDriver>().unwrap(), driver);
        assert_eq!(driver.to_string(), driver.as_str());
    }
    assert!("files".parse::<StoreDriver>().is_err());
    assert_eq!(
        r"RoundlyConsulting\HttpClientRateLimits\Deferrer\SleepDeferrer"
            .parse::<DeferrerDriver>()
            .unwrap(),
        DeferrerDriver::Sleep
    );
    assert_eq!("recording".parse::<DeferrerDriver>().unwrap().to_string(), "recording");
    assert!("release".parse::<DeferrerDriver>().is_err());
    // Outside an application the settings are the defaults, never a panic.
    let config = HttpClientRateLimitsConfig::current();
    assert_eq!(
        (config.store, config.deferrer),
        (StoreDriver::Memory, DeferrerDriver::Sleep)
    );
    assert!(!config.run_migrations);
}

#[test]
#[should_panic(expected = "HTTP_CLIENT_RATE_LIMITS_STORE")]
fn an_unknown_store_stops_the_app() {
    let _ = common::configure_with(&[("HTTP_CLIENT_RATE_LIMITS_STORE", "files")]).create();
}

#[laravel::test]
async fn the_test_application_boots() {
    common::configure_with(&[])
        .create()
        .boot()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[cfg(not(feature = "redis"))]
#[laravel::test]
async fn the_redis_store_needs_its_feature() {
    let booted = common::configure_with(&[("HTTP_CLIENT_RATE_LIMITS_STORE", "redis")])
        .create()
        .boot()
        .await;
    assert!(booted.unwrap_err().to_string().contains("needs the `redis` feature"));
}

#[laravel::test]
async fn a_zero_profile_stops_the_boot() {
    let booted = common::configure_with(&[])
        .with_config(|config, _| {
            config
                .section_mut::<HttpClientRateLimitsConfig>()
                .limiters
                .insert("broken".into(), LimiterProfile::new(0, Timespan::Second));
        })
        .create()
        .boot()
        .await;
    assert!(booted.unwrap_err().to_string().contains("at least 1 attempt"));
}

#[laravel::test]
async fn an_unnamed_profile_stops_the_boot() {
    let booted = common::configure_with(&[])
        .with_config(|config, _| {
            config
                .section_mut::<HttpClientRateLimitsConfig>()
                .limiters
                .insert(String::new(), LimiterProfile::new(1, Timespan::Second));
        })
        .create()
        .boot()
        .await;
    assert!(booted.is_err());
}

#[test]
fn profiles_build_their_limit() {
    let profile = LimiterProfile::new(5, Timespan::Day)
        .by("shared")
        .trim(true)
        .max_wait(Duration::from_millis(250))
        .jitter(Duration::from_millis(30))
        .adaptive(true);
    let limit = profile.to_limit("name");
    assert_eq!(limit.store_key(), "shared:day");
    assert!(limit.should_trim() && limit.is_adaptive());
    assert_eq!((limit.max_wait_ms(), limit.jitter_ms()), (Some(250), 30));
    assert_eq!(LimiterProfile::new(1, Timespan::Hour).to_limit("own").key(), "own");
}

#[test]
fn limits_keep_the_php_defaults() {
    let limit = Limit::default();
    assert_eq!(
        (limit.key(), limit.max_attempts(), limit.timespan()),
        ("global", 60, Timespan::Second)
    );
    assert!(limit.is_over_max_attempts(61) && !limit.is_over_max_attempts(60));
    assert!(limit.is_under_max_attempts(59) && !limit.is_under_max_attempts(60));
    assert!(!limit.exceeds_max_wait(i64::MAX));
    let capped = limit.max_wait(Duration::from_secs(1));
    assert!(capped.exceeds_max_wait(1_001) && !capped.exceeds_max_wait(1_000));
    assert_eq!("hour".parse::<Timespan>().unwrap().to_string(), "hour");
    assert_eq!(Timespan::Day.length_in_ms(), 86_400_000);
    assert_eq!(
        Limit::per_minute(1).max_wait(Duration::MAX).max_wait_ms(),
        Some(i64::MAX)
    );
}

#[laravel::test(app = common::create)]
async fn the_rate_limit_reads(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let store: Arc<dyn Store> = Arc::new(InMemoryStore::new());
    let deferrer = Arc::new(RecordingDeferrer::starting_at(10_000));
    let limit = rate_limits()
        .await?
        .using_store(Arc::clone(&store))
        .using_deferrer(deferrer)
        .per_second(2)
        .by("r")
        .alongside(Limit::per_minute(3).by("r"))
        .jitter(Duration::ZERO)
        .trim(true);
    assert!(limit.is_under_max_attempts(1) && limit.is_over_max_attempts(3));
    assert_eq!(limit.remaining().await?, 2);
    limit.handle(async {}).await?;
    limit.handle(async {}).await?;
    assert_eq!(limit.remaining_for(&limit.limits()[1]).await?, 1);
    assert_eq!(limit.delay_until_next_request_ms(10_000).await?, 1_000);
    let (delay, strictest) = limit.strictest_delay(10_000).await?;
    assert_eq!((delay, strictest.timespan()), (1_000, Timespan::Second));
    let (delay, strictest) = limit.strictest_delay(11_000).await?;
    assert_eq!((delay, strictest.timespan()), (0, Timespan::Second));
    assert!(limit.too_many_attempts().await?);
    store.penalize_until("r", 50_000).await.unwrap();
    assert_eq!(limit.remaining().await?, 0);
    assert!(format!("{limit:?}").contains("InMemoryStore"));
    let _ = (limit.store(), limit.deferrer(), limit.randomizer(), limit.is_adaptive());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_cache_store_locks_time_out_closed(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let store = CacheStore::new(None, "locked").lock_for(Duration::from_millis(50));
    let cache = laravel::cache::manager().default_store()?;
    let held = cache.lock("locked:b:second:lock", Duration::from_secs(5));
    assert!(held.acquire().await?);
    let error = store.attempt(&[Limit::per_second(1).by("b")], 1).await.unwrap_err();
    assert!(matches!(error, RateLimitError::Store(_)), "{error:?}");
    Ok(())
}

#[test]
fn the_provider_is_a_value() {
    let _ = HttpClientRateLimitsServiceProvider;
}

#[test]
fn random_jitter_stays_in_range() {
    use http_client_rate_limits_for_rust_laravel::{FixedRandomizer, RandomRandomizer, Randomizer};
    for _ in 0..200 {
        let drawn = RandomRandomizer.between(0, 50);
        assert!((0..=50).contains(&drawn), "{drawn}");
    }
    assert_eq!(RandomRandomizer.between(7, 7), 7);
    assert_eq!(RandomRandomizer.between(9, 3), 9);
    assert!((i64::MIN..=i64::MAX).contains(&RandomRandomizer.between(i64::MIN, i64::MAX)));
    assert_eq!(FixedRandomizer(4).between(0, 1), 4);
    assert!(RateLimitError::EmptyLimits.retry_after().is_none());
}

#[laravel::test(app = common::create)]
async fn the_models_filter_soft_deleted_rows(app: Application) -> laravel::Result<()> {
    use http_client_rate_limits_for_rust_laravel::{RateLimitHit, RateLimitOwner};
    use laravel::db;
    let _ = &app;
    RateLimitHit::factory().create().await?;
    RateLimitOwner::factory().create().await?;
    db::table("http_client_rate_limits")
        .update(db::values! { deleted_at: laravel::now().timestamp() })
        .await?;
    let live: Vec<RateLimitHit> = db::table("http_client_rate_limits")
        .filter(RateLimitHit::not_trashed())
        .get()
        .await?;
    let gone: Vec<RateLimitHit> = db::table("http_client_rate_limits")
        .filter(RateLimitHit::only_trashed())
        .get()
        .await?;
    assert!(live.is_empty() && gone.len() == 1 && gone[0].trashed());
    let owners: Vec<RateLimitOwner> = db::table("http_client_rate_limit_owners")
        .filter(RateLimitOwner::not_trashed())
        .get()
        .await?;
    let trashed: Vec<RateLimitOwner> = db::table("http_client_rate_limit_owners")
        .filter(RateLimitOwner::only_trashed())
        .get()
        .await?;
    assert!(owners.len() == 1 && trashed.is_empty() && !owners[0].trashed());
    Ok(())
}
