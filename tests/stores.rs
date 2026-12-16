//! Every store keeps the PHP twin's sliding windows, checks and records a request as one atomic
//! step, and fails closed when it can't be reached.

mod common;

use std::sync::Arc;

use futures_util::future::join_all;
use http_client_rate_limits_for_rust_laravel::{
    CacheStore, DatabaseStore, HttpClientRateLimitsServiceProvider, InMemoryStore, Limit, RateLimitError, RateLimitHit,
    RateLimitOwner, Store,
};
use laravel::db::{self, col};
use laravel::testing::prelude::*;

/// 40 workers race for a budget of 7 at the same instant: exactly 7 get through.
async fn exactly_the_budget_gets_through(store: Arc<dyn Store>) {
    let limits = [Limit::per_minute(7).by("race"), Limit::per_hour(100).by("race")];
    let attempts = join_all((0..40).map(|_| {
        let store = Arc::clone(&store);
        let limits = limits.clone();
        async move { store.attempt(&limits, 1_000_000).await.unwrap().allowed }
    }))
    .await;
    assert_eq!(attempts.iter().filter(|allowed| **allowed).count(), 7);
    assert_eq!(store.hits("race:minute").await.unwrap().len(), 7);
    assert_eq!(store.hits("race:hour").await.unwrap().len(), 7);
}

#[tokio::test]
async fn the_memory_store_keeps_the_windows() {
    common::assert_windows_golden(async |_| Arc::new(InMemoryStore::new()) as Arc<dyn Store>).await;
    exactly_the_budget_gets_through(Arc::new(InMemoryStore::new())).await;
}

#[tokio::test]
async fn the_memory_store_sweeps_idle_owners() {
    let store = InMemoryStore::new();
    store.hit("old:second", 0).await.unwrap();
    store.penalize_until("old", 10).await.unwrap();
    let later = http_client_rate_limits_for_rust_laravel::RETENTION_MS + 120_000;
    store.hit("new:second", later).await.unwrap();
    assert_eq!(store.hits("old:second").await.unwrap(), Vec::<i64>::new());
    assert_eq!(store.penalized_until("old").await.unwrap(), None);
    // A hit out of order stays sorted.
    store.hit("new:second", later - 5).await.unwrap();
    assert_eq!(store.hits("new:second").await.unwrap(), vec![later - 5, later]);
}

#[laravel::test(app = common::create)]
async fn the_cache_store_keeps_the_windows(app: Application) -> laravel::Result<()> {
    let _ = &app;
    common::assert_windows_golden(async |index| {
        Arc::new(CacheStore::new(None, format!("scenario-{index}"))) as Arc<dyn Store>
    })
    .await;
    exactly_the_budget_gets_through(Arc::new(CacheStore::default())).await;

    // The PHP twin's keys.
    let store = CacheStore::new(Some("memory".into()), "prefix");
    store.hit("github:minute", 5).await.unwrap();
    store.penalize_until("github", 9).await.unwrap();
    store.penalize_until("github", 3).await.unwrap();
    let cache = laravel::cache::store("memory")?;
    assert_eq!(cache.get::<Vec<i64>>("prefix:github:minute").await?, Some(vec![5]));
    assert_eq!(cache.get::<i64>("prefix:github:penalty").await?, Some(9));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_cache_store_fails_closed(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let store = CacheStore::new(Some("nowhere".into()), "prefix");
    let error = store.attempt(&[Limit::per_second(1)], 1).await.unwrap_err();
    assert!(matches!(error, RateLimitError::Store(_)), "{error:?}");
    assert_eq!(laravel::Error::from(error).status(), 503);
    Ok(())
}

#[tokio::test]
async fn stores_need_a_running_application() {
    for store in [
        Arc::new(CacheStore::default()) as Arc<dyn Store>,
        Arc::new(DatabaseStore::default()),
    ] {
        let error = store.attempt(&[Limit::per_second(1)], 1).await.unwrap_err();
        assert!(matches!(error, RateLimitError::Store(_)), "{error:?}");
        assert!(store.hits("a:second").await.is_err());
        assert!(store.penalized_until("a").await.is_err());
    }
}

async fn wipe() -> laravel::Result<()> {
    db::table("http_client_rate_limits").delete().await?;
    db::table("http_client_rate_limit_owners").delete().await?;
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_database_store_keeps_the_windows(app: Application) -> laravel::Result<()> {
    let _ = &app;
    common::assert_windows_golden(async |_| {
        wipe().await.unwrap();
        Arc::new(DatabaseStore::default()) as Arc<dyn Store>
    })
    .await;
    wipe().await?;
    exactly_the_budget_gets_through(Arc::new(DatabaseStore::default())).await;
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_database_store_writes_the_php_rows(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let store = DatabaseStore::default();
    let long = "k".repeat(300);
    let limits = [Limit::per_minute(5).by(long.clone())];
    assert!(store.attempt(&limits, 1_000).await.unwrap().allowed);

    let hashed_hit = DatabaseStore::column(&format!("{long}:minute"));
    assert!(hashed_hit.starts_with("sha256:") && hashed_hit.len() == 71);
    let hit: RateLimitHit = db::table("http_client_rate_limits").sole().await?;
    assert_eq!((hit.owner.as_str(), hit.hit_at), (hashed_hit.as_str(), 1_000));
    assert!(hit.created_at.is_some() && !hit.trashed());

    let owner: RateLimitOwner = db::table("http_client_rate_limit_owners").sole().await?;
    assert_eq!(owner.owner, DatabaseStore::column(&long));
    assert_eq!((owner.touched_at, owner.penalized_until), (1_000, None));

    // A soft-deleted hit no longer counts; a soft-deleted owner row still holds its penalty.
    db::table("http_client_rate_limits")
        .update(db::values! { deleted_at: laravel::now().timestamp() })
        .await?;
    assert_eq!(store.hits(&format!("{long}:minute")).await.unwrap(), Vec::<i64>::new());
    store.penalize_until(&long, 9_000).await.unwrap();
    store.penalize_until(&long, 4_000).await.unwrap();
    db::table("http_client_rate_limit_owners")
        .update(db::values! { deleted_at: laravel::now().timestamp() })
        .await?;
    assert_eq!(store.penalized_until(&long).await.unwrap(), Some(9_000));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_database_store_sweeps_old_rows(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let store = DatabaseStore::default();
    let retention = http_client_rate_limits_for_rust_laravel::RETENTION_MS;
    assert!(
        store
            .attempt(&[Limit::per_second(5).by("old")], 1_000)
            .await
            .unwrap()
            .allowed
    );
    store.penalize_until("held", retention * 3).await.unwrap();
    let later = 1_000 + retention + 1;
    assert!(
        store
            .attempt(&[Limit::per_second(5).by("new")], later)
            .await
            .unwrap()
            .allowed
    );

    let owners: Vec<String> = db::table("http_client_rate_limit_owners")
        .order_by(col("owner").asc())
        .pluck("owner")
        .await?;
    assert_eq!(owners, vec!["held".to_owned(), "new".to_owned()]);
    assert_eq!(store.hits("old:second").await.unwrap(), Vec::<i64>::new());
    assert_eq!(store.hits("new:second").await.unwrap(), vec![later]);

    store.hit("plain", later).await.unwrap();
    store.clear("plain", later).await.unwrap();
    assert_eq!(store.hits("plain").await.unwrap(), Vec::<i64>::new());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_database_store_fails_closed(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let store = DatabaseStore::new(Some("nowhere".into()));
    let error = store.attempt(&[Limit::per_second(1)], 1).await.unwrap_err();
    assert!(matches!(error, RateLimitError::Store(_)), "{error:?}");
    db::default_connection()?
        .schema()
        .drop("http_client_rate_limit_owners")
        .await?;
    let error = DatabaseStore::default()
        .attempt(&[Limit::per_second(1)], 1)
        .await
        .unwrap_err();
    assert!(matches!(error, RateLimitError::Store(_)), "{error:?}");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_factories_build_php_rows(app: Application) -> laravel::Result<()> {
    let _ = &app;
    let hit = RateLimitHit::factory().create().await?;
    assert_eq!(hit.owner, "global:second");
    assert!(hit.hit_at > 1_700_000_000_000);
    let hit = RateLimitHit::factory().for_owner("api:minute").at(5).create().await?;
    assert_eq!((hit.owner.as_str(), hit.hit_at), ("api:minute", 5));

    let owner = RateLimitOwner::factory().create().await?;
    assert!(owner.owner.starts_with("owner-") && owner.penalized_until.is_none() && !owner.trashed());
    let owner = RateLimitOwner::factory()
        .for_owner("api")
        .penalized_until(9)
        .create()
        .await?;
    assert_eq!((owner.owner.as_str(), owner.penalized_until), ("api", Some(9)));
    assert_eq!(DatabaseStore::default().penalized_until("api").await.unwrap(), Some(9));
    Ok(())
}

/// Deletes `owner`'s row on `sweeper`, a connection of its own to the same SQLite file, from
/// another thread, the way a sweep from another request would.
fn sweep_from_another_request(sweeper: db::Connection, owner: &'static str) {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            db::query!(
                sweeper,
                "DELETE FROM http_client_rate_limit_owners WHERE owner = {owner}"
            )
            .delete()
            .await
            .unwrap();
        });
    })
    .join()
    .unwrap();
}

/// The application without the per-test transaction, so another connection sees the rows.
fn create_committing() -> Application {
    testing_for_rust_laravel::app::configure(common::DIR, HttpClientRateLimitsServiceProvider)
        .with_envs([("DB_CONNECTION", "sqlite"), ("DATABASE_URL", "sqlite::memory:")])
        .create()
}

// A3: a sweep that deletes the owner row between the penalty's statements doesn't lose it.
#[laravel::test(app = create_committing)]
async fn a_concurrent_sweep_never_loses_a_penalty(app: Application) -> laravel::Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};

    let _ = &app;
    let file = std::env::temp_dir().join(format!("rate-limits-sweep-{}.sqlite", std::process::id()));
    let _ = std::fs::remove_file(&file);
    laravel::resolve::<laravel::db::DatabaseManager>()
        .await?
        .add_connection(
            "sweep",
            laravel::config::database::ConnectionConfig::new(format!("sqlite://{}?mode=rwc", file.display())),
        );
    let connection = db::connection("sweep")?;
    connection
        .schema()
        .create("http_client_rate_limit_owners", |table| {
            table.id();
            table.string("owner").unique();
            table.big_integer("penalized_until").unsigned().nullable();
            table.big_integer("touched_at").unsigned().default("0").index();
            table.timestamps();
            table.soft_deletes();
        })
        .await?;
    // An idle row the sweep may delete: untouched for ages, no penalty.
    connection
        .table("http_client_rate_limit_owners")
        .insert(db::values! { owner: "stale", touched_at: 1_i64 })
        .await?;
    let sweeper = laravel::resolve::<laravel::db::DatabaseManager>().await?.connect(
        laravel::config::database::ConnectionConfig::new(format!("sqlite://{}", file.display())),
    )?;
    let swept = Arc::new(AtomicBool::new(false));
    let once = Arc::clone(&swept);
    connection.before_executing(move |query| {
        let penalty_write = query.sql.to_lowercase().starts_with("update") && query.sql.contains("penalized_until");
        if penalty_write && !once.swap(true, Ordering::SeqCst) {
            sweep_from_another_request(sweeper.clone(), "stale");
        }
        Ok(())
    });

    let store = DatabaseStore::new(Some("sweep".into()));
    store.penalize_until("stale", 9_000).await.unwrap();
    assert!(swept.load(Ordering::SeqCst), "the sweep ran between the statements");
    assert_eq!(store.penalized_until("stale").await.unwrap(), Some(9_000));
    let _ = std::fs::remove_file(&file);
    Ok(())
}
