//! The README's usage example, run as written.

mod common;

use std::time::Duration;

use http_client_rate_limits_for_rust_laravel::HttpClientRateLimitsServiceProvider;
use http_client_rate_limits_for_rust_laravel::{Limit, RateLimitRequest, RateLimitsFake, rate_limits};
use laravel::foundation::ApplicationBuilder;
use laravel::http::client;
use laravel::testing::prelude::*;

// `src/app.rs`, as the README shows it.
fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(HttpClientRateLimitsServiceProvider);
    })
}

// The README's handler, as written.
async fn sync_repos() -> laravel::Result<()> {
    // 60 requests a minute; the 61st waits for its slot.
    client::get("https://api.github.com/user").rate_limit(60).await?;

    // A reusable limit: 10 a second and 1000 an hour per account, never waiting over 5 seconds,
    // backing off when GitHub sends Retry-After or X-RateLimit-Remaining: 0.
    let github = rate_limits()
        .await?
        .make(Limit::per_second(10).by("acct-1"))
        .alongside(Limit::per_hour(1000).by("acct-1"))
        .max_wait(Duration::from_secs(5))
        .adaptive(true);
    github.send(client::get("https://api.github.com/user/repos")).await?;
    Ok(())
}

fn create() -> Application {
    configure().for_testing(common::DIR).create()
}

// The README's test, as written.
#[laravel::test(app = create)]
async fn repos_sync_within_the_limit(app: Application) -> laravel::Result<()> {
    let fake = RateLimitsFake::install(&app);
    let http = client::fake();
    sync_repos().await?;
    fake.assert_allowed(Some("acct-1"));
    http.assert_sent_count(2);
    Ok(())
}

// The limits wait as described: the 11th request in a second is deferred.
#[laravel::test(app = common::create)]
async fn the_readme_limits_defer(app: Application) -> laravel::Result<()> {
    app.freeze_time();
    let fake = RateLimitsFake::install(&app);
    let http = client::fake();

    let github = rate_limits()
        .await?
        .make(Limit::per_second(10).by("acct-1"))
        .alongside(Limit::per_hour(1000).by("acct-1"))
        .max_wait(Duration::from_secs(5))
        .adaptive(true);
    for _ in 0..11 {
        github.send(client::get("https://api.github.com/user/repos")).await?;
    }

    fake.assert_deferred(Some("acct-1")).assert_allowed(None);
    http.assert_sent_count(11);
    Ok(())
}
