//! The README's usage example, run as written.

mod common;

use std::time::Duration;

use http_client_rate_limits_for_rust_laravel::{Limit, RateLimitRequest, RateLimitsFake, rate_limits};
use laravel::http::client;
use laravel::testing::prelude::*;

#[laravel::test(app = common::create)]
async fn the_readme_example_works(app: Application) -> laravel::Result<()> {
    app.freeze_time();
    let fake = RateLimitsFake::install(&app);
    let http = client::fake();

    // 60 requests a minute; the 61st waits for its slot.
    let user = client::get("https://api.github.com/user").rate_limit(60).await?;
    assert_eq!(user.status(), 200);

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
    http.assert_sent_count(12);
    Ok(())
}
