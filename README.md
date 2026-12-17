<!-- roundly-hero:start -->
<p align="center">
  <a href="https://roundly-consulting.com/open-source/docs/http-client-rate-limits-for-rust-laravel?utm_source=github&utm_medium=readme&utm_campaign=open-source&utm_content=http-client-rate-limits-for-rust-laravel">
    <img src="https://raw.githubusercontent.com/roundly-consulting/http-client-rate-limits-for-rust-laravel/main/art/hero.png" alt="HTTP Client Rate Limits for Rust Laravel — Roundly open source" width="100%">
  </a>
</p>
<!-- roundly-hero:end -->

<!-- roundly-badges:start -->
<p align="center">
  <a href="https://crates.io/crates/http-client-rate-limits-for-rust-laravel"><img src="https://img.shields.io/crates/v/http-client-rate-limits-for-rust-laravel?style=flat-square&label=release" alt="Latest release"></a>
  <a href="https://docs.rs/http-client-rate-limits-for-rust-laravel"><img src="https://img.shields.io/docsrs/http-client-rate-limits-for-rust-laravel?style=flat-square&label=docs.rs" alt="docs.rs"></a>
  <a href="https://github.com/roundly-consulting/http-client-rate-limits-for-rust-laravel/actions/workflows/run-tests.yml"><img src="https://img.shields.io/github/actions/workflow/status/roundly-consulting/http-client-rate-limits-for-rust-laravel/run-tests.yml?branch=main&style=flat-square&label=tests" alt="Tests"></a>
  <a href="https://github.com/roundly-consulting/http-client-rate-limits-for-rust-laravel/actions/workflows/lint.yml"><img src="https://img.shields.io/github/actions/workflow/status/roundly-consulting/http-client-rate-limits-for-rust-laravel/lint.yml?branch=main&style=flat-square&label=lint" alt="Lint"></a>
  <a href="https://donate.stripe.com/dRmeVe8FX5PF1Qd9pXcEw00"><img src="https://img.shields.io/badge/donate-support%20our%20open%20source-F24E29?style=flat-square&logo=stripe&logoColor=white" alt="Donate"></a>
  <a href="https://www.patreon.com/cw/roundly"><img src="https://img.shields.io/badge/patreon-become%20a%20patron-F96854?style=flat-square&logo=patreon&logoColor=white" alt="Patreon"></a>
  <a href="https://roundly-consulting.com/support-us?utm_source=github&utm_medium=readme&utm_campaign=open-source&utm_content=http-client-rate-limits-for-rust-laravel#crypto"><img src="https://img.shields.io/badge/crypto-BTC%20%C2%B7%20ETH%20%C2%B7%20BNB%20%C2%B7%20SOL-F7931A?style=flat-square&logo=bitcoin&logoColor=white" alt="Crypto"></a>
</p>
<!-- roundly-badges:end -->

# HTTP Client Rate Limits for Rust Laravel

Rate limits for the outgoing requests of Laravel Rust's HTTP client. A limited request waits for
its slot instead of tripping the server's limit: sliding windows, compound limits, a max wait,
jitter, server backoff (`Retry-After`, `X-RateLimit-*`) and budgets shared across workers through
the cache, Redis or the database.

## Installation

Requires Rust 1.99 and Laravel Rust 0.4.

```bash
cargo add http-client-rate-limits-for-rust-laravel
```

The Redis store is the crate's `redis` feature, set in `Cargo.toml`:

```toml
[dependencies]
http-client-rate-limits-for-rust-laravel = { version = "0.1", features = ["redis"] }
```

The crate's `sqlite`, `postgres` and `mysql` features are for its standalone builds, tests and
docs.rs only: your app's own `laravel-rust` driver feature (`database-postgres`, `database-mysql`
or `database-sqlite`) completes the build.

## Usage

Register the provider in `src/app.rs`:

```rust
use http_client_rate_limits_for_rust_laravel::HttpClientRateLimitsServiceProvider;
use laravel::Application;
use laravel::foundation::ApplicationBuilder;

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(HttpClientRateLimitsServiceProvider);
    })
}
```

Then put requests under a limit, in any handler, job or command:

```rust
use std::time::Duration;
use http_client_rate_limits_for_rust_laravel::{Limit, RateLimitRequest, rate_limits};
use laravel::http::client;

pub async fn sync_repos() -> laravel::Result<()> {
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
```

Tests swap in the fake, which records waits instead of sleeping:

```rust
use http_client_rate_limits_for_rust_laravel::RateLimitsFake;
use laravel::testing::prelude::*;

#[laravel::test(app = app::testing::create)]
async fn repos_sync_within_the_limit(app: Application) -> laravel::Result<()> {
    let fake = RateLimitsFake::install(&app);
    sync_repos().await?;
    fake.assert_allowed(Some("acct-1"));
    Ok(())
}
```

<!-- roundly-docs:start -->
## Documentation

The full documentation (configuration, every feature and its API, and testing) lives on our
website: **[roundly-consulting.com/open-source/docs/http-client-rate-limits-for-rust-laravel](https://roundly-consulting.com/open-source/docs/http-client-rate-limits-for-rust-laravel?utm_source=github&utm_medium=readme&utm_campaign=open-source&utm_content=http-client-rate-limits-for-rust-laravel)**

Release notes are in [CHANGELOG.md](CHANGELOG.md). To contribute, see the
[contributing guide](https://github.com/roundly-consulting/.github/blob/main/CONTRIBUTING.md).
<!-- roundly-docs:end -->

<!-- roundly-support:start -->
## Support our work

This crate is free and open source, built and maintained by
[Roundly Consulting](https://roundly-consulting.com/open-source?utm_source=github&utm_medium=readme&utm_campaign=open-source&utm_content=http-client-rate-limits-for-rust-laravel).
If it saves you time, please consider supporting our open-source work — a one-time donation, a
monthly pledge on Patreon or a crypto donation helps fund maintenance, new features and new
packages.

<a href="https://donate.stripe.com/dRmeVe8FX5PF1Qd9pXcEw00"><img src="https://img.shields.io/badge/Donate-Support%20Roundly%20open%20source-F24E29?style=for-the-badge&logo=stripe&logoColor=white" alt="Donate to Roundly open source"></a>
<a href="https://www.patreon.com/cw/roundly"><img src="https://img.shields.io/badge/Patreon-Become%20a%20patron-F96854?style=for-the-badge&logo=patreon&logoColor=white" alt="Become a patron on Patreon"></a>
<a href="https://roundly-consulting.com/support-us?utm_source=github&utm_medium=readme&utm_campaign=open-source&utm_content=http-client-rate-limits-for-rust-laravel#crypto"><img src="https://img.shields.io/badge/Crypto-BTC%20%C2%B7%20ETH%20%C2%B7%20BNB%20%C2%B7%20SOL-F7931A?style=for-the-badge&logo=bitcoin&logoColor=white" alt="Donate crypto: BTC, ETH, BNB or SOL"></a>
<!-- roundly-support:end -->

## License

The MIT License (MIT). See [LICENSE.md](LICENSE.md).
