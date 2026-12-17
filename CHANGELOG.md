# Changelog

All notable changes to `http-client-rate-limits-for-rust-laravel` are documented in this file. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## 0.2.0 - 2026-12-17

### Changed

- Builds on Laravel Rust 0.4 (`laravel-rust = "0.4"`), `package-toolkit-for-rust-laravel` 0.2,
  `enums-for-rust-laravel` 0.2 and `crypto-for-rust-laravel` 0.2.

## 0.1.0 - 2026-12-16

### Added

- The Laravel Rust twin of `http-client-rate-limits-for-laravel`: sliding-window limits (`Limit`, `RateLimit`)
  with compound windows, max wait, jitter and adaptive server backoff; `rate_limit(..)` / `rate_limit_by(..)` on
  the HTTP client; in-memory, cache, Redis (`redis` feature) and database stores, each atomic and failing closed;
  the PHP twin's events, profiles, settings, tables, Redis keys and scripts (pinned by golden fixtures);
  `RateLimitsFake`; the `handles_rate_limit_release` job middleware.
- `async_trait`, `RetryAfter` and the enum `Helpers` are re-exported at the crate root, so hosts add no
  other crate for a store of their own, `retry_after()` or `Timespan::label()`.
- CI runs the doctests (`cargo test --doc`), which `llvm-cov` skips.

### Changed

- Builds on Laravel Rust 0.3 (`laravel-rust = "0.3"`); the migration takes 0.3's `Transaction`.
- `rate_limits()` resolves through the toolkit's `app::resolve`: outside a running application it
  returns `NoApplication`, never a panic.

### Fixed

- `DatabaseStore::penalize_until` no longer loses a penalty when a concurrent sweep deletes the
  owner row between its statements (fixed in the PHP twin too).
- An adaptive limit no longer replaces a sent request's response (or its HTTP error) with
  `RateLimitError::Store` when the server's backoff can't be recorded; the failure is reported
  instead, so callers don't retry a request the server took (fixed in the PHP twin too).
- `DatabaseStore`: a failing sweep after a committed attempt or hit is reported instead of
  returned, so a slot already taken is never refused (fixed in the PHP twin too).
- `CacheStore`: each window lock is held for `lock_for` once per key plus once for the work, so
  an earlier lock can't lapse while a later one is awaited (fixed in the PHP twin too).
- `RateLimitError::RateLimitExceeded` gains `retry_in_ms`, the next delay alone; `retry_after()`
  returns it instead of the whole wait so far. The message still names the whole wait.
- The PHP twin now sorts limit keys as strings, so both twins lock numeric-looking keys (`9`,
  `10`) in the same order; pinned by the `keys.json` golden.
- README: the usage example now creates the application in `src/app.rs` and runs the requests in
  a handler, with every import, and `tests/readme.rs` runs it as written.
