# Changelog

All notable changes to `http-client-rate-limits-for-rust-laravel` are documented in this file. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## Unreleased

### Added

- The Laravel Rust twin of `http-client-rate-limits-for-laravel`: sliding-window limits (`Limit`, `RateLimit`)
  with compound windows, max wait, jitter and adaptive server backoff; `rate_limit(..)` / `rate_limit_by(..)` on
  the HTTP client; in-memory, cache, Redis (`redis` feature) and database stores, each atomic and failing closed;
  the PHP twin's events, profiles, settings, tables, Redis keys and scripts (pinned by golden fixtures);
  `RateLimitsFake`; the `handles_rate_limit_release` job middleware.

### Fixed

- `DatabaseStore::penalize_until` no longer loses a penalty when a concurrent sweep deletes the
  owner row between its statements (fixed in the PHP twin too).
