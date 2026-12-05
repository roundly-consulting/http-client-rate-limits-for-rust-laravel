//! The `http-client-rate-limits` settings.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use laravel::config::Section;
use laravel::context::Context;
use package_toolkit_for_rust_laravel::config::ConfigValueError;

use crate::{Limit, Timespan};

/// The `http-client-rate-limits` settings, read from the PHP twin's environment variables. Blank
/// (`KEY=`) means not set; booleans read `true/false`, `1/0`, `on/off`, `yes/no`.
///
/// The named limiter profiles are code-only, as in PHP: add them with
/// `config.section_mut::<HttpClientRateLimitsConfig>().limiters.insert(..)` in `with_config`.
#[derive(Clone, Debug, Section)]
pub struct HttpClientRateLimitsConfig {
    /// Named limits, referenced by name instead of being rebuilt at every call site
    /// (`.rate_limit("github")`).
    pub limiters: BTreeMap<String, LimiterProfile>,

    /// Where every rate limit the manager builds records its requests
    /// (`HTTP_CLIENT_RATE_LIMITS_STORE`: `memory`, `cache`, `redis` or `database`).
    #[env("HTTP_CLIENT_RATE_LIMITS_STORE", default = StoreDriver::Memory)]
    pub store: StoreDriver,

    /// The cache store the `cache` store uses; unset: the default one
    /// (`HTTP_CLIENT_RATE_LIMITS_CACHE_STORE`).
    #[env("HTTP_CLIENT_RATE_LIMITS_CACHE_STORE")]
    pub cache_store: Option<String>,

    /// The prefix of the `cache` store's keys (`HTTP_CLIENT_RATE_LIMITS_CACHE_PREFIX`).
    #[env("HTTP_CLIENT_RATE_LIMITS_CACHE_PREFIX", default = "http-client-rate-limits")]
    pub cache_prefix: String,

    /// How a request waits for its slot (`HTTP_CLIENT_RATE_LIMITS_DEFERRER`: `sleep` or
    /// `recording`).
    #[env("HTTP_CLIENT_RATE_LIMITS_DEFERRER", default = DeferrerDriver::Sleep)]
    pub deferrer: DeferrerDriver,

    /// The Redis connection the `redis` store uses (`HTTP_CLIENT_RATE_LIMITS_REDIS_CONNECTION`).
    #[env("HTTP_CLIENT_RATE_LIMITS_REDIS_CONNECTION", default = "default")]
    pub redis_connection: String,

    /// The database connection the `database` store uses; unset: the default one
    /// (`HTTP_CLIENT_RATE_LIMITS_DATABASE_CONNECTION`). A dedicated connection keeps the store's
    /// short locking transactions out of any transaction your code has open.
    #[env("HTTP_CLIENT_RATE_LIMITS_DATABASE_CONNECTION")]
    pub database_connection: Option<String>,

    /// Dispatch `RequestAllowed`, `RequestDeferred` and `RateLimitReset`
    /// (`HTTP_CLIENT_RATE_LIMITS_EVENTS_ENABLED`).
    #[env("HTTP_CLIENT_RATE_LIMITS_EVENTS_ENABLED", default = true)]
    pub events_enabled: bool,

    /// Run the `database` store's migration with the application's
    /// (`HTTP_CLIENT_RATE_LIMITS_RUN_MIGRATIONS`). Off by default: only that store needs the
    /// tables.
    #[env("HTTP_CLIENT_RATE_LIMITS_RUN_MIGRATIONS", default = false)]
    pub run_migrations: bool,
}

impl HttpClientRateLimitsConfig {
    /// The running application's settings; the defaults outside one. Never panics.
    pub fn current() -> Self {
        Context::current()
            .and_then(|_| laravel::config().get::<Self>().cloned())
            .unwrap_or_default()
    }
}

/// The store every rate limit the manager builds records its requests in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StoreDriver {
    /// [`InMemoryStore`](crate::InMemoryStore): per process.
    #[default]
    Memory,
    /// [`CacheStore`](crate::CacheStore): any cache store the application runs.
    Cache,
    /// The Redis store (the crate's `redis` feature).
    Redis,
    /// [`DatabaseStore`](crate::DatabaseStore): two tables.
    Database,
}

impl StoreDriver {
    /// The name: `memory`, `cache`, `redis` or `database`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Cache => "cache",
            Self::Redis => "redis",
            Self::Database => "database",
        }
    }
}

impl FromStr for StoreDriver {
    type Err = ConfigValueError;

    /// A name, or the PHP twin's class name, so a `.env` shared with the PHP app reads the same.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let name = value.trim().trim_start_matches('\\');
        let short = name
            .strip_prefix(r"RoundlyConsulting\HttpClientRateLimits\Store\")
            .unwrap_or(name);
        match short.to_ascii_lowercase().as_str() {
            "memory" | "inmemorystore" => Ok(Self::Memory),
            "cache" | "cachestore" => Ok(Self::Cache),
            "redis" | "redisstore" => Ok(Self::Redis),
            "database" | "databasestore" => Ok(Self::Database),
            _ => Err(ConfigValueError(format!(
                "store [{value}] is not supported. Use one of: memory, cache, redis, database"
            ))),
        }
    }
}

impl fmt::Display for StoreDriver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// How a request waits for its slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DeferrerDriver {
    /// [`SleepDeferrer`](crate::SleepDeferrer): sleeps without blocking the thread.
    #[default]
    Sleep,
    /// [`RecordingDeferrer`](crate::RecordingDeferrer): records the wait and moves its own clock.
    Recording,
}

impl DeferrerDriver {
    /// The name: `sleep` or `recording`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sleep => "sleep",
            Self::Recording => "recording",
        }
    }
}

impl FromStr for DeferrerDriver {
    type Err = ConfigValueError;

    /// A name, or the PHP twin's class name.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let name = value.trim().trim_start_matches('\\');
        let short = name
            .strip_prefix(r"RoundlyConsulting\HttpClientRateLimits\Deferrer\")
            .unwrap_or(name);
        match short.to_ascii_lowercase().as_str() {
            "sleep" | "sleepdeferrer" => Ok(Self::Sleep),
            "recording" | "recordingdeferrer" => Ok(Self::Recording),
            _ => Err(ConfigValueError(format!(
                "deferrer [{value}] is not supported. Use one of: sleep, recording"
            ))),
        }
    }
}

impl fmt::Display for DeferrerDriver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A named limit under the `limiters` setting (the PHP twin's profile array: `rate`, `per`, `by`,
/// `trim`, `max_wait`, `jitter`, `adaptive`). Without [`by`](Self::by) a profile is keyed by its
/// own name, so each profile keeps its own budget and its own server backoff; give profiles the
/// same key to make them share one.
///
/// ```
/// use std::time::Duration;
/// use http_client_rate_limits_for_rust_laravel::{LimiterProfile, Timespan};
///
/// let github = LimiterProfile::new(5000, Timespan::Hour).adaptive(true).max_wait(Duration::from_secs(10));
/// assert_eq!(github.to_limit("github").store_key(), "github:hour");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimiterProfile {
    /// The budget per window (`rate`).
    pub rate: u32,
    /// The window (`per`).
    pub per: Timespan,
    /// The owner key; `None`: the profile's name.
    pub by: Option<String>,
    /// Drop expired hits on every request (`trim`).
    pub trim: bool,
    /// The longest wait (`max_wait`).
    pub max_wait: Option<Duration>,
    /// The jitter (`jitter`).
    pub jitter: Option<Duration>,
    /// Back off when a response says so (`adaptive`).
    pub adaptive: bool,
}

impl LimiterProfile {
    /// `rate` requests per `per`.
    pub fn new(rate: u32, per: Timespan) -> Self {
        Self {
            rate,
            per,
            by: None,
            trim: false,
            max_wait: None,
            jitter: None,
            adaptive: false,
        }
    }

    /// Key the profile by `key` instead of its name.
    #[must_use]
    pub fn by(mut self, key: impl Into<String>) -> Self {
        self.by = Some(key.into());
        self
    }

    /// Drop expired hits on every request.
    #[must_use]
    pub fn trim(mut self, trim: bool) -> Self {
        self.trim = trim;
        self
    }

    /// The longest wait.
    #[must_use]
    pub fn max_wait(mut self, wait: Duration) -> Self {
        self.max_wait = Some(wait);
        self
    }

    /// The jitter.
    #[must_use]
    pub fn jitter(mut self, jitter: Duration) -> Self {
        self.jitter = Some(jitter);
        self
    }

    /// Back off when a response says so.
    #[must_use]
    pub fn adaptive(mut self, adaptive: bool) -> Self {
        self.adaptive = adaptive;
        self
    }

    /// The limit this profile describes, keyed by [`by`](Self::by) or else `name`.
    pub fn to_limit(&self, name: &str) -> Limit {
        let mut limit = Limit::new(self.rate, self.per)
            .by(self.by.clone().unwrap_or_else(|| name.to_owned()))
            .trim(self.trim)
            .adaptive(self.adaptive);
        if let Some(wait) = self.max_wait {
            limit = limit.max_wait(wait);
        }
        if let Some(jitter) = self.jitter {
            limit = limit.jitter(jitter);
        }
        limit
    }
}
