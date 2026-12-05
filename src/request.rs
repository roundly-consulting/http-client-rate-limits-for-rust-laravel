//! `rate_limit(..)` on Laravel Rust's HTTP client.

use std::fmt;
use std::future::{Future, IntoFuture};
use std::pin::Pin;

use laravel::context::Context;
use laravel::http::client::{PendingRequest, Response, StreamedResponse};

use crate::{Limit, RateLimit, RateLimitError, RateLimitsApi};

/// What `rate_limit(..)` accepts: a [`RateLimit`] as it is, a [`Limit`], a per-minute budget
/// (`60`), a profile name under the `limiters` setting (`"github"`), or a list of any of them,
/// combined into one compound limit.
#[derive(Debug, Clone)]
pub enum LimitSpec {
    /// A rate limit, used as it is.
    RateLimit(RateLimit),
    /// One window over the configured store.
    Limit(Limit),
    /// So many requests a minute.
    PerMinute(u32),
    /// A named profile.
    Profile(String),
    /// Several windows, the first the primary one.
    Compound(Vec<LimitSpec>),
}

impl From<RateLimit> for LimitSpec {
    fn from(rate_limit: RateLimit) -> Self {
        Self::RateLimit(rate_limit)
    }
}

impl From<&RateLimit> for LimitSpec {
    fn from(rate_limit: &RateLimit) -> Self {
        Self::RateLimit(rate_limit.clone())
    }
}

impl From<Limit> for LimitSpec {
    fn from(limit: Limit) -> Self {
        Self::Limit(limit)
    }
}

impl From<u32> for LimitSpec {
    fn from(per_minute: u32) -> Self {
        Self::PerMinute(per_minute)
    }
}

impl From<&str> for LimitSpec {
    fn from(profile: &str) -> Self {
        Self::Profile(profile.to_owned())
    }
}

impl From<String> for LimitSpec {
    fn from(profile: String) -> Self {
        Self::Profile(profile)
    }
}

impl<T: Into<LimitSpec>> From<Vec<T>> for LimitSpec {
    fn from(entries: Vec<T>) -> Self {
        Self::Compound(entries.into_iter().map(Into::into).collect())
    }
}

impl<T: Into<LimitSpec>, const N: usize> From<[T; N]> for LimitSpec {
    fn from(entries: [T; N]) -> Self {
        Self::Compound(entries.into_iter().map(Into::into).collect())
    }
}

/// Puts a request under a rate limit: `client::get(url).rate_limit("github").await`.
pub trait RateLimitRequest {
    /// Send this request under `limit`, resolved through [`rate_limits()`](crate::rate_limits)
    /// when it is sent (so a test's fake sees it).
    fn rate_limit(self, limit: impl Into<LimitSpec>) -> RateLimitedRequest;

    /// [`rate_limit`](Self::rate_limit), counting the requests of `key`: every window is
    /// re-keyed on a copy, the caller's [`RateLimit`] or [`Limit`] keeps its own key.
    fn rate_limit_by(self, limit: impl Into<LimitSpec>, key: impl Into<String>) -> RateLimitedRequest;
}

impl RateLimitRequest for PendingRequest {
    fn rate_limit(self, limit: impl Into<LimitSpec>) -> RateLimitedRequest {
        RateLimitedRequest {
            request: self,
            limit: limit.into(),
            by: None,
        }
    }

    fn rate_limit_by(self, limit: impl Into<LimitSpec>, key: impl Into<String>) -> RateLimitedRequest {
        RateLimitedRequest {
            request: self,
            limit: limit.into(),
            by: Some(key.into()),
        }
    }
}

/// A request waiting for its slot under a rate limit. Await it (or call [`send`](Self::send))
/// for the whole response, or call [`stream`](Self::stream).
///
/// A `retry(..)` set on the request runs inside one slot; put the limit inside your own retry
/// loop to count every attempt.
pub struct RateLimitedRequest {
    request: PendingRequest,
    limit: LimitSpec,
    by: Option<String>,
}

impl fmt::Debug for RateLimitedRequest {
    // The request's headers may carry credentials: only its method is shown.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RateLimitedRequest")
            .field("method", self.request.method())
            .field("limit", &self.limit)
            .field("by", &self.by)
            .finish_non_exhaustive()
    }
}

impl RateLimitedRequest {
    /// Take a slot, send the request, and learn the server's backoff from the response.
    ///
    /// # Errors
    ///
    /// As [`RateLimit::send`], plus [`RateLimitError::Unavailable`] outside a running
    /// application.
    pub async fn send(self) -> Result<Response, RateLimitError> {
        let rate_limit = resolve(self.limit, self.by).await?;
        rate_limit.send(self.request).await
    }

    /// [`send`](Self::send), returning the response as soon as it begins.
    ///
    /// # Errors
    ///
    /// As [`send`](Self::send).
    pub async fn stream(self) -> Result<StreamedResponse, RateLimitError> {
        let rate_limit = resolve(self.limit, self.by).await?;
        rate_limit.stream(self.request).await
    }
}

impl IntoFuture for RateLimitedRequest {
    type Output = Result<Response, RateLimitError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}

async fn resolve(limit: LimitSpec, by: Option<String>) -> Result<RateLimit, RateLimitError> {
    if Context::current().is_none() {
        return Err(RateLimitError::unavailable(laravel::Error::msg(
            "a rate-limited request needs a running application",
        )));
    }
    let api = laravel::resolve::<dyn RateLimitsApi>()
        .await
        .map_err(RateLimitError::unavailable)?;
    api.resolve(limit, by)
}
