//! Job middleware.

use std::time::Duration;

use laravel::queue::{Attempt, Next, middleware};

use crate::RateLimitError;

/// Releases a job a rate limit handed back to the queue
/// ([`releasing_job()`](crate::RateLimitsApi::releasing_job)): a
/// [`RateLimitError::JobReleased`] from the job becomes `attempt.release(..)` with its delay, and
/// the attempt ends without an error. Any other outcome passes through.
///
/// ```ignore
/// #[job]
/// impl SyncRepository {
///     fn middleware(&self) -> impl IntoMiddleware {
///         handles_rate_limit_release
///     }
///
///     async fn handle(self) -> laravel::Result<()> {
///         let github = rate_limits().await?.releasing_job().profile("github")?;
///         github.send(client::get(&self.url)).await?;
///         Ok(())
///     }
/// }
/// ```
#[middleware]
pub async fn handles_rate_limit_release(attempt: &Attempt, next: Next) -> laravel::Result<()> {
    match next.run().await {
        Err(error) => match error.downcast_ref::<RateLimitError>() {
            Some(RateLimitError::JobReleased { delay_seconds, .. }) => {
                attempt.release(Duration::from_secs(*delay_seconds));
                Ok(())
            }
            _ => Err(error),
        },
        outcome => outcome,
    }
}
