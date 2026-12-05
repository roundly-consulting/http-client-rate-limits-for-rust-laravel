use crate::actions::BuildRateLimit;
use crate::{Limit, RateLimit, RateLimitError};

/// Builds one rate limit of several windows: the first is the primary one, a request needs room
/// in all of them (the PHP `compound()`).
#[derive(Clone)]
pub struct CompoundLimits {
    build: BuildRateLimit,
}

impl CompoundLimits {
    /// Builds through `build`.
    pub fn new(build: BuildRateLimit) -> Self {
        Self { build }
    }

    /// The rate limit of `limits`, in order.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::EmptyLimits`] for no window at all.
    pub fn execute(&self, limits: Vec<Limit>) -> Result<RateLimit, RateLimitError> {
        let mut windows = limits.into_iter();
        let primary = windows.next().ok_or(RateLimitError::EmptyLimits)?;
        Ok(self.build.execute(primary).alongside(windows.collect::<Vec<_>>()))
    }
}
