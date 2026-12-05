use crate::actions::{BuildRateLimit, CompoundLimits, ResolveProfile};
use crate::{Limit, LimitSpec, RateLimit, RateLimitError};

/// Turns what a caller passed to `rate_limit(..)` into a rate limit (the PHP
/// `Http::rateLimit()` macro): a rate limit as it is, a window, a per-minute budget, a profile
/// name, or a list of any of them combined.
#[derive(Clone)]
pub struct ResolveLimitSpec {
    build: BuildRateLimit,
    profiles: ResolveProfile,
    compound: CompoundLimits,
}

impl ResolveLimitSpec {
    /// Resolves through the given actions.
    pub fn new(build: BuildRateLimit, profiles: ResolveProfile, compound: CompoundLimits) -> Self {
        Self {
            build,
            profiles,
            compound,
        }
    }

    /// The rate limit of `spec`, re-keyed to `by` when given. Re-keying works on a copy: a
    /// [`RateLimit`] or [`Limit`] the caller reuses keeps its own key.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::UnknownProfile`] for a profile name nobody defined, and
    /// [`RateLimitError::EmptyLimits`] for an empty list.
    pub fn execute(&self, spec: LimitSpec, by: Option<String>) -> Result<RateLimit, RateLimitError> {
        let rate_limit = match spec {
            LimitSpec::RateLimit(rate_limit) => rate_limit,
            LimitSpec::Limit(limit) => self.build.execute(limit),
            LimitSpec::PerMinute(max_attempts) => self.build.execute(Limit::per_minute(max_attempts)),
            LimitSpec::Profile(name) => self.build.execute(self.profiles.execute(&name)?),
            LimitSpec::Compound(entries) => self.compound.execute(self.windows(entries)?)?,
        };
        Ok(match by {
            Some(key) => rate_limit.by(key),
            None => rate_limit,
        })
    }

    fn windows(&self, entries: Vec<LimitSpec>) -> Result<Vec<Limit>, RateLimitError> {
        let mut windows = Vec::new();
        for entry in entries {
            match entry {
                LimitSpec::RateLimit(rate_limit) => windows.extend(rate_limit.limits().iter().cloned()),
                LimitSpec::Limit(limit) => windows.push(limit),
                LimitSpec::PerMinute(max_attempts) => windows.push(Limit::per_minute(max_attempts)),
                LimitSpec::Profile(name) => windows.push(self.profiles.execute(&name)?),
                LimitSpec::Compound(nested) => windows.extend(self.windows(nested)?),
            }
        }
        Ok(windows)
    }
}
