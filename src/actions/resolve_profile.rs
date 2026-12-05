use std::collections::BTreeMap;

use crate::{Limit, LimiterProfile, RateLimitError};

/// Looks up a named limit under the `limiters` setting.
#[derive(Debug, Clone, Default)]
pub struct ResolveProfile {
    profiles: BTreeMap<String, LimiterProfile>,
}

impl ResolveProfile {
    /// Looks up in `profiles`.
    pub fn new(profiles: BTreeMap<String, LimiterProfile>) -> Self {
        Self { profiles }
    }

    /// The limit of the profile `name`, keyed by its `by` or else its name.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::UnknownProfile`] when no profile has the name.
    pub fn execute(&self, name: &str) -> Result<Limit, RateLimitError> {
        self.profiles
            .get(name)
            .map(|profile| profile.to_limit(name))
            .ok_or_else(|| RateLimitError::UnknownProfile { name: name.to_owned() })
    }
}
