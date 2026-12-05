//! The use cases behind the manager, one struct each.

pub(crate) mod acquire_slot;
pub(crate) mod adapt_to_response;
mod build_rate_limit;
mod compound_limits;
mod read_retry_after;
mod resolve_limit_spec;
mod resolve_profile;

pub use build_rate_limit::BuildRateLimit;
pub use compound_limits::CompoundLimits;
pub use read_retry_after::ReadRetryAfter;
pub use resolve_limit_spec::ResolveLimitSpec;
pub use resolve_profile::ResolveProfile;
