//! The sliding-window arithmetic every store's [`attempt`](crate::Store::attempt) shares, so a
//! store can never disagree with [`remaining`](crate::RateLimit::remaining) or
//! [`available_in`](crate::RateLimit::available_in). A custom store implements `attempt` as
//! "take my lock, [`evaluate`], record if allowed".
//!
//! A hit at `h` holds its slot for `[h, h + length)`: at `now`, the window holds the hits with
//! `h > now - length`. The arithmetic is the PHP twin's `Support\Windows`, pinned by the
//! `windows.json` golden.

use std::collections::BTreeSet;

use crate::{AttemptResult, Limit};

/// The inclusive lower bound for [`Store::hits_since`](crate::Store::hits_since) that selects the
/// hits still occupying the limit's window at `now`.
pub fn since(limit: &Limit, now: i64) -> i64 {
    now.saturating_sub(limit.timespan_length_in_ms()).saturating_add(1)
}

/// Milliseconds until the window has room again. With `count` hits in it and a budget of `max`,
/// `count - max + 1` of them must expire, so the wait is for hit `[count - max]` (oldest first),
/// not merely the oldest, which would leave an over-full window still full.
pub fn delay(limit: &Limit, hits: &[i64], now: i64) -> i64 {
    let max = usize::try_from(limit.max_attempts()).unwrap_or(usize::MAX);
    let Some(overflow) = hits.len().checked_sub(max) else {
        return 0;
    };
    let mut sorted = hits.to_vec();
    sorted.sort_unstable();
    sorted.get(overflow).map_or(0, |hit| {
        hit.saturating_add(limit.timespan_length_in_ms())
            .saturating_sub(now)
            .max(0)
    })
}

/// Milliseconds a server-imposed penalty still asks for (0 when none is active).
pub fn penalty_delay(penalized_until: Option<i64>, now: i64) -> i64 {
    penalized_until.map_or(0, |until| until.saturating_sub(now).max(0))
}

/// Decide one attempt across every window: allowed when no window is full and no penalty is
/// active, else the largest wait and the window that forced it. Pure: the caller holds whatever
/// lock makes its reads and the following write one unit.
///
/// `hits_since(store_key, since)` returns the hits at or after `since`; `penalized_until(key)`
/// the penalty of a limit key.
pub fn evaluate(
    limits: &[Limit],
    now: i64,
    mut hits_since: impl FnMut(&str, i64) -> Vec<i64>,
    mut penalized_until: impl FnMut(&str) -> Option<i64>,
) -> AttemptResult {
    let mut result = AttemptResult::allowed();

    for limit in limits {
        let hits = hits_since(&limit.store_key(), since(limit, now));
        let wait = delay(limit, &hits, now).max(penalty_delay(penalized_until(limit.key()), now));

        if wait > result.delay_ms {
            result = AttemptResult::deferred(wait, limit.clone(), hits.len());
        }
    }

    result
}

/// The distinct store keys of a set of limits, sorted: one hit per window series, however many
/// limits read it, and a stable order for taking locks.
pub fn store_keys(limits: &[Limit]) -> Vec<String> {
    limits
        .iter()
        .map(Limit::store_key)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// The distinct limit (owner) keys of a set of limits, sorted.
pub fn owner_keys(limits: &[Limit]) -> Vec<String> {
    limits
        .iter()
        .map(|limit| limit.key().to_owned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}
