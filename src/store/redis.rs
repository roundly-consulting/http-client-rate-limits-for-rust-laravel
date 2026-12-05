use crate::store::RETENTION_MS;
use crate::{AttemptResult, Limit, RateLimitError, Store, Timespan, windows};
use laravel::context::Context;
use laravel::redis::{self, Connection};
use package_toolkit_for_rust_laravel::async_trait;

/// One day (the largest window) plus an hour of margin, in seconds.
const RETENTION_SECONDS: i64 = RETENTION_MS / 1_000;

/// The key prefix, shared with the PHP twin.
const PREFIX: &str = "http-client-rate-limits";

/// KEYS: the distinct window sets, then the distinct penalty keys. ARGV: now, member, retention
/// cutoff, ttl (s), set count, limit count, then per limit: set index, max attempts, inclusive
/// lower bound of the window, window length (ms), penalty index, trim cutoff ('' = no trim).
/// Returns {allowed, delay ms, 1-based index of the limit that forced the wait, its hits}. The
/// PHP twin's script, byte for byte (the `redis.json` golden), so both twins can share a Redis.
#[doc(hidden)]
pub const ATTEMPT_SCRIPT: &str = r"local now = tonumber(ARGV[1])
local sets = tonumber(ARGV[5])
local limits = tonumber(ARGV[6])
local delay, strictest, held = 0, 0, 0

for i = 1, limits do
    local base = 6 + (i - 1) * 6
    local set = KEYS[tonumber(ARGV[base + 1])]
    local max = tonumber(ARGV[base + 2])
    local since = ARGV[base + 3]
    local length = tonumber(ARGV[base + 4])
    local count = redis.call('ZCOUNT', set, since, '+inf')
    local wait = 0

    if count >= max then
        local entry = redis.call('ZRANGEBYSCORE', set, since, '+inf', 'WITHSCORES', 'LIMIT', count - max, 1)
        wait = tonumber(entry[2]) + length - now
    end

    local penalty = tonumber(redis.call('GET', KEYS[tonumber(ARGV[base + 5])]) or '')

    if penalty and penalty - now > wait then
        wait = penalty - now
    end

    if wait > delay then
        delay, strictest, held = wait, i, count
    end
end

if delay > 0 then
    return {0, delay, strictest, held}
end

for s = 1, sets do
    redis.call('ZADD', KEYS[s], ARGV[1], ARGV[2])
    redis.call('ZREMRANGEBYSCORE', KEYS[s], '-inf', ARGV[3])
    redis.call('EXPIRE', KEYS[s], ARGV[4])
end

for i = 1, limits do
    local base = 6 + (i - 1) * 6

    if ARGV[base + 6] ~= '' then
        redis.call('ZREMRANGEBYSCORE', KEYS[tonumber(ARGV[base + 1])], '-inf', ARGV[base + 6])
    end
end

return {1, 0, 0, 0}";

/// Keep the later of the stored and the new penalty, in one step. KEYS: the penalty key. ARGV:
/// the penalty timestamp (ms), ttl (s).
#[doc(hidden)]
pub const PENALIZE_SCRIPT: &str = r"local current = tonumber(redis.call('GET', KEYS[1]) or '')

if current == nil or tonumber(ARGV[1]) > current then
    redis.call('SET', KEYS[1], ARGV[1])
end

redis.call('EXPIRE', KEYS[1], ARGV[2])

return 1";

/// Keeps hits in Redis sorted sets (score = timestamp, member = timestamp plus a random suffix,
/// so hits in the same millisecond never collapse into one), shared across processes and
/// servers. Behind the crate's `redis` feature.
///
/// [`attempt`](Store::attempt) is one Lua script: Redis runs it without interleaving any other
/// command, so the check across every window and the write are atomic for every client of that
/// Redis. Keys carry the limit key as a hash tag (`http-client-rate-limits:{acct-1}:second`), so a
/// limit's windows and penalty share a Redis Cluster slot; a compound limit mixing several owner
/// keys spans slots and needs a single-node Redis. Keys, members and scripts are the PHP twin's.
#[derive(Debug, Clone)]
pub struct RedisStore {
    connection: String,
}

impl Default for RedisStore {
    fn default() -> Self {
        Self::new("default")
    }
}

impl RedisStore {
    /// A store on the Redis connection `connection`.
    pub fn new(connection: impl Into<String>) -> Self {
        Self {
            connection: connection.into(),
        }
    }

    /// The sorted set of a window series (`{limit key}:{window}`), hash-tagged by its limit key.
    pub fn key(owner: &str) -> String {
        for timespan in Timespan::ALL {
            let suffix = format!(":{}", timespan.as_str());
            if let Some(key) = owner.strip_suffix(suffix.as_str())
                && owner != suffix
            {
                return format!("{PREFIX}:{{{key}}}{suffix}");
            }
        }
        format!("{PREFIX}:{{{owner}}}")
    }

    /// The penalty key of a limit key.
    pub fn penalty_key(owner: &str) -> String {
        format!("{PREFIX}:{{{owner}}}:penalty")
    }

    /// The keys and arguments of one attempt script call, as the PHP twin builds them (the
    /// `redis.json` golden).
    #[doc(hidden)]
    pub fn attempt_call(limits: &[Limit], timestamp: i64, member: String) -> (Vec<String>, Vec<String>) {
        let sets = windows::store_keys(limits);
        let penalties = windows::owner_keys(limits);
        let keys = sets
            .iter()
            .map(|set| Self::key(set))
            .chain(penalties.iter().map(|owner| Self::penalty_key(owner)))
            .collect();
        let mut arguments = vec![
            timestamp.to_string(),
            member,
            timestamp.saturating_sub(RETENTION_SECONDS * 1_000).to_string(),
            RETENTION_SECONDS.to_string(),
            sets.len().to_string(),
            limits.len().to_string(),
        ];
        for limit in limits {
            let set = sets.iter().position(|set| *set == limit.store_key()).unwrap_or(0);
            let penalty = penalties.iter().position(|owner| owner == limit.key()).unwrap_or(0);
            arguments.extend([
                (set + 1).to_string(),
                limit.max_attempts().to_string(),
                windows::since(limit, timestamp).to_string(),
                limit.timespan_length_in_ms().to_string(),
                (sets.len() + penalty + 1).to_string(),
                if limit.should_trim() {
                    timestamp.saturating_sub(limit.timespan_length_in_ms()).to_string()
                } else {
                    String::new()
                },
            ]);
        }
        (keys, arguments)
    }

    /// The keys and arguments of one penalize script call (the `redis.json` golden).
    #[doc(hidden)]
    pub fn penalize_call(owner: &str, timestamp: i64) -> (Vec<String>, Vec<String>) {
        (
            vec![Self::penalty_key(owner)],
            vec![timestamp.to_string(), RETENTION_SECONDS.to_string()],
        )
    }

    fn redis(&self) -> Result<Connection, RateLimitError> {
        if Context::current().is_none() {
            return Err(RateLimitError::store(laravel::Error::msg(
                "the redis store needs a running application",
            )));
        }
        redis::connection(&self.connection).map_err(RateLimitError::store)
    }

    /// A sorted-set member unique to this hit, so two hits in one millisecond both count.
    fn member(timestamp: i64) -> Result<String, RateLimitError> {
        let suffix = crypto_for_rust_laravel::random::alphanumeric(12)
            .map_err(|error| RateLimitError::store(laravel::Error::msg(error.to_string())))?;
        Ok(format!("{timestamp}:{suffix}"))
    }
}

/// The leading integer of a member (`{timestamp}:{random}`), as PHP's `(int)` reads it.
fn leading_integer(member: &str) -> i64 {
    let digits: String = member
        .char_indices()
        .take_while(|(index, character)| character.is_ascii_digit() || (*index == 0 && *character == '-'))
        .map(|(_, character)| character)
        .collect();
    digits.parse().unwrap_or(0)
}

#[async_trait]
impl Store for RedisStore {
    async fn attempt(&self, limits: &[Limit], timestamp: i64) -> Result<AttemptResult, RateLimitError> {
        let connection = self.redis()?;
        let (keys, arguments) = Self::attempt_call(limits, timestamp, Self::member(timestamp)?);
        let mut script = connection.eval::<Vec<i64>>(ATTEMPT_SCRIPT);
        for key in keys {
            script = script.key(key);
        }
        for argument in arguments {
            script = script.arg(argument);
        }
        let reply = script.await.map_err(RateLimitError::store)?;
        let value = |index: usize| reply.get(index).copied().unwrap_or(0);
        if value(0) == 1 {
            return Ok(AttemptResult::allowed());
        }
        let strictest = usize::try_from(value(2)).unwrap_or(0);
        let limit = strictest
            .checked_sub(1)
            .and_then(|index| limits.get(index))
            .or_else(|| limits.first())
            .cloned()
            .unwrap_or_default();
        Ok(AttemptResult::deferred(
            value(1),
            limit,
            usize::try_from(value(3)).unwrap_or(0),
        ))
    }

    async fn hit(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        let connection = self.redis()?;
        let key = Self::key(owner);
        let _: i64 = connection
            .command("ZADD")
            .arg(&key)
            .arg(timestamp)
            .arg(Self::member(timestamp)?)
            .await
            .map_err(RateLimitError::store)?;
        // Drop entries older than the largest window so the set stays bounded, and refresh the
        // key's TTL so abandoned owners expire.
        let _: i64 = connection
            .command("ZREMRANGEBYSCORE")
            .arg(&key)
            .arg("-inf")
            .arg(timestamp.saturating_sub(RETENTION_SECONDS * 1_000))
            .await
            .map_err(RateLimitError::store)?;
        let _: i64 = connection
            .command("EXPIRE")
            .arg(&key)
            .arg(RETENTION_SECONDS)
            .await
            .map_err(RateLimitError::store)?;
        Ok(())
    }

    async fn hits(&self, owner: &str) -> Result<Vec<i64>, RateLimitError> {
        self.hits_since(owner, 0).await
    }

    async fn hits_since(&self, owner: &str, timestamp: i64) -> Result<Vec<i64>, RateLimitError> {
        let members: Vec<String> = self
            .redis()?
            .command("ZRANGEBYSCORE")
            .arg(Self::key(owner))
            .arg(timestamp)
            .arg("+inf")
            .await
            .map_err(RateLimitError::store)?;
        Ok(members.iter().map(|member| leading_integer(member)).collect())
    }

    async fn clear(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        let _: i64 = self
            .redis()?
            .command("ZREMRANGEBYSCORE")
            .arg(Self::key(owner))
            .arg("-inf")
            .arg(timestamp)
            .await
            .map_err(RateLimitError::store)?;
        Ok(())
    }

    async fn penalize_until(&self, owner: &str, timestamp: i64) -> Result<(), RateLimitError> {
        let (keys, arguments) = Self::penalize_call(owner, timestamp);
        let mut script = self.redis()?.eval::<i64>(PENALIZE_SCRIPT);
        for key in keys {
            script = script.key(key);
        }
        for argument in arguments {
            script = script.arg(argument);
        }
        script.await.map_err(RateLimitError::store)?;
        Ok(())
    }

    async fn penalized_until(&self, owner: &str) -> Result<Option<i64>, RateLimitError> {
        let value: Option<String> = self
            .redis()?
            .command("GET")
            .arg(Self::penalty_key(owner))
            .await
            .map_err(RateLimitError::store)?;
        Ok(value.and_then(|value| value.trim().parse().ok()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn members_read_as_their_leading_integer() {
        assert_eq!(leading_integer("1790000000123:abcDEF123456"), 1_790_000_000_123);
        assert_eq!(leading_integer("junk"), 0);
    }
}
