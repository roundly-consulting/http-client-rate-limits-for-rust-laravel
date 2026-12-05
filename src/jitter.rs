//! The randomness jitter draws from.

use std::fmt;

/// A source of random waits for jitter. Tests swap in a fixed one.
pub trait Randomizer: Send + Sync + fmt::Debug {
    /// A random integer between `min` and `max`, both included.
    fn between(&self, min: i64, max: i64) -> i64;
}

/// The default source: the operating system's CSPRNG (crypto's), so spreads can't be predicted.
#[derive(Debug, Clone, Copy, Default)]
pub struct RandomRandomizer;

impl Randomizer for RandomRandomizer {
    fn between(&self, min: i64, max: i64) -> i64 {
        if min >= max {
            return min;
        }
        let span = max.abs_diff(min).saturating_add(1);
        // Rejection sampling keeps every value equally likely; a failed read keeps the minimum.
        let zone = u64::MAX - (u64::MAX % span);
        for _ in 0..16 {
            let Ok(bytes) = crypto_for_rust_laravel::random::bytes(8) else {
                return min;
            };
            let mut word = [0_u8; 8];
            word.copy_from_slice(bytes.get(..8).unwrap_or(&[0; 8]));
            let draw = u64::from_le_bytes(word);
            if draw < zone {
                return min.saturating_add_unsigned(draw % span);
            }
        }
        min
    }
}

/// A randomizer that always answers `value` (for tests and goldens).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixedRandomizer(pub i64);

impl Randomizer for FixedRandomizer {
    fn between(&self, _min: i64, _max: i64) -> i64 {
        self.0
    }
}
