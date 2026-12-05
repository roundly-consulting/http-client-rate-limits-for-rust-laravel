//! The window a limit counts its requests in.

use std::fmt;
use std::str::FromStr;

use enums_for_rust_laravel::Helpers;
use serde::{Deserialize, Serialize};

use crate::RateLimitError;

/// A limit's window: a second, a minute, an hour or a day. The serialized value is the PHP
/// twin's (`second`, `minute`, `hour`, `day`), and it is the suffix of every store key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, Helpers)]
#[serde(rename_all = "lowercase")]
pub enum Timespan {
    /// One second.
    #[default]
    Second,
    /// One minute.
    Minute,
    /// One hour.
    Hour,
    /// One day, the longest window.
    Day,
}

impl Timespan {
    /// Every window, shortest first.
    pub const ALL: [Self; 4] = [Self::Second, Self::Minute, Self::Hour, Self::Day];

    /// The value: `second`, `minute`, `hour` or `day`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Second => "second",
            Self::Minute => "minute",
            Self::Hour => "hour",
            Self::Day => "day",
        }
    }

    /// The window named `value`.
    ///
    /// # Errors
    ///
    /// [`RateLimitError::InvalidTimespan`] for anything but the four values.
    pub fn from_value(value: &str) -> Result<Self, RateLimitError> {
        Self::ALL
            .into_iter()
            .find(|timespan| timespan.as_str() == value)
            .ok_or_else(|| RateLimitError::InvalidTimespan {
                value: value.to_owned(),
            })
    }

    /// The window's length in milliseconds.
    pub fn length_in_ms(self) -> i64 {
        match self {
            Self::Second => 1_000,
            Self::Minute => 60_000,
            Self::Hour => 3_600_000,
            Self::Day => 86_400_000,
        }
    }
}

impl fmt::Display for Timespan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for Timespan {
    type Err = RateLimitError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::from_value(value)
    }
}
