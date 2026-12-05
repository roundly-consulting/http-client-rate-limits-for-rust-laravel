//! Reading a server's backoff from response headers: the standard `Retry-After` (delta-seconds
//! or an HTTP-date) and the common `X-RateLimit-Remaining` / `X-RateLimit-Reset` pair. The PHP
//! twin's `RetryAfter` and adaptive limiter, pinned by the `backoff.json` golden.
//!
//! Header values are read as Guzzle's `getHeaderLine()` reads them: every value of the header,
//! each trimmed of spaces and tabs, joined with `", "`. Nothing here can panic or overflow,
//! whatever a server sends.

use std::time::UNIX_EPOCH;

use http::HeaderMap;

/// The longest wait honoured (a day, the largest window), so a hostile or broken header can
/// neither overflow the arithmetic nor stall a worker for years.
pub const MAX_SECONDS: i64 = 86_400;

/// `X-RateLimit-Reset` values at or above this (2001-09-09 as epoch seconds, ~31.7 years as a
/// delta) can only be absolute epoch timestamps.
const EPOCH_THRESHOLD_SECONDS: i64 = 1_000_000_000;

/// Seconds the `Retry-After` header asks for at `now_ms` (capped at [`MAX_SECONDS`]; a past
/// date is 0), or `None` when it is absent or unparseable.
///
/// Delta-seconds and the three HTTP-date forms (IMF-fixdate, RFC 850, asctime) are read; any
/// other text is unparseable.
pub fn seconds(headers: &HeaderMap, now_ms: i64) -> Option<i64> {
    let header = header_line(headers, "retry-after");

    if header.is_empty() {
        return None;
    }

    if header.bytes().all(|byte| byte.is_ascii_digit()) {
        // An absurd number saturates; the cap then brings it into range.
        return Some(cap(header.parse::<i64>().unwrap_or(i64::MAX)));
    }

    let date = httpdate::parse_http_date(&header).ok()?;
    let date_ms = match date.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_millis()).unwrap_or(i64::MAX),
        Err(before) => i64::try_from(before.duration().as_millis()).map_or(i64::MIN, |ms| -ms),
    };
    let wait_ms = date_ms.saturating_sub(now_ms);

    Some(cap(wait_ms.saturating_add(999).div_euclid(1_000).min(MAX_SECONDS)))
}

/// Clamps a wait to `[0, MAX_SECONDS]`.
pub fn cap(seconds: i64) -> i64 {
    seconds.clamp(0, MAX_SECONDS)
}

/// Seconds the server asks an adaptive limit to wait: `Retry-After` when it is readable, else,
/// once `X-RateLimit-Remaining` is down to zero, the `X-RateLimit-Reset` delta or epoch
/// (fractions round up). `None` (or 0) asks for no wait.
pub fn server_backoff_seconds(headers: &HeaderMap, now_ms: i64) -> Option<i64> {
    if let Some(retry_after) = seconds(headers, now_ms) {
        return Some(retry_after);
    }

    let remaining = header_line(headers, "x-ratelimit-remaining");

    if remaining.is_empty() || php_int_is_positive(&remaining) {
        return None;
    }

    let reset = header_line(headers, "x-ratelimit-reset");
    let reset_value = reset_seconds(&reset)?;
    let now_seconds = now_ms / 1_000;

    // A value ahead of our clock is an epoch still to come; an epoch-sized value at or behind it
    // has already passed (clock skew, a slow response), so it asks for no wait: read as a delta
    // it would stall the limiter for decades.
    if reset_value > now_seconds {
        return Some(cap(reset_value.saturating_sub(now_seconds)));
    }

    Some(if reset_value >= EPOCH_THRESHOLD_SECONDS {
        0
    } else {
        reset_value
    })
}

/// Every value of the header, trimmed and joined with `", "`; empty when it is absent.
pub(crate) fn header_line(headers: &HeaderMap, name: &str) -> String {
    headers
        .get_all(name)
        .iter()
        .map(|value| {
            String::from_utf8_lossy(value.as_bytes())
                .trim_matches([' ', '\t'])
                .to_owned()
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// `whole[.fraction]` seconds, rounded up; `None` for anything else (a sign, a space, a word).
/// The whole part saturates at `i64::MAX` for an absurd header.
fn reset_seconds(reset: &str) -> Option<i64> {
    let (whole, fraction) = reset.split_once('.').unwrap_or((reset, ""));
    let digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());

    if whole.is_empty() || !digits(whole) || (reset.contains('.') && (fraction.is_empty() || !digits(fraction))) {
        return None;
    }

    let seconds = whole.parse::<i64>().unwrap_or(i64::MAX);

    Some(if fraction.bytes().any(|byte| byte != b'0') {
        seconds.saturating_add(1)
    } else {
        seconds
    })
}

/// Whether PHP's `(int) $value > 0`: PHP reads the leading number of a string (whitespace, a
/// sign, digits, a fraction, an exponent) and ignores the rest; no number reads as 0.
fn php_int_is_positive(value: &str) -> bool {
    let text = value.trim_start_matches([' ', '\t', '\n', '\r', '\u{0B}', '\u{0C}']);
    let bytes = text.as_bytes();
    let mut end = 0;

    if matches!(bytes.first(), Some(b'+' | b'-')) {
        end += 1;
    }
    let digits_start = end;
    while bytes.get(end).is_some_and(u8::is_ascii_digit) {
        end += 1;
    }
    let mut mantissa_digits = end - digits_start;
    if bytes.get(end) == Some(&b'.') {
        let fraction_start = end + 1;
        let mut cursor = fraction_start;
        while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
            cursor += 1;
        }
        mantissa_digits += cursor - fraction_start;
        end = cursor;
    }
    if mantissa_digits == 0 {
        return false;
    }
    if matches!(bytes.get(end), Some(b'e' | b'E')) {
        let mut cursor = end + 1;
        if matches!(bytes.get(cursor), Some(b'+' | b'-')) {
            cursor += 1;
        }
        let exponent_start = cursor;
        while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
            cursor += 1;
        }
        if cursor > exponent_start {
            end = cursor;
        }
    }

    // PHP casts an infinite or NaN float to 0.
    text.get(..end)
        .and_then(|number| number.parse::<f64>().ok())
        .is_some_and(|number| number.is_finite() && number >= 1.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn php_reads_the_leading_number() {
        for (value, positive) in [
            ("1", true),
            (" 1", true),
            ("5abc", true),
            ("1e3", true),
            ("0.5e1", true),
            ("5.", true),
            ("abc", false),
            ("0.5", false),
            ("-1", false),
            ("0e5", false),
            ("0x1A", false),
            (".", false),
            ("+", false),
            ("1e999", false),
            ("", false),
        ] {
            assert_eq!(php_int_is_positive(value), positive, "{value:?}");
        }
    }

    #[test]
    fn reset_values_read_strictly() {
        assert_eq!(reset_seconds("12"), Some(12));
        assert_eq!(reset_seconds("1.0"), Some(1));
        assert_eq!(reset_seconds("1.000001"), Some(2));
        assert_eq!(reset_seconds("1."), None);
        assert_eq!(reset_seconds(".5"), None);
        assert_eq!(reset_seconds("-5"), None);
        assert_eq!(reset_seconds("1.2.3"), None);
        assert_eq!(reset_seconds("99999999999999999999.5"), Some(i64::MAX));
    }
}
