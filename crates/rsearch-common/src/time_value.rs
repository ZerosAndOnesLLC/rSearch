//! OpenSearch time values (`500ms`, `1s`, `5m`, `1h`, `2d`, `-1`).

use std::time::Duration;

/// Parse an OpenSearch time value. `-1` is `Some(None)` (disabled, as
/// `refresh_interval: -1` means); an unparseable value is `None`.
pub fn parse_time_value(raw: &str) -> Option<Option<Duration>> {
    let raw = raw.trim();
    if raw == "-1" {
        return Some(None);
    }
    let split = raw.find(|c: char| !c.is_ascii_digit())?;
    let (num, unit) = raw.split_at(split);
    let n: u64 = num.parse().ok()?;
    let d = match unit {
        "nanos" => Duration::from_nanos(n),
        "micros" => Duration::from_micros(n),
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "m" => Duration::from_secs(n.checked_mul(60)?),
        "h" => Duration::from_secs(n.checked_mul(3600)?),
        "d" => Duration::from_secs(n.checked_mul(86_400)?),
        _ => return None,
    };
    Some(Some(d))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_values() {
        assert_eq!(parse_time_value("-1"), Some(None));
        assert_eq!(parse_time_value("5s"), Some(Some(Duration::from_secs(5))));
        assert_eq!(parse_time_value("250ms"), Some(Some(Duration::from_millis(250))));
        assert_eq!(parse_time_value("2m"), Some(Some(Duration::from_secs(120))));
        assert_eq!(parse_time_value("bogus"), None);
        assert_eq!(parse_time_value("5"), None);
    }
}
