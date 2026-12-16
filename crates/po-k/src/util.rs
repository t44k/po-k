//! Time helpers shared by the server and the client.

/// UTC ISO-8601 with second precision; matches what we emit in events.
pub fn now_iso() -> String {
    chrono_lite::iso(now_epoch())
}

pub fn iso(epoch_secs: u64) -> String {
    chrono_lite::iso(epoch_secs)
}

pub fn now_epoch() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// ISO-8601 timestamp `secs` seconds from now (lexicographically comparable
/// with every other timestamp this crate writes).
pub fn iso_in(secs: i64) -> String {
    let t = (now_epoch() as i64 + secs).max(0) as u64;
    chrono_lite::iso(t)
}

/// Epoch seconds of a timestamp this crate wrote (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn parse_iso(s: &str) -> Option<u64> {
    chrono_lite::parse(s)
}

mod chrono_lite {
    //! Tiny no-dep ISO-8601 formatter. Year/month/day from epoch seconds via
    //! the proleptic Gregorian calendar (1970-2106 safe).
    pub fn iso(epoch_secs: u64) -> String {
        let days_since_epoch = (epoch_secs / 86_400) as i64;
        let secs_of_day = (epoch_secs % 86_400) as i64;
        let hour = secs_of_day / 3600;
        let minute = (secs_of_day % 3600) / 60;
        let second = secs_of_day % 60;
        let (y, m, d) = days_to_ymd(days_since_epoch + 719_468); // 0000-03-01 era
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            y, m, d, hour, minute, second
        )
    }

    /// Inverse of [`iso`] for the exact shape it writes; fractional seconds
    /// and offsets are not accepted.
    pub fn parse(s: &str) -> Option<u64> {
        let s = s.trim();
        let b = s.as_bytes();
        if b.len() != 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' || b[16] != b':' || b[19] != b'Z' {
            return None;
        }
        let num = |r: std::ops::Range<usize>| s.get(r)?.parse::<i64>().ok();
        let (y, m, d) = (num(0..4)?, num(5..7)?, num(8..10)?);
        let (hh, mm, ss) = (num(11..13)?, num(14..16)?, num(17..19)?);
        if !(1..=12).contains(&m) || !(1..=31).contains(&d) || hh > 23 || mm > 59 || ss > 60 {
            return None;
        }
        let days = days_from_civil(y, m as u32, d as u32);
        let secs = days * 86_400 + hh * 3600 + mm * 60 + ss;
        (secs >= 0).then_some(secs as u64)
    }

    fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
        let y = if m <= 2 { y - 1 } else { y };
        let era = if y >= 0 { y } else { y - 399 } / 400;
        let yoe = y - era * 400;
        let mp = (m as i64 + 9) % 12;
        let doy = (153 * mp + 2) / 5 + d as i64 - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        era * 146_097 + doe - 719_468
    }

    fn days_to_ymd(days: i64) -> (i64, u32, u32) {
        let era = if days >= 0 { days / 146_097 } else { (days - 146_096) / 146_097 };
        let doe = (days - era * 146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
        let y = (yoe as i64) + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
        let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
        let y = if m <= 2 { y + 1 } else { y };
        (y, m, d)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_known_dates() {
        assert_eq!(chrono_lite::iso(0), "1970-01-01T00:00:00Z");
        assert_eq!(chrono_lite::iso(1779710400), "2026-05-25T12:00:00Z");
    }

    #[test]
    fn parse_iso_round_trips_what_iso_writes() {
        for epoch in [0u64, 951_782_400, 1_777_777_777, 4_102_444_800] {
            let text = chrono_lite::iso(epoch);
            assert_eq!(parse_iso(&text), Some(epoch), "{text}");
        }
        assert_eq!(parse_iso("2026-09-09T10:00:00Z"), Some(1_788_948_000));
        assert_eq!(parse_iso("2026-09-09 10:00:00"), None);
        assert_eq!(parse_iso("garbage"), None);
    }
}
