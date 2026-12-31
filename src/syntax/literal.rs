//! Reading dates, instants and decimals from text.

use std::borrow::Cow;

/// Days since 1970-01-01.
pub fn parse_date(s: &str) -> Option<i32> {
    let mut p = s.split('-');
    let (y, m, d) = (p.next()?, p.next()?, p.next()?);
    if p.next().is_some() || y.len() != 4 || m.len() != 2 || d.len() != 2 {
        return None;
    }
    let (y, m, d): (i32, i32, i32) = (y.parse().ok()?, m.parse().ok()?, d.parse().ok()?);
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let len = match m {
        2 => 28 + leap as i32,
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => return None,
    };
    if d < 1 || d > len {
        return None;
    }
    Some(days(y as i64, m as i64, d as i64) as i32)
}

/// Days since 1970-01-01, by Howard Hinnant's `days_from_civil`.
pub fn days(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    era * 146097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719468
}

/// The year, month and day of such a number, by his `civil_from_days`.
pub fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + (m <= 2) as i64, m, doy - (153 * mp + 2) / 5 + 1)
}

pub fn parse_instant(s: &str) -> Option<i64> {
    let (date, time) = s.strip_suffix('Z')?.split_once('T')?;
    let (hms, frac) = time.split_once('.').unwrap_or((time, ""));
    let mut p = hms.split(':').map(|x| if x.len() == 2 { x.parse::<i64>().ok() } else { None });
    let (h, m, sec) = (p.next()??, p.next()??, p.next().unwrap_or(Some(0))?);
    if p.next().is_some() || h > 23 || m > 59 || sec > 59 || frac.len() > 6 {
        return None;
    }
    let us: i64 = if frac.is_empty() { 0 } else { format!("{frac:0<6}").parse().ok()? };
    Some((parse_date(date)? as i64 * 86400 + h * 3600 + m * 60 + sec) * 1_000_000 + us)
}

/// Data can be finer than a microsecond. What is left of it is cut off, as it is when a file holds nanoseconds.
pub fn coarse(s: &str) -> Cow<'_, str> {
    let Some(from) = s.find('.').map(|i| i + 1) else { return s.into() };
    let digits = s[from..].bytes().take_while(u8::is_ascii_digit).count();
    if digits <= 6 { s.into() } else { format!("{}{}", &s[..from + 6], &s[from + digits..]).into() }
}

pub fn parse_decimal(s: &str) -> Option<(i128, u8)> {
    let (neg, digits) = s.strip_prefix('-').map_or((false, s), |r| (true, r));
    let (a, b) = digits.split_once('.').unwrap_or((digits, ""));
    if a.is_empty() || a.len() + b.len() > 38 || !(a.bytes().chain(b.bytes())).all(|c| c.is_ascii_digit()) {
        return None;
    }
    let n: i128 = format!("{a}{b}").parse().ok()?;
    Some((if neg { -n } else { n }, b.len() as u8))
}
