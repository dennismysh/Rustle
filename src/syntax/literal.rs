//! Reading dates, instants, durations and decimals from text.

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

/// A duration in the form of ISO 8601, such as `PT1.5S` or `P1DT2H`, in microseconds. Years and months have no fixed
/// length, so they aren't read. A sign can stand before all of it, or before a part as in `P-1DT23H`.
pub fn parse_duration(s: &str) -> Option<i64> {
    let sign = |s: &str| match s.as_bytes().first() {
        Some(b'-') => (-1, 1),
        Some(b'+') => (1, 1),
        _ => (1, 0),
    };
    let (all, skip) = sign(s);
    let mut rest = s[skip..].strip_prefix('P')?;
    let mut units = [('W', 604_800), ('D', 86_400), ('T', 0), ('H', 3600), ('M', 60), ('S', 1)].iter();
    let (mut sum, mut parts, mut time) = (0i128, 0, false);
    while !rest.is_empty() {
        if let Some(r) = rest.strip_prefix('T') {
            units.find(|u| u.0 == 'T')?;
            (rest, time, parts) = (r, true, 0);
            continue;
        }
        let (one, skip) = sign(rest);
        let end = rest.find(|c: char| c.is_ascii_uppercase())?;
        let (n, unit) = (rest.get(skip..end)?, rest[end..].chars().next()?);
        // Each unit comes once and in this order.
        let (unit, seconds) = units.find(|u| u.0 == unit)?;
        // `P5M` is five months.
        (*unit != 'T' && time == "HMS".contains(*unit)).then_some(())?;
        let (whole, frac) = match n.split_once('.') {
            Some((a, b)) if *unit == 'S' && !b.is_empty() => (a, b),
            Some(_) => return None,
            None => (n, ""),
        };
        let digits = |s: &str| s.bytes().all(|c| c.is_ascii_digit());
        (!whole.is_empty() && whole.len() < 20 && digits(whole) && digits(frac)).then_some(())?;
        let frac = format!("{:0<6}", &frac[..frac.len().min(6)]);
        sum += one * (whole.parse::<i128>().ok()? * seconds * 1_000_000 + frac.parse::<i128>().ok()?);
        (rest, parts) = (&rest[end + 1..], parts + 1);
    }
    if parts == 0 { None } else { i64::try_from(all * sum).ok() }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_have_parts_in_order() {
        const S: i64 = 1_000_000;
        for (s, want) in [
            ("P0D", 0),
            ("PT1.5S", 1_500_000),
            ("PT0.000001S", 1),
            ("-PT0.5S", -500_000),
            ("PT-0.5S", -500_000),
            ("P1DT2H3M4.000005S", 93_784 * S + 5),
            ("P-1DT23H59M59S", -S),
            ("P2W", 1_209_600 * S),
            ("PT5M", 300 * S),
            ("+PT1.1234567S", 1_123_456),
            ("PT9223372036854.775807S", i64::MAX),
            ("-PT9223372036854.775808S", i64::MIN),
        ] {
            assert_eq!(parse_duration(s), Some(want), "{s}");
        }
        for s in [
            "",
            "P",
            "PT",
            "P1DT",
            "P1T",
            "P1T2S",
            "-",
            "5",
            "P5M",
            "P1Y",
            "PT1D",
            "P1H",
            "PT1M1H",
            "PT1S1S",
            "PT1.S",
            "PT.5S",
            "PT1.5M",
            "PT1",
            "pt1s",
            " PT1S",
            "P1D2",
            "PT--1S",
            "PTT1S",
            "PT1é",
            "é",
            "PéD",
            "PT9223372036854.775808S",
            "PT99999999999999999999S",
            "1 day",
            "PT1,5S",
        ] {
            assert_eq!(parse_duration(s), None, "{s}");
        }
    }
}
