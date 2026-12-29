//! Reading dates, instants and decimals from text.

/// Days since 1970-01-01, by Howard Hinnant's `days_from_civil`.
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
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    Some(era * 146097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719468)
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

pub fn parse_decimal(s: &str) -> Option<(i128, u8)> {
    let (neg, digits) = s.strip_prefix('-').map_or((false, s), |r| (true, r));
    let (a, b) = digits.split_once('.').unwrap_or((digits, ""));
    if a.is_empty() || a.len() + b.len() > 38 || !(a.bytes().chain(b.bytes())).all(|c| c.is_ascii_digit()) {
        return None;
    }
    let n: i128 = format!("{a}{b}").parse().ok()?;
    Some((if neg { -n } else { n }, b.len() as u8))
}
