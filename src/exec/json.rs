//! Reading values out of JSON text.
//!
//! JSON stays text until a query gives a part of it a type. Finding that part skips over everything else without
//! copying it, and numbers keep the digits they were written with. The text is known to be JSON by then, but nothing
//! here goes wrong if it isn't: what can't be read is missing.
use crate::core::{Read, Step};
use crate::syntax::literal::{coarse, parse_date, parse_instant};
use datafusion::arrow::array::*;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::*;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::writer::{Encoder, EncoderFactory, EncoderOptions, NullableEncoder};
use datafusion::common::Result;
use datafusion::logical_expr::*;
use std::borrow::Cow;
use std::sync::Arc;

/// The most digits after the point that `decimal` can keep, leaving 18 before it.
pub const MAX_PLACES: u8 = 20;

fn space(b: &[u8], mut i: usize) -> usize {
    while matches!(b.get(i), Some(b' ' | b'\t' | b'\n' | b'\r')) {
        i += 1;
    }
    i
}

/// Where the string that starts at `i` ends.
fn string(b: &[u8], mut i: usize) -> Option<usize> {
    i += 1;
    loop {
        match b.get(i)? {
            b'"' => return Some(i + 1),
            b'\\' => i += 2,
            _ => i += 1,
        }
    }
}

/// Where the value that starts at `i` ends.
fn value(b: &[u8], mut i: usize) -> Option<usize> {
    match b.get(i)? {
        b'"' => string(b, i),
        b'{' | b'[' => {
            let mut depth = 0;
            loop {
                match b.get(i)? {
                    b'"' => {
                        i = string(b, i)?;
                        continue;
                    }
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => depth -= 1,
                    _ => {}
                }
                i += 1;
                if depth == 0 {
                    return Some(i);
                }
            }
        }
        _ => {
            let end = |c: &u8| matches!(c, b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r');
            let n = b[i..].iter().position(end).unwrap_or(b.len() - i);
            (n > 0).then_some(i + n)
        }
    }
}

/// The text of a JSON string.
pub(crate) fn unquote(s: &str) -> Option<Cow<'_, str>> {
    let inner = s.strip_prefix('"')?.strip_suffix('"')?;
    if inner.contains('\\') { serde_json::from_str(s).ok().map(Cow::Owned) } else { Some(Cow::Borrowed(inner)) }
}

/// Calls `f` with each part of an object or list: its name, if it has one, and its value.
fn each<'a>(s: &'a str, mut f: impl FnMut(Option<&'a str>, &'a str)) -> Option<()> {
    let b = s.as_bytes();
    let object = match b.first()? {
        b'{' => true,
        b'[' => false,
        _ => return None,
    };
    let mut i = space(b, 1);
    if matches!(b.get(i)?, b'}' | b']') {
        return Some(());
    }
    loop {
        let mut name = None;
        if object {
            if b.get(i)? != &b'"' {
                return None;
            }
            let end = string(b, i)?;
            name = Some(s.get(i..end)?);
            i = space(b, end);
            if b.get(i)? != &b':' {
                return None;
            }
            i = space(b, i + 1);
        }
        let end = value(b, i)?;
        f(name, s.get(i..end)?);
        i = space(b, end);
        match b.get(i)? {
            b',' => i = space(b, i + 1),
            _ => return Some(()),
        }
    }
}

/// The parts of an object or list, each with its name or nothing.
pub fn items(s: &str) -> Vec<(String, String)> {
    let mut out = vec![];
    each(s, |n, v| out.push((n.and_then(unquote).unwrap_or_default().into_owned(), v.into())));
    out
}

/// JSON as a test writes it, with one way to write each value: fields by name, and numbers without needless zeros.
pub fn tidy(s: &str) -> String {
    match kind(Some(s)) {
        "object" => {
            let mut all = items(s);
            all.sort();
            let plain = |n: &str| {
                n.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                    && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            };
            let all = all.iter().map(|(n, v)| {
                let n = if plain(n) { n.clone() } else { serde_json::Value::from(&n[..]).to_string() };
                format!("{n}: {}", tidy(v))
            });
            format!("{{ {} }}", all.collect::<Vec<_>>().join(", "))
        }
        "list" => format!("[{}]", items(s).iter().map(|x| tidy(&x.1)).collect::<Vec<_>>().join(", ")),
        "text" => unquote(s).map_or(s.into(), |t| serde_json::Value::from(&*t).to_string()),
        "number" => {
            let Some((neg, digits, power)) = number(s) else { return s.into() };
            let sign = if neg { "-" } else { "" };
            match power {
                0..=40 => format!("{sign}{digits}{}", "0".repeat(power as usize)),
                -40..0 => {
                    let after = -power as usize;
                    let digits = format!("{digits:0>0$}", after + 1);
                    let (a, b) = digits.split_at(digits.len() - after);
                    format!("{sign}{a}.{b}")
                }
                _ => format!("{sign}{digits}e{power}"),
            }
        }
        "bool" => s.into(),
        _ => "none".into(),
    }
}

/// The value at the end of these steps. Of two fields with one name the last counts, as in most readers of JSON.
pub(crate) fn find<'a>(s: &'a str, steps: &[Step]) -> Option<&'a str> {
    let mut now = s.trim_matches([' ', '\t', '\n', '\r']);
    for step in steps {
        let mut found = None;
        match step {
            Step::Field(want) if now.starts_with('{') => {
                each(now, |n, v| {
                    if n.and_then(unquote).is_some_and(|n| n == want.as_str()) {
                        found = Some(v);
                    }
                })?;
            }
            Step::At(want) if now.starts_with('[') => {
                let mut i = 0;
                each(now, |_, v| {
                    if i == *want {
                        found = Some(v);
                    }
                    i += 1;
                })?;
            }
            _ => {}
        }
        now = found?;
    }
    Some(now)
}

/// What JSON calls a number: whether it's negative, its digits before and after the point, and its exponent.
fn split(s: &str) -> Option<(bool, &str, &str, &str)> {
    let (neg, rest) = s.strip_prefix('-').map_or((false, s), |r| (true, r));
    let (digits, e) = match rest.find(['e', 'E']) {
        Some(i) => (&rest[..i], rest[i + 1..].strip_prefix('+').unwrap_or(&rest[i + 1..])),
        None => (rest, "0"),
    };
    let (a, b) = digits.split_once('.').unwrap_or((digits, "0"));
    let all = |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit());
    let fine = all(a) && all(b) && all(e.strip_prefix('-').unwrap_or(e)) && (a.len() == 1 || !a.starts_with('0'));
    fine.then_some((neg, a, b, e))
}

/// The digits of a number and the power of ten to multiply them by.
pub(crate) fn number(s: &str) -> Option<(bool, String, i64)> {
    let (neg, a, b, e) = split(s)?;
    let whole = format!("{a}{b}");
    let short = whole.trim_start_matches('0').trim_end_matches('0');
    let cut = whole.trim_start_matches('0').len() - short.len();
    if short.is_empty() {
        return Some((false, "0".into(), 0));
    }
    // An exponent too long to read is as good as one that doesn't fit.
    let e: i64 = e.parse().unwrap_or(if e.starts_with('-') { -1_000_000 } else { 1_000_000 });
    Some((neg, short.into(), e.clamp(-1_000_000, 1_000_000) - b.len() as i64 + cut as i64))
}

/// A number in units of the last of `places` digits after the point. A tie goes to the even digit.
pub(crate) fn scaled(s: &str, places: u8, round: bool) -> Option<i128> {
    let (neg, digits, power) = number(s)?;
    let shift = power + places as i64;
    if digits.len() as i64 + shift > 38 {
        return None;
    }
    let n = if shift >= 0 {
        digits.parse::<i128>().ok()? * 10i128.pow(shift as u32)
    } else {
        if !round {
            return None;
        }
        let keep = digits.len() as i64 + shift;
        let (kept, rest) = digits.split_at(keep.max(0) as usize);
        let n: i128 = if kept.is_empty() { 0 } else { kept.parse().ok()? };
        // `rest` has no zeros at its end, so a half is exactly "5".
        let up = keep >= 0 && if rest == "5" { n % 2 == 1 } else { rest.as_bytes()[0] >= b'5' };
        n + up as i128
    };
    Some(if neg { -n } else { n })
}

/// A number, or a text that holds one.
fn number_text(s: &str) -> Option<Cow<'_, str>> {
    if s.starts_with('"') { unquote(s) } else { Some(Cow::Borrowed(s)) }
}

/// An instant with `Z` or a distance from it, such as `+02:00`.
pub(crate) fn instant(s: &str) -> Option<i64> {
    let s = &*coarse(s);
    if let Some(t) = parse_instant(s) {
        return Some(t);
    }
    let (at, off) = s.split_at_checked(s.len().checked_sub(6)?)?;
    let sign = match off.as_bytes()[0] {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let (h, m) = off[1..].split_once(':')?;
    let (h, m): (i64, i64) = (h.parse().ok()?, m.parse().ok()?);
    (h < 24 && m < 60).then_some(())?;
    Some(parse_instant(&format!("{at}Z"))? - sign * (h * 60 + m) * 60_000_000)
}

fn kind(s: Option<&str>) -> &'static str {
    match s.and_then(|s| s.bytes().next()) {
        Some(b'{') => "object",
        Some(b'[') => "list",
        Some(b'"') => "text",
        Some(b't' | b'f') => "bool",
        Some(b'-' | b'0'..=b'9') => "number",
        _ => "none",
    }
}

fn texts(a: &ColumnarValue, rows: usize) -> Result<ArrayRef> {
    Ok(cast(&a.to_array(rows)?, &DataType::Utf8)?)
}

/// One value read from JSON, as text. Postgres reads with this too, so that both say the same.
pub fn pick(s: &str, steps: &[Step], read: Read) -> Option<String> {
    let found = find(s, steps);
    match read {
        Read::Json => return Some(found.unwrap_or("null").into()),
        Read::Kind => return Some(kind(found).into()),
        _ => {}
    }
    let s = found?;
    let word = || unquote(s).map(Cow::into_owned);
    match read {
        Read::Text if kind(Some(s)) == "number" => Some(s.into()),
        Read::Text => word(),
        Read::Int => Some(i64::try_from(scaled(&number_text(s)?, 0, false)?).ok()?.to_string()),
        Read::Decimal(places) => decimal_text(&number_text(s)?, places),
        Read::Bool => matches!(s, "true" | "false").then(|| s.into()),
        Read::Date => word().filter(|s| parse_date(s).is_some()),
        Read::Instant => instant(&word()?).map(|t| t.to_string()),
        Read::Json | Read::Kind => unreachable!("returned above"),
    }
}

/// A number with this many digits after the point.
pub(crate) fn decimal_text(s: &str, places: u8) -> Option<String> {
    let n = scaled(s, places, true).filter(|n| n.abs() < 10i128.pow(38))?;
    Some(format!("{n}e-{places}"))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonFn {
    steps: Vec<Step>,
    read: Read,
    sig: Signature,
}

pub fn arrow(read: Read) -> DataType {
    match read {
        Read::Json | Read::Text | Read::Kind => DataType::Utf8,
        Read::Int => DataType::Int64,
        Read::Decimal(s) => DataType::Decimal128(38, s as i8),
        Read::Bool => DataType::Boolean,
        Read::Date => DataType::Date32,
        Read::Instant => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
    }
}

impl ScalarUDFImpl for JsonFn {
    fn name(&self) -> &str {
        "json"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(arrow(self.read))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let a = texts(&args.args[0], args.number_rows)?;
        let a = a.as_string::<i32>();
        let found = a.iter().map(|s| s.map(|s| find(s, &self.steps)));
        // A row without JSON has no answer. One whose JSON lacks the value has one that says so.
        let some = found.clone().map(Option::flatten);
        let word = |s: &str| unquote(s).map(Cow::into_owned);
        Ok(ColumnarValue::Array(match self.read {
            Read::Json => {
                let out: StringArray = found.map(|s| Some(s?.unwrap_or("null"))).collect();
                Arc::new(out)
            }
            Read::Kind => {
                let out: StringArray = found.map(|s| Some(kind(s.flatten()))).collect();
                Arc::new(out)
            }
            Read::Text => {
                let text = |s| match kind(Some(s)) {
                    "text" => unquote(s),
                    "number" => Some(Cow::Borrowed(s)),
                    _ => None,
                };
                let out: StringArray = some.map(|s| text(s?)).collect();
                Arc::new(out)
            }
            Read::Int => {
                let int = |s| i64::try_from(scaled(&number_text(s)?, 0, false)?).ok();
                Arc::new(some.map(|s| int(s?)).collect::<Int64Array>())
            }
            Read::Decimal(places) => {
                let most = 10i128.pow(38);
                let dec = |s| scaled(&number_text(s)?, places, true).filter(|n| n.abs() < most);
                let out: Decimal128Array = some.map(|s| dec(s?)).collect();
                Arc::new(out.with_data_type(arrow(self.read)))
            }
            Read::Bool => {
                let bool = |s| match s {
                    "true" => Some(true),
                    "false" => Some(false),
                    _ => None,
                };
                Arc::new(some.map(|s| bool(s?)).collect::<BooleanArray>())
            }
            Read::Date => Arc::new(some.map(|s| parse_date(&word(s?)?)).collect::<Date32Array>()),
            Read::Instant => {
                let out: TimestampMicrosecondArray = some.map(|s| instant(&word(s?)?)).collect();
                Arc::new(out.with_timezone("UTC"))
            }
        }))
    }
}

/// The value at the end of `steps` in a column of JSON. Steps into a value that was itself reached by steps are taken
/// together, so the text is read once.
pub fn json(e: Expr, steps: &[Step], read: Read) -> Expr {
    if let Expr::ScalarFunction(f) = &e
        && let Some(JsonFn { steps: first, read: Read::Json, .. }) = f.func.inner().downcast_ref::<JsonFn>()
    {
        return json(f.args[0].clone(), &[first, steps].concat(), read);
    }
    let sig = Signature::any(1, Volatility::Immutable);
    ScalarUDF::from(JsonFn { steps: steps.to_vec(), read, sig }).call(vec![e])
}

/// The parts of a list with their places, or of an object with their names.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PartsFn {
    names: bool,
    sig: Signature,
}

pub const PLACE: &str = "place";
pub const VALUE: &str = "value";

impl PartsFn {
    fn fields(&self) -> Fields {
        let place = if self.names { DataType::Utf8 } else { DataType::Int64 };
        vec![Field::new(PLACE, place, true), Field::new(VALUE, DataType::Utf8, true)].into()
    }
}

impl ScalarUDFImpl for PartsFn {
    fn name(&self) -> &str {
        if self.names { "json_entries" } else { "json_items" }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(Arc::new(Field::new("item", DataType::Struct(self.fields()), true))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let a = texts(&args.args[0], args.number_rows)?;
        let mut ends = vec![0];
        let (mut names, mut places) = (StringBuilder::new(), Int64Builder::new());
        let mut values = StringBuilder::new();
        for s in a.as_string::<i32>() {
            let mut all: Vec<(Option<Cow<str>>, &str)> = vec![];
            let s = s.and_then(|s| find(s, &[])).filter(|s| s.starts_with(if self.names { '{' } else { '[' }));
            if let Some(s) = s {
                each(s, |n, v| all.push((n.and_then(unquote), v)));
            }
            if self.names {
                // The last of two fields with one name counts.
                let mut last = std::collections::HashMap::new();
                all.iter().enumerate().for_each(|(i, x)| _ = last.insert(x.0.clone(), i));
                let mut i = 0;
                all.retain(|x| {
                    i += 1;
                    x.0.is_some() && last[&x.0] == i - 1
                });
            }
            for (i, (n, v)) in all.iter().enumerate() {
                match n {
                    Some(n) => names.append_value(n),
                    None => places.append_value(i as i64),
                }
                values.append_value(v);
            }
            ends.push(ends[ends.len() - 1] + all.len());
        }
        let place: ArrayRef = if self.names { Arc::new(names.finish()) } else { Arc::new(places.finish()) };
        let rows = StructArray::try_new(self.fields(), vec![place, Arc::new(values.finish())], None)?;
        let lengths = ends.windows(2).map(|w| w[1] - w[0]);
        let offsets = datafusion::arrow::buffer::OffsetBuffer::<i32>::from_lengths(lengths);
        let item = Arc::new(Field::new("item", rows.data_type().clone(), true));
        Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(item, offsets, Arc::new(rows), None)?)))
    }
}

pub fn parts(e: Expr, names: bool) -> Expr {
    ScalarUDF::from(PartsFn { names, sig: Signature::any(1, Volatility::Immutable) }).call(vec![e])
}

/// Whether text is JSON. However deep it goes, this needs no more of the program's stack.
fn is_json(s: &str) -> bool {
    let b = s.as_bytes();
    let text = |start: usize| {
        let end = string(b, start)?;
        let mut i = start + 1;
        while i < end - 1 {
            i += match b[i] {
                b'\\' if b[i + 1] == b'u' => b.get(i + 2..i + 6)?.iter().all(u8::is_ascii_hexdigit).then_some(6)?,
                b'\\' => b"\"\\/bfnrt".contains(&b[i + 1]).then_some(2)?,
                c => (c >= b' ').then_some(1)?,
            };
        }
        Some(end)
    };
    let name = |i: usize| {
        let i = space(b, if b.get(i)? == &b'"' { text(i)? } else { None? });
        (b.get(i)? == &b':').then_some(i + 1)
    };
    let whole = || {
        // How each object and list around the current value has to end.
        let (mut open, mut i) = (vec![], 0);
        loop {
            i = space(b, i);
            match b.get(i)? {
                c @ (b'{' | b'[') => {
                    let close = c + 2;
                    i = space(b, i + 1);
                    if b.get(i)? != &close {
                        open.push(close);
                        if close == b'}' {
                            i = name(i)?;
                        }
                        continue;
                    }
                    i += 1;
                }
                b'"' => i = text(i)?,
                _ => {
                    let end = value(b, i)?;
                    let word = s.get(i..end)?;
                    (["true", "false", "null"].contains(&word) || split(word).is_some()).then_some(())?;
                    i = end;
                }
            }
            loop {
                i = space(b, i);
                let Some(close) = open.last() else { return (i == b.len()).then_some(()) };
                match b.get(i)? {
                    b',' => {
                        i = space(b, i + 1);
                        if *close == b'}' {
                            i = name(i)?;
                        }
                        break;
                    }
                    c if c == close => {
                        open.pop();
                        i += 1;
                    }
                    _ => return None,
                }
            }
        }
    };
    whole().is_some()
}

/// Whether text is a JSON object or list.
pub fn is_nested(s: &str) -> bool {
    s.trim_start().starts_with(['{', '[']) && is_json(s)
}

/// Whether a column holds JSON.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ValidFn {
    sig: Signature,
}

impl ScalarUDFImpl for ValidFn {
    fn name(&self) -> &str {
        "is_json"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let a = texts(&args.args[0], args.number_rows)?;
        Ok(ColumnarValue::Array(Arc::new(
            a.as_string::<i32>().iter().map(|s| s.map(is_json)).collect::<BooleanArray>(),
        )))
    }
}

pub fn valid(e: Expr) -> Expr {
    ScalarUDF::from(ValidFn { sig: Signature::any(1, Volatility::Immutable) }).call(vec![e])
}

/// Writes JSON as it is, rather than as a text that holds it. In a result it has the type Binary, which nothing else
/// in Rustle has.
#[derive(Debug)]
pub struct Raw;

struct RawEncoder<'a>(&'a BinaryArray);

impl Encoder for RawEncoder<'_> {
    fn encode(&mut self, i: usize, out: &mut Vec<u8>) {
        write(self.0.value(i), out);
    }
}

/// Adds JSON without the spaces between its parts.
fn write(s: &[u8], out: &mut Vec<u8>) {
    if !std::str::from_utf8(s).is_ok_and(is_json) {
        // Only without checking the data. As a text it can't break the line it stands in.
        return serde_json::to_writer(out, &String::from_utf8_lossy(s)).expect("writing to memory");
    }
    let (mut quoted, mut escaped) = (false, false);
    for &c in s {
        if quoted || !c.is_ascii_whitespace() {
            out.push(c);
        }
        quoted ^= c == b'"' && !escaped;
        escaped = c == b'\\' && !escaped;
    }
}

/// The same JSON on one line.
#[cfg(not(target_family = "wasm"))]
pub fn compact(s: &[u8]) -> String {
    let mut out = vec![];
    write(s, &mut out);
    String::from_utf8(out).expect("JSON is valid text")
}

impl EncoderFactory for Raw {
    fn make_default_encoder<'a>(
        &self,
        _: &'a FieldRef,
        a: &'a dyn Array,
        _: &'a EncoderOptions,
    ) -> std::result::Result<Option<NullableEncoder<'a>>, ArrowError> {
        Ok(a.as_binary_opt::<i32>().map(|b| NullableEncoder::new(Box::new(RawEncoder(b)), b.nulls().cloned())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_keep_their_digits() {
        for (s, places, want) in [
            ("1.005", 2, Some(100)),
            ("1.015", 2, Some(102)),
            ("1.0050000000000000000001", 2, Some(101)),
            ("-0.5", 0, Some(0)),
            ("-1.5", 0, Some(-2)),
            ("0.05", 0, Some(0)),
            ("0.6", 0, Some(1)),
            ("0.06", 0, Some(0)),
            ("1e3", 2, Some(100_000)),
            ("12E-1", 1, Some(12)),
            ("1e999999999999999999999", 0, None),
            ("1e-999999999999999999999", 0, Some(0)),
            ("0e999", 3, Some(0)),
            ("007", 0, None),
            ("1.", 0, None),
            (".5", 0, None),
            ("+1", 0, None),
            ("", 0, None),
            ("-", 0, None),
            ("NaN", 0, None),
        ] {
            assert_eq!(scaled(s, places, true), want, "{s}");
        }
        assert_eq!(scaled("5.0", 0, false), Some(5));
        assert_eq!(scaled("5.1", 0, false), None);
        assert_eq!(scaled(&"9".repeat(38), 0, false), Some(10i128.pow(38) - 1));
        assert_eq!(scaled(&"9".repeat(39), 0, false), None);
    }

    #[test]
    fn broken_text_is_missing() {
        let field = [Step::Field("a".into())];
        let whole = r#" { "b" : [1, {"a": "}"}] , "a" : { "x\"" : "é" } , "c":-1.5e3} "#;
        assert_eq!(find(whole, &field), Some(r#"{ "x\"" : "é" }"#));
        // Every piece of it, and it with every byte replaced, is read without a panic.
        for (i, _) in whole.char_indices() {
            for s in [whole[..i].to_string(), whole[i..].to_string(), format!("{}\\{}", &whole[..i], &whole[i..])] {
                find(&s, &field);
                find(&s, &[Step::Field("b".into()), Step::At(1), Step::Field("a".into())]);
                number(&s);
                instant(&s);
                each(&s, |n, _| _ = n.and_then(unquote));
            }
        }
    }

    #[test]
    fn json_can_be_deep() {
        let deep = format!("{}1{}", "[".repeat(100_000), "]".repeat(100_000));
        assert!(is_json(&deep) && !is_json(&deep[1..]));
        assert_eq!(find(&deep, &[Step::At(0), Step::At(0)]), Some(&deep[2..deep.len() - 2]));
    }

    #[test]
    fn instants_can_have_an_offset() {
        assert_eq!(instant("2026-01-31T02:30:00+02:00"), parse_instant("2026-01-31T00:30:00Z"));
        assert_eq!(instant("2026-01-31T02:30:00.5-00:30"), parse_instant("2026-01-31T03:00:00.5Z"));
        assert_eq!(instant("2026-01-31T02:30:00.123456789+02:00"), parse_instant("2026-01-31T00:30:00.123456Z"));
        assert_eq!(instant("2026-01-31T00:30:00.1234569Z"), parse_instant("2026-01-31T00:30:00.123456Z"));
        for bad in [
            "2026-01-31T02:30:00.1234567x9Z",
            "2026-01-31",
            "2026-01-31T02:30:00",
            "2026-01-31T02:30:00+2:00",
            "é+02:00",
            "",
        ] {
            assert_eq!(instant(bad), None, "{bad}");
        }
    }
}
