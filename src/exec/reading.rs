//! Reading values out of plain text, and parts of it. What can't be read is missing.
use super::json::{arrow, decimal_text, instant, scaled};
use crate::core::Read;
use crate::error::Error;
use crate::syntax::literal::{parse_date, parse_duration};
use datafusion::arrow::array::*;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::*;
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::logical_expr::*;
use std::sync::Arc;

/// Numbers as people type them, such as ` +007` or `.5`, in the form that JSON has.
fn tidy(s: &str) -> Option<String> {
    let s = s.trim();
    let (sign, s) = match s.as_bytes().first()? {
        b'-' => ("-", &s[1..]),
        b'+' => ("", &s[1..]),
        _ => ("", s),
    };
    let s = s.strip_suffix('.').filter(|s| !s.is_empty()).unwrap_or(s);
    let short = s.trim_start_matches('0');
    // What starts with another sign, or with nothing before an exponent, is no number.
    if !s.starts_with(|c: char| c.is_ascii_digit() || c == '.') || s == "." {
        return None;
    }
    let zero = if short.starts_with(|c: char| c.is_ascii_digit()) { "" } else { "0" };
    Some(format!("{sign}{zero}{short}"))
}

fn moment(s: &str) -> Option<i64> {
    let s = s.trim().replacen(' ', "T", 1);
    instant(&s).or_else(|| instant(&format!("{s}Z")))
}

/// `count` characters from the one at `from`, counting from 1. What is outside of the text is left out.
fn part(s: &str, from: i64, count: i64) -> &str {
    let end = from.saturating_add(count.max(0)).max(1);
    let from = from.max(1);
    let at = |n: i64| {
        let n = usize::try_from(n - 1).unwrap_or(usize::MAX);
        s.char_indices().nth(n).map_or(s.len(), |c| c.0)
    };
    if end <= from { "" } else { &s[at(from)..at(end)] }
}

/// One value read from text, as text again. Postgres reads with this too, so that both say the same.
pub fn pick(s: &str, read: Read) -> Option<String> {
    match read {
        Read::Int => Some(i64::try_from(scaled(&tidy(s)?, 0, false)?).ok()?.to_string()),
        Read::Decimal(places) => decimal_text(&tidy(s)?, places),
        Read::Date => parse_date(s.trim()).map(|_| s.trim().into()),
        Read::Instant => moment(s).map(|t| t.to_string()),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ReadFn {
    read: Read,
    sig: Signature,
}

impl ScalarUDFImpl for ReadFn {
    fn name(&self) -> &str {
        "read"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(arrow(self.read))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let a = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let some = a.as_string::<i32>().iter();
        Ok(ColumnarValue::Array(match self.read {
            Read::Int => {
                let int = |s| i64::try_from(scaled(&tidy(s)?, 0, false)?).ok();
                Arc::new(some.map(|s| int(s?)).collect::<Int64Array>())
            }
            Read::Decimal(places) => {
                let most = 10i128.pow(38);
                let dec = |s| scaled(&tidy(s)?, places, true).filter(|n| n.abs() < most);
                Arc::new(some.map(|s| dec(s?)).collect::<Decimal128Array>().with_data_type(arrow(self.read)))
            }
            Read::Date => Arc::new(some.map(|s| parse_date(s?.trim())).collect::<Date32Array>()),
            Read::Instant => {
                Arc::new(some.map(|s| moment(s?)).collect::<TimestampMicrosecondArray>().with_timezone("UTC"))
            }
            r => return internal_err!("a text read as {r:?}"),
        }))
    }
}

pub fn read(e: Expr, read: Read) -> Expr {
    ScalarUDF::from(ReadFn { read, sig: Signature::any(1, Volatility::Immutable) }).call(vec![e])
}

/// A duration as Rustle and others write it, or a count of microseconds.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DurationFn {
    /// Whether what can't be read is an error.
    strict: bool,
    sig: Signature,
}

impl ScalarUDFImpl for DurationFn {
    fn name(&self) -> &str {
        if self.strict { "duration" } else { "try_duration" }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let a = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let one = |s: &str| {
            let n = parse_duration(s).or_else(|| s.trim().parse().ok());
            if n.is_none() && self.strict {
                return Err(DataFusionError::External(Box::new(Error::Data(format!("{s:?} isn't {DURATION}")))));
            }
            Ok(n)
        };
        let out = a.as_string::<i32>().iter().map(|s| s.map_or(Ok(None), one)).collect::<Result<Int64Array>>()?;
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// What a text has to be to count as a duration.
pub const DURATION: &str = "a duration like PT1.5S or P1DT2H, or a whole number of microseconds";

pub fn duration(e: Expr, strict: bool) -> Expr {
    ScalarUDF::from(DurationFn { strict, sig: Signature::any(1, Volatility::Immutable) }).call(vec![e])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct PartFn {
    sig: Signature,
}

impl ScalarUDFImpl for PartFn {
    fn name(&self) -> &str {
        "part"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let col = |i: usize, t| {
            Ok::<_, datafusion::error::DataFusionError>(cast(&args.args[i].to_array(args.number_rows)?, &t)?)
        };
        let (a, from) = (col(0, DataType::Utf8)?, col(1, DataType::Int64)?);
        let count = if args.args.len() > 2 { Some(col(2, DataType::Int64)?) } else { None };
        let count = count.as_ref().map(|c| c.as_primitive::<Int64Type>());
        let rows = a.as_string::<i32>().iter().zip(from.as_primitive::<Int64Type>()).enumerate();
        let out: StringArray = rows
            .map(|(i, (s, from))| {
                let n = match count {
                    Some(c) => c.is_valid(i).then(|| c.value(i))?,
                    None => i64::MAX,
                };
                Some(part(s?, from?, n))
            })
            .collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

pub fn substring(args: Vec<Expr>) -> Expr {
    let sig = Signature::variadic_any(Volatility::Immutable);
    ScalarUDF::from(PartFn { sig }).call(args)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_as_people_type_them() {
        let int = |s: &str| tidy(s).and_then(|s| scaled(&s, 0, false));
        for (s, n) in [("7", 7), (" 007 ", 7), ("+5", 5), ("-0", 0), ("0", 0), ("5.0", 5), ("5.", 5), ("1e3", 1000)] {
            assert_eq!(int(s), Some(n), "{s}");
        }
        for s in ["", " ", ".", "-", "+-5", "--5", "1,000", "5x", "x", "1.5", "0x10", "1 2", "NaN", "e5", "é"] {
            assert_eq!(int(s), None, "{s}");
        }
        assert_eq!(tidy("-.25").and_then(|s| scaled(&s, 2, true)), Some(-25));
    }

    #[test]
    fn parts_of_texts_count_characters() {
        assert_eq!(part("añb👍c", 2, 3), "ñb👍");
        assert_eq!(part("abc", 0, 2), "a");
        assert_eq!(part("abc", -5, 3), "");
        assert_eq!(part("abc", 3, 9), "c");
        assert_eq!(part("abc", 4, 1), "");
        assert_eq!(part("abc", 2, -1), "");
        assert_eq!(part("abc", i64::MIN, i64::MAX), "");
        assert_eq!(part("abc", 2, i64::MAX), "bc");
        assert_eq!(part("abc", i64::MAX, i64::MAX), "");
    }
}
