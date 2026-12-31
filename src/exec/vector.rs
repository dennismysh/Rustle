//! Vectors: lists of numbers that stand for the meaning of something, made by a model outside Rustle.
//!
//! They are kept as 32-bit numbers, which is what models give. That is the one place where Rustle rounds what is
//! stored, so a vector can only be measured against another one and never takes part in arithmetic.
use crate::error::Error;
use datafusion::arrow::array::*;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::*;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::*;
use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

/// Digits after the point of a distance. The numbers in a vector have about as many, so more would be noise.
pub const PLACES: i8 = 7;

/// How a vector is held.
pub fn arrow() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Float32, true)))
}

/// The type of a distance.
pub fn distance_type() -> DataType {
    DataType::Decimal128(PLACES as u8 + 1, PLACES)
}

/// Reads `[0.1, 0.2]`, or `{0.1,0.2}` as Postgres writes its arrays.
pub fn parse(s: &str) -> Option<Vec<f32>> {
    let s = s.trim();
    let inner = s
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .or_else(|| s.strip_prefix('{').and_then(|s| s.strip_suffix('}')))?;
    let one = |x: &str| {
        let x = x.trim();
        // Rust also reads words such as `inf`.
        let fine = x.bytes().all(|c| c.is_ascii_digit() || b"+-.eE".contains(&c));
        x.parse::<f32>().ok().filter(|n| fine && n.is_finite())
    };
    inner.split(',').map(one).collect()
}

fn list(rows: impl Iterator<Item = Option<Vec<f32>>>) -> ListArray {
    let mut out = ListBuilder::new(Float32Builder::new());
    for r in rows {
        if let Some(r) = &r {
            out.values().append_slice(r);
        }
        out.append(r.is_some());
    }
    out.finish()
}

pub fn scalar(v: &[f32]) -> ScalarValue {
    ScalarValue::List(Arc::new(list([Some(v.to_vec())].into_iter())))
}

/// Text or lists as vectors. What can't be read is NULL, and so is a list without numbers or with something else in it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ReadFn {
    sig: Signature,
}

impl ScalarUDFImpl for ReadFn {
    fn name(&self) -> &str {
        "vector"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(arrow())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let a = args.args[0].to_array(args.number_rows)?;
        if !a.data_type().is_string() && a.data_type().is_nested() {
            let a = cast(&a, &arrow())?;
            let one = |v: ArrayRef| {
                let v = v.as_primitive::<Float32Type>();
                let fine = !v.is_empty() && v.null_count() == 0 && v.values().iter().all(|n| n.is_finite());
                fine.then(|| v.values().to_vec())
            };
            return Ok(ColumnarValue::Array(Arc::new(list(a.as_list::<i32>().iter().map(|v| one(v?))))));
        }
        let a = cast(&a, &DataType::Utf8)?;
        Ok(ColumnarValue::Array(Arc::new(list(a.as_string::<i32>().iter().map(|s| parse(s?))))))
    }
}

/// How far apart two vectors point: 0 for the same direction, 1 for unrelated ones and 2 for opposite ones.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NearFn {
    sig: Signature,
}

/// The sum of products. Adding up in eight lanes lets the compiler use the processor's own.
fn dot(a: &[f32], b: &[f32]) -> f64 {
    const LANES: usize = 8;
    let mut sums = [0f64; LANES];
    let ((x, x_rest), (y, y_rest)) = (a.as_chunks::<LANES>(), b.as_chunks::<LANES>());
    let rest: f64 = x_rest.iter().zip(y_rest).map(|(a, b)| *a as f64 * *b as f64).sum();
    for (a, b) in x.iter().zip(y) {
        for i in 0..LANES {
            sums[i] += a[i] as f64 * b[i] as f64;
        }
    }
    sums.iter().sum::<f64>() + rest
}

fn bad(m: String) -> DataFusionError {
    DataFusionError::External(Box::new(Error::Data(m)))
}

/// Given the length of the second, which is often the same for every row.
fn distance(a: &[f32], b: &[f32], b_size: f64) -> Result<i128> {
    if a.len() != b.len() {
        let m = format!("`near` got vectors of {} and {} numbers", a.len(), b.len());
        return Err(bad(format!("{m}; only vectors from the same model can be compared")));
    }
    let size = (dot(a, a) * b_size).sqrt();
    // A vector of zeros points nowhere, so it is unrelated to everything.
    let d = if size == 0.0 { 1.0 } else { (1.0 - dot(a, b) / size).clamp(0.0, 2.0) };
    if d.is_nan() {
        return Err(bad("a vector holds something that isn't a number".into()));
    }
    Ok((d * 10f64.powi(PLACES as i32)).round() as i128)
}

/// The numbers of each row.
struct Rows(ListArray);

impl Rows {
    fn new(a: &ArrayRef) -> Result<Rows> {
        let a = a.as_list::<i32>().clone();
        let used = a.value_offsets()[0] as usize..a.value_offsets()[a.len()] as usize;
        if a.values().slice(used.start, used.len()).null_count() > 0 {
            return Err(bad("a vector has a missing number".into()));
        }
        Ok(Rows(a))
    }
    fn get(&self, i: usize) -> Option<&[f32]> {
        let at = self.0.value_offsets();
        let all = self.0.values().as_primitive::<Float32Type>().values();
        self.0.is_valid(i).then(|| &all[at[i] as usize..at[i + 1] as usize])
    }
}

impl ScalarUDFImpl for NearFn {
    fn name(&self) -> &str {
        "near"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(distance_type())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let (mut a, mut b) = (&args.args[0], &args.args[1]);
        if matches!(a, ColumnarValue::Scalar(_)) {
            (a, b) = (b, a);
        }
        let rows = Rows::new(&a.to_array(n)?)?;
        let out: Decimal128Array = if let ColumnarValue::Scalar(b) = b {
            let b = Rows::new(&b.to_array_of_size(1)?)?;
            let b = b.get(0).map(|b| (b, dot(b, b)));
            let one = |i| rows.get(i).zip(b).map(|(a, (b, size))| distance(a, b, size)).transpose();
            (0..n).map(one).collect::<Result<_>>()?
        } else {
            let b = Rows::new(&b.to_array(n)?)?;
            let one = |i| rows.get(i).zip(b.get(i)).map(|(a, b)| distance(a, b, dot(b, b))).transpose();
            (0..n).map(one).collect::<Result<_>>()?
        };
        Ok(ColumnarValue::Array(Arc::new(out.with_data_type(distance_type()))))
    }
}

/// How many different words of the second text stand in the first, whatever their case.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MentionsFn {
    sig: Signature,
}

fn words(s: &str) -> impl Iterator<Item = String> + '_ {
    s.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()).map(str::to_lowercase)
}

fn mentions(text: &str, wanted: &HashSet<String>) -> i64 {
    words(text).filter(|w| wanted.contains(w)).collect::<HashSet<_>>().len() as i64
}

impl ScalarUDFImpl for MentionsFn {
    fn name(&self) -> &str {
        "mentions"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let text = |v: &ColumnarValue, n| Ok::<_, DataFusionError>(cast(&v.to_array(n)?, &DataType::Utf8)?);
        let a = text(&args.args[0], args.number_rows)?;
        let a = a.as_string::<i32>().iter();
        let out: Int64Array = if let ColumnarValue::Scalar(_) = &args.args[1] {
            let b = text(&args.args[1], 1)?;
            let b = b.as_string::<i32>().iter().next().flatten().map(|s| words(s).collect());
            a.map(|a| Some(mentions(a?, b.as_ref()?))).collect()
        } else {
            let b = text(&args.args[1], args.number_rows)?;
            a.zip(b.as_string::<i32>()).map(|(a, b)| Some(mentions(a?, &words(b?).collect()))).collect()
        };
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

static READ: LazyLock<ScalarUDF> = LazyLock::new(|| ReadFn { sig: Signature::any(1, Volatility::Immutable) }.into());
static NEAR: LazyLock<ScalarUDF> = LazyLock::new(|| NearFn { sig: Signature::any(2, Volatility::Immutable) }.into());
static MENTIONS: LazyLock<ScalarUDF> =
    LazyLock::new(|| MentionsFn { sig: Signature::any(2, Volatility::Immutable) }.into());

pub fn read(e: Expr) -> Expr {
    READ.call(vec![e])
}
pub fn near(a: Expr, b: Expr) -> Expr {
    NEAR.call(vec![a, b])
}
pub fn mention(text: Expr, words: Expr) -> Expr {
    MENTIONS.call(vec![text, words])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distances_are_exact_enough() {
        let far = |a: &[f32], b: &[f32]| distance(a, b, dot(b, b)).unwrap();
        assert_eq!(far(&[3.0, 4.0], &[30.0, 40.0]), 0);
        assert_eq!(far(&[1.0, 0.0], &[0.0, 5.0]), 10_000_000);
        assert_eq!(far(&[1.0, 2.0], &[-1.0, -2.0]), 20_000_000);
        assert_eq!(far(&[0.0, 0.0], &[1.0, 2.0]), 10_000_000);
        // Very large and very small numbers don't overflow on the way.
        assert_eq!(far(&[3e38, 3e38], &[1e-38, 1e-38]), 0);
        // More than eight, so that every lane and the rest take part.
        let a: Vec<f32> = (0..21).map(|i| i as f32).collect();
        assert_eq!(dot(&a, &a), (0..21).map(|i| (i * i) as f64).sum::<f64>());
        assert!(distance(&[1.0], &[1.0, 2.0], 5.0).is_err());
    }

    #[test]
    fn only_lists_of_numbers_are_vectors() {
        assert_eq!(parse(" [1, -2.5e0 ,3] "), Some(vec![1.0, -2.5, 3.0]));
        assert_eq!(parse("{0.1,2}"), Some(vec![0.1, 2.0]));
        for s in ["", "[]", "[1,]", "[1", "1,2", "[1}", "[nan]", "[inf]", "[1e99]", "[a]", "[null]", "{NULL}", "[[1]]"]
        {
            assert_eq!(parse(s), None, "{s}");
        }
    }

    #[test]
    fn words_are_whole_and_counted_once() {
        let n = |a, b| mentions(a, &words(b).collect());
        assert_eq!(n("How to RETURN a mug. Return it!", "return mugs mug"), 2);
        assert_eq!(n("Größe: 7-UP", "GRÖSSE größe 7 up"), 3);
        assert_eq!(n("", "a"), 0);
        assert_eq!(n("a", "?!"), 0);
    }
}
