//! Arithmetic that notices overflow.
//!
//! A required value in Rustle is never NULL, so NULL is free to mean "this overflowed".
//! The arithmetic functions return NULL instead of wrapping, NULL spreads through whatever uses the
//! result, and [`check`] stops the query only if such a value is really needed. Raising the error at
//! the arithmetic itself would be wrong: the engine may compute rows the query later drops.
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::*;
use std::sync::{Arc, LazyLock};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Math {
    Add,
    Sub,
    Mul,
}

pub const MAX_DIGITS: u8 = 38;

impl Math {
    /// The type of a decimal result, and whether it is wide enough for every input.
    pub fn decimal(self, (p1, s1): (u8, i8), (p2, s2): (u8, i8)) -> Option<(u8, i8, bool)> {
        let (p, s) = match self {
            Math::Mul => (p1 as i16 + p2 as i16, s1 as i16 + s2 as i16),
            _ => {
                let s = s1.max(s2) as i16;
                ((p1 as i16 - s1 as i16).max(p2 as i16 - s2 as i16) + s + 1, s)
            }
        };
        (s <= MAX_DIGITS as i16).then_some((p.min(38) as u8, s as i8, p <= 38))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MathFn {
    op: Math,
    sig: Signature,
}

fn parts(t: &DataType) -> Option<(u8, i8)> {
    if let DataType::Decimal128(p, s) = t { Some((*p, *s)) } else { None }
}

fn apply<T: ArrowPrimitiveType>(
    a: &PrimitiveArray<T>,
    b: &PrimitiveArray<T>,
    f: impl Fn(T::Native, T::Native) -> Option<T::Native>,
) -> PrimitiveArray<T> {
    if a.null_count() == 0 && b.null_count() == 0 {
        // The usual case, with nothing missing and nothing overflowing.
        let mut out = Vec::with_capacity(a.len());
        for (x, y) in a.values().iter().zip(b.values()) {
            match f(*x, *y) {
                Some(z) => out.push(z),
                None => break,
            }
        }
        if out.len() == a.len() {
            return PrimitiveArray::new(out.into(), None);
        }
    }
    a.iter().zip(b.iter()).map(|(x, y)| f(x?, y?)).collect()
}

impl ScalarUDFImpl for MathFn {
    fn name(&self) -> &str {
        match self.op {
            Math::Add => "checked_add",
            Math::Sub => "checked_sub",
            Math::Mul => "checked_mul",
        }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        match (&t[0], &t[1]) {
            (DataType::Int64, DataType::Int64) => Ok(DataType::Int64),
            (a, b) => match parts(a).zip(parts(b)).and_then(|(a, b)| self.op.decimal(a, b)) {
                Some((p, s, _)) => Ok(DataType::Decimal128(p, s)),
                None => plan_err!("no checked arithmetic for {a} and {b}"),
            },
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let v = ColumnarValue::values_to_arrays(&args.args)?;
        let op = self.op;
        let out: ArrayRef = match args.return_type() {
            DataType::Int64 => {
                let (a, b) = (v[0].as_primitive::<Int64Type>(), v[1].as_primitive::<Int64Type>());
                Arc::new(match op {
                    Math::Add => apply(a, b, i64::checked_add),
                    Math::Sub => apply(a, b, i64::checked_sub),
                    Math::Mul => apply(a, b, i64::checked_mul),
                })
            }
            DataType::Decimal128(p, s) => {
                let (a, b) = (v[0].as_primitive::<Decimal128Type>(), v[1].as_primitive::<Decimal128Type>());
                let max = 10i128.pow(MAX_DIGITS as u32);
                let fits = move |x: i128| (-max < x && x < max).then_some(x);
                let up = |t: &DataType| 10i128.pow((*s - parts(t).unwrap().1) as u32);
                let r = if op == Math::Mul {
                    apply(a, b, |x, y| fits(x.checked_mul(y)?))
                } else {
                    let (ua, ub) = (up(a.data_type()), up(b.data_type()));
                    apply(a, b, |x, y| {
                        let (x, y) = (x.checked_mul(ua)?, y.checked_mul(ub)?);
                        fits(if op == Math::Add { x.checked_add(y)? } else { x.checked_sub(y)? })
                    })
                };
                Arc::new(r.with_data_type(DataType::Decimal128(*p, *s)))
            }
            t => return exec_err!("no checked arithmetic for {t}"),
        };
        // A constant has to stay a constant, whatever the number of rows.
        if args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(out))
    }
}

/// `check(value, needed)` returns the value, and stops the query if it is missing where it was needed.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CheckFn {
    sig: Signature,
}

impl ScalarUDFImpl for CheckFn {
    fn name(&self) -> &str {
        "check_overflow"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        Ok(t[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let v = ColumnarValue::values_to_arrays(&args.args[..2])?;
        let needed = v[1].as_boolean();
        if v[0].null_count() > 0 && (0..v[0].len()).any(|i| v[0].is_null(i) && needed.is_valid(i) && needed.value(i)) {
            return exec_err!("{}", crate::error::OVERFLOW);
        }
        Ok(args.args[0].clone())
    }
}

/// Digits after the point in a quotient or an average.
pub const QUOTIENT_SCALE: i8 = 12;
const TOO_BIG: i128 = 10i128.pow(MAX_DIGITS as u32);

/// The type of a quotient, and whether it is wide enough for every input. The spare digit is for rounding up.
pub fn quotient((p1, s1): (u8, i8), (_, s2): (u8, i8)) -> (DataType, bool) {
    let p = p1 as i16 - s1 as i16 + s2 as i16 + QUOTIENT_SCALE as i16 + 1;
    (DataType::Decimal128(p.min(MAX_DIGITS as i16) as u8, QUOTIENT_SCALE), p <= MAX_DIGITS as i16)
}

/// `a * up / b`, rounded half to even.
#[inline]
fn divide(a: i128, up: i128, b: i128) -> Option<i128> {
    let Some(n) = a.checked_mul(up) else {
        return divide_wide(i256::from_i128(a), i256::from_i128(up), i256::from_i128(b));
    };
    // Most numbers fit in 64 bits, where dividing is several times faster.
    let (q, r) = match (i64::try_from(n), i64::try_from(b)) {
        (Ok(n), Ok(b)) if b > 0 => ((n / b) as i128, (n % b) as i128),
        _ if b == 0 => return None,
        _ => (n / b, n % b),
    };
    let (r, half) = (r.unsigned_abs(), b.unsigned_abs() - r.unsigned_abs());
    let away = if (n < 0) == (b < 0) { 1 } else { -1 };
    let q = if r > half || r == half && q % 2 != 0 { q + away } else { q };
    (q.unsigned_abs() < TOO_BIG.unsigned_abs()).then_some(q)
}

/// The same with room for anything: a numerator that doesn't fit in 256 bits has a quotient of over 38 digits.
fn divide_wide(a: i256, up: i256, b: i256) -> Option<i128> {
    if b == i256::ZERO {
        return None;
    }
    let n = a.checked_mul(up)?;
    let (q, r) = (n.checked_div(b)?, n.checked_rem(b)?.wrapping_abs());
    let half = b.wrapping_abs().wrapping_sub(r);
    let away = if n.is_negative() == b.is_negative() { i256::ONE } else { i256::MINUS_ONE };
    let odd = q.wrapping_rem(i256::from_i128(2)) != i256::ZERO;
    let q = if r > half || r == half && odd { q.wrapping_add(away) } else { q };
    q.to_i128().filter(|q| q.unsigned_abs() < TOO_BIG.unsigned_abs())
}

/// Divides a decimal by a decimal, giving NULL for a zero divisor as well as for overflow. The caller tells them apart.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DivFn {
    sig: Signature,
}

fn scales(a: &DataType, b: &DataType) -> Result<(u8, i8, i8)> {
    match (a, b) {
        (DataType::Decimal128(p, s1) | DataType::Decimal256(p, s1), DataType::Decimal128(_, s2)) => Ok((*p, *s1, *s2)),
        _ => plan_err!("no checked division for {a} and {b}"),
    }
}

impl ScalarUDFImpl for DivFn {
    fn name(&self) -> &str {
        "checked_div"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        let (p, s1, s2) = scales(&t[0], &t[1])?;
        Ok(quotient((p, s1), (0, s2)).0)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let v = ColumnarValue::values_to_arrays(&args.args)?;
        let (_, s1, s2) = scales(v[0].data_type(), v[1].data_type())?;
        // a / 10^s1 / (b / 10^s2), times 10^12
        let shift = QUOTIENT_SCALE as i32 + s2 as i32 - s1 as i32;
        let ten = |n: i32| (0..n).fold(i256::ONE, |x, _| x.wrapping_mul(i256::from_i128(10)));
        let (up, down) = (ten(shift), ten(-shift));
        let small = if shift >= 0 { up.to_i128() } else { None };
        let one = |a: i256, b: i128| match (a.to_i128(), small) {
            (Some(a), Some(up)) => divide(a, up, b),
            _ => divide_wide(a, up, i256::from_i128(b).wrapping_mul(down)),
        };
        let b = v[1].as_primitive::<Decimal128Type>();
        let out: Decimal128Array = match (v[0].data_type(), small) {
            (DataType::Decimal128(..), Some(up)) => {
                let a = v[0].as_primitive::<Decimal128Type>();
                a.iter().zip(b.iter()).map(|(a, b)| divide(a?, up, b?)).collect()
            }
            (DataType::Decimal128(..), None) => {
                let a = v[0].as_primitive::<Decimal128Type>();
                a.iter().zip(b.iter()).map(|(a, b)| one(i256::from_i128(a?), b?)).collect()
            }
            _ => {
                let a = v[0].as_primitive::<Decimal256Type>();
                a.iter().zip(b.iter()).map(|(a, b)| one(a?, b?)).collect()
            }
        };
        let out: ArrayRef = Arc::new(out.with_data_type(args.return_type().clone()));
        if args.args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(out))
    }
}

fn math_fn(op: Math) -> Arc<ScalarUDF> {
    Arc::new(MathFn { op, sig: Signature::any(2, Volatility::Immutable) }.into())
}
static ADD: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| math_fn(Math::Add));
static SUB: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| math_fn(Math::Sub));
static MUL: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| math_fn(Math::Mul));
static DIV: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(DivFn { sig: Signature::any(2, Volatility::Immutable) }.into()));
/// Marked volatile so the optimizer never moves it to rows the query hasn't asked for.
static CHECK: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(CheckFn { sig: Signature::variadic_any(Volatility::Volatile) }.into()));

pub fn math(op: Math, a: Expr, b: Expr) -> Expr {
    let f = match op {
        Math::Add => &ADD,
        Math::Sub => &SUB,
        Math::Mul => &MUL,
    };
    f.call(vec![a, b])
}

pub fn div(a: Expr, b: Expr) -> Expr {
    DIV.call(vec![a, b])
}

/// `row` is what identifies the row. The optimizer pushes even volatile filters below a join when they use one
/// side of it, and naming the whole row keeps the check above every join that could still drop the row.
pub fn check(value: Expr, needed: Expr, row: impl IntoIterator<Item = Expr>) -> Expr {
    CHECK.call([value, needed].into_iter().chain(row).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(op: Math, a: ArrayRef, b: ArrayRef) -> ArrayRef {
        let f = MathFn { op, sig: Signature::any(2, Volatility::Immutable) };
        let t = f.return_type(&[a.data_type().clone(), b.data_type().clone()]).unwrap();
        let n = a.len();
        let field = |t: &DataType| Arc::new(Field::new("x", t.clone(), true));
        let args = ScalarFunctionArgs {
            arg_fields: vec![field(a.data_type()), field(b.data_type())],
            args: vec![ColumnarValue::Array(a), ColumnarValue::Array(b)],
            number_rows: n,
            return_field: field(&t),
            config_options: Default::default(),
        };
        f.invoke_with_args(args).unwrap().into_array(n).unwrap()
    }

    #[test]
    fn whole_numbers_never_wrap() {
        let edge = [i64::MIN, i64::MIN + 1, -3_037_000_500, -1, 0, 1, 2, 3_037_000_500, i64::MAX - 1, i64::MAX];
        let (a, b): (Vec<_>, Vec<_>) = edge.iter().flat_map(|x| edge.iter().map(move |y| (*x, *y))).unzip();
        type F = fn(i128, i128) -> i128;
        let ops: [(Math, F); 3] = [(Math::Add, |x, y| x + y), (Math::Sub, |x, y| x - y), (Math::Mul, |x, y| x * y)];
        for (op, exact) in ops {
            let got = run(op, Arc::new(Int64Array::from(a.clone())), Arc::new(Int64Array::from(b.clone())));
            let want: Int64Array =
                a.iter().zip(&b).map(|(x, y)| i64::try_from(exact(*x as i128, *y as i128)).ok()).collect();
            assert_eq!(got.as_primitive::<Int64Type>(), &want, "{op:?}");
        }
    }

    #[test]
    fn decimals_line_up_their_points() {
        let d =
            |v: Vec<i128>, p, s| Arc::new(Decimal128Array::from(v).with_precision_and_scale(p, s).unwrap()) as ArrayRef;
        let r = run(Math::Add, d(vec![150], 10, 2), d(vec![5], 10, 3));
        assert_eq!((r.as_primitive::<Decimal128Type>().value(0), r.data_type()), (1505, &DataType::Decimal128(12, 3)));
        let big = 10i128.pow(37) * 9;
        let r = run(Math::Add, d(vec![big, 1], 38, 0), d(vec![big, 1], 38, 0));
        assert!(r.is_null(0) && r.is_valid(1));
        let r = run(Math::Mul, d(vec![big, 3], 38, 0), d(vec![big, 4], 38, 0));
        assert!(r.is_null(0) && r.as_primitive::<Decimal128Type>().value(1) == 12);
    }
    #[test]
    fn quotients_round_half_to_even() {
        let up = 10i128.pow(12);
        assert_eq!(divide(1, up, 3), Some(333_333_333_333));
        assert_eq!(divide(-2, up, 3), Some(-666_666_666_667));
        assert_eq!(divide(5, up, 0), None);
        for (a, b, q) in [(5, 2, 2), (7, 2, 4), (-5, 2, -2), (5, -2, -2), (-7, -2, 4), (4, 3, 1), (5, 3, 2), (0, 7, 0)]
        {
            assert_eq!(divide(a, 1, b), Some(q), "{a} / {b}");
            assert_eq!(divide_wide(i256::from_i128(a), i256::ONE, i256::from_i128(b)), Some(q), "{a} / {b}");
        }
        let big = 10i128.pow(37);
        assert_eq!(divide(big, up, big), Some(up));
        assert_eq!(divide(big, up, 1), None);
        assert_eq!(divide(i128::MIN + 1, 1, i128::MAX), Some(-1));
    }
}
