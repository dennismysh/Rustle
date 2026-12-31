//! Arithmetic that notices overflow.
//!
//! A required value in Rustle is never NULL, so NULL is free to mean "this overflowed".
//! The arithmetic functions return NULL instead of wrapping, NULL spreads through whatever uses the
//! result, and [`check`] stops the query only if such a value is really needed. Raising the error at
//! the arithmetic itself would be wrong: the engine may compute rows the query later drops.
use crate::syntax::literal;
use datafusion::arrow::array::*;
use datafusion::arrow::buffer::NullBuffer;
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
pub struct MathFn {
    op: Math,
    sig: Signature,
}

/// Digits, and digits after the point. An Int has at most 19.
fn parts(t: &DataType) -> Option<(u8, i8)> {
    match t {
        DataType::Decimal128(p, s) | DataType::Decimal64(p, s) => Some((*p, *s)),
        DataType::Int64 => Some((19, 0)),
        _ => None,
    }
}

/// Arithmetic on whole numbers. `f` also says whether it overflowed.
fn whole(a: &Int64Array, b: &Int64Array, f: impl Fn(i64, i64) -> (i64, bool)) -> Int64Array {
    // Going through every row without stopping is what lets the compiler do several at a time.
    let mut over = false;
    let one = |(x, y): (&i64, &i64)| {
        let (z, o) = f(*x, *y);
        over |= o;
        z
    };
    let out: Vec<i64> = a.values().iter().zip(b.values()).map(one).collect();
    if !over {
        return Int64Array::new(out.into(), NullBuffer::union(a.nulls(), b.nulls()));
    }
    let one = |(x, y): (Option<i64>, Option<i64>)| {
        let (z, o) = f(x?, y?);
        (!o).then_some(z)
    };
    a.iter().zip(b.iter()).map(one).collect()
}

/// Numbers of any type that [`parts`] knows, as the array they are.
macro_rules! by_type {
    ($from:expr, $a:ident => $then:expr) => {
        match $from.data_type() {
            DataType::Int64 => {
                let $a = $from.as_primitive::<Int64Type>();
                $then
            }
            DataType::Decimal64(..) => {
                let $a = $from.as_primitive::<Decimal64Type>();
                $then
            }
            _ => {
                let $a = $from.as_primitive::<Decimal128Type>();
                $then
            }
        }
    };
}

/// How many bits the largest of some numbers takes, without its sign.
fn bits<T: ArrowPrimitiveType>(a: &PrimitiveArray<T>) -> u32
where
    T::Native: Into<i128>,
{
    let all = a.values().iter().fold(0, |bits, x| {
        let x: i128 = (*x).into();
        bits | (x ^ (x >> 127)) as u128
    });
    // One more, because a negative number's bits are those of the number after it.
    128 - all.leading_zeros() + 1
}

/// Numbers with this many bits have at most 38 digits.
const ROOM: u32 = 126;

/// Arithmetic on decimals. `never` says that the result type has room for every input.
fn decimal<A: ArrowPrimitiveType, B: ArrowPrimitiveType>(
    op: Math,
    a: &PrimitiveArray<A>,
    b: &PrimitiveArray<B>,
    (ua, ub): (i128, i128),
    never: bool,
) -> Decimal128Array
where
    A::Native: Into<i128>,
    B::Native: Into<i128>,
{
    // These numbers may have room even if others of their types wouldn't.
    let fits = || {
        let (a, b) = (bits(a), bits(b));
        match op {
            Math::Mul => a + b <= ROOM,
            _ => (a + 128 - ua.leading_zeros()).max(b + 128 - ub.leading_zeros()) < ROOM,
        }
    };
    if never || fits() {
        let pairs = a.values().iter().zip(b.values()).map(|(x, y)| ((*x).into(), (*y).into()));
        let out: Vec<i128> = match op {
            Math::Mul => pairs.map(|(x, y): (i128, i128)| x.wrapping_mul(y)).collect(),
            Math::Add => pairs.map(|(x, y)| x.wrapping_mul(ua).wrapping_add(y.wrapping_mul(ub))).collect(),
            Math::Sub => pairs.map(|(x, y)| x.wrapping_mul(ua).wrapping_sub(y.wrapping_mul(ub))).collect(),
        };
        return Decimal128Array::new(out.into(), NullBuffer::union(a.nulls(), b.nulls()));
    }
    let one = |x: i128, y: i128| {
        let z = match op {
            Math::Mul => x.checked_mul(y)?,
            Math::Add => x.checked_mul(ua)?.checked_add(y.checked_mul(ub)?)?,
            Math::Sub => x.checked_mul(ua)?.checked_sub(y.checked_mul(ub)?)?,
        };
        (z.unsigned_abs() < TOO_BIG.unsigned_abs()).then_some(z)
    };
    a.iter().zip(b.iter()).map(|(x, y)| one(x?.into(), y?.into())).collect()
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
                    Math::Add => whole(a, b, i64::overflowing_add),
                    Math::Sub => whole(a, b, i64::overflowing_sub),
                    Math::Mul => whole(a, b, i64::overflowing_mul),
                })
            }
            DataType::Decimal128(p, s) => {
                let (x, y) = (parts(v[0].data_type()).unwrap(), parts(v[1].data_type()).unwrap());
                let never = op.decimal(x, y).unwrap().2;
                let up = |t: (u8, i8)| 10i128.pow((*s - t.1) as u32);
                // Products need no scaling.
                let up = if op == Math::Mul { (1, 1) } else { (up(x), up(y)) };
                let r = by_type!(&v[0], a => by_type!(&v[1], b => decimal(op, a, b, up, never)));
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
        // With no rows, a `CASE` answers with a single NULL that stands for none of them.
        if args.number_rows == 0 {
            return Ok(args.args[0].clone());
        }
        let v = ColumnarValue::values_to_arrays(&args.args[..2])?;
        let needed = v[1].as_boolean();
        if v[0].null_count() > 0 && (0..v[0].len()).any(|i| v[0].is_null(i) && needed.is_valid(i) && needed.value(i)) {
            return exec_err!("{}", crate::error::OVERFLOW);
        }
        Ok(args.args[0].clone())
    }
}

/// `only_if(wanted, number)` is the number, or zero in rows that aren't wanted. A `CASE` would do the same by copying
/// the wanted rows out and back in.
#[derive(Debug, PartialEq, Eq, Hash)]
struct OnlyIfFn {
    sig: Signature,
}

/// `keep(number, 1)` is the number, and `keep(number, 0)` is zero. Doing that by arithmetic leaves the processor nothing
/// to guess wrong.
fn zero_unless<T: ArrowPrimitiveType>(
    wanted: &BooleanArray,
    a: &PrimitiveArray<T>,
    keep: impl Fn(T::Native, u64) -> T::Native,
) -> PrimitiveArray<T> {
    let wanted = match wanted.nulls() {
        Some(n) => wanted.values() & n.inner(),
        None => wanted.values().clone(),
    };
    let mut values = Vec::with_capacity(a.len());
    for (a, bits) in a.values().chunks(64).zip(wanted.bit_chunks().iter_padded()) {
        values.extend(a.iter().enumerate().map(|(i, x)| keep(*x, bits >> i & 1)));
    }
    let nulls = a.nulls().map(|n| NullBuffer::new(n.inner() | &!&wanted));
    PrimitiveArray::new(values.into(), nulls).with_data_type(a.data_type().clone())
}

impl ScalarUDFImpl for OnlyIfFn {
    fn name(&self) -> &str {
        "only_if"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        Ok(t[1].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let wanted = args.args[0].to_array(args.number_rows)?;
        let v = args.args[1].to_array(args.number_rows)?;
        let wanted = wanted.as_boolean();
        Ok(ColumnarValue::Array(match v.data_type() {
            DataType::Int64 => Arc::new(zero_unless(wanted, v.as_primitive::<Int64Type>(), |x, k| x & -(k as i64))),
            DataType::Decimal128(..) => {
                Arc::new(zero_unless(wanted, v.as_primitive::<Decimal128Type>(), |x, k| x & -(k as i128)))
            }
            t => return plan_err!("no zero for {t}"),
        }))
    }
}

/// `same(x)` is `x`, for places where DataFusion mustn't see that it is.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SameFn {
    sig: Signature,
}

impl ScalarUDFImpl for SameFn {
    fn name(&self) -> &str {
        "same"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        Ok(t[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(args.args[0].clone())
    }
}

/// `month_of(date)` and `year_of(date)` are the first day of its month or year. DataFusion's own function goes through
/// nanoseconds, which only reach from 1677 to 2262.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FirstDayFn {
    year: bool,
    sig: Signature,
}

impl ScalarUDFImpl for FirstDayFn {
    fn name(&self) -> &str {
        if self.year { "year_of" } else { "month_of" }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Date32)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let v = ColumnarValue::values_to_arrays(&args.args)?;
        let out: Date32Array = v[0].as_primitive::<Date32Type>().unary(|day| {
            let (y, m, _) = literal::civil(day as i64);
            literal::days(y, if self.year { 1 } else { m }, 1) as i32
        });
        // A constant has to stay a constant, whatever the number of rows.
        if matches!(args.args[0], ColumnarValue::Scalar(_)) {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// Digits after the point in a quotient or an average.
pub const QUOTIENT_SCALE: i8 = 12;
/// The most digits after the point that `divide` can be asked for, which leaves eight before it.
pub const MAX_QUOTIENT_SCALE: u8 = 30;
const TOO_BIG: i128 = 10i128.pow(MAX_DIGITS as u32);

/// The type of a quotient with `scale` digits after the point, and whether it is wide enough for every input. The spare digit is for rounding up.
pub fn quotient((p1, s1): (u8, i8), (_, s2): (u8, i8), scale: i8) -> (DataType, bool) {
    let p = p1 as i16 - s1 as i16 + s2 as i16 + scale as i16 + 1;
    (DataType::Decimal128(p.min(MAX_DIGITS as i16) as u8, scale), p <= MAX_DIGITS as i16)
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
pub fn divide_wide(a: i256, up: i256, b: i256) -> Option<i128> {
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

/// A power of ten, or one when `n` is negative.
pub fn ten(n: i32) -> i256 {
    (0..n).fold(i256::ONE, |x, _| x.wrapping_mul(i256::from_i128(10)))
}

/// Divides a decimal by a decimal, giving NULL for a zero divisor as well as for overflow. The caller tells them apart.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DivFn {
    /// Digits after the point in the result.
    scale: i8,
    sig: Signature,
}

fn scales(a: &DataType, b: &DataType) -> Result<(u8, i8, i8)> {
    match (a, b) {
        (DataType::Decimal128(p, s1), DataType::Decimal128(_, s2)) => Ok((*p, *s1, *s2)),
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
        Ok(quotient((p, s1), (0, s2), self.scale).0)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let v = ColumnarValue::values_to_arrays(&args.args)?;
        let (_, s1, s2) = scales(v[0].data_type(), v[1].data_type())?;
        // a / 10^s1 / (b / 10^s2), times 10^scale
        let shift = self.scale as i32 + s2 as i32 - s1 as i32;
        let (up, down) = (ten(shift), ten(-shift));
        let (a, b) = (v[0].as_primitive::<Decimal128Type>(), v[1].as_primitive::<Decimal128Type>());
        let pairs = a.iter().zip(b.iter());
        let out: Decimal128Array = match up.to_i128().filter(|_| shift >= 0) {
            Some(up) => pairs.map(|(a, b)| divide(a?, up, b?)).collect(),
            None => pairs
                .map(|(a, b)| divide_wide(i256::from_i128(a?), up, i256::from_i128(b?).wrapping_mul(down)))
                .collect(),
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
static ONLY_IF: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(OnlyIfFn { sig: Signature::any(2, Volatility::Immutable) }.into()));
/// Marked volatile so the optimizer never moves it to rows the query hasn't asked for.
static CHECK: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(CheckFn { sig: Signature::variadic_any(Volatility::Volatile) }.into()));

static SAME: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(SameFn { sig: Signature::any(1, Volatility::Immutable) }.into()));

pub fn same(x: Expr) -> Expr {
    SAME.call(vec![x])
}
pub fn first_day(date: Expr, year: bool) -> Expr {
    let sig = Signature::exact(vec![DataType::Date32], Volatility::Immutable);
    ScalarUDF::from(FirstDayFn { year, sig }).call(vec![date])
}

pub fn math(op: Math, a: Expr, b: Expr) -> Expr {
    let f = match op {
        Math::Add => &ADD,
        Math::Sub => &SUB,
        Math::Mul => &MUL,
    };
    f.call(vec![a, b])
}

pub fn only_if(wanted: Expr, number: Expr) -> Expr {
    ONLY_IF.call(vec![wanted, number])
}
pub fn div(a: Expr, b: Expr, scale: i8) -> Expr {
    let f = DivFn { scale, sig: Signature::any(2, Volatility::Immutable) };
    ScalarUDF::from(f).call(vec![a, b])
}

/// `row` is what identifies the row. The optimizer pushes even volatile filters below a join when they use one
/// side of it, and naming the whole row keeps the check above every join that could still drop the row.
pub fn check(value: Expr, needed: Expr, row: impl IntoIterator<Item = Expr>) -> Expr {
    CHECK.call([value, needed].into_iter().chain(row).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unwanted_numbers_are_zero() {
        let n: Int64Array = (0..200).map(|i| (i % 7 != 0).then_some(i - 90)).collect();
        let wanted: BooleanArray = (0..200).map(|i| (i % 5 != 0).then_some(i % 3 == 0)).collect();
        // Slices start in the middle of a byte.
        let (n, wanted) = (n.slice(3, 190), wanted.slice(3, 190));
        let out = zero_unless(&wanted, &n, |x, k| x & -(k as i64));
        for i in 0..n.len() {
            let keep = wanted.is_valid(i) && wanted.value(i);
            assert_eq!(out.is_null(i), keep && n.is_null(i));
            if out.is_valid(i) {
                assert_eq!(out.value(i), if keep { n.value(i) } else { 0 });
            }
        }
    }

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
    fn decimals_that_have_no_room_are_missing() {
        let big = 10i128.pow(38) - 1;
        let edge = (0..126).step_by(3).flat_map(|i| [1i128 << i, (1 << i) - 1, -(1 << i)]).chain([big, -big, big / 10]);
        let edge: Vec<i128> = edge.filter(|x| x.abs() <= big).collect();
        let one = |x: i128, s| Arc::new(Decimal128Array::from(vec![x]).with_data_type(DataType::Decimal128(38, s)));
        for (x, y) in edge.iter().flat_map(|x| edge.iter().map(move |y| (*x, *y))) {
            let (a, b) = (i256::from_i128(x), i256::from_i128(y).wrapping_mul(i256::from_i128(1000)));
            let all = [
                (Math::Add, 0, a.wrapping_add(b)),
                (Math::Sub, 0, a.wrapping_sub(b)),
                (Math::Mul, 3, a.wrapping_mul(i256::from_i128(y))),
            ];
            for (op, scale, want) in all {
                // One by one, so that each decides by itself which way it goes.
                let got = run(op, one(x, 3), one(y, scale));
                let got = got.as_primitive::<Decimal128Type>().iter().next().unwrap();
                assert_eq!(got, want.to_i128().filter(|x| x.abs() <= big), "{op:?} {x} {y}");
            }
        }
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
