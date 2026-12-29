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

fn math_fn(op: Math) -> Arc<ScalarUDF> {
    Arc::new(MathFn { op, sig: Signature::any(2, Volatility::Immutable) }.into())
}
static ADD: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| math_fn(Math::Add));
static SUB: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| math_fn(Math::Sub));
static MUL: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| math_fn(Math::Mul));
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
}
