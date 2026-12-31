//! Sums and averages that notice overflow.
//!
//! Totals are kept in 128 bits, plus a count of how often they wrapped around. That makes them exact, whatever the
//! order of the rows, without the cost of 256-bit numbers. A total that doesn't fit its type is NULL, and so is one
//! that includes a NULL, which stands for an earlier overflow.
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::*;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::Literal;
use std::sync::{Arc, LazyLock};

use super::functions::{MAX_DIGITS, QUOTIENT_SCALE, divide_wide, quotient, ten};
use super::group::{FAR, Phys, fetch_soon};

#[derive(Debug, PartialEq, Eq, Hash)]
struct TotalFn {
    average: bool,
    /// Adds up counts, so there is always a sum.
    counts: bool,
    sig: Signature,
}

static SUM: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| total_fn(false, false));
static AVG: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| total_fn(true, false));
static COUNTS: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| total_fn(false, true));

fn total_fn(average: bool, counts: bool) -> Arc<AggregateUDF> {
    let sig = Signature::any(1, Volatility::Immutable);
    Arc::new(AggregateUDF::from(TotalFn { average, counts, sig }))
}

/// The sum of whole numbers is one too, and the sum of decimals has 38 digits.
pub fn sum(e: Expr) -> Expr {
    SUM.call(vec![e])
}
pub fn avg(e: Expr) -> Expr {
    AVG.call(vec![e])
}

/// Whether this is [`sum`] or [`avg`].
pub fn is_total(f: &AggregateUDF) -> bool {
    f.inner().is::<TotalFn>()
}

/// What puts the results of `f` for some groups together to the result for all their rows, if anything can.
pub fn of_groups(f: &AggregateUDF) -> Option<Arc<AggregateUDF>> {
    match f.name() {
        "count" => Some(COUNTS.clone()),
        "min" | "max" => Some(Arc::new(f.clone())),
        _ => f.inner().downcast_ref::<TotalFn>().filter(|t| !t.average).map(|_| Arc::new(f.clone())),
    }
}

/// An average made from the sum of the same numbers and how many rows there are.
#[derive(Debug)]
pub struct FromSum {
    sum: Phys,
    count: Phys,
    out: DataType,
}

/// Adding numbers up once is enough for their sum and their average. This lists averages that a sum of the same makes
/// needless, with the sum and the count to use instead. A sum of short decimals always fits, so nothing is lost.
pub fn averages_from_sums(aggs: &[Arc<AggregateFunctionExpr>], rows: &Schema) -> Vec<(usize, usize, usize)> {
    let is = |a: &AggregateFunctionExpr, average| {
        let f = a.fun().inner().downcast_ref::<TotalFn>();
        f.is_some_and(|t| t.average == average && !t.counts) && !a.is_distinct()
    };
    let every_row = |a: &AggregateFunctionExpr| {
        a.fun().name() == "count"
            && !a.is_distinct()
            && a.expressions().iter().all(|e| e.downcast_ref::<Literal>().is_some_and(|l| !l.value().is_null()))
    };
    let Some(count) = aggs.iter().position(|a| every_row(a)) else { return vec![] };
    let fits = |a: &AggregateFunctionExpr| {
        matches!(a.expressions()[0].data_type(rows), Ok(DataType::Decimal64(..) | DataType::Decimal128(..=19, _)))
    };
    let one = |(i, a): (usize, &Arc<AggregateFunctionExpr>)| {
        if !is(a, true) || !fits(a) {
            return None;
        }
        let sum = aggs.iter().position(|s| is(s, false) && s.expressions() == a.expressions())?;
        Some((i, sum, count))
    };
    aggs.iter().enumerate().filter_map(one).collect()
}

impl FromSum {
    pub fn new(sum: Phys, count: Phys, out: DataType) -> FromSum {
        FromSum { sum, count, out }
    }
}

impl PartialEq for FromSum {
    fn eq(&self, other: &Self) -> bool {
        self.sum.eq(&other.sum) && self.count.eq(&other.count) && self.out == other.out
    }
}
impl Eq for FromSum {}
impl std::hash::Hash for FromSum {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.sum.hash(h);
        self.count.hash(h);
    }
}
impl std::fmt::Display for FromSum {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "average({}, {})", self.sum, self.count)
    }
}

impl PhysicalExpr for FromSum {
    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(self.out.clone())
    }
    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(true)
    }
    fn evaluate(&self, b: &RecordBatch) -> Result<ColumnarValue> {
        let sum = self.sum.evaluate(b)?.into_array(b.num_rows())?;
        let count = self.count.evaluate(b)?.into_array(b.num_rows())?;
        let (sum, count) = (sum.as_primitive::<Decimal128Type>(), count.as_primitive::<Int64Type>());
        let ratio = Ratio::new(sum.scale());
        let one = |(s, n): (Option<i128>, Option<i64>)| ratio.of(i256::from_i128(s?), n?);
        let a: Decimal128Array = sum.iter().zip(count).map(one).collect();
        Ok(ColumnarValue::Array(Arc::new(a.with_data_type(self.out.clone()))))
    }
    fn children(&self) -> Vec<&Phys> {
        vec![&self.sum, &self.count]
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Phys>) -> Result<Phys> {
        Ok(Arc::new(FromSum::new(c[0].clone(), c[1].clone(), self.out.clone())))
    }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

/// Divides sums by counts.
struct Ratio {
    up: i256,
    down: i256,
}

impl Ratio {
    fn new(scale: i8) -> Ratio {
        let digits = QUOTIENT_SCALE as i32 - scale as i32;
        Ratio { up: ten(digits), down: ten(-digits) }
    }
    fn of(&self, sum: i256, count: i64) -> Option<i128> {
        divide_wide(sum, self.up, i256::from_i128(count as i128).wrapping_mul(self.down))
    }
}

impl AggregateUDFImpl for TotalFn {
    fn name(&self) -> &str {
        if self.average { "checked_avg" } else { "checked_sum" }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, t: &[DataType]) -> Result<DataType> {
        Ok(match (&t[0], self.average) {
            (DataType::Int64, false) => DataType::Int64,
            (DataType::Int64, true) => quotient((19, 0), (0, 0), QUOTIENT_SCALE).0,
            (DataType::Decimal128(_, s), false) => DataType::Decimal128(MAX_DIGITS, *s),
            (DataType::Decimal128(p, s), true) => quotient((*p, *s), (0, 0), QUOTIENT_SCALE).0,
            (t, _) => return plan_err!("no checked total for {t}"),
        })
    }
    fn state_fields(&self, a: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let f = |n: &str, t| Arc::new(Field::new(format!("{}[{n}]", a.name), t, true));
        let mut fields = vec![f("low", DataType::Decimal128(MAX_DIGITS, 0)), f("wraps", DataType::Int64)];
        if self.average {
            fields.push(f("count", DataType::Int64));
        }
        Ok(fields)
    }
    fn accumulator(&self, a: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let mut t = self.totals(&a);
        t.resize(1);
        Ok(Box::new(One(t)))
    }
    fn is_nullable(&self) -> bool {
        !self.counts
    }
    fn groups_accumulator_supported(&self, _: AccumulatorArgs) -> bool {
        true
    }
    fn create_groups_accumulator(&self, a: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(self.totals(&a)))
    }
}

impl TotalFn {
    fn totals(&self, a: &AccumulatorArgs) -> Totals {
        let scale = if let DataType::Decimal128(_, s) = a.expr_fields[0].data_type() { *s } else { 0 };
        let count = self.average.then(Vec::new);
        Totals {
            scale,
            out: a.return_field.data_type().clone(),
            low: vec![],
            wraps: vec![],
            count,
            small: vec![],
            reach: 0,
        }
    }
}

/// `wraps` for a total that includes a NULL.
const LOST: i64 = i64::MIN;

struct Totals {
    scale: i8,
    out: DataType,
    low: Vec<i128>,
    /// Empty until something wraps or is lost, which is almost never.
    wraps: Vec<i64>,
    /// For averages.
    count: Option<Vec<i64>>,
    /// What has yet to be added to `low`. While numbers are small, 64 bits have room for a great many of them, and a
    /// few thousand totals then fit in the processor's nearest cache.
    small: Vec<i64>,
    /// What the largest of `small` can be at most, going by the size of the numbers that went in.
    reach: u64,
}

/// Numbers from here on go straight to `low`.
const LARGE: u128 = 1 << 40;

/// Totals are few up to this many, and have this many copies then.
const FEW: usize = 64;
const LANES: usize = 4;

impl Totals {
    fn empty(&self) -> Totals {
        let count = self.count.as_ref().map(|_| vec![]);
        Totals { scale: self.scale, out: self.out.clone(), low: vec![], wraps: vec![], count, small: vec![], reach: 0 }
    }

    fn resize(&mut self, n: usize) {
        self.low.resize(n, 0);
        if let Some(c) = &mut self.count {
            c.resize(n, 0);
        }
    }

    #[cold]
    fn wrap(&mut self, g: usize, by: i64) {
        self.wraps.resize(self.low.len().max(self.wraps.len()), 0);
        let w = &mut self.wraps[g];
        *w = if *w == LOST || by == LOST { LOST } else { *w + by };
    }

    #[inline]
    fn plus(&mut self, g: usize, x: i128) {
        let (sum, over) = self.low[g].overflowing_add(x);
        self.low[g] = sum;
        if over {
            self.wrap(g, if x > 0 { 1 } else { -1 });
        }
    }

    /// Brings `low` up to date.
    fn settle(&mut self) {
        for (g, x) in std::mem::take(&mut self.small).into_iter().enumerate() {
            self.plus(g, x.into());
        }
        self.reach = 0;
    }

    /// Adds numbers to `small`, or does nothing and gives `false` if they are too large for that.
    fn add_small<T: ArrowPrimitiveType>(&mut self, a: &[T::Native], group: impl Fn(usize) -> usize) -> bool
    where
        T::Native: Into<i128>,
    {
        let bits = a.iter().fold(0, |bits, x| {
            let x: i128 = (*x).into();
            bits | (x ^ (x >> 127)) as u128
        });
        // One more, because a negative number's bits are those of the number after it.
        let reach = (bits < LARGE).then(|| (bits as u64 + 1).checked_mul(a.len() as u64)).flatten();
        let Some(reach) = reach.filter(|r| *r <= i64::MAX as u64) else { return false };
        if self.reach + reach > i64::MAX as u64 {
            self.settle();
        }
        self.reach += reach;
        let n = self.low.len();
        self.small.resize(n, 0);
        let small = &mut self.small[..];
        let value = |x: &T::Native| -> i64 { (*x).into() as i64 };
        if n > FEW || a.len() < n * LANES * 4 {
            a.iter().enumerate().for_each(|(i, x)| small[group(i)] += value(x));
            return true;
        }
        // Adding to the same total again has to wait for the last time to be done, and with few of them that happens
        // all the time. So neighbouring rows go to different copies of the totals.
        let mut lanes = [0i64; FEW * LANES];
        let (first, rest) = a.as_chunks::<LANES>();
        for (i, four) in first.iter().enumerate() {
            for (j, x) in four.iter().enumerate() {
                lanes[group(i * LANES + j) % FEW * LANES + j] += value(x);
            }
        }
        for (g, s) in small.iter_mut().enumerate() {
            *s += lanes[g * LANES..][..LANES].iter().sum::<i64>();
        }
        rest.iter().enumerate().for_each(|(i, x)| small[group(first.len() * LANES + i)] += value(x));
        true
    }

    fn add<T: ArrowPrimitiveType>(&mut self, a: &PrimitiveArray<T>, group: impl Fn(usize) -> usize)
    where
        T::Native: Into<i128>,
    {
        let far = self.low.len() * 4 > FAR;
        if far && !self.small.is_empty() {
            self.settle();
        }
        if a.null_count() == 0 && !far && self.add_small::<T>(a.values(), &group) {
            // That was all.
        } else if a.null_count() == 0 {
            // Noted for later, because this loop is fastest when nothing in it can touch `self`.
            let mut over: Vec<(usize, i64)> = vec![];
            let low = &mut self.low[..];
            for (i, x) in a.values().iter().enumerate() {
                if far && i + 16 < a.len() {
                    fetch_soon(low, group(i + 16));
                }
                let (g, x) = (group(i), (*x).into());
                let (sum, o) = low[g].overflowing_add(x);
                low[g] = sum;
                if o {
                    over.push((g, if x > 0 { 1 } else { -1 }));
                }
            }
            over.into_iter().for_each(|(g, by)| self.wrap(g, by));
        } else {
            for (i, x) in a.iter().enumerate() {
                match x {
                    Some(x) => self.plus(group(i), x.into()),
                    None => self.wrap(group(i), LOST),
                }
            }
        }
        if let Some(c) = &mut self.count {
            (0..a.len()).for_each(|i| c[group(i)] += 1);
        }
    }

    fn add_any(&mut self, a: &ArrayRef, group: impl Fn(usize) -> usize) {
        match a.data_type() {
            DataType::Int64 => self.add(a.as_primitive::<Int64Type>(), group),
            // Straight from a file, see `late.rs`.
            DataType::Decimal64(..) => self.add(a.as_primitive::<Decimal64Type>(), group),
            _ => self.add(a.as_primitive::<Decimal128Type>(), group),
        }
    }

    fn merge(&mut self, v: &[ArrayRef], group: impl Fn(usize) -> usize) {
        let (low, wraps) = (v[0].as_primitive::<Decimal128Type>(), v[1].as_primitive::<Int64Type>());
        for i in 0..low.len() {
            self.plus(group(i), low.value(i));
            if wraps.value(i) != 0 {
                self.wrap(group(i), wraps.value(i));
            }
        }
        if let Some(c) = &mut self.count {
            let n = v[2].as_primitive::<Int64Type>();
            (0..n.len()).for_each(|i| c[group(i)] += n.value(i));
        }
    }

    fn state_of(&mut self, to: EmitTo) -> Vec<ArrayRef> {
        self.settle();
        self.wraps.resize(if self.wraps.is_empty() { 0 } else { self.low.len() }, 0);
        let low = to.take_needed(&mut self.low);
        let wraps = if self.wraps.is_empty() { vec![0; low.len()] } else { to.take_needed(&mut self.wraps) };
        let low = Decimal128Array::from(low).with_data_type(DataType::Decimal128(MAX_DIGITS, 0));
        let mut state: Vec<ArrayRef> = vec![Arc::new(low), Arc::new(Int64Array::from(wraps))];
        if let Some(c) = &mut self.count {
            state.push(Arc::new(Int64Array::from(to.take_needed(c))));
        }
        state
    }

    fn finish(&mut self, to: EmitTo) -> ArrayRef {
        self.settle();
        self.wraps.resize(if self.wraps.is_empty() { 0 } else { self.low.len() }, 0);
        let low = to.take_needed(&mut self.low);
        let wraps = to.take_needed_or_none(&mut self.wraps);
        let count = self.count.as_mut().map(|c| to.take_needed(c));
        let exact = |i: usize| -> Option<i256> {
            let w = wraps.get(i).copied().unwrap_or(0);
            // Wrapping once is worth 2^128.
            (w != LOST).then(|| i256::from_i128(low[i]).wrapping_add(i256::from_parts(0, w as i128)))
        };
        if let Some(count) = count {
            let ratio = Ratio::new(self.scale);
            let one = |i: usize| ratio.of(exact(i)?, count[i]);
            let a: Decimal128Array = (0..low.len()).map(one).collect();
            return Arc::new(a.with_data_type(self.out.clone()));
        }
        if self.out == DataType::Int64 {
            let fits = |i: usize| exact(i)?.to_i128().and_then(|x| i64::try_from(x).ok());
            return Arc::new((0..low.len()).map(fits).collect::<Int64Array>());
        }
        let top = 10u128.pow(MAX_DIGITS as u32);
        let a = if wraps.is_empty() && low.iter().all(|x| x.unsigned_abs() < top) {
            Decimal128Array::from(low)
        } else {
            (0..low.len()).map(|i| exact(i)?.to_i128().filter(|x| x.unsigned_abs() < top)).collect()
        };
        Arc::new(a.with_data_type(self.out.clone()))
    }

    fn bytes(&self) -> usize {
        self.low.capacity() * 16
            + (self.wraps.capacity() + self.small.capacity() + self.count.as_ref().map_or(0, |c| c.capacity())) * 8
    }
}

trait TakeOrNone {
    fn take_needed_or_none(&self, v: &mut Vec<i64>) -> Vec<i64>;
}
impl TakeOrNone for EmitTo {
    fn take_needed_or_none(&self, v: &mut Vec<i64>) -> Vec<i64> {
        if v.is_empty() { vec![] } else { self.take_needed(v) }
    }
}

impl GroupsAccumulator for Totals {
    fn update_batch(&mut self, v: &[ArrayRef], g: &[usize], keep: Option<&BooleanArray>, n: usize) -> Result<()> {
        debug_assert!(keep.is_none(), "totals are never filtered");
        self.resize(n);
        self.add_any(&v[0], |i| g[i]);
        Ok(())
    }
    fn evaluate(&mut self, to: EmitTo) -> Result<ArrayRef> {
        Ok(self.finish(to))
    }
    fn state(&mut self, to: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(self.state_of(to))
    }
    fn merge_batch(&mut self, v: &[ArrayRef], g: &[usize], n: usize) -> Result<()> {
        self.resize(n);
        self.merge(v, |i| g[i]);
        Ok(())
    }
    fn convert_to_state(&self, v: &[ArrayRef], keep: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        debug_assert!(keep.is_none(), "totals are never filtered");
        let mut t = self.empty();
        t.resize(v[0].len());
        t.add_any(&v[0], |i| i);
        Ok(t.state_of(EmitTo::All))
    }
    fn size(&self) -> usize {
        self.bytes()
    }
}

/// The total of everything.
struct One(Totals);

impl std::fmt::Debug for One {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "One({:?})", self.0.low)
    }
}

impl Accumulator for One {
    fn update_batch(&mut self, v: &[ArrayRef]) -> Result<()> {
        self.0.add_any(&v[0], |_| 0);
        Ok(())
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let a = self.0.finish(EmitTo::All);
        self.0.resize(1);
        ScalarValue::try_from_array(&a, 0)
    }
    fn size(&self) -> usize {
        size_of::<Self>() + self.0.bytes()
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let s = self.0.state_of(EmitTo::All);
        self.0.resize(1);
        s.iter().map(|a| ScalarValue::try_from_array(a, 0)).collect()
    }
    fn merge_batch(&mut self, v: &[ArrayRef]) -> Result<()> {
        self.0.merge(v, |_| 0);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn totals(average: bool, out: DataType) -> Totals {
        Totals { scale: 0, out, low: vec![], wraps: vec![], count: average.then(Vec::new), small: vec![], reach: 0 }
    }
    fn decimals(v: &[i128]) -> Decimal128Array {
        Decimal128Array::from(v.to_vec()).with_data_type(DataType::Decimal128(38, 0))
    }

    #[test]
    fn totals_are_exact_past_128_bits() {
        let big = 10i128.pow(38) - 1;
        let dt = DataType::Decimal128(38, 0);
        // Up past the top of 128 bits and back again, in two halves that are merged.
        for (rows, want) in [
            (vec![big, big, big, -big, -big, 5], None),
            (vec![big, big, big, -big, -big, -big, 5], Some(5)),
            (vec![-big, -big, -big, big, big, big, -7], Some(-7)),
            (vec![big], Some(big)),
        ] {
            let (a, b) = rows.split_at(rows.len() / 2 + 1);
            let mut all = totals(false, dt.clone());
            all.resize(1);
            for half in [a, b] {
                let mut t = totals(false, dt.clone());
                t.resize(1);
                t.add(&decimals(half), |_| 0);
                all.merge(&t.state_of(EmitTo::All), |_| 0);
            }
            let r = all.finish(EmitTo::All);
            let sum = rows.iter().fold(i256::ZERO, |a, x| a.wrapping_add(i256::from_i128(*x)));
            let want = want.or(sum.to_i128().filter(|x| x.unsigned_abs() <= big as u128));
            assert_eq!(r.as_primitive::<Decimal128Type>().iter().next().unwrap(), want, "{rows:?}");
        }
        let mut t = totals(true, quotient((38, 0), (0, 0), QUOTIENT_SCALE).0);
        t.resize(1);
        t.add(&decimals(&[big, big, 2 - big, 2 - big]), |_| 0);
        assert_eq!(t.finish(EmitTo::All).as_primitive::<Decimal128Type>().value(0), 10i128.pow(12));
    }

    #[test]
    fn small_numbers_add_up_like_any_others() {
        let large = LARGE as i64;
        let rows: Vec<i64> = (0..200_000).map(|i| (super::super::group::mix(i) >> 1) as i64).collect();
        // Within reach of 64 bits, right at the limit for small numbers, past it, and all of these by turns.
        for sizes in [vec![1000], vec![large], vec![large + 1], vec![i64::MAX], vec![5, i64::MAX, large, large * 2]] {
            let mut t = totals(false, DataType::Decimal128(38, 0));
            let mut want = [0i128; 7];
            for (i, rows) in rows.chunks(20_000).enumerate() {
                let size = sizes[i % sizes.len()];
                let rows: Vec<i64> = rows.iter().map(|x| x % size * if x % 3 == 0 { -1 } else { 1 }).collect();
                rows.iter().enumerate().for_each(|(i, x)| want[i % 7] += *x as i128);
                t.resize(7);
                t.add(&Int64Array::from(rows), |i| i % 7);
            }
            // The same number over and over uses up the room there is.
            for x in [large - 1, -large] {
                for _ in 0..200 {
                    t.add(&Int64Array::from(vec![x; 70_000]), |_| 3);
                    want[3] += x as i128 * 70_000;
                }
            }
            assert_eq!(t.finish(EmitTo::All).as_primitive::<Decimal128Type>().values()[..], want);
        }
    }

    #[test]
    fn a_missing_number_loses_only_its_own_total() {
        let mut t = totals(false, DataType::Int64);
        t.resize(3);
        t.add(&Int64Array::from(vec![Some(1), None, Some(i64::MAX), Some(1), Some(4)]), |i| [0, 1, 2, 2, 1][i]);
        assert_eq!(t.finish(EmitTo::All).as_primitive::<Int64Type>(), &Int64Array::from(vec![Some(1), None, None]));
    }
}
