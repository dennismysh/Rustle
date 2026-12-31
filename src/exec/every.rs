//! Steps in time: `every 1.day from a to b`.
use super::room::Room;
use crate::error::{Error, OVERFLOW};
use crate::syntax::ast::Unit;
use crate::syntax::literal::{civil, days};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, PrimitiveArray, StructArray};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, Fields, Int64Type};
use datafusion::common::{Result, ScalarValue, exec_err};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::*;
use std::sync::Arc;

pub const START: &str = "start";
pub const NEXT: &str = "next";

/// More steps than this from one row are a mistake, such as minutes where days were meant.
const MOST: usize = 10_000_000;
const DAY: i64 = 86_400_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
struct StepsFn {
    count: u32,
    unit: Unit,
    sig: Signature,
}

fn fields(dt: &DataType) -> Fields {
    vec![Field::new(START, dt.clone(), true), Field::new(NEXT, dt.clone(), true)].into()
}

/// This many months after a day, or the last day of that month if it is shorter.
pub fn months(day: i64, n: i64) -> i64 {
    let (y, m, d) = civil(day);
    let at = y * 12 + m - 1 + n;
    let first = |at: i64| days(at.div_euclid(12), at.rem_euclid(12) + 1, 1);
    (first(at) + d - 1).min(first(at + 1) - 1)
}

/// The step `k` after `from`. Months count from the start, so that the 31st comes back after a shorter month.
fn step(from: i64, k: i64, count: u32, unit: Unit, day: i64) -> Option<i64> {
    let n = k.checked_mul(count as i64)?;
    let by = |length: i64| n.checked_mul(length)?.checked_add(from);
    let calendar = |n: i64| {
        // A hundred times as far as a `Date` of four digits can go.
        let to = months(from.div_euclid(day), Some(n).filter(|n| *n < 12_000_000)?);
        to.checked_mul(day)?.checked_add(from.rem_euclid(day))
    };
    match unit {
        Unit::Minute => by(day / 1440),
        Unit::Hour => by(day / 24),
        Unit::Day => by(day),
        Unit::Week => by(day.checked_mul(7)?),
        Unit::Month => calendar(n),
        Unit::Year => calendar(n.checked_mul(12)?),
    }
}

impl ScalarUDFImpl for StepsFn {
    fn name(&self) -> &str {
        "every"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(Arc::new(Field::new("item", DataType::Struct(fields(&args[0])), true))))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let dt = args.args[0].data_type();
        // Days for a date, microseconds for an instant.
        let day = if dt == DataType::Date32 { 1 } else { DAY };
        let read = |v: &ColumnarValue| -> Result<PrimitiveArray<Int64Type>> {
            let a = v.to_array(args.number_rows)?;
            let a = if dt == DataType::Date32 { cast(&a, &DataType::Int32)? } else { a };
            Ok(cast(&a, &DataType::Int64)?.as_any().downcast_ref::<PrimitiveArray<Int64Type>>().unwrap().clone())
        };
        let (from, to) = (read(&args.args[0])?, read(&args.args[1])?);
        let (mut starts, mut nexts, mut lengths) = (vec![], vec![], vec![]);
        for (a, b) in from.iter().zip(&to) {
            let before = starts.len();
            if let (Some(a), Some(b)) = (a, b) {
                let mut at = a;
                while at <= b {
                    let k = (starts.len() - before) as i64 + 1;
                    let Some(next) = step(a, k, self.count, self.unit, day) else { return exec_err!("{OVERFLOW}") };
                    starts.push(at);
                    nexts.push(next);
                    at = next;
                    if starts.len() - before > MOST || starts.len() > i32::MAX as usize {
                        let m = format!("`every` gives more than {MOST} steps here; take longer steps");
                        return Err(DataFusionError::External(Box::new(Error::Limit(m))));
                    }
                }
            }
            lengths.push(starts.len() - before);
            // A start and a next one, here and in the answer.
            Room::check(&args.config_options, starts.len() * 32)?;
        }
        let write = |v: Vec<i64>| -> Result<ArrayRef> {
            let all = PrimitiveArray::<Int64Type>::from(v);
            if dt != DataType::Date32 {
                return Ok(cast(&all, &dt)?);
            }
            let days: Option<Vec<i32>> = all.values().iter().map(|d| i32::try_from(*d).ok()).collect();
            let Some(days) = days else { return exec_err!("{OVERFLOW}") };
            Ok(Arc::new(PrimitiveArray::<Date32Type>::from(days)))
        };
        let rows = StructArray::try_new(fields(&dt), vec![write(starts)?, write(nexts)?], None)?;
        let item = Arc::new(Field::new("item", rows.data_type().clone(), true));
        let offsets = OffsetBuffer::<i32>::from_lengths(lengths);
        Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(item, offsets, Arc::new(rows), None)?)))
    }
}

/// The first day of the month or the year that a day is in.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FirstDayFn {
    year: bool,
    sig: Signature,
}

impl ScalarUDFImpl for FirstDayFn {
    fn name(&self) -> &str {
        if self.year { "first_of_year" } else { "first_of_month" }
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Date32)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let fixed = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = cast(&args.args[0].to_array(if fixed { 1 } else { args.number_rows })?, &DataType::Date32)?;
        // A day next to the very first one that fits has to stay.
        let first = |d: i32| {
            let (y, m, _) = civil(d as i64);
            days(y, if self.year { 1 } else { m }, 1).max(i32::MIN as i64) as i32
        };
        let out: PrimitiveArray<Date32Type> = a.as_primitive::<Date32Type>().unary(first);
        if fixed {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// Unlike the engine's `date_trunc`, which counts nanoseconds, this knows every day that a `Date` can hold.
pub fn first_day(day: Expr, year: bool) -> Expr {
    ScalarUDF::from(FirstDayFn { year, sig: Signature::any(1, Volatility::Immutable) }).call(vec![day])
}

pub fn steps(from: Expr, to: Expr, count: u32, unit: Unit) -> Expr {
    // Not that it changes, but otherwise the planner would write all the steps between two fixed ends into the plan.
    let sig = Signature::any(2, Volatility::Volatile);
    ScalarUDF::from(StepsFn { count, unit, sig }).call(vec![from, to])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_and_dates_agree() {
        for d in (-1_000_000..1_000_000).step_by(7).chain(-800..800) {
            let (y, m, day) = civil(d);
            assert_eq!(days(y, m, day), d);
            assert!((1..=12).contains(&m) && (1..=31).contains(&day));
        }
        assert_eq!(civil(0), (1970, 1, 1));
    }

    #[test]
    fn months_end_where_they_end() {
        let end = days(2024, 1, 31);
        let all: Vec<_> = (0..4).map(|k| civil(step(end, k, 1, Unit::Month, 1).unwrap())).collect();
        assert_eq!(all, [(2024, 1, 31), (2024, 2, 29), (2024, 3, 31), (2024, 4, 30)]);
        assert_eq!(civil(step(days(2024, 2, 29), 1, 1, Unit::Year, 1).unwrap()), (2025, 2, 28));
        assert_eq!(step(i64::MAX - 5, 1, 1, Unit::Day, DAY), None);
    }
}
