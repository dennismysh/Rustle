//! Guessing how many rows of a file pass a filter, going by what the file says about itself.
use super::group::{Phys, column};
use super::keys::IsWanted;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::{ScalarValue, Statistics};
use datafusion::logical_expr::Operator;
use datafusion::parquet::basic::Type;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr::expressions::{BinaryExpr, InListExpr, LikeExpr, Literal};
use datafusion::physical_expr::split_conjunction;
use datafusion::physical_expr::utils::collect_columns;
use std::collections::HashMap;
use std::sync::Arc;

/// Of one column.
#[derive(Debug, Clone, Default)]
struct Fact {
    /// The smallest and largest value, if it's a kind of number.
    ends: Option<(f64, f64)>,
    /// At least about this many distinct values.
    distinct: f64,
    /// How much there is to read for each row.
    bytes: f64,
}

#[derive(Debug, Clone)]
pub struct Facts(Vec<Fact>);

/// The share of rows that pass when nothing is known about a text search.
const SEARCH: f64 = 0.05;
/// The same for a range of values that could be anything.
const RANGE: f64 = 0.3;

impl Facts {
    pub fn new(table: &Schema, stats: &Statistics, files: &[Arc<ParquetMetaData>]) -> Facts {
        let one = |i: usize| {
            let (mut fact, mut rows, mut bytes) = (Fact::default(), 0, 0);
            if let Some(s) = stats.column_statistics.get(i) {
                fact.ends = s.min_value.get_value().and_then(number).zip(s.max_value.get_value().and_then(number));
            }
            for g in files.iter().flat_map(|m| m.row_groups()) {
                rows += g.num_rows();
                for c in g.columns().iter().filter(|c| c.column_path().parts()[0] == *table.field(i).name()) {
                    bytes += c.uncompressed_size();
                    let width = match c.column_type() {
                        Type::INT32 | Type::FLOAT => 4,
                        Type::INT64 | Type::DOUBLE => 8,
                        _ => 16,
                    };
                    // Each distinct value is stored once, ahead of the rows.
                    let distinct = match c.dictionary_page_offset() {
                        Some(d) => (c.data_page_offset() - d) / width,
                        None => g.num_rows(),
                    };
                    fact.distinct = fact.distinct.max(distinct as f64);
                }
            }
            // Whole numbers from 1 to 5 are five at most.
            if let Some((a, b)) = fact.ends.filter(|_| table.field(i).data_type().is_integer()) {
                fact.distinct = fact.distinct.min(b - a + 1.0);
            }
            fact.distinct = fact.distinct.max(1.0);
            fact.bytes = bytes as f64 / rows.max(1) as f64;
            fact
        };
        Facts((0..table.fields().len()).map(one).collect())
    }

    /// Whether it's better to look for the rows first, and only then read the other columns that `out` needs. That
    /// takes longer than reading everything at once, unless there is much that needn't be read.
    pub fn look_first<'a>(&self, test: &Phys, out: impl Iterator<Item = &'a Phys>) -> bool {
        let seen = collect_columns(test);
        let rest: std::collections::HashSet<_> = out.flat_map(collect_columns).filter(|c| !seen.contains(c)).collect();
        let rest: f64 = rest.iter().map(|c| self.0[c.index()].bytes).sum();
        let odds = self.odds(test);
        odds < 0.001 || odds < 0.05 && rest > 32.0
    }

    /// The share of rows that pass, from 0 to 1. Where it can't be told, all of them do.
    fn odds(&self, test: &Phys) -> f64 {
        let mut odds = 1.0;
        // Two limits of the same column belong together.
        let mut ranges: HashMap<usize, (f64, f64)> = HashMap::new();
        for e in split_conjunction(test) {
            if let Some(b) = e.downcast_ref::<BinaryExpr>() {
                let Some((i, op, x)) = compared(b) else {
                    if *b.op() == Operator::Or {
                        odds *= (self.odds(b.left()) + self.odds(b.right())).min(1.0);
                    }
                    continue;
                };
                let fact = &self.0[i];
                match op {
                    Operator::Eq => odds /= fact.distinct,
                    Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                        let Some((x, ends)) = number(x).zip(fact.ends) else {
                            odds *= RANGE;
                            continue;
                        };
                        let r = ranges.entry(i).or_insert(ends);
                        if matches!(op, Operator::Lt | Operator::LtEq) { r.1 = r.1.min(x) } else { r.0 = r.0.max(x) }
                    }
                    _ => {}
                }
            } else if let Some(l) = e.downcast_ref::<InListExpr>().filter(|l| !l.negated()) {
                if let Some(i) = column(l.expr()) {
                    odds *= (l.len() as f64 / self.0[i].distinct).min(1.0);
                }
            } else if e.downcast_ref::<LikeExpr>().is_some_and(|l| !l.negated()) {
                odds *= SEARCH;
            } else if let Some(w) = e.downcast_ref::<IsWanted>()
                && let Some((keys, i)) = w.keys().zip(column(w.key()))
            {
                odds *= (keys.list().0.len() as f64 / self.0[i].distinct).min(1.0);
            }
        }
        for (i, (from, to)) in ranges {
            let fact = &self.0[i];
            let (a, b) = fact.ends.unwrap();
            // A range with one value in it isn't empty.
            let least = 1.0 / fact.distinct;
            odds *= if b > a { ((to - from) / (b - a)).clamp(least, 1.0) } else { 1.0 };
        }
        odds
    }
}

/// A column compared with a value, whichever comes first.
fn compared(b: &BinaryExpr) -> Option<(usize, Operator, &ScalarValue)> {
    let value = |e: &'_ Phys| e.downcast_ref::<Literal>().is_some();
    let (e, op, x) =
        if value(b.right()) { (b.left(), *b.op(), b.right()) } else { (b.right(), b.op().swap()?, b.left()) };
    Some((column(e)?, op, x.downcast_ref::<Literal>()?.value()))
}

fn number(x: &ScalarValue) -> Option<f64> {
    Some(match x {
        ScalarValue::Int32(Some(x)) | ScalarValue::Date32(Some(x)) => *x as f64,
        ScalarValue::Int64(Some(x)) => *x as f64,
        ScalarValue::TimestampMicrosecond(Some(x), _) => *x as f64,
        ScalarValue::Decimal128(Some(x), _, s) => *x as f64 / 10f64.powi(*s as i32),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::physical_expr::expressions::{col, lit};

    #[test]
    fn filters_that_drop_nearly_everything_are_told_apart() {
        use datafusion::arrow::datatypes::{DataType, Field};
        let schema = Schema::new(vec![
            Field::new("day", DataType::Int64, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("note", DataType::Utf8, false),
        ]);
        let facts = Facts(vec![
            Fact { ends: Some((0.0, 1000.0)), distinct: 1001.0, bytes: 2.0 },
            Fact { ends: None, distinct: 50.0, bytes: 1.0 },
            Fact { ends: None, distinct: 1e6, bytes: 80.0 },
        ]);
        let c = |name: &str| col(name, &schema).unwrap();
        let test = |a: Phys, op, b: Phys| Arc::new(BinaryExpr::new(a, op, b)) as Phys;
        let and = |a, b| test(a, Operator::And, b);
        let from = test(c("day"), Operator::GtEq, lit(400i64));
        let to = test(lit(500i64), Operator::Gt, c("day"));
        let city = test(c("city"), Operator::Eq, lit("Oslo"));
        let day = test(c("day"), Operator::Eq, lit(7i64));
        let close = |test: &Phys, want: f64| {
            let got = facts.odds(test);
            assert!((got - want).abs() < want / 100.0, "{test}: {got}, not {want}");
        };
        close(&from, 0.6);
        close(&and(from.clone(), to.clone()), 0.1);
        close(&and(and(from.clone(), city.clone()), to.clone()), 0.002);
        close(&test(city.clone(), Operator::Or, from.clone()), 0.62);
        close(&test(c("day"), Operator::Gt, lit(5000i64)), 1.0 / 1001.0);
        close(&test(c("day"), Operator::Eq, c("day")), 1.0);
        // One city in fifty is worth looking for if that saves reading long texts, and one day in it always is.
        assert!(facts.look_first(&city, [c("note")].iter()));
        assert!(!facts.look_first(&city, [c("day"), c("city")].iter()));
        assert!(!facts.look_first(&from, [c("note")].iter()));
        assert!(facts.look_first(&and(city, day), std::iter::empty()));
    }
}
