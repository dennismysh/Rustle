//! Guessing how many rows of a file pass a filter, going by what the file says about itself.
use super::group::{GroupExec, Phys, Plan, column, down};
use super::keys::IsWanted;
use super::same::moved;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::{JoinType, ScalarValue, Statistics};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::logical_expr::Operator;
use datafusion::parquet::basic::Type;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr::expressions::{BinaryExpr, InListExpr, LikeExpr, Literal};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{ScalarFunctionExpr, split_conjunction};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use std::collections::{HashMap, HashSet};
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

/// How long the header of a page is, about.
const HEADER: i64 = 14;
/// The share of rows that pass when nothing is known about a text search.
const SEARCH: f64 = 0.05;
/// The share that is found among other rows when nothing is known about those. It takes something to look for a few rows
/// first and find many, but far less than it takes to miss that there are few.
const AMONG: f64 = 0.005;
/// The same for a range of values that could be anything.
const RANGE: f64 = 0.3;
/// The same for two values of a row where one has to be larger.
const EITHER: f64 = 0.5;

impl Facts {
    /// Finds out about the columns in `needed` only.
    pub fn new(table: &Schema, stats: &Statistics, files: &[Arc<ParquetMetaData>], needed: &HashSet<usize>) -> Facts {
        // A file that is read in parts is listed for each of them.
        let mut different: Vec<&Arc<ParquetMetaData>> = vec![];
        for f in files {
            if different.last().is_none_or(|d| !Arc::ptr_eq(d, f)) {
                different.push(f);
            }
        }
        // Where each file has the parts of a column. It's the same place throughout a file.
        let places = |name: &str| -> Vec<(&ParquetMetaData, Vec<usize>)> {
            let at = |f: &&'_ Arc<ParquetMetaData>| {
                let all = f.file_metadata().schema_descr().columns();
                (0..all.len()).filter(|i| all[*i].path().parts()[0] == name).collect()
            };
            different.iter().map(|f| (f.as_ref(), at(f))).collect()
        };
        let one = |i: usize| {
            let (mut fact, mut rows, mut bytes) = (Fact { distinct: 1.0, ..Fact::default() }, 0, 0);
            if !needed.contains(&i) {
                return fact;
            }
            if let Some(s) = stats.column_statistics.get(i) {
                fact.ends = s.min_value.get_value().and_then(number).zip(s.max_value.get_value().and_then(number));
            }
            let places = places(table.field(i).name());
            for (g, at) in places.iter().flat_map(|(f, at)| f.row_groups().iter().map(move |g| (g, at))) {
                rows += g.num_rows();
                for c in at.iter().map(|i| g.column(*i)) {
                    bytes += c.uncompressed_size();
                    let width = match c.column_type() {
                        Type::INT32 | Type::FLOAT => 4,
                        Type::INT64 | Type::DOUBLE => 8,
                        // Four bytes say how long a text is. Long texts are often alike, and then take less room.
                        _ => {
                            let long = c.statistics().and_then(|s| s.max_bytes_opt()).map_or(16, |x| x.len() as i64);
                            (long + 4).min(16)
                        }
                    };
                    // Each distinct value is stored once, ahead of the rows.
                    let distinct = match c.dictionary_page_offset() {
                        Some(d) => (c.data_page_offset() - d - HEADER) / width,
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

    /// The same for expressions of these columns. Nothing is known about what is computed.
    fn of<'a>(&self, exprs: impl Iterator<Item = &'a Phys>) -> Facts {
        let unknown = Fact { distinct: 1.0, ..Fact::default() };
        Facts(exprs.map(|e| column(e).map_or(unknown.clone(), |i| self.0[i].clone())).collect())
    }

    /// Whether it's better to look for the rows first, and only then read the other columns that `out` needs. That
    /// takes longer than reading everything at once, unless there is much that needn't be read.
    pub fn look_first<'a>(&self, test: &Phys, out: impl Iterator<Item = &'a Phys>) -> bool {
        let seen = collect_columns(test);
        let rest: HashSet<_> = out.flat_map(collect_columns).filter(|c| !seen.contains(c)).collect();
        let rest: f64 = rest.iter().map(|c| self.0[c.index()].bytes).sum();
        let odds = self.odds(test);
        odds < 0.001 || odds < 0.05 && rest > 32.0
    }

    /// The share of rows that pass, from 0 to 1. Where it can't be told, all of them do.
    fn odds(&self, test: &Phys) -> f64 {
        let mut odds = 1.0;
        // Two limits of the same column belong together.
        let mut ranges: HashMap<usize, (f64, f64)> = HashMap::new();
        // So do two lists of keys, which are mostly the same one.
        let mut lists: HashMap<usize, f64> = HashMap::new();
        let mut list = |i: usize, n: usize| {
            let share = (n as f64 / self.0[i].distinct).min(1.0);
            lists.entry(i).and_modify(|s| *s = s.min(share)).or_insert(share);
        };
        for e in split_conjunction(test) {
            if let Some(b) = e.downcast_ref::<BinaryExpr>() {
                let Some((i, op, x)) = compared(b) else {
                    if *b.op() == Operator::Or {
                        odds *= (self.odds(b.left()) + self.odds(b.right())).min(1.0);
                    } else if matches!(b.op(), Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq) {
                        odds *= EITHER;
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
                    list(i, l.len());
                }
            } else if e.downcast_ref::<LikeExpr>().is_some_and(|l| !l.negated())
                || e.downcast_ref::<ScalarFunctionExpr>()
                    .is_some_and(|f| matches!(f.name(), "contains" | "starts_with" | "ends_with"))
            {
                odds *= SEARCH;
            } else if let Some(w) = e.downcast_ref::<IsWanted>()
                && let Some((keys, i)) = w.keys().zip(column(w.key()))
            {
                list(i, keys.list().0.len());
            }
        }
        odds *= lists.values().product::<f64>();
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

/// The columns that some expressions read.
pub fn needed<'a>(exprs: impl Iterator<Item = &'a Phys>) -> HashSet<usize> {
    exprs.flat_map(collect_columns).map(|c| c.index()).collect()
}

/// What files say about themselves, if that was read before.
pub fn known(files: &FileMetadataCache, groups: &[FileGroup]) -> Option<Vec<Arc<ParquetMetaData>>> {
    let one = |f: &PartitionedFile| {
        let entry = files.get(&f.object_meta.location).filter(|_| f.arrow_schema.is_none())?;
        Some(entry.file_metadata.as_any().downcast_ref::<CachedParquetMetaData>()?.parquet_metadata().clone())
    };
    groups.iter().flat_map(|g| g.iter()).map(one).collect()
}

/// Rows of a table, with what is known about their columns.
struct Guess {
    rows: f64,
    /// How many there were before any were dropped.
    all: f64,
    facts: Facts,
}

/// How many rows a plan gives, for the few kinds of steps that drop rows of a large table. The engine's own guess only
/// understands ranges.
pub fn rows(p: &Plan, files: &FileMetadataCache) -> Option<f64> {
    guess(p, files).map(|g| g.rows)
}

/// At least about how many distinct values there are in some columns.
pub fn distinct(p: &Plan, columns: &[usize], files: &FileMetadataCache) -> Option<Vec<f64>> {
    guess(p, files).map(|g| columns.iter().map(|i| g.facts.0[*i].distinct).collect())
}

/// The share of a table's rows that a plan gives.
pub fn share(p: &Plan, files: &FileMetadataCache) -> Option<f64> {
    guess(p, files).map(|g| g.rows / g.all.max(1.0))
}

fn guess(p: &Plan, files: &FileMetadataCache) -> Option<Guess> {
    if let Some(from) = moved(p) {
        return guess(from, files);
    }
    if let Some(s) = down::<DataSourceExec>(p) {
        let any: &dyn std::any::Any = s.data_source().as_ref();
        let c = any.downcast_ref::<FileScanConfig>()?;
        let any: &dyn std::any::Any = c.file_source().as_ref();
        let source = any.downcast_ref::<ParquetSource>()?;
        let known = known(files, &c.file_groups)?;
        let (test, cols) = (source.filter(), source.projection()?);
        let needed = needed(test.iter().chain(cols.iter().map(|e| &e.expr)));
        let facts = Facts::new(source.table_schema().table_schema(), &c.statistics(), &known, &needed);
        let rows: i64 = known.iter().map(|m| m.file_metadata().num_rows()).sum();
        let odds = test.map_or(1.0, |f| facts.odds(&f));
        let facts = facts.of(cols.iter().map(|e| &e.expr));
        return Some(Guess { rows: rows as f64 * odds, all: rows as f64, facts });
    }
    if let Some(f) = down::<FilterExec>(p) {
        let g = guess(f.input(), files)?;
        let rows = g.rows * g.facts.odds(f.predicate());
        let facts = match f.projection() {
            Some(p) => Facts(p.iter().map(|i| g.facts.0[*i].clone()).collect()),
            None => g.facts,
        };
        return Some(Guess { rows, all: g.all, facts });
    }
    if let Some(p) = down::<ProjectionExec>(p) {
        let g = guess(p.input(), files)?;
        return Some(Guess { rows: g.rows, all: g.all, facts: g.facts.of(p.expr().iter().map(|e| &e.expr)) });
    }
    if let Some(j) = down::<HashJoinExec>(p)
        && (*j.join_type(), j.contains_projection()) == (JoinType::Inner, false)
    {
        // Rows of the larger table refer to rows of the other, by its key. What drops some of those drops as many of
        // these.
        let (l, r) = (guess(j.left(), files)?, guess(j.right(), files)?);
        let facts = Facts([l.facts.0, r.facts.0].concat());
        return Some(Guess { rows: l.rows * r.rows / l.all.min(r.all).max(1.0), all: l.all.max(r.all), facts });
    }
    if let Some(j) = down::<HashJoinExec>(p)
        && matches!(j.join_type(), JoinType::LeftSemi | JoinType::RightSemi)
        && !j.contains_projection()
    {
        let (from, only) =
            if *j.join_type() == JoinType::LeftSemi { (j.left(), j.right()) } else { (j.right(), j.left()) };
        let g = guess(from, files)?;
        return Some(Guess { rows: g.rows * share(only, files).unwrap_or(AMONG), ..g });
    }
    if let Some(g) = down::<GroupExec>(p)
        && let Some(o) = &g.outer
    {
        let mut l = guess(&o.plan, files)?;
        if o.inner {
            let r = guess(&g.rows, files)?;
            l.rows *= r.rows / r.all.max(1.0);
        }
        // What is found could be anything.
        l.facts.0.resize(g.full.fields().len(), Fact { distinct: 1.0, ..Fact::default() });
        if let Some(p) = &g.projection {
            l.facts = Facts(p.iter().map(|i| l.facts.0[*i].clone()).collect());
        }
        return Some(l);
    }
    None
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
