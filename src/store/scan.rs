//! Scans of database tables: which rows to ask for, and turning the answer into columns.
//!
//! The database gets every condition it's certain to understand the same way. Rustle tests the rows again, so a
//! condition may let too many rows through, but never too few.
use super::remote::{Builder, Column, Find, Kind, Product, Promises, Remote, Stored, Trouble};
use crate::error::Error;
use crate::exec::keys::{Set, Wanted};
#[cfg(not(target_family = "wasm"))]
use crate::store::Told;
use datafusion::arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::temporal_conversions::{date32_to_datetime, timestamp_us_to_datetime};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, ScalarValue, Statistics};
use datafusion::datasource::{TableType, provider_as_source};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableProviderFilterPushDown};
use datafusion::physical_expr::expressions as phys;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_expr_common::physical_expr::snapshot_physical_expr;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
use serde_json::{Value as Json, json};
use std::fmt;
use std::sync::Arc;
use std::task::{Poll, ready};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

/// How many keys to send to the database. With more, it's asked for all rows.
const KEYS: usize = 10_000;
/// How many values one condition may list.
const LIST: usize = 1000;

type Phys = Arc<dyn PhysicalExpr>;

/// Some rows with the memory that is counted for them, or the end.
type Taken = Result<Option<(RecordBatch, MemoryReservation)>>;

#[derive(Debug)]
struct Shared {
    remote: Arc<Remote>,
    /// The table's name in the query, and in the database.
    name: String,
    from: String,
    columns: Vec<Column>,
    /// About how many rows there are, and the columns where no two of them have the same value.
    rows: Option<usize>,
    unique: Vec<usize>,
}

#[derive(Debug)]
struct RemoteTable {
    shared: Arc<Shared>,
    schema: SchemaRef,
}

pub fn table(remote: Arc<Remote>, name: &str, from: String, columns: Vec<Column>, p: &Promises) -> Result<LogicalPlan> {
    let alone = |c: &Column| p.unique.iter().any(|u| u.len() == 1 && u.contains(&c.field));
    let unique = columns.iter().enumerate().filter(|x| alone(x.1)).map(|x| x.0).collect();
    let schema = Schema::new(columns.iter().map(|c| Field::new(&c.field, c.kind.arrow(), true)).collect::<Vec<_>>());
    let shared = Shared { remote, name: name.into(), from, columns, rows: p.rows, unique }.into();
    let source = provider_as_source(Arc::new(RemoteTable { shared, schema: schema.into() }));
    LogicalPlanBuilder::scan(name, source, None)?.build()
}

/// A condition the database can test. Columns go by their place in the table.
#[derive(Clone, Debug)]
enum Test {
    Compare(usize, Operator, ScalarValue),
    In(usize, Vec<ScalarValue>),
    Null(usize, bool),
    Is(usize, bool),
    And(Vec<Test>),
    Or(Vec<Test>),
}

impl Test {
    fn and(a: Option<Test>, b: Option<Test>) -> Option<Test> {
        match (a, b) {
            (Some(a), Some(b)) => Some(Test::And(vec![a, b])),
            (a, b) => a.or(b),
        }
    }
    fn or(all: impl IntoIterator<Item = Option<Test>>) -> Option<Test> {
        all.into_iter().collect::<Option<Vec<_>>>().map(Test::Or)
    }
}

/// Whether a cast keeps values and their order, so a test after it is the same test before it.
fn keeps(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    match (from, to) {
        (a, b) if a == b => true,
        (Int64, Decimal128(p, s)) => p.saturating_sub(*s as u8) >= 19,
        (Decimal128(p, s), Decimal128(q, t)) => t >= s && *q as i16 - *t as i16 >= *p as i16 - *s as i16,
        (Utf8, Utf8View | LargeUtf8) => true,
        _ => false,
    }
}

impl Shared {
    fn index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.field == name)
    }

    fn compare(&self, i: usize, op: Operator, v: &ScalarValue) -> Option<Test> {
        self.can(i, op, v).then(|| Test::Compare(i, op, v.clone()))
    }

    fn list(&self, i: usize, vs: Vec<ScalarValue>) -> Option<Test> {
        (vs.len() <= LIST && vs.iter().all(|v| self.can(i, Operator::Eq, v))).then_some(Test::In(i, vs))
    }

    /// Whether the database's answer includes every row where this holds.
    fn can(&self, i: usize, op: Operator, v: &ScalarValue) -> bool {
        use Operator::*;
        let c = &self.columns[i];
        if !c.comparable || !matches!(op, Eq | Lt | LtEq | Gt | GtEq) {
            return false;
        }
        match (&c.kind, value(v)) {
            // A database may have its own order for texts.
            (Kind::Text | Kind::Printed | Kind::Label(_), Some(Value::Text(s))) => op == Eq && !s.contains('\0'),
            (Kind::Uuid, Some(Value::Text(s))) => op == Eq && s.len() == 36 && dashed_hex(&s),
            (Kind::Int | Kind::Decimal(..), Some(Value::Number(s))) => {
                let digits = s.bytes().filter(u8::is_ascii_digit).count();
                if self.remote.product == Product::Mongo {
                    return digits <= 34;
                }
                // SQLite compares numbers with a fraction in binary, which more digits than this could upset.
                self.remote.product != Product::Sqlite
                    || digits <= 15
                    || !s.contains('.') && s.parse::<i64>().is_ok() && c.kind == Kind::Int
            }
            (Kind::Date, Some(Value::Date(_))) | (Kind::Instant, Some(Value::Instant(_))) => true,
            _ => false,
        }
    }

    /// The column an expression reads, if casts around it change nothing.
    fn column(&self, e: &Expr) -> Option<usize> {
        match e {
            Expr::Column(c) => self.index(&c.name),
            Expr::Alias(a) => self.column(&a.expr),
            Expr::Cast(c) => {
                let i = self.column(&c.expr)?;
                keeps(&self.columns[i].kind.arrow(), c.field.data_type()).then_some(i)
            }
            _ => None,
        }
    }

    /// Enums are stored as text and compared as numbers. This finds the texts whose numbers pass.
    fn cases(&self, e: &Expr, pass: impl Fn(&ScalarValue) -> bool) -> Option<Test> {
        let Expr::Case(c) = e else { return None };
        if c.else_expr.as_ref().is_some_and(|e| !matches!(&**e, Expr::Literal(v, _) if v.is_null())) {
            return None;
        }
        let i = self.column(c.expr.as_ref()?)?;
        let mut all = vec![];
        for (when, then) in &c.when_then_expr {
            let (Expr::Literal(when, _), Expr::Literal(then, _)) = (&**when, &**then) else { return None };
            if pass(then) {
                all.push(when.clone());
            }
        }
        self.list(i, all)
    }

    /// A condition for the database that holds wherever this one does.
    fn test(&self, e: &Expr) -> Option<Test> {
        match e {
            Expr::Alias(a) => self.test(&a.expr),
            Expr::Not(e) => self.column(e).filter(|i| self.bool(*i)).map(|i| Test::Is(i, false)),
            Expr::IsNull(e) => self.column(e).map(|i| Test::Null(i, true)),
            Expr::IsNotNull(e) => match &**e {
                Expr::Case(_) => self.cases(e, |_| true),
                e => self.column(e).map(|i| Test::Null(i, false)),
            },
            Expr::Between(b) if !b.negated => {
                let (Expr::Literal(low, _), Expr::Literal(high, _)) = (&*b.low, &*b.high) else { return None };
                let i = self.column(&b.expr)?;
                Test::and(self.compare(i, Operator::GtEq, low), self.compare(i, Operator::LtEq, high))
            }
            Expr::InList(l) if !l.negated => {
                let of = |e: &Expr| if let Expr::Literal(v, _) = e { Some(v.clone()) } else { None };
                let all = l.list.iter().map(of).collect::<Option<Vec<_>>>()?;
                match self.column(&l.expr) {
                    Some(i) => self.list(i, all),
                    None => self.cases(&l.expr, |v| all.contains(v)),
                }
            }
            Expr::BinaryExpr(b) => match b.op {
                Operator::And => Test::and(self.test(&b.left), self.test(&b.right)),
                Operator::Or => Test::or([self.test(&b.left), self.test(&b.right)]),
                op => {
                    let (side, op, v) = match (&*b.left, &*b.right) {
                        (e, Expr::Literal(v, _)) => (e, op, v),
                        (Expr::Literal(v, _), e) => (e, op.swap()?, v),
                        _ => return None,
                    };
                    if let Some(i) = self.column(side) {
                        return self.compare(i, op, v);
                    }
                    let pass = |x: &ScalarValue| {
                        use std::cmp::Ordering::*;
                        let o = x.partial_cmp(v);
                        match op {
                            Operator::Eq => o == Some(Equal),
                            Operator::NotEq => o != Some(Equal),
                            Operator::Lt => o == Some(Less),
                            Operator::LtEq => matches!(o, Some(Less | Equal)),
                            Operator::Gt => o == Some(Greater),
                            Operator::GtEq => matches!(o, Some(Greater | Equal)),
                            // Unknown to us, so every case may pass.
                            _ => true,
                        }
                    };
                    if v.is_null() { None } else { self.cases(side, pass) }
                }
            },
            e => self.column(e).filter(|i| self.bool(*i)).map(|i| Test::Is(i, true)),
        }
    }

    fn bool(&self, i: usize) -> bool {
        self.columns[i].kind == Kind::Bool && self.columns[i].comparable
    }

    /// The same for a condition that a join worked out while running. `read` has the columns being read.
    fn found(&self, e: &Phys, read: &[usize]) -> Option<Test> {
        let column = |mut e: &Phys| {
            let mut casts = vec![];
            while let Some(c) = e.downcast_ref::<phys::CastExpr>() {
                casts.push(c.cast_type());
                e = c.expr();
            }
            let i = read[e.downcast_ref::<phys::Column>()?.index()];
            casts.iter().all(|t| keeps(&self.columns[i].kind.arrow(), t)).then_some(i)
        };
        let literal = |e: &Phys| e.downcast_ref::<phys::Literal>().map(|l| l.value().clone());
        if let Some(l) = e.downcast_ref::<phys::InListExpr>() {
            let all = l.list().iter().map(literal).collect::<Option<Vec<_>>>()?;
            return if l.negated() { None } else { self.list(column(l.expr())?, all) };
        }
        if let Some(n) = e.downcast_ref::<phys::IsNullExpr>() {
            return column(n.arg()).map(|i| Test::Null(i, true));
        }
        if let Some(c) = e.downcast_ref::<phys::CaseExpr>() {
            // One branch for each part of a join. A row that passes does so in one of them.
            let no = |e: &Phys| literal(e) == Some(ScalarValue::Boolean(Some(false)));
            if !c.else_expr().is_some_and(no) {
                return None;
            }
            let branches: Vec<_> = c.when_then_expr().iter().map(|x| &x.1).filter(|e| !no(e)).collect();
            return if branches.is_empty() { None } else { Test::or(branches.iter().map(|e| self.found(e, read))) };
        }
        let b = e.downcast_ref::<phys::BinaryExpr>()?;
        match b.op() {
            Operator::And => Test::and(self.found(b.left(), read), self.found(b.right(), read)),
            Operator::Or => Test::or([self.found(b.left(), read), self.found(b.right(), read)]),
            op => match (literal(b.left()), literal(b.right())) {
                (None, Some(v)) => self.compare(column(b.left())?, *op, &v),
                (Some(v), None) => self.compare(column(b.right())?, op.swap()?, &v),
                _ => None,
            },
        }
    }

    fn sql(&self, t: &Test, binds: &mut Vec<String>) -> String {
        let p = self.remote.product;
        let all = |ts: &[Test], word: &str, binds: &mut Vec<String>| {
            let ts: Vec<_> = ts.iter().map(|t| self.sql(t, binds)).collect();
            format!("({})", ts.join(word))
        };
        match t {
            Test::Null(i, yes) => {
                let c = &self.columns[*i];
                // MySQL reads a date like `0000-00-00` as nothing, though it isn't NULL.
                let zero = p == Product::MySql && matches!(c.kind, Kind::Date | Kind::Instant);
                let c = if zero { c.select(p) } else { c.sql.clone() };
                format!("{c} IS {}NULL", if *yes { "" } else { "NOT " })
            }
            Test::Is(i, yes) => match (p, yes) {
                (Product::Postgres, true) => self.columns[*i].sql.clone(),
                (Product::Postgres, false) => format!("NOT {}", self.columns[*i].sql),
                _ => format!("{} {} 0", self.columns[*i].sql, if *yes { "<>" } else { "=" }),
            },
            Test::And(ts) => all(ts, " AND ", binds),
            Test::Or(ts) => all(ts, " OR ", binds),
            Test::In(_, vs) if vs.is_empty() => "1 = 0".into(),
            Test::In(i, vs) if self.labels(*i, vs).is_some() => self.labels(*i, vs).unwrap(),
            Test::Compare(i, Operator::Eq, v) if self.labels(*i, std::slice::from_ref(v)).is_some() => {
                self.labels(*i, std::slice::from_ref(v)).unwrap()
            }
            Test::In(i, all) => {
                let vs: Vec<_> = all.iter().map(|v| self.value(*i, v, binds)).collect();
                format!("{} IN ({})", self.found_in(*i, all), vs.join(", "))
            }
            Test::Compare(i, op, wanted) => {
                let v = self.value(*i, wanted, binds);
                // SQLite stores 0.1 as a number next to it, which could land on the wrong side.
                let op = match (p, op) {
                    (Product::Sqlite, Operator::Lt) => &Operator::LtEq,
                    (Product::Sqlite, Operator::Gt) => &Operator::GtEq,
                    _ => op,
                };
                format!("{} {op} {v}", self.found_in(*i, std::slice::from_ref(wanted)))
            }
        }
    }

    /// Whether a column of an enum type is one of these texts. This way Postgres compares numbers, and can use an index.
    fn labels(&self, i: usize, vs: &[ScalarValue]) -> Option<String> {
        let Kind::Label(l) = &self.columns[i].kind else { return None };
        let mut all = vec![];
        for v in vs {
            let Some(Value::Text(s)) = value(v) else { return None };
            // What a backslash means is a setting.
            if s.contains('\\') {
                return None;
            }
            if l.all.contains(&s) {
                all.push(format!("'{}'::{}", s.replace('\'', "''"), l.ty));
            }
        }
        // Any other text is in no row, and Postgres would complain about it.
        Some(match &all[..] {
            [] => "1 = 0".into(),
            [one] => format!("{} = {one}", self.columns[i].sql),
            _ => format!("{} IN ({})", self.columns[i].sql, all.join(", ")),
        })
    }

    fn compared(&self, i: usize) -> String {
        let c = &self.columns[i];
        if matches!(c.kind, Kind::Printed | Kind::Label(_)) { c.select(self.remote.product) } else { c.sql.clone() }
    }

    /// The column, to compare with these values. MySQL can't compare a column of a smaller alphabet with letters that
    /// it lacks.
    fn found_in(&self, i: usize, vs: &[ScalarValue]) -> String {
        let more = |v| matches!(value(v), Some(Value::Text(s)) if !s.is_ascii());
        let c = self.compared(i);
        if self.remote.product == Product::MySql && vs.iter().any(more) {
            return format!("CONVERT({c} USING utf8mb4)");
        }
        c
    }

    fn value(&self, i: usize, v: &ScalarValue, binds: &mut Vec<String>) -> String {
        match value(v).expect("a value that was tested before") {
            Value::Number(s) => s,
            Value::Date(s) => format!("'{s}'"),
            // Where the column has no time zone, Postgres ignores this one.
            Value::Instant(s) if self.remote.product == Product::Postgres => format!("'{s}+00'"),
            Value::Instant(s) => format!("'{s}'"),
            Value::Text(s) => {
                binds.push(s);
                match (self.remote.product, &self.columns[i].kind) {
                    (Product::Postgres, Kind::Uuid) => format!("${}::text::uuid", binds.len()),
                    (Product::Postgres, _) => format!("${}", binds.len()),
                    _ => "?".into(),
                }
            }
        }
    }

    /// The same for MongoDB, in its own JSON.
    fn filter(&self, t: &Test) -> Json {
        let path = |i: usize| self.columns[i].sql.as_str();
        let none = || json!({ "_id": { "$in": [] } });
        match t {
            Test::Null(i, true) => json!({ path(*i): null }),
            Test::Null(i, false) => json!({ path(*i): { "$ne": null } }),
            Test::Is(i, yes) => json!({ path(*i): yes }),
            Test::And(ts) if ts.is_empty() => json!({}),
            Test::And(ts) => json!({ "$and": ts.iter().map(|t| self.filter(t)).collect::<Vec<_>>() }),
            Test::Or(ts) if ts.is_empty() => none(),
            Test::Or(ts) => json!({ "$or": ts.iter().map(|t| self.filter(t)).collect::<Vec<_>>() }),
            Test::In(i, vs) => {
                let all: Vec<_> = vs.iter().flat_map(|v| self.values(*i, v)).collect();
                json!({ path(*i): { "$in": all } })
            }
            Test::Compare(i, Operator::Eq, v) => self.filter(&Test::In(*i, vec![v.clone()])),
            Test::Compare(i, op, v) => {
                // 0.1 is often stored as a number next to it, and moments have thousandths of a second at most. Either
                // could land on the wrong side.
                let near = matches!(self.columns[*i].kind, Kind::Decimal(..) | Kind::Instant);
                let op = match op {
                    Operator::Lt if !near => "$lt",
                    Operator::Gt if !near => "$gt",
                    Operator::Lt | Operator::LtEq => "$lte",
                    _ => "$gte",
                };
                let mut all: Vec<_> = self.values(*i, v).iter().map(|v| json!({ path(*i): { op: v } })).collect();
                match all.len() {
                    0 => none(),
                    1 => all.remove(0),
                    _ => json!({ "$or": all }),
                }
            }
        }
    }

    /// The ways a value can be stored in MongoDB. Nothing if it can't be there.
    fn values(&self, i: usize, v: &ScalarValue) -> Vec<Json> {
        let c = &self.columns[i];
        let date = |ms: i64| vec![json!({ "$date": { "$numberLong": ms.to_string() } })];
        match (value(v).expect("a value that was tested before"), v) {
            (Value::Number(s), _) if c.kind == Kind::Int && !s.contains('.') => vec![json!({ "$numberLong": s })],
            (Value::Number(s), _) => vec![json!({ "$numberDouble": s }), json!({ "$numberDecimal": s })],
            (Value::Text(s), _) => match c.stored {
                Stored::ObjectId if s.len() == 24 && lower_hex(&s) => vec![json!({ "$oid": s })],
                Stored::Uuid if s.len() == 36 && dashed_hex(&s) => vec![json!({ "$uuid": s })],
                Stored::ObjectId | Stored::Uuid => vec![],
                _ => vec![json!(s)],
            },
            (_, ScalarValue::Date32(Some(d))) => date(*d as i64 * 86_400_000),
            (_, ScalarValue::TimestampMicrosecond(Some(t), _)) => date(t.div_euclid(1000)),
            _ => vec![],
        }
    }

    fn query(
        &self,
        read: &[usize],
        tests: &[Test],
        more: Option<String>,
        limit: Option<usize>,
    ) -> (String, Vec<String>) {
        let mut binds = vec![];
        let one = if self.remote.product == Product::Postgres { "1::int8" } else { "1" };
        let cols: Vec<_> = read
            .iter()
            .map(|i| &self.columns[*i])
            .map(|c| if self.remote.inside { c.kept() } else { c.select(self.remote.product) })
            .collect();
        let cols = if cols.is_empty() { one.into() } else { cols.join(", ") };
        let mut sql = format!("SELECT {cols} FROM {}", self.from);
        let tests: Vec<_> = tests.iter().map(|t| self.sql(t, &mut binds)).chain(more).collect();
        if !tests.is_empty() {
            sql += &format!(" WHERE {}", tests.join(" AND "));
        }
        if let Some(n) = limit {
            sql += &format!(" LIMIT {n}");
        }
        (sql, binds)
    }
}

fn lower_hex(s: &str) -> bool {
    s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn dashed_hex(s: &str) -> bool {
    let hex = |(i, b): (usize, u8)| match i {
        8 | 13 | 18 | 23 => b == b'-',
        _ => b.is_ascii_digit() || (b'a'..=b'f').contains(&b),
    };
    s.bytes().enumerate().all(hex)
}

/// A value to compare with, as the database reads it.
enum Value {
    Number(String),
    Text(String),
    Date(String),
    Instant(String),
}

fn value(v: &ScalarValue) -> Option<Value> {
    use datafusion::arrow::datatypes::{Decimal128Type, DecimalType};
    // Years with four digits are written the same way everywhere.
    let usual = |s: String| s.starts_with(|c: char| c.is_ascii_digit()).then_some(s);
    Some(match v {
        ScalarValue::Int64(Some(i)) => Value::Number(i.to_string()),
        ScalarValue::Decimal128(Some(n), p, s) if *s >= 0 => Value::Number(Decimal128Type::format_decimal(*n, *p, *s)),
        ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => {
            Value::Text(s.clone())
        }
        ScalarValue::Date32(Some(d)) => Value::Date(usual(date32_to_datetime(*d)?.format("%Y-%m-%d").to_string())?),
        ScalarValue::TimestampMicrosecond(Some(t), _) => {
            Value::Instant(usual(timestamp_us_to_datetime(*t)?.format("%Y-%m-%d %H:%M:%S%.6f").to_string())?)
        }
        ScalarValue::Dictionary(_, v) => return value(v),
        _ => return None,
    })
}

#[async_trait::async_trait]
impl TableProvider for RemoteTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        use TableProviderFilterPushDown::*;
        Ok(filters.iter().map(|f| if self.shared.test(f).is_some() { Inexact } else { Unsupported }).collect())
    }
    async fn scan(
        &self,
        _: &dyn Session,
        read: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let read = read.map_or((0..self.shared.columns.len()).collect(), <[usize]>::to_vec);
        let schema = self.schema.project(&read)?.into();
        let props = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        let tests: Vec<Test> = filters.iter().filter_map(|f| self.shared.test(f)).collect();
        Ok(Arc::new(RemoteExec {
            table: self.shared.clone(),
            read,
            // The rows it stops at would have to pass every test.
            limit: limit.filter(|_| filters.is_empty()),
            tests,
            wanted: vec![],
            found: vec![],
            props: props.into(),
        }))
    }
}

#[derive(Debug, Clone)]
pub struct RemoteExec {
    table: Arc<Shared>,
    read: Vec<usize>,
    tests: Vec<Test>,
    limit: Option<usize>,
    /// Keys that the rest of the query needs, known once it has started.
    wanted: Vec<(usize, Wanted)>,
    /// Conditions that joins fill in while running.
    found: Vec<Phys>,
    props: Arc<PlanProperties>,
}

impl RemoteExec {
    /// The same scan reading only the rows whose column `i` is wanted, if there turn out to be few.
    pub fn with_wanted(&self, i: usize, wanted: &Wanted) -> Option<RemoteExec> {
        let c = &self.table.columns[self.read[i]];
        let can = c.comparable && c.kind == Kind::Int && self.limit.is_none();
        let mut new = self.clone();
        new.wanted.push((self.read[i], wanted.clone()));
        can.then_some(new)
    }
    pub fn reads_wanted(&self) -> bool {
        !self.wanted.is_empty()
    }

    /// A guess, for deciding which side of a join to read first.
    fn about(&self) -> Option<usize> {
        let mut n = self.table.rows?;
        for t in &self.tests {
            n = match t {
                Test::Compare(i, Operator::Eq, _) if self.table.unique.contains(i) => 1,
                Test::In(i, vs) if self.table.unique.contains(i) => vs.len().min(n),
                Test::Compare(_, Operator::Eq, _) | Test::In(..) => n / 10,
                Test::Compare(..) => n / 3,
                _ => n,
            };
        }
        Some(self.limit.map_or(n, |l| l.min(n)).max(1))
    }

    /// What to ask MongoDB for: the rows that pass these tests too.
    fn find(&self, more: Vec<Test>) -> Find {
        let mut tests: Vec<Test> = self.tests.iter().cloned().chain(more).collect();
        let filter = match tests.len() {
            1 => self.table.filter(&tests.remove(0)),
            _ => self.table.filter(&Test::And(tests)),
        };
        Find {
            table: self.table.name.clone(),
            from: self.table.from.clone(),
            columns: self.read.iter().map(|i| self.table.columns[*i].clone()).collect(),
            filter,
            limit: self.limit,
        }
    }

    /// What to ask, now that the rows before this one are known.
    fn ask_mongo(&self) -> Result<Find> {
        let mut more = vec![];
        for f in &self.found {
            more.extend(self.table.found(&snapshot_physical_expr(f.clone())?, &self.read));
        }
        for (i, w) in &self.wanted {
            let Some((keys, null)) = w.keys().map(Set::list).filter(|k| k.0.len() <= KEYS) else { continue };
            let mut any = vec![Test::In(*i, keys.iter().map(|k| ScalarValue::Int64(Some(*k))).collect())];
            any.extend(null.then_some(Test::Null(*i, true)));
            more.push(Test::Or(any));
        }
        Ok(self.find(more))
    }

    /// The same for the other databases.
    fn ask(&self) -> Result<(String, Vec<String>)> {
        let mut tests = self.tests.clone();
        for f in &self.found {
            tests.extend(self.table.found(&snapshot_physical_expr(f.clone())?, &self.read));
        }
        let mut more = vec![];
        for (i, w) in &self.wanted {
            let Some((keys, null)) = w.keys().map(Set::list).filter(|k| k.0.len() <= KEYS) else { continue };
            let c = &self.table.columns[*i].sql;
            let mut any = vec![];
            if !keys.is_empty() {
                let mut keys = keys.to_vec();
                keys.sort_unstable();
                keys.dedup();
                any.push(format!("{c} IN ({})", keys.iter().map(i64::to_string).collect::<Vec<_>>().join(", ")));
            }
            if null {
                any.push(format!("{c} IS NULL"));
            }
            more.push(if any.is_empty() { "1 = 0".into() } else { format!("({})", any.join(" OR ")) });
        }
        let more = if more.is_empty() { None } else { Some(more.join(" AND ")) };
        Ok(self.table.query(&self.read, &tests, more, self.limit))
    }

    /// Reads all the rows without ever waiting for whoever takes them: several scans share the connection, and a join
    /// may want the rows of one before it takes those of another.
    async fn rows(self, size: usize, ctx: Arc<TaskContext>, to: &UnboundedSender<Taken>) -> Result<()> {
        let gone = || ours("nobody wants the rows any more".into());
        let schema = self.schema();
        let mem = MemoryConsumer::new("Database rows").register(ctx.memory_pool());
        let columns: Vec<&Column> = self.read.iter().map(|i| &self.table.columns[*i]).collect();
        let new = || columns.iter().map(|c| Builder::new(&c.kind)).collect::<Vec<_>>();
        let give = |(cols, n): (Vec<ArrayRef>, usize)| -> Result<()> {
            let rows = RecordBatchOptions::new().with_row_count(Some(n));
            let b = RecordBatch::try_new_with_options(schema.clone(), cols, &rows)?;
            let size = b.get_array_memory_size();
            mem.try_grow(size)?;
            to.send(Ok(Some((b, mem.split(size))))).map_err(|_| gone())
        };
        let odd = |c: &Column, m| ours(format!("`{}.{}`: {m}", self.table.name, c.field));
        #[cfg(not(target_family = "wasm"))]
        if self.table.remote.inside {
            let (sql, binds) = self.ask()?;
            let kinds = columns.iter().map(|c| c.kind.clone()).collect();
            let read = self.table.remote.read_kept(sql, &binds, kinds, size, give).await;
            return read.map_err(|e| match e {
                Told::Postgres(m) => ours(format!("{}: {m}", self.table.remote.place)),
                Told::Value(i, m) => odd(columns[i], m),
                Told::Ours(e) => e,
            });
        }
        let (mut open, mut n) = (new(), 0);
        let close = |open: &mut Vec<Builder>, n: &mut usize| {
            let cols = std::mem::replace(open, new()).iter_mut().map(Builder::finish).collect();
            give((cols, std::mem::take(n)))
        };
        let each = |cells: Vec<super::remote::Cell>| {
            for ((b, cell), c) in open.iter_mut().zip(cells).zip(&columns) {
                b.push(cell).map_err(|m| odd(c, m))?;
            }
            n += 1;
            if to.is_closed() {
                return Err(gone());
            }
            if n == size { close(&mut open, &mut n) } else { Ok(()) }
        };
        let read = if self.table.remote.product == Product::Mongo {
            self.table.remote.find(&self.ask_mongo()?, each).await
        } else {
            let (sql, binds) = self.ask()?;
            self.table.remote.read(sql, &binds, each).await
        };
        read.map_err(|e| match e {
            Trouble::Database(e) => ours(self.table.remote.failed(&e)),
            Trouble::Ours(e) => e,
        })?;
        if n > 0 {
            close(&mut open, &mut n)?;
        }
        Ok(())
    }
}

fn ours(m: String) -> DataFusionError {
    DataFusionError::External(Box::new(Error::Data(m)))
}

impl DisplayAs for RemoteExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let (sql, binds) = if self.table.remote.product == Product::Mongo {
            let q = self.find(vec![]);
            let fields: Vec<_> = q.columns.iter().map(|c| c.sql.as_str()).collect();
            let limit = q.limit.map_or(String::new(), |n| format!(".limit({n})"));
            (format!("{}.find({}){limit} for [{}]", q.from, q.filter, fields.join(", ")), vec![])
        } else {
            self.table.query(&self.read, &self.tests, None, self.limit)
        };
        write!(f, "RemoteExec: {}: {sql}", self.table.remote.place)?;
        if !binds.is_empty() {
            write!(f, " with {binds:?}")?;
        }
        if !self.wanted.is_empty() || !self.found.is_empty() {
            write!(f, ", and only the keys found before it")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for RemoteExec {
    fn name(&self) -> &str {
        "RemoteExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn apply_expressions(&self, f: &mut dyn FnMut(&Phys) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        for e in &self.found {
            if f(e)? == TreeNodeRecursion::Stop {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }
    fn statistics_from_inputs(&self, _: &[Arc<Statistics>], _: &StatisticsArgs) -> Result<Arc<Statistics>> {
        let mut s = Statistics::new_unknown(&self.schema());
        s.num_rows = self.about().map_or(Precision::Absent, Precision::Inexact);
        Ok(Arc::new(s))
    }
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        above: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let filters = vec![PushedDown::No; above.parent_filters.len()];
        let mut new = self.clone();
        // The filters of the first phase are those the scan was made with.
        if matches!(phase, FilterPushdownPhase::Post) && self.limit.is_none() {
            new.found.extend(above.parent_filters.into_iter().map(|f| f.filter));
        }
        let changed = new.found.len() > self.found.len();
        Ok(FilterPushdownPropagation { filters, updated_node: changed.then(|| Arc::new(new) as _) })
    }
    fn execute(&self, _: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let size = ctx.session_config().batch_size();
        let scan = self.clone();
        // A join that needs no more rows drops this stream. The connection has to survive that, so the reading goes on
        // by itself until it's between two rows.
        let mut task = Some(async move |send: UnboundedSender<_>| {
            let read = scan.rows(size, ctx, &send).await;
            // No batch at all marks the end, to tell it from a task that broke.
            _ = send.send(read.map(|()| None));
        });
        let mut rows = None;
        let rows = futures::stream::poll_fn(move |cx| {
            if let Some(task) = task.take() {
                let (send, receive) = unbounded_channel();
                tokio::spawn(task(send));
                rows = Some(receive);
            }
            let Some(receive) = &mut rows else { return Poll::Ready(None) };
            let next: Option<Taken> = ready!(receive.poll_recv(cx));
            // Whoever keeps a batch counts it from here on.
            let next = next.unwrap_or_else(|| Err(ours("reading from the database stopped".into())));
            if !matches!(next, Ok(Some(_))) {
                rows = None;
            }
            Poll::Ready(next.transpose().map(|b| b.map(|(b, _)| b)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows)))
    }
}
