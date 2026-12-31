//! Core to DataFusion plans.
//!
//! The engine has no idea of a query inside a row, so each nested pipeline becomes a plan of its own
//! that computes the answer for every enclosing row at once, and is joined back. `orders | select
//! { id, total: items | sum(price) }` groups `items` by order and joins the totals to `orders`.
//!
//! Planning a row expression happens inside a [`Frame`], the relation whose rows it is about. When a
//! nested pipeline mentions a row further out, that row's columns are joined in first (`import`).
mod value;

use crate::check::needs;
use crate::check::{Rules, Schema, Table, Ty};
use crate::core::*;
use crate::error::Error;
use crate::exec::Budget;
use crate::exec::functions::{self as f, Math};
use crate::exec::only::UNIQUE;
use crate::exec::total;
use crate::exec::{Checked, Expand as ExpandNode};
use crate::exec::{arrange, every, json, reading, room, vector};
use crate::syntax::ast::{Agg, Lit, Op, SetOp};
use datafusion::arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema, TimeUnit};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Column, Dependency, JoinType, NullEquality, NullHandling, ScalarValue, ToDFSchema, UnnestOptions,
};
use datafusion::functions::expr_fn as sf;
use datafusion::functions_aggregate::expr_fn as af;
use datafusion::functions_window::expr_fn as wf;
use datafusion::logical_expr::*;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::rc::Rc;
use std::sync::Arc;
use value::*;

/// The different rows of these columns. DataFusion's `Distinct` becomes the same groups later on, but until then
/// [`independent`] couldn't see what they decide.
fn one_of_each(plan: LogicalPlan, cols: Vec<Expr>) -> datafusion::error::Result<LogicalPlanBuilder> {
    let cols = independent(&plan, cols);
    let rows = LogicalPlanBuilder::from(plan).project(cols)?;
    let schema = rows.schema();
    let unique = schema.functional_dependencies().iter().any(|d| {
        d.mode == Dependency::Single
            && d.is_valid_across_nulls(schema)
            && d.source_indices.len() == schema.fields().len()
    });
    let all = schema.columns();
    if unique { Ok(rows) } else { rows.aggregate(all.into_iter().map(Expr::Column), Vec::<Expr>::new()) }
}

/// Columns to group by. DataFusion remembers what a grouped column decides about the other ones, also after a join
/// where its values repeat. Grouping by it and by a column that it doesn't decide makes DataFusion take the first one as
/// unique in the result (`aggregate_functional_dependencies`), and leave out later steps that merge its equal values.
/// Such a column is hidden from it here.
fn independent(plan: &LogicalPlan, mut cols: Vec<Expr>) -> Vec<Expr> {
    let known = plan.schema().functional_dependencies();
    if known.is_empty() {
        return cols;
    }
    let place = |e: &Expr| match e.clone().unalias() {
        Expr::Column(c) => plan.schema().maybe_index_of_column(&c),
        _ => None,
    };
    let mut places: Vec<Option<usize>> = cols.iter().map(place).collect();
    for d in known.iter() {
        let whole = d.source_indices.iter().all(|i| places.contains(&Some(*i)));
        if !whole || places.iter().all(|p| p.is_some_and(|p| d.target_indices.contains(&p))) {
            continue;
        }
        for (e, p) in cols.iter_mut().zip(&mut places) {
            if p.is_some_and(|p| d.source_indices.contains(&p)) {
                let name = e.schema_name().to_string();
                *e = f::same(e.clone().unalias()).alias(name);
                *p = None;
            }
        }
    }
    cols
}

/// What a table looks like once its file has been opened: one column per stored field.
#[derive(Clone)]
pub struct Source {
    pub plan: LogicalPlan,
}

/// The row of a table that a parameter refers to.
pub struct Given {
    pub table: String,
    pub key: Expr,
    /// Gives one row if it's there.
    pub found: LogicalPlan,
}

pub enum Failure {
    /// Planning stopped because it needs this table opened first.
    Open(String),
    Error(Error),
}

impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Failure::Error(e)
    }
}
impl From<datafusion::error::DataFusionError> for Failure {
    fn from(e: datafusion::error::DataFusionError) -> Self {
        Failure::Error(e.into())
    }
}
type R<T> = std::result::Result<T, Failure>;

fn unsupported<T>(m: impl Into<String>) -> R<T> {
    Err(Error::Unsupported(m.into()).into())
}

struct Frame {
    rel: Rel,
    /// Matched with `rel.link`; expressions over the frame below.
    out: Vec<Expr>,
    /// Columns of the frame below that have been joined in.
    imports: HashMap<Expr, Expr>,
}

/// Is given the tables found so far.
type Tell<'a> = &'a mut dyn FnMut(&[String]);

pub struct Planner<'a> {
    /// Planning counts too: a query with very many parts inside each other can take long.
    budget: Option<&'a Budget>,
    schema: &'a Schema,
    sources: &'a HashMap<String, Source>,
    params: HashMap<String, Val>,
    /// Every table asked for so far, in that order.
    asked: Vec<String>,
    /// Rows that a parameter refers to, which have to be there.
    given: Vec<Given>,
    /// Hears about each new one.
    tell: Option<Tell<'a>>,
    frames: Vec<Frame>,
    env: HashMap<Slot, (usize, Val)>,
    /// Totals computed ahead of time, by the slot of their row.
    done: HashMap<Slot, (usize, Val)>,
    names: usize,
    /// Overflow checks placed so far.
    checks: usize,
    /// How long the columns from `once` are when written out.
    written: HashMap<String, usize>,
    /// Groups made so far, by the columns that hold their keys.
    groups: Vec<Groups>,
}

/// Groups, and the rows they were made from.
struct Groups {
    keys: Vec<Expr>,
    rows: LogicalPlan,
    /// The node that computes the groups. With totals in it, it reads the rows only once.
    node: LogicalPlan,
    /// Once there are totals: what is grouped, by what, and the totals.
    totals: Option<(LogicalPlan, Vec<Expr>, Vec<Expr>)>,
}

/// Whether a plan is the single row that a program starts from.
fn one_row(p: &LogicalPlan) -> bool {
    match p {
        LogicalPlan::Projection(p) => one_row(&p.input),
        LogicalPlan::EmptyRelation(e) => e.produce_one_row,
        _ => false,
    }
}

/// Whether a plan is a total over everything, which has a single row.
fn single(p: &LogicalPlan) -> bool {
    match p {
        LogicalPlan::Projection(p) => single(&p.input),
        LogicalPlan::Aggregate(a) => a.group_expr.is_empty(),
        _ => false,
    }
}

/// A plan with the node `old` replaced by `new`, and the new columns passed on to the top. `None` if something on the way
/// could give a row of `old` more or less than once. With `drops`, rows may be left out.
fn graft(plan: &LogicalPlan, old: &LogicalPlan, new: &LogicalPlan, drops: bool) -> R<Option<LogicalPlan>> {
    if plan == old {
        return Ok(Some(new.clone()));
    }
    let passes = match plan {
        LogicalPlan::Projection(_) => true,
        LogicalPlan::Join(j) => match j.join_type {
            // Only made by following a reference, which finds one row.
            JoinType::Left | JoinType::LeftMark => true,
            JoinType::LeftSemi | JoinType::LeftAnti => drops,
            JoinType::Inner => drops && j.on.is_empty() && single(&j.right),
            _ => false,
        },
        LogicalPlan::Filter(_) => drops,
        LogicalPlan::Extension(e) => drops && e.node.as_any().is::<Checked>(),
        _ => false,
    };
    if !passes {
        return Ok(None);
    }
    let mut inputs: Vec<LogicalPlan> = plan.inputs().into_iter().cloned().collect();
    let Some(input) = graft(&inputs[0], old, new, drops)? else { return Ok(None) };
    if let LogicalPlan::Projection(p) = plan {
        let mut all = p.expr.clone();
        // Without the column that a join adds under a name of its own.
        let more = input.schema().columns().into_iter().filter(|c| c.name.starts_with('#') && !p.schema.has_column(c));
        all.extend(more.map(Expr::Column));
        return Ok(Some(LogicalPlanBuilder::from(input).project(all)?.build()?));
    }
    inputs[0] = input;
    Ok(Some(plan.with_new_exprs(plan.expressions(), inputs)?))
}

/// Whether a plan has at least one row for every row of `rows`, with equal rows perhaps merged.
fn covers(plan: &LogicalPlan, rows: &LogicalPlan) -> bool {
    plan == rows
        || match plan {
            LogicalPlan::Projection(p) => covers(&p.input, rows),
            LogicalPlan::Aggregate(a) if a.aggr_expr.is_empty() => covers(&a.input, rows),
            LogicalPlan::Join(j) => j.join_type == JoinType::Left && covers(&j.left, rows),
            _ => false,
        }
}

/// The parts of a condition joined by `&&`.
fn conditions<'c>(c: &'c Core, out: &mut Vec<&'c Core>) {
    if let Core::Bin(Op::And, a, b) = c {
        conditions(a, out);
        return conditions(b, out);
    }
    out.push(c);
}

/// The variable that a path of fields and references starts from.
fn root(c: &Core) -> Option<Slot> {
    match c {
        Core::Var(s) => Some(*s),
        Core::Get(x, _) | Core::Deref(x, _) => root(x),
        _ => None,
    }
}

/// A whole number or a day that was written down.
fn written(e: &Expr) -> Option<i64> {
    match e {
        Expr::Literal(ScalarValue::Int64(n), _) => *n,
        Expr::Literal(ScalarValue::Date32(n), _) => n.map(i64::from),
        _ => None,
    }
}

/// Whether working out a condition can't stop the query, though it may still be unknown.
fn harmless(c: &Core) -> bool {
    match c {
        Core::Lit(_) | Core::Case(..) | Core::Param(_) | Core::Var(_) => true,
        Core::Get(x, _) | Core::Deref(x, _) | Core::DerefLoose(x, _) | Core::Not(x) | Core::Some(x) => harmless(x),
        Core::Bin(_, a, b) => harmless(a) && harmless(b),
        Core::Func(_, xs) => xs.iter().all(harmless),
        _ => false,
    }
}

/// Whether any row passes some tests, or whether none does.
struct Exists<'c> {
    none: bool,
    from: &'c Core,
    tests: Vec<(Slot, Cow<'c, Core>)>,
    /// A test that a row has to fail.
    fails: Option<(Slot, &'c Core)>,
}

fn exists(c: &Core) -> Option<Exists<'_>> {
    let (agg, src, slot, body) = match c {
        Core::Not(x) => return exists(x).map(|e| Exists { none: !e.none, ..e }),
        Core::Fold(agg @ (Agg::Empty | Agg::Any | Agg::All), src, slot, body) => (agg, src, *slot, body.as_deref()),
        _ => return None,
    };
    let (mut from, mut tests) = (&**src, vec![]);
    if let (Agg::Any, Some(p)) = (agg, body) {
        tests.push((slot, Cow::Borrowed(p)));
    }
    let mut fails = if *agg == Agg::All { body.map(|p| (slot, p)) } else { None };
    // Failing `a != b` is passing `a == b`, which can become a join.
    if let Some((_, Core::Bin(Op::Ne, a, b))) = fails {
        tests.push((slot, Cow::Owned(Core::Bin(Op::Eq, a.clone(), b.clone()))));
        fails = None;
    }
    while let Core::Where(x, slot, p) = from {
        tests.push((*slot, Cow::Borrowed(&**p)));
        from = x;
    }
    tests.reverse();
    Some(Exists { none: *agg != Agg::Any, from, tests, fails })
}

/// What the elements of a list are.
enum Listed {
    Items,
    Entries,
    /// Of this type.
    Steps(DataType),
}

/// A total over some rows, for computing several together.
struct Fold<'c> {
    agg: Agg,
    from: &'c Core,
    /// The rows that count: the variable each test uses, the test, and the rows that passed up to here.
    keep: Vec<(Slot, &'c Core, &'c Core)>,
    slot: Slot,
    body: Option<&'c Core>,
}

/// How many tests all totals start with.
fn shared_tests(folds: &[Fold]) -> usize {
    // The same test has a variable of its own in each total.
    let text =
        |f: &Fold, i: usize| f.keep.get(i).map(|k| format!("{:?}", k.1).replace(&format!("Var({})", k.0), "Var"));
    let least = folds.iter().map(|f| f.keep.len()).min().unwrap_or(0);
    (0..least).take_while(|i| folds.iter().all(|f| text(f, *i) == text(&folds[0], *i))).count()
}

/// What the engine has to compute for a total of `s`, over the rows `keep` accepts.
fn totals(agg: Agg, s: Option<&Scalar>, keep: Option<Expr>) -> R<Vec<Expr>> {
    let one = Scalar::new(lit(1i64), DataType::Int64);
    let s = match (agg, &keep) {
        (Agg::Count, None) => return Ok(vec![af::count(lit(1i64))]),
        (Agg::Count, _) => &one,
        _ => s.unwrap(),
    };
    let e = s.e.clone();
    Ok(match agg {
        Agg::Avg => vec![total::avg(e)],
        Agg::Min | Agg::Max => {
            let mut aggs = vec![if agg == Agg::Min { af::min(e.clone()) } else { af::max(e.clone()) }];
            if s.risky {
                aggs.push(af::bool_or(e.is_null()));
            }
            aggs
        }
        _ => match keep {
            None => vec![total::sum(e)],
            // Rows that aren't kept may only be worked on when nothing can go wrong there.
            Some(k) if !e.is_volatile() => vec![total::sum(f::only_if(k, e))],
            Some(k) => vec![total::sum(when(k, e).otherwise(cast(lit(0i64), s.dt.clone()))?)],
        },
    })
}

/// The total itself, given what `totals` asked for and whether there were any rows.
fn total_of(agg: Agg, s: Option<Scalar>, v: &[Expr], any: Expr) -> R<Val> {
    let Some(s) = s else {
        return Ok(Scalar::new(sf::coalesce(vec![v[0].clone(), lit(0i64)]), DataType::Int64).into());
    };
    let (e, number) = (v[0].clone(), digits(&to_decimal(&s).dt));
    match (agg, number) {
        (Agg::Avg, Some(n)) => {
            // An average is never further from zero than the values are, so it needs no more digits than one.
            let (dt, fits) = f::quotient(n, (0, 0), f::QUOTIENT_SCALE);
            Ok(Val::Opt(any, Val::S(Scalar { e, dt, tag: Tag::Plain, risky: s.risky || !fits }).into()))
        }
        (Agg::Sum, Some((p, scale))) => {
            let dt = if s.dt == DataType::Int64 { s.dt } else { DataType::Decimal128(38, scale) };
            // At most 10^19 rows can be added up.
            let risky = s.risky || dt == DataType::Int64 || p + 19 > f::MAX_DIGITS;
            let zero = cast(lit(0i64), dt.clone());
            let e = if risky { f::only_if(any, e) } else { sf::coalesce(vec![e, zero]) };
            Ok(Val::S(Scalar { e, dt, tag: s.tag, risky }))
        }
        (Agg::Avg | Agg::Sum, None) => not_scalar(),
        _ if !s.risky => Ok(Val::Opt(e.clone().is_not_null(), Val::S(s.with(e)).into())),
        _ => {
            let e = when(v[1].clone(), lit(ScalarValue::try_from(&s.dt)?)).otherwise(e)?;
            Ok(Val::Opt(any, Val::S(s.with(e)).into()))
        }
    }
}

impl<'a> Planner<'a> {
    fn new(schema: &'a Schema, sources: &'a HashMap<String, Source>, params: &HashMap<String, Core>) -> R<Self> {
        let mut p = Planner {
            budget: None,
            schema,
            sources,
            params: HashMap::new(),
            asked: vec![],
            given: vec![],
            tell: None,
            frames: vec![],
            env: HashMap::new(),
            done: HashMap::new(),
            names: 0,
            checks: 0,
            written: HashMap::new(),
            groups: vec![],
        };
        let unit = LogicalPlanBuilder::empty(true).build()?;
        p.push(
            Rel {
                plan: unit,
                row: Val::Rec(vec![]),
                link: vec![],
                ident: vec![],
                order: None,
                asked: 0,
                followed: HashMap::new(),
                equal: vec![],
            },
            vec![],
        );
        for (n, c) in params {
            let v = p.ev(c)?;
            p.params.insert(n.clone(), v);
        }
        Ok(p)
    }
}

/// The tables a query needs, found by planning it as if they were empty. A few can be left out, if something goes wrong
/// on the way: planning the query with its real tables will say so. `tell` hears of the tables as soon as they are found.
pub fn tables(
    budget: &Budget,
    schema: &Schema,
    params: &HashMap<String, Core>,
    main: &Core,
    ty: &Ty,
    tell: Tell,
) -> Vec<String> {
    let empty = |t: &Table| {
        let stored = |ty: &Ty| match ty {
            Ty::Bool => DataType::Boolean,
            Ty::Decimal => DataType::Decimal128(38, 2),
            Ty::Text | Ty::Json => DataType::Utf8,
            Ty::Date => DataType::Date32,
            Ty::Instant => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Ty::Vector => vector::arrow(),
            Ty::Enum(_) => DataType::Int32,
            _ => DataType::Int64,
        };
        let field = |(n, ty): &(String, Ty)| match ty {
            Ty::Option(ty) => ArrowField::new(n, stored(ty), true),
            ty => ArrowField::new(n, stored(ty), false),
        };
        let fields: Vec<_> = t.fields.iter().map(field).collect();
        let schema = Arc::new(ArrowSchema::new(fields).to_dfschema().ok()?);
        let plan = LogicalPlan::EmptyRelation(EmptyRelation { produce_one_row: false, schema });
        Some((t.name.clone(), Source { plan }))
    };
    let sources: HashMap<String, Source> = schema.tables.iter().filter_map(empty).collect();
    let Ok(mut p) = Planner::new(schema, &sources, params) else { return vec![] };
    p.tell = Some(tell);
    p.budget = Some(budget);
    // What goes wrong here goes wrong again later.
    let _ = if matches!(ty, Ty::Coll(_)) { p.coll(main).map(|_| ()) } else { p.ev(main).map(|_| ()) };
    p.asked
}

/// Plans a whole query. The output has a column per field, or one called `value`. With `inner`, the
/// fields are those of a record inside each row. Beside it come the rows that have to be there for the answer to be right.
pub fn plan(
    budget: &Budget,
    schema: &Schema,
    sources: &HashMap<String, Source>,
    params: &HashMap<String, Core>,
    main: &Core,
    ty: &Ty,
    inner: &[String],
) -> R<(LogicalPlan, Vec<Given>)> {
    let mut p = Planner::new(schema, sources, params)?;
    p.budget = Some(budget);
    let (row, order) = if matches!(ty, Ty::Coll(_)) {
        let (rel, out) = p.coll(main)?;
        p.push(rel, out);
        if !p.top().rel.link.is_empty() {
            p.correlate(&[])?;
        }
        (p.top().rel.row.clone(), p.top().rel.order.clone())
    } else {
        (p.ev(main)?, None)
    };
    let row =
        inner.iter().try_fold(row, |r, f| r.field(f).cloned().ok_or_else(|| Error::Engine(format!("no `{f}`"))))?;
    // The fields go in the order of the type, which the stages before this may have lost.
    let ty = match ty {
        Ty::Coll(c) => &c.elem,
        t => t,
    };
    let ty = inner.iter().try_fold(ty.clone(), |t, f| arrange::field(schema, &t, f));
    let mut cols = vec![];
    match &row {
        Val::Rec(fs) => {
            let mut fs: Vec<&Field> = fs.iter().filter(|x| !x.virt).collect();
            if let Some(t) = &ty {
                fs.sort_by_key(|x| arrange::place(schema, t, &x.name));
            }
            for x in fs {
                let mut e = p.output(&x.val, lit(true))?;
                if let Some(t) = ty.as_ref().and_then(|t| arrange::field(schema, t, &x.name)) {
                    let dt = e.get_type(p.top().rel.plan.schema())?;
                    e = arrange::arrange(schema, e, &dt, &t);
                }
                cols.push(e.alias(x.name.as_str()));
            }
        }
        v => {
            let mut e = p.output(v, lit(true))?;
            if let Some(t) = &ty {
                let dt = e.get_type(p.top().rel.plan.schema())?;
                e = arrange::arrange(schema, e, &dt, t);
            }
            cols.push(e.alias("value"));
        }
    }
    let mut b = LogicalPlanBuilder::from(p.frames.pop().unwrap().rel.plan);
    if let Some(o) = order {
        b = b.sort(sort_exprs(&o))?;
    }
    Ok((b.project(cols)?.build()?, p.given))
}

/// The rows of a table that the rules let anyone see, with the columns of its source. An optional reference to a
/// hidden row becomes `none`.
pub fn visible(
    schema: &Schema,
    rules: &Rules,
    raw: &HashMap<String, Source>,
    params: &HashMap<String, Core>,
    table: &str,
) -> R<Source> {
    let mut kept = HashMap::new();
    let mut plan = keep(schema, rules, raw, params, table, &mut kept)?;
    let fields = &schema.table(table).unwrap().fields;
    for (i, (n, ty)) in fields.iter().enumerate() {
        let Ty::Option(t) = ty else { continue };
        let Ty::Id(to) = &**t else { continue };
        if !rules.narrowed.contains(to) {
            continue;
        }
        let there = format!("#seen{i}");
        let seen = keys(schema, to, keep(schema, rules, raw, params, to, &mut kept)?, &there)?;
        let cols: Vec<Expr> = fields
            .iter()
            .map(|(f, _)| match f == n {
                true => when(col(&there).is_not_null(), col(f)).end().map(|e| e.alias(f)),
                false => Ok(col(f)),
            })
            .collect::<std::result::Result<_, _>>()?;
        plan = LogicalPlanBuilder::from(plan)
            .join(seen, JoinType::Left, (vec![n.as_str()], vec![there.as_str()]), None)?
            .project(cols)?
            .build()?;
    }
    Ok(Source { plan })
}

/// The keys of these rows, in a column called `name`.
fn keys(schema: &Schema, table: &str, rows: LogicalPlan, name: &str) -> R<LogicalPlan> {
    let key = &schema.table(table).unwrap().key[0];
    Ok(LogicalPlanBuilder::from(rows).project(vec![col(key).alias(name)])?.build()?)
}

/// The rows of a table that stay: those that pass its rule and only need rows that stay as well.
fn keep(
    schema: &Schema,
    rules: &Rules,
    raw: &HashMap<String, Source>,
    params: &HashMap<String, Core>,
    table: &str,
    kept: &mut HashMap<String, LogicalPlan>,
) -> R<LogicalPlan> {
    if let Some(p) = kept.get(table) {
        return Ok(p.clone());
    }
    let mut plan = match rules.of(table) {
        Some((_, slot, test)) => {
            let mut p = Planner::new(schema, raw, params)?;
            let rows = Core::Where(Core::Table(table.into()).into(), *slot, test.clone().into());
            let (rel, _) = p.coll(&rows)?;
            let Val::Rec(fields) = &rel.row else { return not_scalar() };
            let cols = fields.iter().filter(|f| !f.virt).map(|f| match &f.val {
                Val::S(s) => Ok(s.e.clone().alias(&f.name)),
                Val::Opt(_, v) => match &**v {
                    Val::S(s) => Ok(s.e.clone().alias(&f.name)),
                    _ => not_scalar(),
                },
                _ => not_scalar(),
            });
            let cols = cols.collect::<R<Vec<_>>>()?;
            LogicalPlanBuilder::from(rel.plan.clone()).project(cols)?.build()?
        }
        None => raw.get(table).ok_or_else(|| Failure::Open(table.into()))?.plan.clone(),
    };
    for (i, (n, to)) in needs(schema, table).enumerate() {
        if rules.narrowed.contains(to) {
            let name = format!("#kept{i}");
            let to = keys(schema, to, keep(schema, rules, raw, params, to, kept)?, &name)?;
            plan = LogicalPlanBuilder::from(plan)
                .join(to, JoinType::LeftSemi, (vec![n.as_str()], vec![name.as_str()]), None)?
                .build()?;
        }
    }
    kept.insert(table.into(), plan.clone());
    Ok(plan)
}

/// `none` sorts first, so it comes last when descending.
fn sort_exprs(o: &[(Expr, bool)]) -> Vec<SortExpr> {
    o.iter().map(|(e, desc)| e.clone().sort(!desc, !desc)).collect()
}

fn col(n: &str) -> Expr {
    Expr::Column(Column::from_name(n))
}

fn literal(l: &Lit) -> Scalar {
    let v = match l {
        Lit::Bool(b) => ScalarValue::Boolean(Some(*b)),
        Lit::Int(i) => ScalarValue::Int64(Some(*i)),
        Lit::Decimal(n, s) => {
            let digits = (n.unsigned_abs().checked_ilog10().unwrap_or(0) + 1).max(*s as u32).max(1);
            ScalarValue::Decimal128(Some(*n), digits as u8, *s as i8)
        }
        Lit::Text(t) => ScalarValue::Utf8(Some(t.clone())),
        Lit::Date(d) => ScalarValue::Date32(Some(*d)),
        Lit::Instant(t) => ScalarValue::TimestampMicrosecond(Some(*t), Some("UTC".into())),
        Lit::Vector(v) => vector::scalar(v),
    };
    Scalar::new(lit(v.clone()), v.data_type())
}

fn digits(t: &DataType) -> Option<(u8, i8)> {
    match t {
        DataType::Decimal128(p, s) => Some((*p, *s)),
        _ => None,
    }
}

/// Whole numbers as decimals. An Int has at most 19 digits.
fn to_decimal(s: &Scalar) -> Scalar {
    if s.dt != DataType::Int64 {
        return s.clone();
    }
    let dt = DataType::Decimal128(19, 0);
    Scalar { e: cast(s.e.clone(), dt.clone()), dt, ..s.clone() }
}

/// Gives two scalars one type, for comparing them or for choosing between them. Comparing can use 76 digits, so it
/// never overflows.
fn align(a: &Scalar, b: &Scalar, compare: bool) -> (Scalar, Scalar) {
    if a.dt == b.dt {
        return (a.clone(), b.clone());
    }
    let (x, y) = (to_decimal(a), to_decimal(b));
    if let Some(((p1, s1), (p2, s2))) = digits(&x.dt).zip(digits(&y.dt)) {
        let s = s1.max(s2);
        let p = (p1 as i16 - s1 as i16).max(p2 as i16 - s2 as i16) + s as i16;
        let wide = p > 38 && compare;
        let dt = if wide { DataType::Decimal256(p as u8, s) } else { DataType::Decimal128(p.min(38) as u8, s) };
        let fit = |v: &Scalar| {
            if v.dt == dt {
                return v.clone();
            }
            let fits = p <= 38 || wide;
            let e = if fits { cast(v.e.clone(), dt.clone()) } else { try_cast(v.e.clone(), dt.clone()) };
            Scalar { e, dt: dt.clone(), tag: v.tag.clone(), risky: v.risky || !fits }
        };
        return (fit(&x), fit(&y));
    }
    // The same Rustle type held in two encodings, such as Utf8 and Utf8View, or a number given for a text ID.
    if b.dt.is_string() && !a.dt.is_string() {
        let e = cast(a.e.clone(), b.dt.clone());
        return (Scalar { e, dt: b.dt.clone(), ..a.clone() }, b.clone());
    }
    let e = cast(b.e.clone(), a.dt.clone());
    (a.clone(), Scalar { e, dt: a.dt.clone(), ..b.clone() })
}

fn and(a: Expr, b: Expr) -> Expr {
    if yes(&a) || no(&b) {
        b
    } else if yes(&b) || no(&a) {
        a
    } else {
        a.and(b)
    }
}
fn or(a: Expr, b: Expr) -> Expr {
    if yes(&a) || no(&b) {
        a
    } else if yes(&b) || no(&a) {
        b
    } else {
        a.or(b)
    }
}
fn negate(e: Expr) -> Expr {
    match e {
        Expr::Not(x) => *x,
        e if yes(&e) => lit(false),
        e if no(&e) => lit(true),
        e => not(e),
    }
}
fn choose(c: &Expr, a: Expr, b: Expr) -> Expr {
    if a == b || yes(c) {
        return a;
    }
    if no(c) {
        return b;
    }
    if yes(&a) && no(&b) {
        return c.clone();
    }
    if no(&a) && yes(&b) {
        return negate(c.clone());
    }
    if no(&b) {
        return and(c.clone(), a);
    }
    when(c.clone(), a).otherwise(b).expect("both branches were given")
}

/// `if c then a else b`, pushed down to the leaves.
fn merge(c: &Expr, a: &Val, b: &Val) -> R<Val> {
    Ok(match (a, b) {
        (Val::Never, x) | (x, Val::Never) => x.clone(),
        (Val::S(x), Val::S(y)) => {
            let (x, y) = align(x, y, false);
            let risky = x.risky || y.risky;
            // `customer?.name ?? "Guest"`
            let e = match c {
                Expr::IsNotNull(v) if **v == x.e && !x.risky => sf::coalesce(vec![x.e.clone(), y.e]),
                _ => choose(c, x.e.clone(), y.e),
            };
            Val::S(Scalar { e, risky, ..x })
        }
        (Val::Opt(i, x), Val::Opt(j, y)) => Val::Opt(choose(c, i.clone(), j.clone()), merge(c, x, y)?.into()),
        (Val::Rec(xs), Val::Rec(_)) => {
            let mut out = vec![];
            for x in xs {
                match b.field(&x.name) {
                    Some(y) if !x.virt => out.push(Field { val: merge(c, &x.val, y)?, ..x.clone() }),
                    Some(Val::Many { key: k2, .. }) => {
                        if let Val::Many { table, via, key } = &x.val {
                            let key = choose(c, key.clone(), k2.clone());
                            let val = Val::Many { table: table.clone(), via: via.clone(), key };
                            out.push(Field { val, ..x.clone() });
                        }
                    }
                    _ => {}
                }
            }
            Val::Rec(out)
        }
        _ => return unsupported("choosing between two sets with `if`, `match` or `??`"),
    })
}

fn compare(op: Op, a: &Scalar, b: &Scalar) -> Scalar {
    let (a, b) = align(a, b, true);
    let o = match op {
        Op::Eq => Operator::Eq,
        Op::Ne => Operator::NotEq,
        Op::Lt => Operator::Lt,
        Op::Gt => Operator::Gt,
        Op::Le => Operator::LtEq,
        _ => Operator::GtEq,
    };
    Scalar::bool(binary_expr(a.e, o, b.e), a.risky || b.risky)
}

/// `none` when dividing by zero. A divisor that overflowed isn't zero, so its result is unknown instead.
fn divide(a: &Scalar, b: &Scalar, scale: i8) -> R<Val> {
    let (x, y) = (to_decimal(a), to_decimal(b));
    let Some((p, q)) = digits(&x.dt).zip(digits(&y.dt)) else { return not_scalar() };
    let (dt, fits) = f::quotient(p, q, scale);
    let zero = lit(ScalarValue::Decimal128(Some(0), q.0, q.1));
    let some =
        if b.risky { binary_expr(y.e.clone(), Operator::IsDistinctFrom, zero) } else { y.e.clone().not_eq(zero) };
    let risky = a.risky || b.risky || !fits;
    Ok(Val::Opt(some, Val::S(Scalar { e: f::div(x.e, y.e, scale), dt, tag: Tag::Plain, risky }).into()))
}

/// An optional value as one that is null where it's missing.
fn or_null(is: &Expr, x: &Scalar) -> R<Scalar> {
    if yes(is) || simple(is, x) {
        return Ok(x.clone());
    }
    Ok(Scalar { e: when(is.clone(), x.e.clone()).end()?, ..x.clone() })
}

fn equal(a: &Val, b: &Val) -> R<Scalar> {
    Ok(match (a, b) {
        (Val::Never, _) | (_, Val::Never) => Scalar::bool(lit(true), false),
        (Val::S(x), Val::S(y)) => compare(Op::Eq, x, y),
        (Val::Opt(i, x), Val::Opt(j, y)) => {
            if no(j) {
                return Ok(Scalar::bool(negate(i.clone()), false));
            }
            if no(i) {
                return Ok(Scalar::bool(negate(j.clone()), false));
            }
            if let (Val::S(p), Val::S(q)) = (&**x, &**y)
                && simple(i, p)
                && simple(j, q)
            {
                let (p, q) = align(p, q, true);
                if !p.risky && !q.risky {
                    return Ok(Scalar::bool(binary_expr(p.e, Operator::IsNotDistinctFrom, q.e), false));
                }
            }
            let v = equal(x, y)?;
            if yes(j) {
                return Ok(Scalar { e: and(i.clone(), v.e), ..v });
            }
            if yes(i) {
                return Ok(Scalar { e: and(j.clone(), v.e), ..v });
            }
            if let (Val::S(p), Val::S(q)) = (&**x, &**y) {
                let (p, q) = align(&or_null(i, p)?, &or_null(j, q)?, true);
                if !p.risky && !q.risky {
                    return Ok(Scalar::bool(binary_expr(p.e, Operator::IsNotDistinctFrom, q.e), false));
                }
            }
            let both = i.clone().eq(j.clone());
            Scalar { e: both.and(negate(i.clone()).or(v.e)), ..v }
        }
        (Val::Rec(xs), Val::Rec(_)) => {
            let mut out = Scalar::bool(lit(true), false);
            for x in xs.iter().filter(|x| !x.virt) {
                let Some(y) = b.field(&x.name) else { return unsupported("comparing these records") };
                let v = equal(&x.val, y)?;
                out = Scalar::bool(and(out.e, v.e), out.risky || v.risky);
            }
            out
        }
        _ => return unsupported("comparing two sets with `==`"),
    })
}

fn not_scalar<T>() -> R<T> {
    Err(Error::Engine("expected a plain value; this is a bug in Rustle".into()).into())
}

impl Planner<'_> {
    fn fresh(&mut self) -> String {
        self.names += 1;
        // `#` can't appear in a Rustle name, so these never clash with output fields.
        format!("#{}", self.names)
    }
    fn top(&mut self) -> &mut Frame {
        self.frames.last_mut().unwrap()
    }
    fn push(&mut self, rel: Rel, out: Vec<Expr>) {
        self.frames.push(Frame { rel, out, imports: HashMap::new() });
    }
    fn pop(&mut self) -> (Rel, Vec<Expr>) {
        let x = self.frames.pop().unwrap();
        (x.rel, x.out)
    }
    /// Starts work on the rows of a collection, naming the current one.
    fn enter(&mut self, (rel, out): (Rel, Vec<Expr>), slot: Slot) {
        let row = rel.row.clone();
        self.push(rel, out);
        self.env.insert(slot, (self.frames.len() - 1, row));
    }

    /// Adds computed columns to a plan and returns them. Plain columns are left alone.
    fn extend(&mut self, plan: &mut LogicalPlan, exprs: &[Expr]) -> R<Vec<Expr>> {
        let mut out = vec![];
        let mut add: Vec<(Expr, String)> = vec![];
        for e in exprs {
            if matches!(e, Expr::Column(_)) {
                out.push(e.clone());
            } else if let Some((_, n)) = add.iter().find(|x| x.0 == *e) {
                out.push(col(n));
            } else {
                let n = self.fresh();
                out.push(col(&n));
                add.push((e.clone(), n));
            }
        }
        if !add.is_empty() {
            let mut all: Vec<Expr> = plan.schema().columns().into_iter().map(Expr::Column).collect();
            all.extend(add.into_iter().map(|(e, n)| e.alias(n)));
            *plan = LogicalPlanBuilder::from(plan.clone()).project(all)?.build()?;
        }
        Ok(out)
    }

    /// Makes a long calculation a column of its own. Written out at each use, a few names in a row that each use the
    /// one before twice would fill all memory.
    fn once(&mut self, v: Val) -> R<Val> {
        const LONG: usize = 64;
        /// DataFusion writes such columns out again to move a filter or a sort below them. Past this it mustn't.
        const TOO_LONG: usize = 1_000;
        if self.frames.is_empty() {
            return Ok(v);
        }
        Ok(match v {
            Val::S(s) => {
                let (mut own, mut all) = (0, 0);
                s.e.apply(|e| {
                    own += 1;
                    all += if let Expr::Column(c) = e { *self.written.get(&c.name).unwrap_or(&1) } else { 1 };
                    Ok(TreeNodeRecursion::Continue)
                })?;
                if own <= LONG && all <= TOO_LONG || s.e.is_volatile() {
                    return Ok(Val::S(s));
                }
                let mut plan = self.top().rel.plan.clone();
                let e = self.extend(&mut plan, std::slice::from_ref(&s.e))?.remove(0);
                if all > TOO_LONG {
                    plan = Checked::plan(plan, lit(true));
                } else if let Expr::Column(c) = &e {
                    self.written.insert(c.name.clone(), all);
                }
                self.top().rel.plan = plan;
                Val::S(s.with(e))
            }
            Val::Opt(is, v) => {
                let v = self.once(*v)?;
                let Val::S(is) = self.once(Val::S(Scalar::new(is, DataType::Boolean)))? else { return not_scalar() };
                Val::Opt(is.e, v.into())
            }
            v => v,
        })
    }

    /// Joins two plans on pairs of values, where NULL equals NULL.
    fn join(
        &mut self,
        mut a: LogicalPlan,
        mut b: LogicalPlan,
        how: JoinType,
        left: &[Expr],
        right: &[Expr],
    ) -> R<LogicalPlan> {
        if left.is_empty() {
            let l = LogicalPlanBuilder::from(a);
            return Ok(match how {
                JoinType::Inner => l.cross_join(b)?,
                _ => l.join_on(b, how, [lit(true)])?,
            }
            .build()?);
        }
        let cols = |v: Vec<Expr>| -> Vec<Column> {
            v.into_iter().map(|e| if let Expr::Column(c) = e { c } else { unreachable!() }).collect()
        };
        let l = cols(self.extend(&mut a, left)?);
        let r = cols(self.extend(&mut b, right)?);
        Ok(LogicalPlanBuilder::from(a).join_detailed(b, how, (l, r), None, NullEquality::NullEqualsNull)?.build()?)
    }

    /// A copy with columns of its own, so the same rows can be used twice in one plan.
    fn copy(&mut self, r: &Rel) -> R<Rel> {
        let mut names: HashMap<Expr, Expr> = HashMap::new();
        let mut cols = vec![];
        let mut used = r.row.leaves();
        used.extend(r.link.iter().chain(&r.ident).cloned());
        used.extend(r.order.iter().flatten().map(|o| o.0.clone()));
        for e in used {
            for c in e.column_refs() {
                let c = Expr::Column(c.clone());
                if let Entry::Vacant(slot) = names.entry(c.clone()) {
                    let n = self.fresh();
                    cols.push(c.alias(&n));
                    slot.insert(col(&n));
                }
            }
        }
        if cols.is_empty() {
            cols.push(lit(true).alias(self.fresh()));
        }
        let go = |v: &[Expr]| v.iter().map(|e| rename(e, &names)).collect();
        // Columns that weren't copied would be those of the other rows.
        let copied = |e: &Expr| e.column_refs().iter().all(|c| names.contains_key(&Expr::Column((*c).clone())));
        let equal = r.equal.iter().filter(|(a, b)| copied(a) && copied(b));
        let equal = equal.map(|(a, b)| (rename(a, &names), rename(b, &names))).collect();
        Ok(Rel {
            plan: LogicalPlanBuilder::from(r.plan.clone()).project(cols)?.build()?,
            row: r.row.map(&mut |e| rename(e, &names)),
            link: go(&r.link),
            ident: go(&r.ident),
            asked: r.asked,
            order: r.order.as_ref().map(|o| o.iter().map(|(e, d)| (rename(e, &names), *d)).collect()),
            followed: HashMap::new(),
            equal,
        })
    }

    fn scan(&mut self, table: &str) -> R<Rel> {
        if !self.asked.iter().any(|t| t == table) {
            self.asked.push(table.into());
            if let Some(tell) = &mut self.tell {
                tell(&self.asked);
            }
        }
        let Some(src) = self.sources.get(table) else { return Err(Failure::Open(table.into())) };
        let t = self.schema.table(table).unwrap().clone();
        let (mut cols, mut fields) = (vec![], vec![]);
        for (n, ty) in &t.fields {
            let name = self.fresh();
            cols.push(col(n).alias(&name));
            let dt = src.plan.schema().field_with_unqualified_name(n)?.data_type().clone();
            let (ty, opt) = if let Ty::Option(t) = ty { (&**t, true) } else { (ty, false) };
            let tag = match ty {
                Ty::Enum(e) => Tag::Enum(e.clone()),
                Ty::Duration => Tag::Duration,
                Ty::Json => Tag::Json,
                _ => Tag::Plain,
            };
            let s = Scalar { e: col(&name), dt, tag, risky: false };
            fields.push(Field { name: n.clone(), val: if opt { Val::nullable(s) } else { s.into() }, virt: false });
        }
        let ident: Vec<Expr> = t
            .key
            .iter()
            .map(|k| match &fields.iter().find(|f| f.name == *k).unwrap().val {
                Val::S(s) => s.e.clone(),
                _ => unreachable!("a key field is never optional"),
            })
            .collect();
        for (n, of, via) in &t.many {
            let val = Val::Many { table: of.clone(), via: via.clone(), key: ident[0].clone() };
            fields.push(Field { name: n.clone(), val, virt: true });
        }
        Ok(Rel {
            plan: LogicalPlanBuilder::from(src.plan.clone()).project(cols)?.build()?,
            row: Val::Rec(fields),
            link: vec![],
            ident,
            order: None,
            asked: 0,
            followed: HashMap::new(),
            equal: vec![],
        })
    }

    /// Joins columns of the frame below into the top one. Afterwards each row of the top frame belongs to
    /// exactly one row below, and rows whose parent was filtered out are gone.
    fn correlate(&mut self, want: &[Expr]) -> R<Vec<Expr>> {
        let n = self.frames.len();
        let below = &self.frames[n - 2].rel;
        let whole: Vec<Expr> = below.link.iter().chain(&below.ident).cloned().collect();
        let mut plan = below.plan.clone();
        let link = self.frames[n - 1].out.clone();
        let mut from = link.clone();
        from.extend(whole.iter().cloned());
        from.extend(want.iter().cloned());
        let mut cols = vec![];
        let mut names = vec![];
        for e in from {
            let name = self.fresh();
            cols.push(e.alias(&name));
            names.push(col(&name));
        }
        if cols.is_empty() {
            let name = self.fresh();
            cols.push(lit(true).alias(name));
        }
        plan = LogicalPlanBuilder::from(plan).project(cols)?.build()?;
        let (a, rest) = names.split_at(link.len());
        let (b, got) = rest.split_at(whole.len());
        let rel = self.frames[n - 1].rel.clone();
        let joined = self.join(rel.plan, plan, JoinType::Inner, &rel.link, a)?;
        let top = self.top();
        top.rel.plan = joined;
        top.rel.link = b.to_vec();
        top.out = whole;
        Ok(got.to_vec())
    }

    /// Brings a value from frame `level` to the top one.
    fn import(&mut self, level: usize, v: &Val) -> R<Val> {
        let mut v = v.clone();
        let top = self.frames.split_off(level + 1);
        for frame in top {
            self.frames.push(frame);
            let mut need: Vec<Expr> = vec![];
            for e in v.leaves() {
                if has_columns(&e) && !self.top().imports.contains_key(&e) && !need.contains(&e) {
                    need.push(e);
                }
            }
            if !need.is_empty() {
                let got = self.correlate(&need)?;
                self.top().imports.extend(need.into_iter().zip(got));
            }
            let m = &self.top().imports;
            v = v.map(&mut |e| m.get(e).cloned().unwrap_or_else(|| e.clone()));
        }
        Ok(v)
    }

    /// Leaves only rows of the top frame whose parent, and its parent and so on, is still there.
    fn drop_orphans(&mut self) -> R<()> {
        let whole = lit("whole");
        let mut changed = false;
        for frame in self.frames.split_off(1) {
            self.frames.push(frame);
            let n = self.frames.len();
            let below = &self.frames[n - 2].rel;
            let ident: Vec<Expr> = below.link.iter().chain(&below.ident).cloned().collect();
            let known = !changed && self.top().imports.contains_key(&whole);
            if self.top().rel.link.is_empty() {
                // These rows are the same for every parent, so it's enough that there is one.
                if known || one_row(&self.frames[n - 2].rel.plan) {
                    continue;
                }
                let name = self.fresh();
                let any = LogicalPlanBuilder::from(self.frames[n - 2].rel.plan.clone())
                    .project(vec![lit(true).alias(name)])?
                    .limit(0, Some(1))?
                    .build()?;
                let rel = self.top().rel.clone();
                self.top().rel.plan = self.join(any, rel.plan, JoinType::Inner, &[], &[])?;
            } else {
                if known && self.frames[n - 1].out == ident {
                    continue;
                }
                self.correlate(&[])?;
            }
            self.top().imports.insert(whole.clone(), whole.clone());
            changed = true;
        }
        Ok(())
    }

    /// Guards a value that may have overflowed, so the query stops if a real row needs it.
    /// Rows whose parent is gone don't count, so they are dropped first.
    fn need(&mut self, s: &Scalar, when: Expr) -> R<Expr> {
        if !s.risky {
            return Ok(s.e.clone());
        }
        self.checks += 1;
        self.drop_orphans()?;
        let rel = &self.top().rel;
        Ok(f::check(s.e.clone(), when, rel.link.iter().chain(&rel.ident).cloned()))
    }

    fn scalar(&mut self, c: &Core) -> R<Scalar> {
        match self.ev(c)? {
            Val::S(s) => Ok(s),
            _ => not_scalar(),
        }
    }

    fn follow(&mut self, table: &str, key: &Scalar, loose: bool) -> R<Val> {
        let memo = (table.to_string(), key.e.clone());
        let full = match self.top().rel.followed.get(&memo) {
            Some(v) => v.clone(),
            None => {
                let t = self.scan(table)?;
                let plan = self.top().rel.plan.clone();
                let k = Scalar::new(t.ident[0].clone(), t.ident[0].get_type(t.plan.schema())?);
                let (_, on) = align(&k, key, false);
                // Only a parameter gives a key as a plain value.
                let plain = matches!(&key.e, Expr::Literal(v, _) if !v.is_null());
                if plain && !loose && !self.given.iter().any(|g| g.table == table && g.key == key.e) {
                    let test = k.e.clone().eq(on.e.clone());
                    let found = LogicalPlanBuilder::from(t.plan.clone()).filter(test)?;
                    let found = found.project([k.e.clone()])?.limit(0, Some(1))?.build()?;
                    self.given.push(Given { table: table.into(), key: key.e.clone(), found });
                }
                // Knowing that a key appears once makes for a simpler join.
                let marked = |c: Column| {
                    let e = Expr::Column(c.clone());
                    let mark = FieldMetadata::new([(UNIQUE.into(), c.name.clone())].into());
                    if t.ident == [e.clone()] { e.alias_with_metadata(c.name, Some(mark)) } else { e }
                };
                let cols: Vec<Expr> = t.plan.schema().columns().into_iter().map(marked).collect();
                let right = LogicalPlanBuilder::from(t.plan).project(cols)?.build()?;
                let joined = self.join(plan, right, JoinType::Left, &[on.e], &t.ident)?;
                self.top().rel.plan = joined;
                let v = Val::Opt(t.ident[0].clone().is_not_null(), t.row.into());
                self.top().rel.followed.insert(memo, v.clone());
                v
            }
        };
        let Val::Opt(is, row) = full else { unreachable!() };
        if loose {
            return Ok(Val::Opt(is, row));
        }
        // The row's key is the reference itself, which keeps it recognisable as a key.
        let id = as_column_of(&is);
        Ok(row.map(&mut |e| if *e == id { key.e.clone() } else { e.clone() }))
    }

    /// A collection, ready to be changed.
    fn coll(&mut self, c: &Core) -> R<(Rel, Vec<Expr>)> {
        let shared = matches!(c, Core::Var(_) | Core::Get(..) | Core::Param(_));
        match self.ev(c)? {
            Val::Nested(n) if shared => Ok((self.copy(&n.rel)?, n.out)),
            Val::Nested(n) => Ok((Rc::try_unwrap(n.rel).unwrap_or_else(|r| (*r).clone()), n.out)),
            Val::Many { table, via, key } => {
                let mut r = self.scan(&table)?;
                let link = match r.row.field(&via) {
                    Some(Val::S(s)) => s.e.clone(),
                    Some(Val::Opt(is, v)) => {
                        let Val::S(s) = &**v else { return not_scalar() };
                        r.plan = LogicalPlanBuilder::from(r.plan.clone()).filter(is.clone())?.build()?;
                        s.e.clone()
                    }
                    _ => return not_scalar(),
                };
                r.link = vec![link];
                Ok((r, vec![key]))
            }
            Val::Array(_) => unsupported("reading a nested set again after the key was dropped"),
            _ => not_scalar(),
        }
    }

    fn nested(&self, (rel, out): (Rel, Vec<Expr>)) -> Val {
        Val::Nested(Nested { rel: Rc::new(rel), out })
    }

    /// The two sides of a comparison between a row of the top frame and a row further out, that one last.
    fn sides<'c>(&self, c: &'c Core) -> Option<(Op, &'c Core, &'c Core)> {
        let Core::Bin(op @ (Op::Eq | Op::Ne | Op::Lt | Op::Gt | Op::Le | Op::Ge), a, b) = c else { return None };
        let top = self.frames.len() - 1;
        // The lowest frame has a single row, whose values are better compared than joined.
        match (self.env.get(&root(a)?)?.0, self.env.get(&root(b)?)?.0) {
            (x, y) if x == top && (1..top).contains(&y) => Some((*op, a, b)),
            (x, y) if y == top && (1..top).contains(&x) => {
                let op = match op {
                    Op::Lt => Op::Gt,
                    Op::Gt => Op::Lt,
                    Op::Le => Op::Ge,
                    Op::Ge => Op::Le,
                    op => *op,
                };
                Some((op, b, a))
            }
            _ => None,
        }
    }

    /// A value for each row of the frame below the top one.
    fn below(&mut self, c: &Core) -> R<Val> {
        let top = self.frames.pop().unwrap();
        let v = self.ev(c)?;
        self.frames.push(top);
        Ok(v)
    }

    /// Takes `row.a == outer.b` as saying which outer rows a row belongs to. That is a join on two columns, where
    /// joining the outer row in to test it would first pair every row with every other.
    fn link(&mut self, c: &Core) -> R<bool> {
        let Some((Op::Eq, a, b)) = self.sides(c) else { return Ok(false) };
        let (a, b) = (self.ev(a)?, self.below(b)?);
        let (a, b) = match (&a, &b) {
            (Val::S(a), Val::S(b)) => (a, b),
            (Val::Opt(i, a), Val::Opt(j, b)) => match (&**a, &**b) {
                (Val::S(a), Val::S(b)) => (&or_null(i, a)?, &or_null(j, b)?),
                _ => return Ok(false),
            },
            _ => return Ok(false),
        };
        let (a, b) = align(a, b, true);
        let n = self.frames.len();
        let x = a.e.get_type(self.frames[n - 1].rel.plan.schema())?;
        let y = b.e.get_type(self.frames[n - 2].rel.plan.schema())?;
        if a.risky || b.risky || x != y {
            return Ok(false);
        }
        let top = self.top();
        top.rel.link.push(a.e);
        top.out.push(b.e);
        Ok(true)
    }

    /// Joins the top frame to the one below to find whether anything in it passes. `None` if that takes totals.
    fn meet(&mut self, x: &Exists, how: JoinType) -> R<Option<()>> {
        let from = self.coll(x.from)?;
        self.push(from.0, from.1);
        let row = (self.frames.len() - 1, self.top().rel.row.clone());
        // Comparisons left for the join, which has both rows at hand.
        let mut late: Vec<(&Core, Expr)> = vec![];
        for (slot, test) in &x.tests {
            self.env.insert(*slot, row.clone());
            let mut all = vec![];
            conditions(test, &mut all);
            let (joined, own): (Vec<_>, Vec<_>) = all.into_iter().partition(|c| self.sides(c).is_some());
            let mut calm = own.iter().all(|c| harmless(c));
            for c in &own {
                calm = calm && !self.scalar(c)?.risky;
            }
            if !calm {
                // A row that an earlier test refuses mustn't stop the query, so those go first.
                late.drain(..).try_for_each(|(c, _)| self.filter(c, true))?;
                self.filter(test, true)?;
                continue;
            }
            for c in own {
                self.filter(c, true)?;
            }
            for c in joined {
                if self.link(c)? {
                    continue;
                }
                let (op, a, b) = self.sides(c).unwrap();
                let (a, b) = (self.ev(a)?, self.below(b)?);
                let s = match (op, &a, &b) {
                    (Op::Eq, ..) => equal(&a, &b)?,
                    (Op::Ne, ..) => {
                        let s = equal(&a, &b)?;
                        Scalar { e: negate(s.e), ..s }
                    }
                    (_, Val::S(a), Val::S(b)) => compare(op, a, b),
                    _ => return not_scalar(),
                };
                if s.risky {
                    late.drain(..).try_for_each(|(c, _)| self.filter(c, true))?;
                    self.filter(c, true)?;
                } else {
                    late.push((c, s.e));
                }
            }
        }
        if let Some((slot, test)) = x.fails {
            self.env.insert(slot, row);
            late.drain(..).try_for_each(|(c, _)| self.filter(c, true))?;
            self.filter(test, false)?;
        }
        if self.top().rel.link.is_empty() {
            late.drain(..).try_for_each(|(c, _)| self.filter(c, true))?;
        }
        if self.top().rel.link.is_empty() {
            return Ok(None);
        }
        let (rel, out) = self.pop();
        let (mut a, mut b) = (self.top().rel.plan.clone(), rel.plan);
        let cols = |v: Vec<Expr>| -> Vec<Column> {
            v.into_iter().map(|e| if let Expr::Column(c) = e { c } else { unreachable!() }).collect()
        };
        let on = (cols(self.extend(&mut a, &out)?), cols(self.extend(&mut b, &rel.link)?));
        let test = late.into_iter().map(|x| x.1).reduce(Expr::and);
        self.top().rel.plan =
            LogicalPlanBuilder::from(a).join_detailed(b, how, on, test, NullEquality::NullEqualsNull)?.build()?;
        Ok(Some(()))
    }

    /// Whether there is anything in a collection, for each row of the top frame.
    fn any(&mut self, x: &Exists) -> R<Scalar> {
        let any = if self.meet(x, JoinType::LeftMark)?.is_some() {
            let name = self.fresh();
            let plan = self.top().rel.plan.clone();
            let mark = plan.schema().columns().pop().unwrap();
            let mut cols: Vec<Expr> = plan.schema().columns().into_iter().map(Expr::Column).collect();
            cols.pop();
            cols.push(Expr::Column(mark).is_true().alias(&name));
            self.top().rel.plan = LogicalPlanBuilder::from(plan).project(cols)?.build()?;
            col(&name)
        } else {
            self.aggregate(vec![])?.1
        };
        Ok(Scalar::bool(if x.none { negate(any) } else { any }, false))
    }

    /// The parts of a condition joined by `&&`.
    fn parts(&mut self, c: &Core, out: &mut Vec<Scalar>) -> R<()> {
        if let Core::Bin(Op::And, a, b) = c {
            self.parts(a, out)?;
            return self.parts(b, out);
        }
        if self.link(c)? {
            return Ok(());
        }
        // Rows that a test before this one drops don't count when other rows are looked at for each of them.
        if !harmless(c) {
            let (sure, rest): (Vec<_>, Vec<_>) = std::mem::take(out).into_iter().partition(|p| !p.risky);
            *out = rest;
            self.keep(sure)?;
        }
        if let Some(x) = exists(c) {
            let how = if x.none { JoinType::LeftAnti } else { JoinType::LeftSemi };
            if self.meet(&x, how)?.is_none() {
                let any = self.aggregate(vec![])?.1;
                out.push(Scalar::bool(if x.none { negate(any) } else { any }, false));
            }
            return Ok(());
        }
        let s = self.scalar(c)?;
        out.push(s);
        Ok(())
    }

    /// Keeps the rows that pass all of these, none of which can overflow.
    fn keep(&mut self, tests: Vec<Scalar>) -> R<()> {
        if let Some(e) = tests.into_iter().map(|p| p.e).filter(|e| !yes(e)).reduce(Expr::and) {
            let top = self.top();
            top.rel.plan = LogicalPlanBuilder::from(top.rel.plan.clone()).filter(e)?.build()?;
        }
        Ok(())
    }

    /// Keeps the rows of the top frame that pass.
    fn filter(&mut self, c: &Core, wanted: bool) -> R<()> {
        let mut parts = vec![];
        if wanted {
            self.parts(c, &mut parts)?;
        } else {
            let s = self.scalar(c)?;
            parts.push(Scalar { e: negate(s.e), ..s });
        }
        let risky = parts.iter().any(|p| p.risky);
        let whole = parts.iter().fold(lit(true), |a, p| and(a, p.e.clone()));
        // A false part settles the matter even if another part overflowed, as `&&` promises.
        let check = if risky { Some(self.need(&Scalar::bool(whole, true), lit(true))?) } else { None };
        self.keep(parts.into_iter().filter(|p| !p.risky).collect())?;
        if let Some(e) = check {
            let top = self.top();
            top.rel.plan = Checked::plan(top.rel.plan.clone(), e);
        }
        Ok(())
    }

    /// Turns a value into columns that identify it, returning the same value read from them.
    fn store(&mut self, v: &Val, guard: Expr, cols: &mut Vec<Expr>) -> R<Val> {
        let mut add = |e: Expr| {
            cols.push(e.clone());
            e
        };
        Ok(match v {
            Val::Never => Val::Never,
            Val::S(s) => {
                let e = self.need(s, guard.clone())?;
                let e = if yes(&guard) { e } else { choose(&guard, e, lit(ScalarValue::try_from(&s.dt)?)) };
                Val::S(Scalar { e: add(e), risky: false, ..s.clone() })
            }
            Val::Opt(is, x) => {
                if let Val::S(s) = &**x {
                    if simple(is, s) && yes(&guard) {
                        add(s.e.clone());
                        return Ok(v.clone());
                    }
                    let g = and(guard, is.clone());
                    let Val::S(s) = self.store(x, g, cols)? else { unreachable!() };
                    return Ok(Val::nullable(s));
                }
                let g = and(guard, is.clone());
                let is = add(g.clone());
                Val::Opt(is, self.store(x, g, cols)?.into())
            }
            Val::Rec(fs) => {
                let mut fs: Vec<Field> = fs.to_vec();
                fs.sort_by(|a, b| a.name.cmp(&b.name));
                let mut out = vec![];
                for x in fs.iter().filter(|x| !x.virt) {
                    out.push(Field { val: self.store(&x.val, guard.clone(), cols)?, ..x.clone() });
                }
                // A row that still holds its key can still list what refers to it.
                for x in fs.iter().filter(|x| x.virt) {
                    if let Val::Many { key, .. } = &x.val
                        && cols.contains(key)
                    {
                        out.push(x.clone());
                    }
                }
                Val::Rec(out)
            }
            Val::Nested(_) | Val::Many { .. } => {
                let e = self.array(v, true)?;
                cols.push(e.clone());
                Val::Array(e)
            }
            Val::Array(e) => Val::Array(add(e.clone())),
        })
    }

    /// Merges equal rows of the top frame.
    fn distinct(&mut self) -> R<()> {
        let row = self.top().rel.row.clone();
        let mut cols = vec![];
        let row = self.store(&row, lit(true), &mut cols)?;
        let rel = self.top().rel.clone();
        let mut names = HashMap::new();
        let (mut group, mut ident) = (vec![], vec![]);
        for (i, e) in rel.link.iter().chain(&cols).enumerate() {
            let c = match names.get(e) {
                Some(c) => Expr::clone(c),
                None => {
                    let n = self.fresh();
                    group.push(e.clone().alias(&n));
                    names.insert(e.clone(), col(&n));
                    col(&n)
                }
            };
            if i >= rel.link.len() && !ident.contains(&c) {
                ident.push(c);
            }
        }
        if group.is_empty() {
            return unsupported("a `select` whose fields are all `none`");
        }
        let top = self.top();
        top.rel = Rel {
            plan: one_of_each(rel.plan, group)?.build()?,
            row: row.map(&mut |e| rename(e, &names)),
            link: rel.link.iter().map(|e| names[e].clone()).collect(),
            ident,
            order: None,
            asked: 0,
            followed: HashMap::new(),
            equal: vec![],
        };
        top.imports.clear();
        Ok(())
    }

    /// A function with its arguments. It is apart from `ev` so that every step inwards needs less of the stack there.
    fn call(&mut self, func: &Func, args: &[Core]) -> R<Val> {
        let a = args.iter().map(|x| self.scalar(x)).collect::<R<Vec<_>>>()?;
        if let Func::Divide(scale) = func {
            return divide(&a[0], &a[1], *scale as i8);
        }
        if let Func::Read(read) = func {
            let s =
                Scalar { risky: a[0].risky, ..Scalar::new(reading::read(a[0].e.clone(), *read), json::arrow(*read)) };
            return Ok(Val::nullable(s));
        }
        // `near` stops the query at vectors of different lengths, so it must not see rows that aren't part of it either.
        let risky = a.iter().any(|x| x.risky) || *func == Func::Near;
        let x = |i: usize| a[i].e.clone();
        let (e, dt) = match func {
            Func::Month | Func::Year => {
                (f::first_day(cast(x(0), DataType::Date32), *func == Func::Year), DataType::Date32)
            }
            Func::Date => (cast(x(0), DataType::Date32), DataType::Date32),
            Func::Text => (cast(x(0), DataType::Utf8), DataType::Utf8),
            Func::Length => (cast(sf::character_length(x(0)), DataType::Int64), DataType::Int64),
            Func::Substring => (reading::substring(a.iter().map(|x| x.e.clone()).collect()), DataType::Utf8),
            Func::Like => (x(0).like(x(1)), DataType::Boolean),
            Func::Lower => (sf::lower(x(0)), DataType::Utf8),
            Func::Upper => (sf::upper(x(0)), DataType::Utf8),
            Func::Trim => (sf::btrim(vec![x(0)]), DataType::Utf8),
            Func::Contains => (sf::contains(x(0), x(1)), DataType::Boolean),
            Func::StartsWith => (sf::starts_with(x(0), x(1)), DataType::Boolean),
            Func::EndsWith => (sf::ends_with(x(0), x(1)), DataType::Boolean),
            Func::Near => (vector::near(x(0), x(1)), vector::distance_type()),
            Func::Mentions => (vector::mention(x(0), x(1)), DataType::Int64),
            Func::Divide(_) | Func::Repeated | Func::Read(_) => unreachable!("returned above"),
        };
        let s = Scalar { e, dt, tag: Tag::Plain, risky };
        Ok(if s.dt == DataType::Utf8 { s.cast_to_text().into() } else { s.into() })
    }

    // The stages below have functions of their own, so that `coll` needs less of the stack at every step inwards.

    /// The set of the rows of a list.
    fn unlisted(&mut self, from: (Rel, Vec<Expr>)) -> R<(Rel, Vec<Expr>)> {
        // Planned sets never hold two equal rows, so there is nothing left to merge. A list can.
        if from.0.order.is_none() {
            return Ok(from);
        }
        self.enter(from, Slot::MAX);
        let rel = &mut self.top().rel;
        (rel.order, rel.asked) = (None, 0);
        let mut seen = vec![];
        rel.row.visible(&mut seen);
        if !rel.is_told_apart(&seen) {
            self.distinct()?;
        }
        Ok(self.pop())
    }

    fn skipped(&mut self, (mut rel, out): (Rel, Vec<Expr>), n: u64) -> R<(Rel, Vec<Expr>)> {
        let order = sort_exprs(rel.order.as_ref().unwrap());
        let b = LogicalPlanBuilder::from(rel.plan);
        rel.plan = if rel.link.is_empty() {
            b.sort(order)?.limit(n.try_into().unwrap_or(usize::MAX), None)?.build()?
        } else {
            let w = wf::row_number().partition_by(rel.link.clone()).order_by(order).build()?;
            let name = self.fresh();
            b.window(vec![w.alias(&name)])?.filter(col(&name).gt(lit(n)))?.build()?
        };
        Ok((rel, out))
    }

    /// Adds the place of each row, which rows that sort the same can share.
    fn placed(&mut self, (mut rel, out): (Rel, Vec<Expr>), n: &str, shared: bool) -> R<(Rel, Vec<Expr>)> {
        let mut order = rel.order.clone().unwrap();
        let w = if shared {
            order.truncate(rel.asked);
            wf::rank()
        } else {
            wf::row_number()
        };
        let name = self.fresh();
        let b = LogicalPlanBuilder::from(rel.plan);
        rel.plan = if order.is_empty() {
            // Sorted by something that is the same in every row.
            let mut all: Vec<Expr> = b.schema().columns().into_iter().map(Expr::Column).collect();
            all.push(lit(1i64).alias(&name));
            b.project(all)?.build()?
        } else {
            let w = w.partition_by(rel.link.clone()).order_by(sort_exprs(&order)).build()?;
            b.window(vec![w.alias(&name)])?.build()?
        };
        let place = Scalar::new(cast(col(&name), DataType::Int64), DataType::Int64);
        let Val::Rec(fs) = &mut rel.row else { return not_scalar() };
        fs.push(Field { name: n.into(), val: place.into(), virt: false });
        Ok((rel, out))
    }

    /// Numbers with room for any total: at most 10^19 rows can be added up.
    fn wide(&self, s: &Scalar) -> Scalar {
        let s = to_decimal(s);
        let (p, scale) = digits(&s.dt).unwrap();
        if p + 19 <= f::MAX_DIGITS {
            return s;
        }
        let dt = DataType::Decimal256(76, scale);
        Scalar { e: cast(s.e.clone(), dt.clone()), dt, ..s }
    }
    /// Computes one row per enclosing row and joins it to the frame below. Returns the values, and a
    /// test for whether there was anything to compute them from.
    fn aggregate(&mut self, aggs: Vec<Expr>) -> R<(Vec<Expr>, Expr)> {
        let (rel, out) = self.pop();
        if let Some(names) = self.with_groups(&rel, &out, &aggs)? {
            return Ok((names, lit(true)));
        }
        let n = self.fresh();
        let keys: Vec<Expr> = rel.link.clone();
        let mut cols = vec![];
        let mut link = vec![];
        let mut names = vec![];
        let aggs: Vec<Expr> = aggs
            .into_iter()
            .chain(keys.is_empty().then(|| af::count(lit(1i64))))
            .map(|a| {
                let x = self.fresh();
                names.push(col(&x));
                a.alias(x)
            })
            .collect();
        let b = if aggs.is_empty() {
            one_of_each(rel.plan, dedup(&keys))?
        } else {
            let by = independent(&rel.plan, dedup(&keys));
            LogicalPlanBuilder::from(rel.plan).aggregate(by, aggs)?
        };
        for k in &keys {
            let x = self.fresh();
            cols.push(k.clone().alias(&x));
            link.push(col(&x));
        }
        cols.extend(names.iter().cloned());
        let any = if keys.is_empty() {
            names.pop().unwrap().gt(lit(0i64))
        } else {
            cols.push(lit(true).alias(&n));
            col(&n).is_not_null()
        };
        let plan = b.project(cols)?.build()?;
        let how = if keys.is_empty() { JoinType::Inner } else { JoinType::Left };
        let below = self.top().rel.plan.clone();
        let joined = self.join(below, plan, how, &out, &link)?;
        self.top().rel.plan = joined;
        Ok((names, any))
    }

    /// Computes totals over the rows of a group where the groups themselves are made, so the rows are only read once.
    /// `None` if these aren't all the rows of the group, or something else than groups.
    fn with_groups(&mut self, rel: &Rel, out: &[Expr], aggs: &[Expr]) -> R<Option<Vec<Expr>>> {
        let Some(i) = self.groups.iter().position(|g| !out.is_empty() && g.keys == out) else { return Ok(None) };
        let g = &self.groups[i];
        // Totals that are there already need columns of their own.
        let (rows, by, before) = match &g.totals {
            Some((rows, by, before)) => (rows, by.clone(), before.clone()),
            None => (&g.rows, rel.link.clone(), vec![]),
        };
        // Totals over distinct rows can make the groups too. The rows are gone after that, so there are no more totals.
        let (input, by, last) = match graft(&rel.plan, &g.rows, rows, false)? {
            Some(input) => (input, by, false),
            None if g.totals.is_none() && covers(&rel.plan, &g.rows) => (rel.plan.clone(), rel.link.clone(), true),
            None => return Ok(None),
        };
        let mut totals = before;
        let mut names = vec![];
        for a in aggs {
            let x = self.fresh();
            names.push(col(&x));
            totals.push(a.clone().alias(x));
        }
        let g = &self.groups[i];
        let mut cols: Vec<Expr> = vec![];
        for (k, name) in by.iter().zip(&g.keys) {
            let Expr::Column(c) = name else { return Ok(None) };
            let e = k.clone().alias(&c.name);
            if !cols.contains(&e) {
                cols.push(e);
            }
        }
        cols.extend(totals.iter().map(|a| col(&a.schema_name().to_string())));
        let b = if totals.is_empty() {
            one_of_each(input.clone(), dedup(&by))?
        } else {
            LogicalPlanBuilder::from(input.clone()).aggregate(independent(&input, dedup(&by)), totals.clone())?
        };
        let node = b.project(cols)?.build()?;
        let Some(plan) = graft(&self.frames.last().unwrap().rel.plan, &g.node, &node, true)? else { return Ok(None) };
        self.top().rel.plan = plan;
        if last {
            self.groups.remove(i);
            return Ok(Some(names));
        }
        let g = &mut self.groups[i];
        (g.node, g.totals) = (node, Some((input, by, totals)));
        Ok(Some(names))
    }

    fn fold(&mut self, agg: Agg, src: &Core, slot: Slot, body: Option<&Core>) -> R<Val> {
        if let Some((level, v)) = self.done.get(&slot)
            && level + 1 == self.frames.len()
        {
            return Ok(v.clone());
        }
        let from = self.coll(src)?;
        self.enter(from, slot);
        let s = body.map(|x| self.scalar(x)).transpose()?;
        let (v, any) = self.aggregate(totals(agg, s.as_ref(), None)?)?;
        total_of(agg, s, &v, any)
    }

    /// Computes totals over the same rows together, so the rows are only read once. `fold` finds them in `done`.
    fn fold_together(&mut self, fs: &Fields) -> R<Vec<Slot>> {
        let mut folds = vec![];
        fs.iter().for_each(|(_, x)| self.find_folds(x, &mut folds));
        let mut slots = vec![];
        while let Some(first) = folds.first() {
            let from = format!("{:?}", first.from);
            let (same, rest): (Vec<_>, Vec<_>) = folds.into_iter().partition(|f| format!("{:?}", f.from) == from);
            folds = rest;
            // One total that skips rows is still worth it for groups, which then don't need to be made apart.
            if same.len() < 2 && (same[0].keep.is_empty() || !matches!(same[0].from, Core::Get(_, n) if n == "rows")) {
                continue;
            }
            let mut rows = self.coll(same[0].from)?;
            let grouped = self.groups.iter().any(|g| g.keys == rows.1);
            if same.len() < 2 && !grouped {
                continue;
            }
            // Rows that no total counts needn't be there. Groups are made of all their rows, so those stay.
            let shared = if grouped { 0 } else { shared_tests(&same) };
            if shared > 0 {
                rows = self.coll(same[0].keep[shared - 1].2)?;
            }
            self.enter(rows, same[0].slot);
            let row = self.env[&same[0].slot].clone();
            let (mut aggs, mut parts): (Vec<Expr>, _) = (vec![], vec![]);
            for f in &same {
                self.env.insert(f.slot, row.clone());
                let mut keep: Option<Expr> = None;
                let mut risky = false;
                for (slot, p, _) in &f.keep[shared..] {
                    self.env.insert(*slot, row.clone());
                    let p = self.scalar(p)?;
                    risky |= p.risky;
                    keep = Some(if let Some(k) = keep { and(k, p.e) } else { p.e });
                }
                let s = f.body.map(|x| self.scalar(x)).transpose()?;
                if risky {
                    // Whether the row counts at all isn't known, which only `filter` deals with.
                    parts.push(None);
                    continue;
                }
                let mut at = vec![];
                for a in totals(f.agg, s.as_ref(), keep)? {
                    let i = aggs.iter().position(|x| *x == a).unwrap_or(aggs.len());
                    if i == aggs.len() {
                        aggs.push(a);
                    }
                    at.push(i);
                }
                parts.push(Some((s, at)));
            }
            let (v, any) = self.aggregate(aggs)?;
            for (f, part) in same.iter().zip(parts) {
                let Some((s, at)) = part else { continue };
                let v: Vec<Expr> = at.into_iter().map(|i| v[i].clone()).collect();
                let v = total_of(f.agg, s, &v, any.clone())?;
                self.done.insert(f.slot, (self.frames.len() - 1, v));
                slots.push(f.slot);
            }
        }
        Ok(slots)
    }

    /// Totals that are computed once for each row here, over rows that are found by a plain path.
    fn find_folds<'c>(&self, c: &'c Core, out: &mut Vec<Fold<'c>>) {
        match c {
            Core::Fold(agg, src, slot, body) if !matches!(agg, Agg::Empty | Agg::Any | Agg::All) => {
                let (mut from, mut keep) = (&**src, vec![]);
                // A sum or a count can skip rows by adding nothing for them. A query inside the test or the value would
                // still see those rows though, and could stop because of one.
                while let Core::Where(x, slot, p) = from
                    && matches!(agg, Agg::Sum | Agg::Count)
                    && !self.linked(*slot, p)
                    && body.as_ref().is_none_or(|b| !nests(b))
                    && (!nests(p) || !matches!(**x, Core::Where(..)))
                {
                    keep.push((*slot, &**p, from));
                    from = x;
                }
                keep.reverse();
                if self.is_path(from) {
                    out.push(Fold { agg: *agg, from, keep, slot: *slot, body: body.as_deref() });
                }
            }
            Core::Record(fs) => fs.iter().for_each(|f| self.find_folds(&f.1, out)),
            Core::Some(x) | Core::Not(x) | Core::Neg(x) | Core::Duration(x, _) => self.find_folds(x, out),
            Core::Bin(_, a, b) => [a, b].iter().for_each(|x| self.find_folds(x, out)),
            Core::If(a, b, c) => [a, b, c].iter().for_each(|x| self.find_folds(x, out)),
            Core::CaseOption(x, none, _, _) => [x, none].iter().for_each(|x| self.find_folds(x, out)),
            Core::Func(_, xs) => xs.iter().for_each(|x| self.find_folds(x, out)),
            Core::Json(x, ..) => self.find_folds(x, out),
            _ => {}
        }
    }

    /// Whether a test has a part that `link` turns into a join, which is worth more than sharing the rows.
    fn linked(&self, slot: Slot, test: &Core) -> bool {
        let mut all = vec![];
        conditions(test, &mut all);
        let outer = |s: Slot| self.env.get(&s).is_some_and(|x| x.0 > 0);
        all.iter().any(|c| match c {
            Core::Bin(Op::Eq, a, b) => match (root(a), root(b)) {
                (Some(a), Some(b)) => a == slot && outer(b) || b == slot && outer(a),
                _ => false,
            },
            _ => false,
        })
    }

    fn is_path(&self, c: &Core) -> bool {
        match c {
            Core::Table(_) => true,
            Core::Var(s) => self.env.contains_key(s),
            Core::Get(x, _) | Core::Deref(x, _) | Core::Json(x, ..) | Core::Parts(x, _) => self.is_path(x),
            _ => false,
        }
    }

    /// A nested collection as an array of records. Sets have no order, but if arrays will be compared then
    /// equal sets have to become equal arrays. Sorting inside each group is slow, so it's only done for those.
    fn array(&mut self, v: &Val, compared: bool) -> R<Expr> {
        let n = match v {
            Val::Nested(n) => (self.copy(&n.rel)?, n.out.clone()),
            Val::Many { .. } => {
                let slot = usize::MAX;
                self.env.insert(slot, (self.frames.len() - 1, v.clone()));
                self.coll(&Core::Var(slot))?
            }
            _ => return not_scalar(),
        };
        self.push(n.0, n.1);
        let row = self.top().rel.row.clone();
        let item = self.item(&row, lit(true), compared)?;
        let rel = &self.top().rel;
        let dt = item.get_type(rel.plan.schema())?;
        let by_key = || if compared { rel.ident.iter().map(|e| (e.clone(), false)).collect() } else { vec![] };
        let order = rel.order.clone().unwrap_or_else(by_key);
        let list = af::array_agg(item);
        let list = if order.is_empty() { list } else { list.order_by(sort_exprs(&order)).build()? };
        let (v, _) = self.aggregate(vec![list])?;
        let empty = lit(ScalarValue::List(ScalarValue::new_list_nullable(&[], &dt)));
        Ok(sf::coalesce(vec![v[0].clone(), empty]))
    }

    /// A value as it appears in the result.
    fn output(&mut self, v: &Val, guard: Expr) -> R<Expr> {
        self.item(v, guard, false)
    }
    fn item(&mut self, v: &Val, guard: Expr, compared: bool) -> R<Expr> {
        Ok(match v {
            Val::Never => lit(ScalarValue::Utf8(None)),
            Val::S(s) => {
                let e = self.need(s, guard)?;
                match &s.tag {
                    Tag::Plain => e,
                    Tag::Duration => cast(e, DataType::Duration(TimeUnit::Microsecond)),
                    Tag::Json => cast(cast(e, DataType::Utf8), DataType::Binary),
                    Tag::Enum(n) => {
                        let names = self.schema.cases(n);
                        let mut c = case(e);
                        for (i, x) in names.iter().enumerate() {
                            c.when(lit(i as i32), lit(x.as_str()));
                        }
                        c.end()?
                    }
                }
            }
            Val::Opt(is, x) => match &**x {
                Val::S(s) if simple(is, s) => self.item(x, guard, compared)?,
                Val::Opt(..) => return unsupported("an option inside an option in the result"),
                _ if no(is) => lit(ScalarValue::Utf8(None)),
                _ => {
                    let e = self.item(x, and(guard, is.clone()), compared)?;
                    if yes(is) { e } else { when(is.clone(), e).end()? }
                }
            },
            Val::Rec(fs) => {
                let mut args = vec![];
                for x in fs.iter().filter(|x| !x.virt) {
                    args.push(lit(x.name.as_str()));
                    args.push(self.item(&x.val, guard.clone(), compared)?);
                }
                if args.is_empty() {
                    return unsupported("a record with no fields");
                }
                sf::named_struct(args)
            }
            Val::Nested(_) | Val::Many { .. } => self.array(v, compared)?,
            Val::Array(e) => e.clone(),
        })
    }

    /// A whole number known before the query runs.
    fn constant(&mut self, c: &Core, what: &str) -> R<u64> {
        match self.scalar(c)?.e {
            Expr::Literal(ScalarValue::Int64(Some(n)), _) => Ok(n.max(0) as u64),
            _ => unsupported(format!("a computed number after `{what}`; use a number or a parameter")),
        }
    }

    fn math(&mut self, op: Op, a: Scalar, b: Scalar) -> R<Scalar> {
        let m = match op {
            Op::Add => Math::Add,
            Op::Sub => Math::Sub,
            _ => Math::Mul,
        };
        let risky = a.risky || b.risky;
        let day = 86_400_000_000i64;
        let i64s = |e: Expr| cast(e, DataType::Int64);
        // Written numbers are worked out right here, so that tests with them can be moved to where rows are read.
        if let (Some(x), Some(y)) = (written(&a.e), written(&b.e)) {
            let days = a.dt == DataType::Date32;
            let y = if days { y / day } else { y };
            let done = match op {
                Op::Add => x.checked_add(y),
                Op::Sub => x.checked_sub(y),
                _ => x.checked_mul(y),
            };
            match (&a.dt, &b.dt, done) {
                (DataType::Int64, DataType::Int64, Some(n)) => return Ok(Scalar { e: lit(n), risky, ..a }),
                (DataType::Date32, DataType::Int64, Some(n)) if i32::try_from(n).is_ok() => {
                    return Ok(Scalar { e: lit(ScalarValue::Date32(Some(n as i32))), risky, ..a });
                }
                _ => {}
            }
        }
        let s = match (&a.dt, &b.dt) {
            (DataType::Date32, DataType::Date32) => {
                let days = i64s(cast(a.e, DataType::Int32)) - i64s(cast(b.e, DataType::Int32));
                Scalar { e: days * lit(day), dt: DataType::Int64, tag: Tag::Duration, risky }
            }
            (DataType::Date32, _) => {
                let days = i64s(cast(a.e, DataType::Int32));
                let e = f::math(m, days, b.e / lit(day));
                let e = cast(try_cast(e, DataType::Int32), DataType::Date32);
                Scalar { e, dt: DataType::Date32, tag: Tag::Plain, risky: true }
            }
            (DataType::Timestamp(..), DataType::Timestamp(..)) => {
                let e = f::math(m, i64s(a.e), i64s(b.e));
                Scalar { e, dt: DataType::Int64, tag: Tag::Duration, risky: true }
            }
            (DataType::Timestamp(..), _) => {
                Scalar { e: cast(f::math(m, i64s(a.e), b.e), a.dt.clone()), dt: a.dt, tag: Tag::Plain, risky: true }
            }
            (DataType::Int64, DataType::Int64) => Scalar { e: f::math(m, a.e, b.e), risky: true, ..a },
            (DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8, _) => {
                Scalar { e: room::join_texts(a.e, b.e), dt: DataType::Utf8, risky, ..a }.cast_to_text()
            }
            _ => {
                let both = digits(&to_decimal(&a).dt).zip(digits(&to_decimal(&b).dt));
                let Some(((p1, s1), (p2, s2))) = both else { return not_scalar() };
                let Some((p, s, wide)) = m.decimal((p1, s1), (p2, s2)) else {
                    return unsupported("a decimal with more than 38 digits after the point");
                };
                Scalar {
                    e: f::math(m, a.e, b.e),
                    dt: DataType::Decimal128(p, s),
                    tag: Tag::Plain,
                    risky: risky || !wide,
                }
            }
        };
        Ok(s)
    }

    fn ev(&mut self, c: &Core) -> R<Val> {
        if let Some(e) = self.budget.and_then(Budget::passed) {
            return Err(e.into());
        }
        Ok(match c {
            Core::Lit(l) => literal(l).into(),
            Core::Case(n, i) => {
                Scalar { e: lit(*i as i32), dt: DataType::Int32, tag: Tag::Enum(n.clone()), risky: false }.into()
            }
            Core::None => Val::none(),
            Core::Some(x) => Val::Opt(lit(true), self.ev(x)?.into()),
            Core::Var(s) => {
                let (level, v) = self.env[s].clone();
                if level + 1 == self.frames.len() { v } else { self.import(level, &v)? }
            }
            Core::Param(n) => match self.params.get(n) {
                Some(v) => v.clone(),
                None => return Err(Error::Data(format!("the parameter `{n}` has no value; add `--{n} VALUE`")).into()),
            },
            Core::Table(t) => {
                let r = self.scan(t)?;
                self.nested((r, vec![]))
            }
            // A reference is the key of the row it points at, so reading that needs no join.
            Core::Get(x, n) if matches!(&**x, Core::Deref(_, t) if self.schema.table(t).unwrap().key == [n.clone()]) => {
                let Core::Deref(k, _) = &**x else { unreachable!() };
                self.ev(k)?
            }
            Core::Get(x, n) => {
                let v = self.ev(x)?;
                match v.field(n) {
                    Some(v) => v.clone(),
                    None => return unsupported(format!("reading `{n}` here, after rows were merged or combined")),
                }
            }
            Core::Deref(x, t) => {
                let k = self.scalar(x)?;
                self.follow(t, &k, false)?
            }
            Core::DerefLoose(x, t) => {
                let k = self.scalar(x)?;
                self.follow(t, &k, true)?
            }
            Core::Let(s, v, body) => {
                let v = self.ev(v)?;
                let v = self.once(v)?;
                self.env.insert(*s, (self.frames.len() - 1, v));
                self.ev(body)?
            }
            Core::Record(fs) => Val::Rec(self.fields(fs)?),
            Core::If(c, a, b) => {
                let c = self.scalar(c)?;
                let (a, b) = (self.ev(a)?, self.ev(b)?);
                self.branch(c, &a, &b)?
            }
            Core::CaseOption(x, none, s, some) => {
                let Val::Opt(is, v) = self.ev(x)? else { return not_scalar() };
                if no(&is) {
                    return self.ev(none);
                }
                self.env.insert(*s, (self.frames.len() - 1, *v));
                let a = self.ev(some)?;
                if yes(&is) {
                    return Ok(a);
                }
                let b = self.ev(none)?;
                merge(&is, &a, &b)?
            }
            Core::CaseEnum(x, arms) => {
                let x = self.scalar(x)?;
                let (last, rest) = arms.split_last().unwrap();
                let mut v = self.ev(&last.1)?;
                for (cases, body) in rest.iter().rev() {
                    let a = self.ev(body)?;
                    let e = x.e.clone().in_list(cases.iter().map(|c| lit(*c as i32)).collect(), false);
                    v = self.branch(Scalar::bool(e, x.risky), &a, &v)?;
                }
                v
            }
            Core::Not(x) => {
                let s = self.scalar(x)?;
                Val::S(Scalar { e: negate(s.e), ..s })
            }
            Core::Neg(x) => {
                let s = self.scalar(x)?;
                if let Expr::Literal(ScalarValue::Int64(Some(n)), _) = &s.e
                    && let Some(n) = n.checked_neg()
                {
                    return Ok(Scalar::new(lit(n), DataType::Int64).into());
                }
                let zero = Scalar::new(lit(0i64), DataType::Int64);
                self.math(Op::Sub, zero, s)?.into()
            }
            Core::Duration(x, us) => {
                let s = self.scalar(x)?;
                let s = self.math(Op::Mul, s, Scalar::new(lit(*us), DataType::Int64))?;
                Scalar { tag: Tag::Duration, ..s }.into()
            }
            Core::Bin(op, a, b) => {
                let (a, b) = (self.ev(a)?, self.ev(b)?);
                match op {
                    Op::Eq => equal(&a, &b)?.into(),
                    Op::Ne => {
                        let s = equal(&a, &b)?;
                        Scalar { e: negate(s.e), ..s }.into()
                    }
                    _ => {
                        let (Val::S(a), Val::S(b)) = (a, b) else { return not_scalar() };
                        match op {
                            Op::And => Scalar::bool(and(a.e, b.e), a.risky || b.risky).into(),
                            Op::Or => Scalar::bool(or(a.e, b.e), a.risky || b.risky).into(),
                            Op::Lt | Op::Gt | Op::Le | Op::Ge => compare(*op, &a, &b).into(),
                            Op::Div => divide(&a, &b, f::QUOTIENT_SCALE)?,
                            _ => self.math(*op, a, b)?.into(),
                        }
                    }
                }
            }
            Core::Func(Func::Repeated, args) => self.ev(&args[0])?,
            Core::Func(func, args) => self.call(func, args)?,

            Core::Json(x, steps, read) => {
                let e = json::json(self.json(x)?, steps, *read);
                let s = Scalar::new(e, json::arrow(*read));
                match read {
                    Read::Json => Scalar { tag: Tag::Json, ..s }.into(),
                    Read::Kind => s.into(),
                    _ => Val::nullable(s),
                }
            }

            Core::Fold(Agg::Empty | Agg::Any | Agg::All, ..) => self.any(&exists(c).unwrap())?.into(),
            Core::Fold(agg, src, slot, body) => self.fold(*agg, src, *slot, body.as_deref())?,
            Core::First(src) => {
                let (mut rel, out) = self.coll(src)?;
                self.take(&mut rel, 1)?;
                let rel = self.copy(&rel)?;
                let there = self.fresh();
                let mut cols: Vec<Expr> = rel.plan.schema().columns().into_iter().map(Expr::Column).collect();
                cols.push(lit(true).alias(&there));
                let right = LogicalPlanBuilder::from(rel.plan).project(cols)?.build()?;
                let below = self.top().rel.plan.clone();
                let joined = self.join(below, right, JoinType::Left, &out, &rel.link)?;
                self.top().rel.plan = joined;
                Val::Opt(col(&there).is_not_null(), rel.row.into())
            }
            _ => {
                let r = self.stage(c)?;
                self.nested(r)
            }
        })
    }

    /// JSON that may be an option, as text that is NULL for `none`.
    fn json(&mut self, c: &Core) -> R<Expr> {
        Ok(match self.ev(c)? {
            Val::S(s) => s.e,
            Val::Opt(is, v) => match *v {
                Val::S(s) if simple(&is, &s) || yes(&is) => s.e,
                Val::S(s) => when(is, s.e).end()?,
                _ => lit(ScalarValue::Utf8(None)),
            },
            _ => return not_scalar(),
        })
    }

    /// An end of `every`: NULL for `none`, and an error if it couldn't be worked out.
    fn end(&mut self, c: &Core) -> R<(Expr, DataType)> {
        Ok(match self.ev(c)? {
            Val::S(s) => (self.need(&s, lit(true))?, s.dt),
            Val::Opt(is, v) => match *v {
                Val::S(s) => {
                    let e = self.need(&s, is.clone())?;
                    (if simple(&is, &s) || yes(&is) { e } else { when(is, e).end()? }, s.dt)
                }
                _ => (lit(ScalarValue::Null), DataType::Null),
            },
            Val::Never => (lit(ScalarValue::Null), DataType::Null),
            _ => return not_scalar(),
        })
    }

    /// The rows inside a value that isn't stored as rows, as a list in one column: parts of JSON, or steps in time.
    fn list(&mut self, c: &Core) -> R<Option<(Expr, Listed)>> {
        Ok(Some(match c {
            Core::Parts(x, names) => {
                (json::parts(self.json(x)?, *names), if *names { Listed::Entries } else { Listed::Items })
            }
            Core::Every(n, unit, a, b) => {
                let ((a, x), (b, y)) = (self.end(a)?, self.end(b)?);
                let dt = if x == DataType::Null { y } else { x };
                (every::steps(cast(a, dt.clone()), cast(b, dt.clone()), *n, *unit), Listed::Steps(dt))
            }
            _ => return Ok(None),
        }))
    }

    /// Repeats each row of a plan for every element of a list, and adds the element to it.
    fn unfold(&mut self, plan: LogicalPlan, e: Expr, of: &Listed) -> R<(LogicalPlan, Val, Expr)> {
        let (list, place, value) = (self.fresh(), self.fresh(), self.fresh());
        let mut cols: Vec<Expr> = plan.schema().columns().into_iter().map(Expr::Column).collect();
        let all = cols.iter().cloned().chain([e.alias(&list)]);
        let keep = UnnestOptions { null_handling: NullHandling::Drop, ..Default::default() };
        let plan = LogicalPlanBuilder::from(plan)
            .project(all.collect::<Vec<_>>())?
            .unnest_column_with_options(Column::from_name(&list), keep)?;
        let (a, b) = if let Listed::Steps(_) = of { (every::START, every::NEXT) } else { (json::PLACE, json::VALUE) };
        cols.push(sf::get_field(col(&list), a).alias(&place));
        cols.push(sf::get_field(col(&list), b).alias(&value));
        let field = |n: &str, val: Scalar| Field { name: n.into(), val: val.into(), virt: false };
        let part = || field("value", Scalar { tag: Tag::Json, ..Scalar::new(col(&value), DataType::Utf8) });
        let row = match of {
            Listed::Entries => vec![field("name", Scalar::new(col(&place), DataType::Utf8)), part()],
            Listed::Items => vec![field("at", Scalar::new(col(&place), DataType::Int64)), part()],
            Listed::Steps(dt) => {
                let end = |n, c: &str| field(n, Scalar::new(col(c), dt.clone()));
                vec![end("start", &place), end("next", &value)]
            }
        };
        Ok((plan.project(cols)?.build()?, Val::Rec(row), col(&place)))
    }

    fn branch(&mut self, c: Scalar, a: &Val, b: &Val) -> R<Val> {
        if !c.risky {
            return merge(&c.e, a, b);
        }
        // An unknown condition makes the result unknown, not false. An option can't be: whoever asks if it's there has to
        // get an answer, so the query stops here.
        let (Val::S(x), Val::S(y)) = (a, b) else {
            let known = self.need(&c, lit(true))?;
            return merge(&known, a, b);
        };
        let (x, y) = align(x, y, false);
        let null = lit(ScalarValue::try_from(&x.dt)?);
        let e = when(c.e.clone(), x.e.clone()).when(negate(c.e), y.e).otherwise(null)?;
        Ok(Val::S(Scalar { e, risky: true, ..x }))
    }

    fn fields(&mut self, fs: &Fields) -> R<Vec<Field>> {
        let together = self.fold_together(fs)?;
        let out = fs.iter().map(|(n, x)| Ok(Field { name: n.clone(), val: self.ev(x)?, virt: false })).collect();
        together.iter().for_each(|slot| drop(self.done.remove(slot)));
        out
    }

    fn take(&mut self, rel: &mut Rel, n: u64) -> R<()> {
        let order = sort_exprs(rel.order.as_ref().unwrap());
        let b = LogicalPlanBuilder::from(rel.plan.clone());
        rel.plan = if n == 0 {
            // DataFusion 56 panics on a sort that keeps no rows.
            b.filter(lit(false))?.build()?
        } else if rel.link.is_empty() {
            b.sort_with_limit(order, Some(n.try_into().unwrap_or(usize::MAX)))?.build()?
        } else {
            let w = wf::row_number().partition_by(rel.link.clone()).order_by(order).build()?;
            let name = self.fresh();
            b.window(vec![w.alias(&name)])?.filter(col(&name).lt_eq(lit(n)))?.build()?
        };
        Ok(())
    }

    /// Stages that turn a collection into a collection. Nested queries come through here once for each level, so the
    /// longer ones have functions of their own, which keeps this one from taking much of the stack.
    fn stage(&mut self, c: &Core) -> R<(Rel, Vec<Expr>)> {
        match c {
            Core::Where(src, slot, p) => {
                let from = self.coll(src)?;
                self.enter(from, *slot);
                self.filter(p, true)?;
                Ok(self.pop())
            }
            Core::With(src, slot, n, e) => {
                let from = self.coll(src)?;
                self.enter(from, *slot);
                let val = self.ev(e)?;
                let val = self.once(val)?;
                let Val::Rec(fs) = &mut self.top().rel.row else { return not_scalar() };
                fs.push(Field { name: n.clone(), val, virt: false });
                Ok(self.pop())
            }
            Core::Select(src, slot, fs) => {
                let from = self.coll(src)?;
                self.enter(from, *slot);
                let row = Val::Rec(self.fields(fs)?);
                let mut seen = vec![];
                row.visible(&mut seen);
                let rel = &mut self.top().rel;
                rel.row = row;
                // A list keeps equal rows. A set merges them, unless the key shows there are none.
                if rel.order.is_none() && !rel.is_told_apart(&seen) {
                    self.distinct()?;
                }
                Ok(self.pop())
            }
            Core::Distinct(src) => {
                let from = self.coll(src)?;
                self.unlisted(from)
            }
            Core::Group(src, slot, k, n) => self.grouped(src, slot, k, n),
            Core::Flatten(src, slot, e, n, opt) => self.flattened(src, slot, e, n, opt),
            Core::Set(op, a, b) => self.combined(op, a, b),
            Core::Sort(src, slot, keys) => self.sorted(src, slot, keys),
            Core::Take(src, n) => {
                let n = self.constant(n, "take")?;
                let (mut rel, out) = self.coll(src)?;
                self.take(&mut rel, n)?;
                Ok((rel, out))
            }
            Core::Skip(src, n) => {
                let n = self.constant(n, "skip")?;
                let from = self.coll(src)?;
                self.skipped(from, n)
            }
            Core::Number(src, n, shared) => {
                let from = self.coll(src)?;
                self.placed(from, n, *shared)
            }
            Core::Lag(src, n) => {
                let (mut rel, out) = self.coll(src)?;
                let order = sort_exprs(rel.order.as_ref().unwrap());
                let read: Vec<Expr> = rel.row.leaves().into_iter().filter(has_columns).collect();
                let read = dedup(&read);
                // DataFusion works out what several windows in a row have in common below all of them, also when it needs
                // a column that one of them makes. So windows here only read plain columns.
                let mut plain = self.extend(&mut rel.plan, &read)?;
                plain.push(lit(true));
                let mut prev: HashMap<Expr, Expr> = HashMap::new();
                let mut windows = vec![];
                for (e, c) in read.into_iter().chain([lit(true)]).zip(plain) {
                    let name = self.fresh();
                    let w = wf::lag(c, Some(1), None).partition_by(rel.link.clone());
                    windows.push(w.order_by(order.clone()).build()?.alias(&name));
                    prev.insert(e, col(&name));
                }
                rel.plan = LogicalPlanBuilder::from(rel.plan).window(windows)?.build()?;
                let there = prev.remove(&lit(true)).unwrap().is_not_null();
                let before = rel.row.map(&mut |e| prev.get(e).cloned().unwrap_or_else(|| e.clone()));
                let Val::Rec(fs) = &mut rel.row else { return not_scalar() };
                fs.push(Field { name: n.clone(), val: Val::Opt(there, before.into()), virt: false });
                Ok((rel, out))
            }
            Core::Scan(src, slot, acc, n, start, step) => self.carried(src, slot, acc, n, start, step),
            Core::Expand(x) => self.expand(x),
            Core::Parts(..) | Core::Every(..) => {
                let (e, of) = self.list(c)?.unwrap();
                let rel = &self.top().rel;
                let out: Vec<Expr> = rel.link.iter().chain(&rel.ident).cloned().collect();
                let own = Rel {
                    plan: rel.plan.clone(),
                    row: Scalar::new(e, DataType::Utf8).into(),
                    link: out.clone(),
                    ident: vec![],
                    order: None,
                    asked: 0,
                    followed: HashMap::new(),
                    equal: vec![],
                };
                let own = self.copy(&own)?;
                let Val::S(s) = own.row else { return not_scalar() };
                let (plan, row, place) = self.unfold(own.plan, s.e, &of)?;
                Ok((Rel { plan, row, ident: vec![place], ..own }, out))
            }
            _ => {
                let (Val::Nested(n), true) = (self.ev(c)?, true) else { return not_scalar() };
                Ok((self.copy(&n.rel)?, n.out))
            }
        }
    }

    /// Rows that are the same in `k`, as a set in each group.
    fn grouped(&mut self, src: &Core, slot: &Slot, k: &Core, n: &str) -> R<(Rel, Vec<Expr>)> {
        let from = self.coll(src)?;
        self.enter(from, *slot);
        let k = self.ev(k)?;
        let mut cols = vec![];
        let k = self.store(&k, lit(true), &mut cols)?;
        let (mut rel, out) = self.pop();
        let stored = self.extend(&mut rel.plan, &cols)?;
        let names: HashMap<Expr, Expr> = cols.into_iter().zip(stored.iter().cloned()).collect();
        let k = k.map(&mut |e| rename(e, &names));
        // One row per key, which finds its rows again by link and key.
        let mut by = rel.link.clone();
        by.extend(stored);
        rel.order = None;
        let rows_of = rel.plan.clone();
        let groups = self.copy(&Rel { row: k, link: by.clone(), ident: vec![], ..rel.clone() })?;
        let links = groups.link.clone();
        let n_links = rel.link.len();
        rel.link = by;
        let rows = Val::Nested(Nested { rel: Rc::new(rel), out: links.clone() });
        let plan = if links.is_empty() {
            LogicalPlanBuilder::from(groups.plan)
        } else {
            one_of_each(groups.plan, dedup(&links))?
        };
        let fields = vec![
            Field { name: n.to_string(), val: groups.row, virt: false },
            Field { name: "rows".into(), val: rows, virt: false },
        ];
        let (link, ident) = links.split_at(n_links);
        let plan = plan.build()?;
        self.groups.push(Groups { keys: links.clone(), rows: rows_of, node: plan.clone(), totals: None });
        let rel = Rel {
            plan,
            row: Val::Rec(fields),
            link: link.to_vec(),
            ident: ident.to_vec(),
            order: None,
            asked: 0,
            followed: HashMap::new(),
            equal: vec![],
        };
        Ok((rel, out))
    }

    /// Each row with each of the rows it has in `e`.
    fn flattened(&mut self, src: &Core, slot: &Slot, e: &Core, n: &str, opt: &bool) -> R<(Rel, Vec<Expr>)> {
        let from = self.coll(src)?;
        self.enter(from, *slot);
        if *opt {
            let Val::Opt(is, val) = self.ev(e)? else { return not_scalar() };
            let rel = &mut self.top().rel;
            rel.plan = LogicalPlanBuilder::from(rel.plan.clone()).filter(is)?.build()?;
            let Val::Rec(fs) = &mut rel.row else { return not_scalar() };
            fs.push(Field { name: n.to_string(), val: *val, virt: false });
            return Ok(self.pop());
        }
        if let Some((e, of)) = self.list(e)? {
            // No need to look up the row again, as `coll` would.
            let (mut rel, out) = self.pop();
            let (plan, val, place) = self.unfold(rel.plan, e, &of)?;
            rel.plan = plan;
            rel.ident.push(place);
            let Val::Rec(fs) = &mut rel.row else { return not_scalar() };
            fs.push(Field { name: n.to_string(), val, virt: false });
            return Ok((rel, out));
        }
        let (inner, on) = self.coll(e)?;
        let (mut rel, out) = self.pop();
        rel.plan = self.join(rel.plan, inner.plan, JoinType::Inner, &on, &inner.link)?;
        rel.equal.extend(inner.equal);
        rel.equal.extend(inner.link.iter().cloned().zip(on.iter().cloned()));
        for k in inner.ident {
            // A linking column equals the outer value it was matched with.
            let k = inner.link.iter().position(|l| *l == k).map_or(k, |i| on[i].clone());
            if !rel.ident.contains(&k) {
                rel.ident.push(k);
            }
        }
        let Val::Rec(fs) = &mut rel.row else { return not_scalar() };
        fs.push(Field { name: n.to_string(), val: inner.row, virt: false });
        Ok((rel, out))
    }

    /// Rows of two sets, by whether each has them.
    fn combined(&mut self, op: &SetOp, a: &Core, b: &Core) -> R<(Rel, Vec<Expr>)> {
        let mut sides = vec![];
        let (mut a, mut b) = (self.coll(a)?, self.coll(b)?);
        a.0.row.fill(&b.0.row);
        b.0.row.fill(&a.0.row);
        for (rel, out) in [a, b] {
            self.push(rel, out);
            if self.frames.len() > 2 {
                // Both sides have to name the enclosing row the same way.
                self.correlate(&[])?;
            }
            self.distinct()?;
            sides.push(self.pop());
        }
        let (b, _) = sides.pop().unwrap();
        let (mut a, out) = sides.pop().unwrap();
        let columns = |r: &Rel| -> Vec<Expr> {
            let mut cols = vec![];
            r.row.visible_columns(&mut cols);
            r.link.iter().cloned().chain(cols).collect()
        };
        let (l, r) = (columns(&a), columns(&b));
        if l.len() != r.len() || a.row.has_arrays() {
            return unsupported("set operations on rows that hold other sets");
        }
        let how = match op {
            SetOp::Union => {
                let (mut left, mut right) = (vec![], vec![]);
                let mut names = vec![];
                for (x, y) in l.iter().zip(&r) {
                    let n = self.fresh();
                    let dt = common(&x.get_type(a.plan.schema())?, &y.get_type(b.plan.schema())?)?;
                    left.push(cast(x.clone(), dt.clone()).alias(&n));
                    right.push(cast(y.clone(), dt).alias(&n));
                    names.push(col(&n));
                }
                let right = LogicalPlanBuilder::from(b.plan).project(right)?.build()?;
                a.plan = LogicalPlanBuilder::from(a.plan).project(left)?.union_distinct(right)?.build()?;
                // By place: two fields can be one column on the left and still differ on the right.
                a.ident = names.split_off(a.link.len());
                a.link = names;
                let whole = l[a.link.len()..].iter().cloned().zip(a.ident.iter().cloned()).collect();
                a.row = a.row.renamed(&mut a.ident.iter().cloned(), &whole);
                a.row.retype(&a.plan)?;
                return Ok((a, out));
            }
            SetOp::Minus => JoinType::LeftAnti,
            SetOp::Intersect => JoinType::LeftSemi,
        };
        a.plan = self.join(a.plan, b.plan, how, &l, &r)?;
        Ok((a, out))
    }

    /// A set as a list.
    fn sorted(&mut self, src: &Core, slot: &Slot, keys: &[(Core, bool)]) -> R<(Rel, Vec<Expr>)> {
        let from = self.coll(src)?;
        self.enter(from, *slot);
        let mut order: Vec<(Expr, bool)> = vec![];
        for (k, desc) in keys {
            let v = self.ev(k)?;
            self.order_by(&v, lit(true), *desc, &mut order)?;
        }
        let asked = order.iter().filter(|x| has_columns(&x.0)).count();
        // Ties go to the row's plain fields by name, until the key has settled them. Comparing nested
        // sets would mean computing them, so they come last, by way of `ident`.
        let rel = self.top().rel.clone();
        let settled = |o: &[(Expr, bool)]| rel.ident.iter().all(|k| o.iter().any(|x| x.0 == *k));
        if let Val::Rec(fs) = &rel.row {
            let mut fs: Vec<&Field> = fs.iter().filter(|x| !x.virt).collect();
            fs.sort_by(|a, b| a.name.cmp(&b.name));
            for x in fs {
                if settled(&order) {
                    break;
                }
                if matches!(x.val, Val::Nested(_) | Val::Array(_)) {
                    continue;
                }
                self.order_by(&x.val, lit(true), false, &mut order)?;
            }
        }
        for k in &rel.ident {
            if !order.iter().any(|x| x.0 == *k) {
                order.push((k.clone(), false));
            }
        }
        order.retain(|x| has_columns(&x.0));
        if order.is_empty() {
            order.push((lit(1i64), false));
        }
        let (exprs, desc): (Vec<Expr>, Vec<bool>) = order.into_iter().unzip();
        let (mut rel, out) = self.pop();
        let exprs = self.extend(&mut rel.plan, &exprs)?;
        rel.order = Some(exprs.into_iter().zip(desc).collect());
        rel.asked = asked;
        Ok((rel, out))
    }

    /// Rows with a value that is worked out from the row before.
    fn carried(
        &mut self,
        src: &Core,
        slot: &Slot,
        acc: &Slot,
        n: &str,
        start: &Core,
        step: &Core,
    ) -> R<(Rel, Vec<Expr>)> {
        let from = self.coll(src)?;
        self.enter(from, *slot);
        let me = |c: &Core| matches!(c, Core::Var(s) if s == acc);
        let add = match step {
            Core::Bin(Op::Add, a, b) if me(a) && !mentions(b, *acc) => b,
            Core::Bin(Op::Add, a, b) if me(b) && !mentions(a, *acc) => a,
            _ => return unsupported("a `scan` that does more than add to its running value"),
        };
        let (start, s) = (self.scalar(start)?, self.scalar(add)?);
        if !matches!(s.dt, DataType::Int64 | DataType::Decimal128(..)) {
            return unsupported("a `scan` over anything but numbers");
        }
        let (w, first) = (self.wide(&s), to_decimal(&start));
        let mut rel = self.top().rel.clone();
        // Windows only read plain columns, as for `lag`.
        let mut read = vec![w.e.clone()];
        if s.risky {
            read.push(when(s.e.clone().is_null(), lit(1i64)).otherwise(lit(0i64))?);
        }
        let read = self.extend(&mut rel.plan, &read)?;
        let order = sort_exprs(rel.order.as_ref().unwrap());
        let running = |e: Expr| -> R<Expr> {
            let frame = WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::CurrentRow,
            );
            let sum = expr::WindowFunction::new(datafusion::functions_aggregate::sum::sum_udaf(), vec![e]);
            let e = Expr::from(sum).partition_by(rel.link.clone()).order_by(order.clone());
            Ok(e.window_frame(frame).build()?)
        };
        let (total, lost) = (self.fresh(), self.fresh());
        let mut windows = vec![running(read[0].clone())?.alias(&total)];
        if let Some(e) = read.get(1) {
            windows.push(running(e.clone())?.alias(&lost));
        }
        let plan = LogicalPlanBuilder::from(rel.plan).window(windows)?.build()?;
        // Both parts have room to spare, so only the last step can overflow.
        let (_, s1) = digits(&first.dt).unwrap();
        let s2 = digits(&to_decimal(&s).dt).unwrap().1;
        let big = DataType::Decimal256(76, s1.max(s2));
        let sum = cast(col(&total), big.clone()) + cast(first.e, big);
        let dt = if start.dt == DataType::Int64 && s.dt == DataType::Int64 {
            DataType::Int64
        } else {
            DataType::Decimal128(38, s1.max(s2))
        };
        let mut e = try_cast(sum, dt.clone());
        if s.risky {
            e = when(col(&lost).eq(lit(0i64)), e).end()?;
        }
        let val = Scalar { e, dt, tag: s.tag, risky: true }.into();
        let top = self.top();
        top.rel.plan = plan;
        let Val::Rec(fs) = &mut top.rel.row else { return not_scalar() };
        fs.push(Field { name: n.to_string(), val, virt: false });
        Ok(self.pop())
    }

    /// Appends sort keys for a value.
    fn order_by(&mut self, v: &Val, guard: Expr, desc: bool, out: &mut Vec<(Expr, bool)>) -> R<()> {
        let mut add = |e: Expr| {
            if !out.iter().any(|x| x.0 == e) {
                out.push((e, desc));
            }
        };
        match v {
            // No query can ask for this, and as a tie-breaker it would only cost time.
            Val::S(s) if s.dt == vector::arrow() => {}
            Val::S(s) => {
                let e = self.need(s, guard.clone())?;
                add(if yes(&guard) { e } else { choose(&guard, e, lit(ScalarValue::try_from(&s.dt)?)) });
            }
            Val::Opt(is, x) => match &**x {
                Val::S(s) if s.dt == vector::arrow() => {}
                Val::S(s) if simple(is, s) && yes(&guard) => add(s.e.clone()),
                Val::Never => {}
                x => {
                    let g = and(guard, is.clone());
                    add(g.clone());
                    self.order_by(x, g, desc, out)?;
                }
            },
            Val::Rec(fs) => {
                let mut fs: Vec<&Field> = fs.iter().filter(|x| !x.virt).collect();
                fs.sort_by(|a, b| a.name.cmp(&b.name));
                for x in fs {
                    self.order_by(&x.val, guard.clone(), desc, out)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn expand(&mut self, x: &Expand) -> R<(Rel, Vec<Expr>)> {
        let limit = x.limit.as_ref().map(|l| self.constant(l, "to")).transpose()?;
        let (start, out) = self.coll(&x.start)?;
        // The links between all stored rows, whichever of them turn out to be reached.
        let checks = self.checks;
        let all = self.scan(&x.table)?;
        self.enter((all, vec![]), x.row);
        let (to, on) = self.coll(&x.step)?;
        let (from, _) = self.pop();
        if !from.link.is_empty() {
            return unsupported("an `expand` step that mentions an outer row");
        }
        if self.checks != checks {
            return unsupported("an `expand` step with arithmetic that can overflow");
        }
        let key = from.ident.len();
        let mut pairs: Vec<Expr> = vec![];
        let links = if on == from.ident {
            pairs.extend(to.link.iter().cloned());
            to.plan
        } else {
            pairs.extend(from.ident.iter().cloned());
            self.join(from.plan, to.plan, JoinType::Inner, &on, &to.link)?
        };
        pairs.extend(to.ident.iter().cloned());
        let project = |me: &mut Self, plan: LogicalPlan, cols: Vec<Expr>| -> R<LogicalPlan> {
            let cols: Vec<Expr> = cols.into_iter().map(|c| c.alias(me.fresh())).collect();
            Ok(LogicalPlanBuilder::from(plan).project(cols)?.build()?)
        };
        let links = project(self, links, pairs)?;
        let mut cols = start.link.clone();
        cols.extend(start.ident.iter().cloned());
        let first = project(self, start.plan, cols)?;
        let names: Vec<String> = (0..start.link.len() + key + 1).map(|_| self.fresh()).collect();
        let reached = ExpandNode::plan(first, links, key, limit, &names)?;
        let cols: Vec<Expr> = names.iter().map(|n| col(n)).collect();
        let (link, rest) = cols.split_at(start.link.len());
        let mut rel = self.scan(&x.table)?;
        rel.plan = self.join(reached, rel.plan, JoinType::Inner, &rest[..key], &rel.ident.clone())?;
        rel.link = link.to_vec();
        if let Some(d) = &x.depth {
            let Val::Rec(fs) = &mut rel.row else { unreachable!() };
            fs.push(Field {
                name: d.clone(),
                val: Scalar::new(rest[key].clone(), DataType::Int64).into(),
                virt: false,
            });
        }
        Ok((rel, out))
    }
}

fn dedup(v: &[Expr]) -> Vec<Expr> {
    let mut out: Vec<Expr> = vec![];
    for e in v {
        if !out.contains(e) {
            out.push(e.clone());
        }
    }
    out
}

fn as_column_of(is: &Expr) -> Expr {
    if let Expr::IsNotNull(e) = is { (**e).clone() } else { unreachable!() }
}

/// One type for a column that two sets share.
fn common(a: &DataType, b: &DataType) -> R<DataType> {
    if a == b {
        return Ok(a.clone());
    }
    let zero = |t: &DataType| Scalar::new(lit(0i64), t.clone());
    let (x, _) = align(&zero(a), &zero(b), false);
    Ok(x.dt)
}

/// Whether an expression has a query of its own inside.
fn nests(c: &Core) -> bool {
    // Finding one in a text by mistake does no harm.
    let text = format!("{c:?}");
    text.contains("Fold(") || text.contains("First(")
}

fn mentions(c: &Core, slot: Slot) -> bool {
    // Debug text names every slot, and this only decides whether a rare shape is supported.
    format!("{c:?}").contains(&format!("Var({slot})"))
}

impl Scalar {
    /// Text functions disagree about which string encoding they return, so settle on one.
    fn cast_to_text(self) -> Scalar {
        Scalar { e: cast(self.e, DataType::Utf8), dt: DataType::Utf8, ..self }
    }
}

impl Val {
    /// The columns of a row that `store` produced, in its order.
    fn visible_columns(&self, out: &mut Vec<Expr>) {
        match self {
            Val::S(s) => out.push(s.e.clone()),
            Val::Array(e) => out.push(e.clone()),
            Val::Opt(is, v) => {
                if !matches!(&**v, Val::S(s) if simple(is, s)) {
                    out.push(is.clone());
                }
                v.visible_columns(out);
            }
            Val::Rec(fs) => fs.iter().filter(|x| !x.virt).for_each(|x| x.val.visible_columns(out)),
            _ => {}
        }
    }
    /// The same row with new columns, in the order of `visible_columns`. The others are found in `all`.
    fn renamed(&self, names: &mut impl Iterator<Item = Expr>, all: &HashMap<Expr, Expr>) -> Val {
        let mut next = || names.next().expect("a name for each column");
        match self {
            Val::S(s) => Val::S(s.with(next())),
            Val::Array(_) => Val::Array(next()),
            Val::Opt(is, v) => match &**v {
                Val::S(s) if simple(is, s) => Val::nullable(s.with(next())),
                v => Val::Opt(next(), v.renamed(names, all).into()),
            },
            Val::Rec(fs) => {
                let field = |x: &Field| {
                    let val = if x.virt { x.val.map(&mut |e| rename(e, all)) } else { x.val.renamed(names, all) };
                    Field { val, ..x.clone() }
                };
                Val::Rec(fs.iter().map(field).collect())
            }
            v => v.map(&mut |e| rename(e, all)),
        }
    }
    fn has_arrays(&self) -> bool {
        match self {
            Val::Array(_) => true,
            Val::Opt(_, v) => v.has_arrays(),
            Val::Rec(fs) => fs.iter().any(|x| !x.virt && x.val.has_arrays()),
            _ => false,
        }
    }
    /// Takes the types of its columns from the plan.
    fn retype(&mut self, plan: &LogicalPlan) -> R<()> {
        match self {
            Val::S(s) => s.dt = s.e.get_type(plan.schema())?,
            Val::Opt(_, v) => v.retype(plan)?,
            Val::Rec(fs) => {
                for x in fs {
                    x.val.retype(plan)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}
