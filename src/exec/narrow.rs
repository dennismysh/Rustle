//! Keeping decimals narrow for as long as nothing needs them wide.
//!
//! Files mostly store decimals in 64 bits, and queries count on 128. Widening them right after reading takes longer
//! than reading them, and from then on every step copies twice as much. Joins and the like only pass them on, so this
//! moves the widening above those, where fewer rows are left, or away when totals are all that is wanted.
use super::functions::MathFn;
use super::group::{GroupExec, Outer, Phys, Plan, Round, column, down, uses, with_children};
use super::late::PickExec;
use super::total::is_total;
use datafusion::arrow::datatypes::{DECIMAL64_MAX_PRECISION, DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinSide, Result, ScalarValue};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::basic::Type;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal, lit};
use datafusion::physical_plan::Partitioning;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use std::collections::HashSet;
use std::sync::Arc;

/// Moves the widening of columns from right below a step to above it, if the step only passes them on.
pub fn lifted(plan: Plan) -> Result<Plan> {
    let bare = |p: &Plan| Ok::<_, datafusion::error::DataFusionError>(bare(p)?.unwrap_or_else(|| p.clone()));
    let was = plan.schema();
    if let Some(p) = down::<ProjectionExec>(&plan) {
        let from = bare(p.input())?;
        if Arc::ptr_eq(&from, p.input()) {
            return Ok(plan);
        }
        let (old, new) = (p.input().schema(), from.schema());
        let one = |e: &ProjectionExpr| {
            Ok(ProjectionExpr { expr: widened(e.expr.clone(), &old, &new)?, alias: e.alias.clone() })
        };
        let exprs = p.expr().iter().map(one).collect::<Result<Vec<_>>>()?;
        return Ok(Arc::new(ProjectionExec::try_new(exprs, from)?));
    }
    if let Some(g) = down::<GroupExec>(&plan) {
        if g.what.round != Round::Second
            && let Some(rows) = added_narrow(&g.rows, &g.what.aggs, &[&g.what.key])?
        {
            return lifted(Arc::new(g.with(g.outer.clone(), rows, g.full.clone())?));
        }
        let Some(o) = &g.outer else { return Ok(plan) };
        let from = bare(&o.plan)?;
        let changed = changed(&o.plan, &from);
        if changed.is_empty() || changed.iter().any(|i| uses(&o.key, *i)) {
            return Ok(plan);
        }
        let mut fields: Vec<_> = g.full.fields().iter().cloned().collect();
        changed.iter().for_each(|i| fields[*i] = from.schema().fields()[*i].clone());
        let full = Arc::new(Schema::new_with_metadata(fields, g.full.metadata().clone()));
        return retyped(Arc::new(g.with(Some(Outer { plan: from, ..o.clone() }), g.rows.clone(), full)?), &was);
    }
    if let Some(j) = down::<HashJoinExec>(&plan) {
        let mut sides = vec![];
        for (side, p) in [(JoinSide::Left, j.left()), (JoinSide::Right, j.right())] {
            let from = bare(p)?;
            let key = |i: usize| j.on().iter().any(|(l, r)| uses(if side == JoinSide::Left { l } else { r }, i));
            let tested = |i: usize| {
                j.filter().is_some_and(|f| f.column_indices().iter().any(|c| c.side == side && c.index == i))
            };
            sides.push(if changed(p, &from).into_iter().any(|i| key(i) || tested(i)) { p.clone() } else { from });
        }
        if Arc::ptr_eq(&sides[0], j.left()) && Arc::ptr_eq(&sides[1], j.right()) {
            return Ok(plan);
        }
        return retyped(with_children(plan, sides)?, &was);
    }
    if let Some(p) = down::<PickExec>(&plan) {
        let late = bare(&p.late)?;
        let changed = changed(&p.late, &late);
        if changed.is_empty() {
            return Ok(plan);
        }
        // The other way has them wide already, but it's for few rows.
        let early = retyped(p.early.clone(), &late.schema())?;
        return retyped(with_children(plan, vec![late, early])?, &was);
    }
    if let Some(f) = down::<FilterExec>(&plan) {
        let from = bare(f.input())?;
        if Arc::ptr_eq(&from, f.input()) {
            return Ok(plan);
        }
        let test = widened(f.predicate().clone(), &f.input().schema(), &from.schema())?;
        let kept = f.projection().as_ref().map(|p| p.to_vec());
        let f = FilterExecBuilder::new(test, from).apply_projection(kept)?.with_batch_size(super::BATCH).build()?;
        return retyped(Arc::new(f), &was);
    }
    let keys = match down::<RepartitionExec>(&plan).map(|r| r.partitioning()) {
        Some(Partitioning::Hash(keys, _)) => keys.clone(),
        Some(Partitioning::RoundRobinBatch(_)) => vec![],
        None if down::<CoalescePartitionsExec>(&plan).is_some() => vec![],
        _ => return fed_narrow(plan),
    };
    let below = plan.children()[0].clone();
    let from = bare(&below)?;
    let changed = changed(&below, &from);
    if changed.is_empty() || changed.iter().any(|i| keys.iter().any(|k| uses(k, *i))) {
        return Ok(plan);
    }
    retyped(with_children(plan, vec![from])?, &was)
}

/// The same rows without the widening that is done last, if there is any.
fn bare(p: &Plan) -> Result<Option<Plan>> {
    let Some(p) = down::<ProjectionExec>(p) else { return Ok(None) };
    let mut exprs = p.expr().to_vec();
    let mut any = false;
    for e in &mut exprs {
        if let Some(cast) = e.expr.downcast_ref::<CastExpr>()
            && is_wider(&cast.expr().data_type(&p.input().schema())?, cast.cast_type())
        {
            e.expr = cast.expr().clone();
            any = true;
        }
    }
    Ok(if any { Some(Arc::new(ProjectionExec::try_new(exprs, p.input().clone())?)) } else { None })
}

fn is_wider(from: &DataType, to: &DataType) -> bool {
    matches!((from, to), (DataType::Decimal64(p, s), DataType::Decimal128(q, t)) if (p, s) == (q, t))
}

/// The columns that have another type now.
fn changed(old: &Plan, new: &Plan) -> Vec<usize> {
    let (old, new) = (old.schema(), new.schema());
    (0..old.fields().len()).filter(|i| old.field(*i).data_type() != new.field(*i).data_type()).collect()
}

/// The same rows with columns of these types.
fn retyped(p: Plan, to: &SchemaRef) -> Result<Plan> {
    let from = p.schema();
    let one = |i: usize| {
        let e = Arc::new(Column::new(from.field(i).name(), i)) as Phys;
        let t = to.field(i).data_type();
        let same = from.field(i).data_type() == t;
        let expr = if same { e } else { Arc::new(CastExpr::new(e, t.clone(), None)) as Phys };
        ProjectionExpr { expr, alias: to.field(i).name().clone() }
    };
    Ok(Arc::new(ProjectionExec::try_new((0..from.fields().len()).map(one).collect::<Vec<_>>(), p)?))
}

/// Files keep most decimals in 64 bits, and widening them takes longer than reading them. This gives the table and
/// the files with such columns as they are stored, so that only the rows that pass have to be widened. The same goes for
/// texts that the table wants as codes.
pub fn narrow(
    table: &SchemaRef,
    groups: &[FileGroup],
    known: &[Arc<ParquetMetaData>],
    needed: &HashSet<usize>,
) -> Option<(SchemaRef, Vec<FileGroup>)> {
    let small = |f: &Field| {
        // The scan only sees by itself that a file has codes if the file doesn't name another type.
        if matches!(f.data_type(), DataType::Dictionary(..)) {
            return Some(f.data_type().clone());
        }
        let DataType::Decimal128(p, s) = f.data_type() else { return None };
        let mut last = None;
        let stored = known.iter().all(|m| {
            // Parts of the same file say the same.
            if last.replace(Arc::as_ptr(m)) == Some(Arc::as_ptr(m)) {
                return true;
            }
            let cols = m.file_metadata().schema_descr().columns();
            cols.iter().find(|c| c.path().parts() == [f.name().as_str()]).is_some_and(|c| {
                matches!(c.physical_type(), Type::INT32 | Type::INT64)
                    && (c.type_precision(), c.type_scale()) == (*p as i32, *s as i32)
            })
        });
        (stored && *p <= DECIMAL64_MAX_PRECISION).then_some(DataType::Decimal64(*p, *s))
    };
    let fields = table.fields().iter().enumerate();
    let new: Vec<_> = fields.map(|(i, f)| if needed.contains(&i) { small(f) } else { None }).collect();
    if new.iter().all(Option::is_none) {
        return None;
    }
    let retyped = |s: &Schema| {
        let one = |f: &Arc<Field>| match table.index_of(f.name()).ok().and_then(|i| new[i].clone()) {
            Some(t) => Arc::new(f.as_ref().clone().with_data_type(t)),
            None => f.clone(),
        };
        Arc::new(Schema::new_with_metadata(s.fields().iter().map(one).collect::<Vec<_>>(), s.metadata().clone()))
    };
    let mut known = known.iter();
    let mut last: Option<(&Arc<ParquetMetaData>, SchemaRef)> = None;
    let mut file = |f: &PartitionedFile| {
        let m = known.next()?;
        let schema = match last.take().filter(|(l, _)| Arc::ptr_eq(l, m)) {
            Some((_, schema)) => schema,
            None => {
                let m = m.file_metadata();
                retyped(&parquet_to_arrow_schema(m.schema_descr(), m.key_value_metadata()).ok()?)
            }
        };
        last = Some((m, schema.clone()));
        let mut f = f.clone().with_arrow_schema(schema);
        f.statistics = None;
        Some(f)
    };
    let groups = groups.iter().map(|g| Some(FileGroup::new(g.iter().map(&mut file).collect::<Option<_>>()?)));
    let groups = groups.collect::<Option<_>>()?;
    Some((retyped(table), groups))
}
/// Totals take narrow numbers too, so those that go nowhere else are never widened.
fn fed_narrow(plan: Plan) -> Result<Plan> {
    let Some(a) = down::<AggregateExec>(&plan) else { return Ok(plan) };
    if !matches!(a.mode(), AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned) {
        return Ok(plan);
    }
    let keys = a.group_expr().expr().iter().map(|e| &e.0).chain(a.filter_expr().iter().flatten());
    match added_narrow(a.input(), a.aggr_expr(), &keys.collect::<Vec<_>>())? {
        Some(rows) => with_children(plan, vec![rows]),
        None => Ok(plan),
    }
}

/// Rows for some totals, without the widening of columns that are only added up. `others` are read for something else.
fn added_narrow(rows: &Plan, totals: &[Arc<AggregateFunctionExpr>], others: &[&Phys]) -> Result<Option<Plan>> {
    let Some(p) = down::<ProjectionExec>(rows) else { return Ok(None) };
    let only_added = |i: usize| {
        totals.iter().all(|t| {
            let total = is_total(t.fun());
            t.expressions().iter().all(|e| total && column(e) == Some(i) || only_math(e, i))
        }) && !others.iter().any(|e| uses(e, i))
    };
    let mut exprs = p.expr().to_vec();
    let mut any = false;
    for (i, e) in exprs.iter_mut().enumerate() {
        let Some(cast) = e.expr.downcast_ref::<CastExpr>() else { continue };
        if is_wider(&cast.expr().data_type(&p.input().schema())?, cast.cast_type()) && only_added(i) {
            e.expr = cast.expr().clone();
            any = true;
        }
    }
    Ok(if any { Some(Arc::new(ProjectionExec::try_new(exprs, p.input().clone())?)) } else { None })
}

/// Whether an expression uses column `i` for nothing but arithmetic, if at all.
fn only_math(e: &Phys, i: usize) -> bool {
    let math = is_math(e);
    column(e) != Some(i) && e.children().into_iter().all(|c| math && column(c) == Some(i) || only_math(c, i))
}

fn is_math(e: &Phys) -> bool {
    ScalarFunctionExpr::try_downcast_func::<MathFn>(e.as_ref()).is_some()
}

/// The same expression over a table that has some of its decimals narrow now. Comparing with a number needs no widening.
pub fn widened(e: Phys, old: &Schema, new: &Schema) -> Result<Phys> {
    let narrow = |e: &Phys| match (old.field(column(e)?).data_type(), new.field(column(e)?).data_type()) {
        (DataType::Decimal128(..), DataType::Decimal64(p, s)) => Some((*p, *s)),
        _ => None,
    };
    let number = |e: &Phys, (p, s): (u8, i8)| {
        let ScalarValue::Decimal128(Some(n), _, t) = e.downcast_ref::<Literal>()?.value() else { return None };
        let fits = *t == s && n.unsigned_abs() < 10u128.pow(p as u32);
        fits.then(|| lit(ScalarValue::Decimal64(Some(*n as i64), p, s)))
    };
    let to = |e: Phys| {
        if let Some((p, s)) = narrow(&e) {
            let wide = CastExpr::new(e, DataType::Decimal128(p, s), None);
            return Ok(Transformed::new(Arc::new(wide) as Phys, true, TreeNodeRecursion::Jump));
        }
        // Arithmetic takes both kinds and gives the same.
        if is_math(&e) {
            let one = |x: &Phys| if narrow(x).is_some() { Ok(x.clone()) } else { widened(x.clone(), old, new) };
            let inputs = e.children().into_iter().map(one).collect::<Result<Vec<_>>>()?;
            return Ok(Transformed::new(e.with_new_children(inputs)?, true, TreeNodeRecursion::Jump));
        }
        if let Some(b) = e.downcast_ref::<BinaryExpr>()
            && b.op().supports_propagation()
        {
            let (l, r) = (b.left(), b.right());
            let pair = match (narrow(l), narrow(r)) {
                (Some(t), None) => number(r, t).map(|r| (l.clone(), r)),
                (None, Some(t)) => number(l, t).map(|l| (l, r.clone())),
                _ => None,
            };
            if let Some((l, r)) = pair {
                return Ok(Transformed::new(Arc::new(BinaryExpr::new(l, *b.op(), r)), true, TreeNodeRecursion::Jump));
            }
        }
        Ok(Transformed::no(e))
    };
    Ok(e.transform_down(to)?.data)
}
