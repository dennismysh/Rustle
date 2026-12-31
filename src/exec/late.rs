//! Dropping rows right after they are read.
//!
//! The Parquet reader can drop rows itself, before it reads the columns that the filter doesn't need. That pays off
//! when it gets to skip a lot, as it does when looking for a few rows of a wide table. Otherwise it only adds work,
//! because the reader looks at one part of the filter at a time and keeps track of which rows are left in between. So
//! this moves filters out of the reader, unless they look like they drop nearly everything.
use super::functions::MathFn;
use super::group::{Phys, Plan, column, down, uses, with_children};
use super::keys::IsWanted;
use super::odds::Facts;
use super::share::learns;
use super::total::is_total;
use datafusion::arrow::datatypes::{DECIMAL64_MAX_PRECISION, DataType, Field, Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, ScalarValue, Statistics};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::TaskContext;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::basic::Type;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal, lit};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::execution_plan::ReplaceChildrenOptions;
use datafusion::physical_plan::filter::FilterExecBuilder;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use std::fmt;
use std::sync::Arc;

pub struct FilterLate {
    pub files: Arc<FileMetadataCache>,
}

impl fmt::Debug for FilterLate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("FilterLate")
    }
}

impl PhysicalOptimizerRule for FilterLate {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        self.rewrite(plan)
    }
    fn name(&self) -> &str {
        "filter_late"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

impl FilterLate {
    fn rewrite(&self, plan: Plan) -> Result<Plan> {
        let children = plan.children().into_iter().cloned().map(|c| self.rewrite(c)).collect::<Result<Vec<_>>>()?;
        if !children.is_empty() {
            return fed_narrow(with_children(plan, children)?);
        }
        Ok(self.late(&plan)?.unwrap_or(plan))
    }

    fn late(&self, plan: &Plan) -> Result<Option<Plan>> {
        let Some(s) = down::<DataSourceExec>(plan) else { return Ok(None) };
        let any: &dyn std::any::Any = s.data_source().as_ref();
        let Some(c) = any.downcast_ref::<FileScanConfig>() else { return Ok(None) };
        let any: &dyn std::any::Any = c.file_source().as_ref();
        let Some(old) = any.downcast_ref::<ParquetSource>() else { return Ok(None) };
        // A limit counts the rows that pass the filter.
        let (Some(test), Some(cols), None) = (old.filter(), old.projection().cloned(), c.limit) else {
            return Ok(None);
        };
        if learns(&test) {
            return Ok(None);
        }
        let Some(known) = self.known(&c.file_groups) else { return Ok(None) };
        let facts = Facts::new(old.table_schema().table_schema(), &c.statistics(), &known);
        let first = LookFirst { facts, test: test.clone(), out: cols.iter().map(|c| c.expr.clone()).collect() };
        // Which keys are wanted turns out later.
        let waits = test.exists(|e| Ok(e.is::<IsWanted>()))?;
        if !waits && first.yes() {
            return Ok(None);
        }
        // What is computed from the columns is computed later, for the rows that are left.
        let mut names: Vec<(usize, String)> = vec![];
        let mut place = |i: usize, name: &str| {
            names.iter().position(|n| n.0 == i).unwrap_or_else(|| {
                names.push((i, name.to_string()));
                names.len() - 1
            })
        };
        let table = old.table_schema();
        let was = table.table_schema();
        let mut schema = table.table_schema().clone();
        let mut files = c.file_groups.clone();
        let whole = table.table_partition_cols().is_empty() && table.virtual_columns().is_empty();
        if whole && let Some((s, f)) = narrow(&schema, &files, &known) {
            (schema, files) = (s, f);
        }
        let same = Arc::ptr_eq(&schema, table.table_schema());
        let table = if same { table.clone() } else { TableSchema::from(schema.clone()) };
        let test = widened(test, was, &schema)?;
        // The scan keeps the filter to skip what can't have any rows that pass, going by the smallest and largest values.
        let skip = test.clone();
        let mut moved = |e: Phys| {
            let to = |e: Phys| {
                let Some(i) = column(&e) else { return Ok(Transformed::no(e)) };
                let name = schema.field(i).name();
                Ok(Transformed::yes(Arc::new(Column::new(name, place(i, name))) as Phys))
            };
            Ok::<Phys, DataFusionError>(e.transform(to)?.data)
        };
        let mut out = vec![];
        for c in cols.iter() {
            out.push(ProjectionExpr::new(moved(widened(c.expr.clone(), was, &schema)?)?, c.alias.clone()));
        }
        let needed = out.iter().flat_map(|c| collect_columns(&c.expr)).map(|c| c.index() + 1).max().unwrap_or(0);
        let test = moved(test)?;
        let cols: Vec<_> =
            names.iter().map(|(i, n)| ProjectionExpr::new(Arc::new(Column::new(n, *i)) as Phys, n.clone())).collect();
        let mut options = old.table_parquet_options().clone();
        options.global.pushdown_filters = false;
        let mut new = ParquetSource::new(table).with_table_parquet_options(options).with_predicate(skip);
        if let Some(f) = old.parquet_file_reader_factory() {
            new = new.with_parquet_file_reader_factory(f.clone());
        }
        let all = cols.len();
        let Some(new) = new.try_pushdown_projection(&ProjectionExprs::new(cols))? else { return Ok(None) };
        let mut scan = FileScanConfigBuilder::from(c.clone()).with_source(new);
        if !same {
            // What is known about the values is about wide numbers.
            scan = scan.with_file_groups(files).with_statistics(Statistics::new_unknown(&schema));
        }
        let rows = DataSourceExec::from_data_source(scan.build());
        let kept = (all > needed).then(|| (0..needed).collect());
        let f = FilterExecBuilder::new(test, rows).apply_projection(kept)?.with_batch_size(super::BATCH).build()?;
        let late: Plan = Arc::new(ProjectionExec::try_new(out, Arc::new(f))?);
        Ok(Some(if waits { Arc::new(PickExec { late, early: plan.clone(), first: Arc::new(first) }) } else { late }))
    }

    /// What the files say about themselves.
    fn known(&self, groups: &[FileGroup]) -> Option<Vec<Arc<ParquetMetaData>>> {
        let one = |f: &PartitionedFile| {
            let entry = self.files.get(&f.object_meta.location).filter(|_| f.arrow_schema.is_none())?;
            Some(entry.file_metadata.as_any().downcast_ref::<CachedParquetMetaData>()?.parquet_metadata().clone())
        };
        groups.iter().flat_map(|g| g.iter()).map(one).collect()
    }
}

/// Files keep most decimals in 64 bits, and widening them takes longer than reading them. This gives the table and
/// the files with such columns as they are stored, so that only the rows that pass have to be widened.
fn narrow(
    table: &SchemaRef,
    groups: &[FileGroup],
    known: &[Arc<ParquetMetaData>],
) -> Option<(SchemaRef, Vec<FileGroup>)> {
    let small = |f: &Field| {
        let DataType::Decimal128(p, s) = f.data_type() else { return None };
        let stored = known.iter().all(|m| {
            let cols = m.file_metadata().schema_descr().columns();
            cols.iter().find(|c| c.path().parts() == [f.name().as_str()]).is_some_and(|c| {
                matches!(c.physical_type(), Type::INT32 | Type::INT64)
                    && (c.type_precision(), c.type_scale()) == (*p as i32, *s as i32)
            })
        });
        (stored && *p <= DECIMAL64_MAX_PRECISION).then_some(DataType::Decimal64(*p, *s))
    };
    let new: Vec<_> = table.fields().iter().map(|f| small(f)).collect();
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
    let mut file = |f: &PartitionedFile| {
        let m = known.next()?.file_metadata();
        let schema = parquet_to_arrow_schema(m.schema_descr(), m.key_value_metadata()).ok()?;
        let mut f = f.clone().with_arrow_schema(retyped(&schema));
        f.statistics = None;
        Some(f)
    };
    let groups = groups.iter().map(|g| Some(FileGroup::new(g.iter().map(&mut file).collect::<Option<_>>()?)));
    let groups = groups.collect::<Option<_>>()?;
    Some((retyped(table), groups))
}
/// Whether the reader should look for the rows first, which can depend on keys that aren't known yet.
#[derive(Debug)]
struct LookFirst {
    facts: Facts,
    test: Phys,
    out: Vec<Phys>,
}

impl LookFirst {
    fn yes(&self) -> bool {
        self.facts.look_first(&self.test, self.out.iter())
    }
}

/// Two ways to read the same rows, one of which is picked when it's time to read them.
#[derive(Debug)]
struct PickExec {
    late: Plan,
    early: Plan,
    first: Arc<LookFirst>,
}

impl DisplayAs for PickExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("PickExec")
    }
}

impl ExecutionPlan for PickExec {
    fn name(&self) -> &str {
        "PickExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.late.properties()
    }
    fn children(&self) -> Vec<&Plan> {
        vec![&self.late, &self.early]
    }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Phys) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(self: Arc<Self>, c: Vec<Plan>, _: ReplaceChildrenOptions) -> Result<Plan> {
        Ok(Arc::new(PickExec { late: c[0].clone(), early: c[1].clone(), first: self.first.clone() }))
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Plan>) -> Result<Plan> {
        Ok(Arc::new(PickExec { late: c[0].clone(), early: c[1].clone(), first: self.first.clone() }))
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if self.first.yes() { &self.early } else { &self.late }.execute(partition, ctx)
    }
}

/// Totals take narrow numbers too, so those that go nowhere else are never widened.
fn fed_narrow(plan: Plan) -> Result<Plan> {
    let Some(a) = down::<AggregateExec>(&plan) else { return Ok(plan) };
    let Some(p) = down::<ProjectionExec>(a.input()) else { return Ok(plan) };
    if !matches!(a.mode(), AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned) {
        return Ok(plan);
    }
    let keys = a.group_expr().expr().iter().map(|e| &e.0).chain(a.filter_expr().iter().flatten());
    let others: Vec<&Phys> = keys.collect();
    let only_added = |i: usize| {
        a.aggr_expr().iter().all(|t| {
            let total = is_total(t.fun());
            t.expressions().iter().all(|e| total && column(e) == Some(i) || only_math(e, i))
        }) && !others.iter().any(|e| uses(e, i))
    };
    let mut exprs = p.expr().to_vec();
    let mut any = false;
    for (i, e) in exprs.iter_mut().enumerate() {
        let Some(cast) = e.expr.downcast_ref::<CastExpr>() else { continue };
        let from = cast.expr().data_type(&p.input().schema())?;
        if let (DataType::Decimal64(p, s), DataType::Decimal128(q, t)) = (from, cast.cast_type())
            && (p, s) == (*q, *t)
            && only_added(i)
        {
            e.expr = cast.expr().clone();
            any = true;
        }
    }
    if !any {
        return Ok(plan);
    }
    let rows = ProjectionExec::try_new(exprs, p.input().clone())?;
    with_children(plan, vec![Arc::new(rows)])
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
fn widened(e: Phys, old: &Schema, new: &Schema) -> Result<Phys> {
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
