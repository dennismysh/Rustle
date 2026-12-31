//! Dropping rows right after they are read.
//!
//! The Parquet reader can drop rows itself, before it reads the columns that the filter doesn't need. That pays off
//! when it gets to skip a lot, as it does when looking for a few rows of a wide table. Otherwise it only adds work,
//! because the reader looks at one part of the filter at a time and keeps track of which rows are left in between. So
//! this moves filters out of the reader, unless they look like they drop nearly everything.
use super::codes::{is_coded, retyped};
use super::group::{Phys, Plan, column, down, with_children};
use super::keys::IsWanted;
use super::narrow::{lifted, narrow, widened};
use super::odds::{Facts, known, needed};
use super::once::{Once, only_column};
use super::share::{best_asked, learns, share};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::datasource::physical_plan::{FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::TaskContext;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::logical_expr::Operator;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{conjunction, split_conjunction};
use datafusion::physical_expr_common::physical_expr::snapshot_physical_expr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::ReplaceChildrenOptions;
use datafusion::physical_plan::filter::FilterExecBuilder;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::TryStreamExt;
use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, OnceLock};

pub struct FilterLate {
    pub files: Arc<FileMetadataCache>,
    /// Bytes in the smallest part to cut a file into.
    pub least: u64,
    /// Use codes wherever a file has any.
    pub eager: bool,
}

impl fmt::Debug for FilterLate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("FilterLate")
    }
}

impl PhysicalOptimizerRule for FilterLate {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        self.rewrite(plan, false)
    }
    fn name(&self) -> &str {
        "filter_late"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

impl FilterLate {
    /// `best` says that a step above looks for the best few rows.
    fn rewrite(&self, plan: Plan, best: bool) -> Result<Plan> {
        let below = plan.children().into_iter().cloned().zip(best_asked(&plan, best));
        let children = below.map(|(c, best)| self.rewrite(c, best)).collect::<Result<Vec<_>>>()?;
        if !children.is_empty() {
            return lifted(with_children(plan, children)?);
        }
        // Steps are made anew from here up, so it's best to do that once for both.
        let plan = down::<DataSourceExec>(&plan).and_then(|s| share(s, best, self.least)).unwrap_or(plan);
        self.late(&plan, best)?.map_or(Ok(plan), lifted)
    }

    /// Columns of texts that are tested, each by itself, and that files have codes for.
    fn coded(
        &self,
        test: &Phys,
        out: &ProjectionExprs,
        table: &Schema,
        files: &[Arc<ParquetMetaData>],
    ) -> HashSet<usize> {
        let tests = split_conjunction(test);
        let mut texts: HashSet<usize> = tests.iter().filter_map(|t| only_column(t)).collect();
        texts.retain(|i| table.field(*i).data_type().is_string());
        for i in needed(tests.into_iter().filter(|t| only_column(t).is_none())) {
            texts.remove(&i);
        }
        // Steps above may count on a column to have only one value, as in `city == "Paris"`. They can tell from the test
        // as it is.
        let read = needed(out.iter().map(|c| &c.expr));
        for t in split_conjunction(test) {
            let one = t.downcast_ref::<BinaryExpr>().is_some_and(|b| *b.op() == Operator::Eq);
            if let Some(i) = only_column(t).filter(|i| one && read.contains(i)) {
                texts.remove(&i);
            }
        }
        texts.retain(|i| is_coded(files, table.field(*i).name(), self.eager));
        texts
    }

    fn late(&self, plan: &Plan, best: bool) -> Result<Option<Plan>> {
        let Some(s) = down::<DataSourceExec>(plan) else { return Ok(None) };
        let any: &dyn std::any::Any = s.data_source().as_ref();
        let Some(c) = any.downcast_ref::<FileScanConfig>() else { return Ok(None) };
        let any: &dyn std::any::Any = c.file_source().as_ref();
        let Some(old) = any.downcast_ref::<ParquetSource>() else { return Ok(None) };
        // A limit counts the rows that pass the filter.
        let (Some(cols), None) = (old.projection().cloned(), c.limit) else { return Ok(None) };
        let test = old.filter().unwrap_or_else(|| lit(true));
        let all = old.filter().is_none();
        if best && learns(&test) {
            return Ok(None);
        }
        let Some(known) = known(&*self.files, &c.file_groups) else { return Ok(None) };
        let needed = needed(cols.iter().map(|c| &c.expr).chain([&test]));
        let facts = Facts::new(old.table_schema().table_schema(), &c.statistics(), &known, &needed);
        let first = LookFirst { facts, test: test.clone(), out: cols.iter().map(|c| c.expr.clone()).collect() };
        // Which keys are wanted turns out later.
        let waits = test.exists(|e| Ok(e.is::<IsWanted>() || e.is::<DynamicFilterPhysicalExpr>()))?;
        if !all && !waits && first.yes() {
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
        let texts = if whole && !all { self.coded(&test, &cols, was, &known) } else { HashSet::new() };
        for i in &texts {
            schema = Arc::new(retyped(&schema, *i));
        }
        if whole && let Some((s, f)) = narrow(&schema, &files, &known, &needed) {
            (schema, files) = (s, f);
        }
        let same = Arc::ptr_eq(&schema, table.table_schema());
        if all
            && !cols
                .iter()
                .flat_map(|c| collect_columns(&c.expr))
                .map(|c| (schema.field(c.index()).data_type(), was.field(c.index()).data_type()))
                .any(|(new, old)| new != old || matches!(new, DataType::Dictionary(..)))
        {
            return Ok(None);
        }
        let table = if same { table.clone() } else { TableSchema::from(schema.clone()) };
        let test = widened(test, was, &schema)?;
        // The scan keeps the filter to skip what can't have any rows that pass, going by the smallest and largest values.
        let as_text = |e: Phys| match column(&e).filter(|i| texts.contains(i)) {
            Some(i) => {
                let text = CastExpr::new(e, was.field(i).data_type().clone(), None);
                Ok(Transformed::new(Arc::new(text) as Phys, true, TreeNodeRecursion::Jump))
            }
            None => Ok(Transformed::no(e)),
        };
        let skip = test.clone().transform_down(as_text)?.data;
        let once = |e: &Phys| -> Result<Phys> {
            let Some(i) = only_column(e).filter(|i| texts.contains(i)) else { return Ok(e.clone()) };
            let field = was.field(i);
            let alone = |e: Phys| match column(&e) {
                Some(_) => Ok(Transformed::yes(Arc::new(Column::new(field.name(), 0)) as Phys)),
                None => Ok(Transformed::no(e)),
            };
            let codes = Arc::new(Column::new(field.name(), i));
            Ok(Arc::new(Once::new(codes, e.clone().transform(alone)?.data, field.data_type().clone())))
        };
        let test = conjunction(split_conjunction(&test).into_iter().map(once).collect::<Result<Vec<_>>>()?);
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
            let e = widened(c.expr.clone(), was, &schema)?.transform_down(as_text)?.data;
            out.push(ProjectionExpr::new(moved(e)?, c.alias.clone()));
        }
        let needed = out.iter().flat_map(|c| collect_columns(&c.expr)).map(|c| c.index() + 1).max().unwrap_or(0);
        let test = moved(test)?;
        let cols: Vec<_> =
            names.iter().map(|(i, n)| ProjectionExpr::new(Arc::new(Column::new(n, *i)) as Phys, n.clone())).collect();
        let mut options = old.table_parquet_options().clone();
        options.global.pushdown_filters = false;
        let mut new = ParquetSource::new(table).with_table_parquet_options(options);
        if !all {
            new = new.with_predicate(skip);
        }
        if let Some(f) = old.parquet_file_reader_factory() {
            new = new.with_parquet_file_reader_factory(f.clone());
        }
        let read = cols.len();
        let Some(new) = new.try_pushdown_projection(&ProjectionExprs::new(cols))? else { return Ok(None) };
        let mut scan = FileScanConfigBuilder::from(c.clone()).with_source(new);
        if !same {
            // What is known about the values is about wide numbers.
            scan = scan.with_file_groups(files).with_statistics(Statistics::new_unknown(&schema));
        }
        let rows = DataSourceExec::from_data_source(scan.build());
        if all {
            return Ok(Some(Arc::new(ProjectionExec::try_new(out, rows)?)));
        }
        let kept = (read > needed).then(|| (0..needed).collect());
        let f = FilterExecBuilder::new(test, rows).apply_projection(kept)?.with_batch_size(super::BATCH).build()?;
        let late: Plan = Arc::new(ProjectionExec::try_new(out, Arc::new(f))?);
        Ok(Some(if waits {
            Arc::new(PickExec { late, early: plan.clone(), first: Arc::new(first), decided: Default::default() })
        } else {
            late
        }))
    }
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
        let test = snapshot_physical_expr(self.test.clone()).unwrap_or_else(|_| self.test.clone());
        self.facts.look_first(&test, self.out.iter())
    }
}

/// Two ways to read the same rows, one of which is picked when it's time to read them.
#[derive(Debug)]
pub struct PickExec {
    pub late: Plan,
    pub early: Plan,
    first: Arc<LookFirst>,
    /// Whether to look first, once that is decided. Threads share the parts of the files, so all have to do the same.
    decided: Arc<OnceLock<bool>>,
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
        Ok(Arc::new(PickExec {
            late: c[0].clone(),
            early: c[1].clone(),
            first: self.first.clone(),
            decided: Default::default(),
        }))
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Plan>) -> Result<Plan> {
        Ok(Arc::new(PickExec {
            late: c[0].clone(),
            early: c[1].clone(),
            first: self.first.clone(),
            decided: Default::default(),
        }))
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        // The keys are known once the first row is asked for.
        let (late, early) = (self.late.clone(), self.early.clone());
        let (first, decided) = (self.first.clone(), self.decided.clone());
        let rows = futures::stream::once(async move {
            if *decided.get_or_init(|| first.yes()) { early } else { late }.execute(partition, ctx)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows.try_flatten())))
    }
}
