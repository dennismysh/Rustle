//! Reading text keys as codes.
//!
//! Parquet usually stores each distinct text once and then a small number for each row. Spelling every text out
//! only to group by it costs more than the grouping, so this asks for the numbers instead, wherever a text column
//! goes nowhere but into a [`GroupExec`]'s key.
use super::group::{GroupExec, Outer, Phys, Plan, column, down, uses, with_children};
use super::odds::known;
use super::pairs::together;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::datasource::physical_plan::{FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use std::fmt;
use std::sync::Arc;

/// Runs last, when it's settled which columns each step needs.
pub struct UseCodes {
    pub files: Arc<FileMetadataCache>,
    /// Use codes wherever a file has any.
    pub eager: bool,
}

impl fmt::Debug for UseCodes {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("UseCodes")
    }
}

impl PhysicalOptimizerRule for UseCodes {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        self.rewrite(plan)
    }
    fn name(&self) -> &str {
        "use_codes"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

pub fn codes() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
}

pub fn retyped(s: &Schema, i: usize) -> Schema {
    let change = |(j, f): (usize, &Arc<Field>)| {
        if i == j { Arc::new(f.as_ref().clone().with_data_type(codes())) } else { f.clone() }
    };
    Schema::new_with_metadata(s.fields().iter().enumerate().map(change).collect::<Vec<_>>(), s.metadata().clone())
}

/// The same scan with another test, made from the one it has and its column `i`.
pub fn with_filter(
    p: &Plan,
    i: usize,
    test: impl FnOnce(Option<Phys>, Phys, &SchemaRef) -> Phys,
) -> Result<Option<Plan>> {
    let Some(s) = down::<DataSourceExec>(p) else { return Ok(None) };
    let any: &dyn std::any::Any = s.data_source().as_ref();
    let Some(c) = any.downcast_ref::<FileScanConfig>() else { return Ok(None) };
    let any: &dyn std::any::Any = c.file_source().as_ref();
    let Some(old) = any.downcast_ref::<ParquetSource>() else { return Ok(None) };
    let Some(key) = old.projection().and_then(|p| p.iter().nth(i)).map(|e| e.expr.clone()) else { return Ok(None) };
    let new = test(old.filter(), key, old.table_schema().table_schema());
    let new = old.with_predicate(new);
    let config = FileScanConfigBuilder::from(c.clone()).with_source(Arc::new(new)).build();
    Ok(Some(DataSourceExec::from_data_source(config)))
}

impl UseCodes {
    fn rewrite(&self, plan: Plan) -> Result<Plan> {
        let children = plan.children().into_iter().cloned().map(|c| self.rewrite(c)).collect::<Result<Vec<_>>>()?;
        let mut plan = if children.is_empty() { plan } else { with_children(plan, children)? };
        if let Some(g) = down::<GroupExec>(&plan)
            && let Some(key) = column(&g.what.key)
            && g.rows.schema().field(key).data_type().is_string()
            && !g.what.aggs.iter().any(|a| a.expressions().iter().any(|e| uses(e, key)))
            && let Some(rows) = self.coded(&g.rows, key)?
        {
            plan = Arc::new(g.with(g.outer.clone(), rows, g.full.clone())?);
        }
        if let Some(g) = down::<GroupExec>(&plan)
            && let Some(g) = g.slimmer()?
        {
            plan = Arc::new(g);
        }
        let mut texts = down::<GroupExec>(&plan).and_then(together).map_or(vec![], |t| t.texts().to_vec());
        texts.retain({
            let mut seen = std::collections::HashSet::new();
            move |t| seen.insert(t.clone())
        });
        for t in texts {
            if let Some(g) = down::<GroupExec>(&plan)
                && let Some(key) = column(&t)
                && !g.what.aggs.iter().any(|a| a.expressions().iter().any(|e| uses(e, key)))
                && let Some(rows) = self.coded(&g.rows, key)?
            {
                plan = Arc::new(g.with(g.outer.clone(), rows, g.full.clone())?);
            }
        }
        if let Some(g) = down::<GroupExec>(&plan)
            && let Some(o) = &g.outer
            && let Some(key) = column(&o.key)
            && o.plan.schema().field(key).data_type().is_string()
            && !g.wanted().0.contains(&key)
            && let Some(outer) = self.coded(&o.plan, key)?
        {
            plan = Arc::new(g.with(Some(Outer { plan: outer, ..o.clone() }), g.rows.clone(), g.full.clone())?);
        }
        Ok(plan)
    }

    /// The same plan with text column `i` as codes, if that can be had for free.
    fn coded(&self, plan: &Plan, i: usize) -> Result<Option<Plan>> {
        if let Some(p) = down::<ProjectionExec>(plan) {
            let Some(from) = column(&p.expr()[i].expr) else { return Ok(None) };
            if p.expr().iter().enumerate().any(|(j, e)| j != i && uses(&e.expr, from)) {
                return Ok(None);
            }
            let Some(input) = self.coded(p.input(), from)? else { return Ok(None) };
            let exprs: Vec<ProjectionExpr> = p.expr().to_vec();
            return Ok(Some(Arc::new(ProjectionExec::try_new(exprs, input)?)));
        }
        if let Some(f) = down::<FilterExec>(plan) {
            if f.projection().is_some() || uses(f.predicate(), i) {
                return Ok(None);
            }
            let Some(input) = self.coded(f.input(), i)? else { return Ok(None) };
            return with_children(plan.clone(), vec![input]).map(Some);
        }
        if let Some(g) = down::<GroupExec>(plan) {
            let Some(o) = &g.outer else { return Ok(None) };
            let i = g.projection.as_ref().map_or(i, |p| p[i]);
            if g.projection.as_ref().is_some_and(|p| p.iter().filter(|j| **j == i).count() > 1) {
                return Ok(None);
            }
            let full = Arc::new(retyped(&g.full, i));
            let split = o.plan.schema().fields().len();
            if i >= split {
                return Ok(Some(Arc::new(g.with(Some(o.clone()), g.rows.clone(), full)?)));
            }
            if column(&o.key) != Some(i) && uses(&o.key, i) {
                return Ok(None);
            }
            let Some(outer) = self.coded(&o.plan, i)? else { return Ok(None) };
            let outer = Outer { plan: outer, ..o.clone() };
            return Ok(Some(Arc::new(g.with(Some(outer), g.rows.clone(), full)?)));
        }
        if let Some(s) = down::<DataSourceExec>(plan) {
            let any: &dyn std::any::Any = s.data_source().as_ref();
            if let Some(c) = any.downcast_ref::<FileScanConfig>() {
                return self.scan(c, i);
            }
        }
        Ok(None)
    }

    fn scan(&self, c: &FileScanConfig, i: usize) -> Result<Option<Plan>> {
        let any: &dyn std::any::Any = c.file_source().as_ref();
        let Some(old) = any.downcast_ref::<ParquetSource>() else { return Ok(None) };
        let table = old.table_schema();
        let Some(projection) = old.projection().cloned() else { return Ok(None) };
        let exprs: Vec<Phys> = projection.iter().map(|e| e.expr.clone()).collect();
        let Some(from) = column(&exprs[i]) else { return Ok(None) };
        if from >= table.file_schema().fields().len()
            || !table.table_partition_cols().is_empty()
            || !table.virtual_columns().is_empty()
            || !c.output_ordering.is_empty()
            || exprs.iter().enumerate().any(|(j, e)| j != i && uses(e, from))
            || old.filter().is_some_and(|f| uses(&f, from))
            || !self.is_coded(c, table.file_schema().field(from).name())
        {
            return Ok(None);
        }
        let mut options = old.table_parquet_options().clone();
        options.global.enable_rle_to_dictionary = true;
        let hint = options.global.metadata_size_hint;
        let schema = TableSchema::from(Arc::new(retyped(table.file_schema(), from)));
        let mut new = ParquetSource::new(schema).with_table_parquet_options(options);
        if let Some(f) = old.filter() {
            new = new.with_predicate(f);
        }
        if let Some(f) = old.parquet_file_reader_factory() {
            new = new.with_parquet_file_reader_factory(f.clone());
        }
        if let Some(n) = hint {
            new = new.with_metadata_size_hint(n);
        }
        let Some(new) = new.try_pushdown_projection(&projection)? else { return Ok(None) };
        let config = FileScanConfigBuilder::from(c.clone()).with_source(new).build();
        Ok(Some(DataSourceExec::from_data_source(config)))
    }

    fn is_coded(&self, c: &FileScanConfig, name: &str) -> bool {
        known(&*self.files, &c.file_groups).is_some_and(|files| is_coded(&files, name, self.eager))
    }
}

/// Whether every file keeps this column as codes throughout. Files switch to plain text when there are too many distinct
/// ones, and turning that into codes would be slow. With `eager`, any codes are good enough.
pub fn is_coded(files: &[Arc<ParquetMetaData>], name: &str, eager: bool) -> bool {
    let mut last = None;
    files.iter().all(|m| {
        // Parts of the same file say the same.
        if last.replace(Arc::as_ptr(m)) == Some(Arc::as_ptr(m)) {
            return true;
        }
        let columns = m.file_metadata().schema_descr().columns();
        let Some(at) = columns.iter().position(|c| c.path().parts() == [name]) else { return false };
        m.row_groups().iter().all(|g| {
            let c = g.column(at);
            // Plain text takes at least four bytes each, for its length.
            let codes = c.uncompressed_size() - c.dictionary_page_offset().map_or(0, |d| c.data_page_offset() - d);
            c.dictionary_page_offset().is_some() && (eager || codes < c.num_values() * 4)
        })
    })
}
