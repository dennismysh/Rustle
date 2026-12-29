//! The operator behind `expand`: from some starting rows, follow links until nothing new appears.
//!
//! SQL recursion compares whole rows to decide what is new, so a row that carries its depth is always
//! new and a cycle never ends. This one remembers which keys it has reached, so each row appears once,
//! at its smallest depth, and it stops after at most as many steps as the table has rows.
use async_trait::async_trait;
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::*;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchema, DFSchemaRef, Result, exec_err, internal_err};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, ReplaceChildrenOptions};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::*;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use futures::{StreamExt, TryStreamExt};
use hashbrown::{HashSet, HashTable};
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

/// Inputs: the starting rows as `(group.., key..)`, and the links as `(from.., to..)`.
/// Output: `(group.., key.., depth)`. Each group expands on its own.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Expand {
    pub start: Arc<LogicalPlan>,
    pub links: Arc<LogicalPlan>,
    /// How many of the last starting columns are the key.
    pub key: usize,
    pub limit: Option<u64>,
    pub schema: DFSchemaRef,
}

impl PartialOrd for Expand {
    fn partial_cmp(&self, _: &Self) -> Option<std::cmp::Ordering> {
        None
    }
}

impl Expand {
    /// `names` are for the output columns, depth last.
    pub fn plan(
        start: LogicalPlan,
        links: LogicalPlan,
        key: usize,
        limit: Option<u64>,
        names: &[String],
    ) -> Result<LogicalPlan> {
        let mut fields: Vec<Field> =
            start.schema().fields().iter().zip(names).map(|(f, n)| f.as_ref().clone().with_name(n)).collect();
        fields.push(Field::new(names.last().unwrap(), DataType::Int64, false));
        let schema = Arc::new(DFSchema::try_from(Schema::new(fields))?);
        let node = Expand { start: start.into(), links: links.into(), key, limit, schema };
        Ok(LogicalPlan::Extension(Extension { node: Arc::new(node) }))
    }
}

impl UserDefinedLogicalNodeCore for Expand {
    fn name(&self) -> &str {
        "Expand"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.start, &self.links]
    }
    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Expand: limit={:?}", self.limit)
    }
    fn with_exprs_and_inputs(&self, _: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        let links = Arc::new(inputs.pop().unwrap());
        Ok(Expand { start: Arc::new(inputs.pop().unwrap()), links, ..self.clone() })
    }
}

#[derive(Debug)]
pub struct ExpandPlanner;

#[async_trait]
impl ExtensionPlanner for ExpandPlanner {
    async fn plan_extension(
        &self,
        _: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _: &[&LogicalPlan],
        inputs: &[Arc<dyn ExecutionPlan>],
        _: &dyn Session,
        _: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(e) = node.as_any().downcast_ref::<Expand>() else { return Ok(None) };
        let schema = e.schema.as_arrow().clone().into();
        Ok(Some(Arc::new(ExpandExec::new(inputs[0].clone(), inputs[1].clone(), e.key, e.limit, schema))))
    }
}

#[derive(Debug)]
struct ExpandExec {
    start: Arc<dyn ExecutionPlan>,
    links: Arc<dyn ExecutionPlan>,
    key: usize,
    limit: Option<u64>,
    props: Arc<PlanProperties>,
}

impl ExpandExec {
    fn new(
        start: Arc<dyn ExecutionPlan>,
        links: Arc<dyn ExecutionPlan>,
        key: usize,
        limit: Option<u64>,
        schema: SchemaRef,
    ) -> Self {
        let props = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        ExpandExec { start, links, key, limit, props: props.into() }
    }
}

impl DisplayAs for ExpandExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ExpandExec: limit={:?}", self.limit)
    }
}

impl ExecutionPlan for ExpandExec {
    fn name(&self) -> &str {
        "ExpandExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::SinglePartition; 2])
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.start, &self.links]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(
        self: Arc<Self>,
        c: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(ExpandExec::new(c[0].clone(), c[1].clone(), self.key, self.limit, self.schema())))
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(ExpandExec::new(c[0].clone(), c[1].clone(), self.key, self.limit, self.schema())))
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("ExpandExec has one partition");
        }
        let start = self.start.execute(0, ctx.clone())?;
        let links = self.links.execute(0, ctx.clone())?;
        let mem = MemoryConsumer::new("Expand").register(ctx.memory_pool());
        let (key, limit, schema) = (self.key, self.limit, self.schema());
        let size = ctx.session_config().batch_size();
        let out = futures::stream::once(run(start, links, key, limit, schema.clone(), size, mem)).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, out)))
    }
}

/// Gives each distinct key a small number, so the search itself works on integers.
/// The keys sit end to end in one buffer, because a table can have a great many of them.
#[derive(Default)]
struct Ids {
    ids: HashTable<u32>,
    hash: RandomState,
    keys: Vec<u8>,
    ends: Vec<usize>,
}

impl Ids {
    fn key(&self, i: u32) -> &[u8] {
        let i = i as usize;
        &self.keys[if i == 0 { 0 } else { self.ends[i - 1] }..self.ends[i]]
    }
    fn len(&self) -> usize {
        self.ends.len()
    }
    fn bytes(&self) -> usize {
        self.keys.capacity() + self.ends.capacity() * 8 + self.ids.capacity() * 6
    }
    fn get(&mut self, row: &[u8]) -> Result<u32> {
        let h = self.hash.hash_one(row);
        if let Some(i) = self.ids.find(h, |i| self.key(*i) == row) {
            return Ok(*i);
        }
        let Ok(i) = u32::try_from(self.len()) else { return exec_err!("`expand` over more than four billion keys") };
        self.keys.extend_from_slice(row);
        self.ends.push(self.keys.len());
        let mut ids = std::mem::take(&mut self.ids);
        ids.insert_unique(h, i, |i| self.hash.hash_one(self.key(*i)));
        self.ids = ids;
        Ok(i)
    }
}

fn converter(schema: &Schema, cols: std::ops::Range<usize>) -> Result<RowConverter> {
    Ok(RowConverter::new(cols.map(|i| SortField::new(schema.field(i).data_type().clone())).collect())?)
}

async fn run(
    mut start: SendableRecordBatchStream,
    mut links: SendableRecordBatchStream,
    key: usize,
    limit: Option<u64>,
    schema: SchemaRef,
    batch: usize,
    mem: MemoryReservation,
) -> Result<impl futures::Stream<Item = Result<RecordBatch>>> {
    let groups = schema.fields().len() - 1 - key;
    let group_rows = converter(&schema, 0..groups)?;
    let key_rows = converter(&schema, groups..groups + key)?;
    let (mut gs, mut ks) = (Ids::default(), Ids::default());

    // Read the links as pairs of numbers, then lay them out so each key's targets sit together.
    let mut pairs: Vec<(u32, u32)> = vec![];
    while let Some(b) = links.next().await.transpose()? {
        let from = key_rows.convert_columns(&b.columns()[..key])?;
        let to = key_rows.convert_columns(&b.columns()[key..])?;
        for (f, t) in from.iter().zip(to.iter()) {
            pairs.push((ks.get(f.as_ref())?, ks.get(t.as_ref())?));
        }
        mem.try_resize(ks.bytes() + pairs.capacity() * 8)?;
    }
    let mut seen: HashSet<(u32, u32)> = HashSet::new();
    let mut found: Vec<(u32, u32, i64)> = vec![];
    while let Some(b) = start.next().await.transpose()? {
        let g = if groups > 0 { Some(group_rows.convert_columns(&b.columns()[..groups])?) } else { None };
        let k = key_rows.convert_columns(&b.columns()[groups..])?;
        for i in 0..b.num_rows() {
            let group = if let Some(g) = &g { gs.get(g.row(i).as_ref())? } else { 0 };
            let id = (group, ks.get(k.row(i).as_ref())?);
            if seen.insert(id) {
                found.push((id.0, id.1, 0));
            }
        }
        mem.try_resize(ks.bytes() + gs.bytes() + pairs.capacity() * 16 + seen.capacity() * 9 + found.capacity() * 16)?;
    }
    let n = ks.len();
    let mut first = vec![0usize; n + 1];
    for (f, _) in &pairs {
        first[*f as usize + 1] += 1;
    }
    for i in 0..n {
        first[i + 1] += first[i];
    }
    let mut next = first.clone();
    let mut target = vec![0u32; pairs.len()];
    for (f, t) in &pairs {
        target[next[*f as usize]] = *t;
        next[*f as usize] += 1;
    }
    drop((pairs, next));
    let fixed = ks.bytes() + gs.bytes() + n * 8 + target.len() * 4;

    // Breadth first, so the first time a row is reached is its smallest depth.
    let mut at = 0;
    while at < found.len() {
        let (g, k, d) = found[at];
        at += 1;
        if limit.is_some_and(|l| d as u64 >= l) {
            break;
        }
        for t in &target[first[k as usize]..first[k as usize + 1]] {
            if seen.insert((g, *t)) {
                found.push((g, *t, d + 1));
            }
        }
        if at % 4096 == 0 {
            mem.try_resize(fixed + seen.capacity() * 9 + found.capacity() * 16)?;
        }
    }
    drop((seen, target, first));
    mem.try_resize(ks.bytes() + gs.bytes() + found.capacity() * 16)?;

    let rows = found.len();
    // Batches are built one at a time as they are read, and the state is freed after the last one.
    let make = move |at: usize| -> Result<RecordBatch> {
        let _held = &mem;
        let part = &found[at..found.len().min(at + batch)];
        let mut cols = vec![];
        if groups > 0 {
            let p = group_rows.parser();
            cols.extend(group_rows.convert_rows(part.iter().map(|x| p.parse(gs.key(x.0))))?);
        }
        let p = key_rows.parser();
        cols.extend(key_rows.convert_rows(part.iter().map(|x| p.parse(ks.key(x.1))))?);
        cols.push(Arc::new(part.iter().map(|x| Some(x.2)).collect::<Int64Array>()));
        // The row format drops encodings such as dictionaries, so restore the declared types.
        for (c, f) in cols.iter_mut().zip(schema.fields()) {
            if c.data_type() != f.data_type() {
                *c = datafusion::arrow::compute::cast(c, f.data_type())?;
            }
        }
        Ok(RecordBatch::try_new(schema.clone(), cols)?)
    };
    Ok(futures::stream::iter((0..rows).step_by(batch.max(1)).map(make)))
}
