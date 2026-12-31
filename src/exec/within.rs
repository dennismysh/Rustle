//! Joining rows to the ranges their values are in, as in `placed >= d.start && placed < d.next`.
//!
//! DataFusion compares every row to every range. Here the ranges are sorted by where they begin, so that the ones
//! around a value sit together.
use super::group::{Phys, Plan, down, read_all};
use datafusion::arrow::array::*;
use datafusion::arrow::compute::{cast, concat_batches, filter_record_batch, take, take_record_batch};
use datafusion::arrow::datatypes::*;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinSide, JoinType, Result};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::projection::{EmbeddedProjection, ProjectionExec, try_embed_projection};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::*;
use futures::future::{BoxFuture, Shared};
use futures::{FutureExt, StreamExt};
use std::fmt;
use std::sync::{Arc, OnceLock};

/// Ranges to try before letting other work go ahead.
const TRIES: usize = 1 << 20;

#[derive(Clone, Copy, Debug, PartialEq)]
struct Bound {
    /// Which column of the ranges.
    column: usize,
    /// Whether a value equal to it is still within.
    itself: bool,
}

#[derive(Clone, Debug)]
struct What {
    /// Which column of the rows.
    value: usize,
    low: Bound,
    high: Bound,
    /// Whether the ranges are the left input.
    flipped: bool,
    /// The whole condition, when it says more than the two bounds.
    filter: Option<JoinFilter>,
}

/// Values that can be compared as whole numbers.
fn whole(t: &DataType) -> bool {
    matches!(t, DataType::Int64 | DataType::Date32 | DataType::Timestamp(..))
}

/// The bounds in a condition, if some column of one input is between two of the other.
fn bounds(filter: &JoinFilter) -> Option<What> {
    let parts = split_conjunction(filter.expression());
    let column = |e: &Phys| {
        let e: &dyn std::any::Any = e.as_ref();
        let i = e.downcast_ref::<Column>()?.index();
        whole(filter.schema().field(i).data_type()).then(|| (&filter.column_indices()[i], i))
    };
    // Each as value, whether it's at least the bound, bound, and whether it can equal it.
    let mut found = vec![];
    for p in &parts {
        let e: &dyn std::any::Any = p.as_ref();
        let Some(e) = e.downcast_ref::<BinaryExpr>() else { continue };
        let (Some((a, i)), Some((b, j))) = (column(e.left()), column(e.right())) else { continue };
        let (above, itself) = match e.op() {
            Operator::Gt => (true, false),
            Operator::GtEq => (true, true),
            Operator::Lt => (false, false),
            Operator::LtEq => (false, true),
            _ => continue,
        };
        let same = filter.schema().field(i).data_type() == filter.schema().field(j).data_type();
        if a.side != b.side && same && a.side != JoinSide::None && b.side != JoinSide::None {
            found.push((a, above, b, itself));
            found.push((b, !above, a, itself));
        }
    }
    for (v, _, low, a) in found.iter().filter(|f| f.1) {
        for (w, _, high, b) in found.iter().filter(|f| !f.1) {
            if v == w {
                return Some(What {
                    value: v.index,
                    low: Bound { column: low.index, itself: *a },
                    high: Bound { column: high.index, itself: *b },
                    flipped: v.side == JoinSide::Right,
                    filter: (parts.len() > 2).then(|| filter.clone()),
                });
            }
        }
    }
    None
}

/// The ranges, sorted by their low ends.
struct Ranges {
    rows: RecordBatch,
    low: Vec<i64>,
    high: Vec<i64>,
    /// The highest end up to each one. When it's the end itself every time, no range needs trying.
    most: Vec<i64>,
    simple: bool,
    _mem: MemoryReservation,
}

fn numbers(b: &RecordBatch, i: usize) -> Result<ArrayRef> {
    Ok(cast(b.column(i), &DataType::Int64)?)
}

async fn sorted(plan: Plan, what: What, ctx: Arc<TaskContext>) -> Result<Ranges> {
    let mem = MemoryConsumer::new("Within").register(ctx.memory_pool());
    let parts: Vec<RecordBatch> = read_all(&plan, &mem, &ctx).await?.into_iter().flatten().collect();
    // Joining the parts and sorting them each makes a copy.
    let once = mem.size();
    mem.try_grow(once * 2)?;
    let all = concat_batches(&plan.schema(), &parts)?;
    drop(parts);
    let (low, high) = (numbers(&all, what.low.column)?, numbers(&all, what.high.column)?);
    let (l, h) = (low.as_primitive::<Int64Type>(), high.as_primitive::<Int64Type>());
    mem.try_grow(all.num_rows() * 40)?;
    let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
    order.retain(|i| l.is_valid(*i as usize) && h.is_valid(*i as usize));
    order.sort_unstable_by_key(|i| (l.value(*i as usize), h.value(*i as usize)));
    let low: Vec<i64> = order.iter().map(|i| l.value(*i as usize)).collect();
    let high: Vec<i64> = order.iter().map(|i| h.value(*i as usize)).collect();
    let mut most = high.clone();
    for i in 1..most.len() {
        most[i] = most[i].max(most[i - 1]);
    }
    let rows = take_record_batch(&all, &UInt32Array::from(order))?;
    drop(all);
    mem.shrink(once * 2);
    Ok(Ranges { rows, simple: most == high, low, high, most, _mem: mem })
}

impl Ranges {
    /// The ranges that can hold a value. All of those between do, if they are `simple`.
    fn around(&self, what: &What, x: i64) -> (usize, usize) {
        let to = self.low.partition_point(|l| *l < x || what.low.itself && *l == x);
        let from = self.most[..to].partition_point(|h| *h < x || !what.high.itself && *h == x);
        (from, to)
    }
}

/// Where joining a batch of rows has got to.
struct At {
    rows: RecordBatch,
    values: ArrayRef,
    row: usize,
    /// The ranges still to try for this row, once they are known.
    left: Option<(usize, usize)>,
}

impl At {
    /// The next pairs of a row and a range.
    fn pairs(&mut self, r: &Ranges, what: &What, most: usize) -> (Vec<u32>, Vec<u32>) {
        let values = self.values.as_primitive::<Int64Type>();
        let (mut a, mut b) = (vec![], vec![]);
        let mut tries = 0;
        while self.row < values.len() && a.len() < most && tries < TRIES {
            tries += 1;
            if values.is_null(self.row) {
                self.row += 1;
                continue;
            }
            let x = values.value(self.row);
            let (from, to) = self.left.unwrap_or_else(|| r.around(what, x));
            let stop = to.min(from + most - a.len());
            for i in from..stop {
                if r.simple || x < r.high[i] || what.high.itself && x == r.high[i] {
                    a.push(self.row as u32);
                    b.push(i as u32);
                }
            }
            tries += stop - from;
            self.left = (stop < to).then_some((stop, to));
            if stop == to {
                self.row += 1;
            }
        }
        (a, b)
    }
}

/// Every partition waits for the same ranges, because they can be read only once.
type Sorting = Shared<BoxFuture<'static, Result<Arc<Ranges>, Arc<DataFusionError>>>>;

#[derive(Debug)]
pub struct WithinExec {
    rows: Plan,
    ranges: Plan,
    what: What,
    /// Every column there could be: those of the left input, then those of the right one.
    full: SchemaRef,
    projection: Option<Vec<usize>>,
    props: Arc<PlanProperties>,
    sorted: Arc<OnceLock<Sorting>>,
}

impl WithinExec {
    fn new(rows: Plan, ranges: Plan, what: What, full: SchemaRef, projection: Option<Vec<usize>>) -> Result<Self> {
        let schema = if let Some(p) = &projection { Arc::new(full.project(p)?) } else { full.clone() };
        let props = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(rows.output_partitioning().partition_count()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(WithinExec { rows, ranges, what, full, projection, props: props.into(), sorted: Default::default() })
    }
}

impl EmbeddedProjection for WithinExec {
    fn with_projection(&self, p: Option<Vec<usize>>) -> Result<Self> {
        let p = match (&self.projection, p) {
            (Some(old), Some(new)) => Some(new.iter().map(|i| old[*i]).collect()),
            (old, None) => old.clone(),
            (None, new) => new,
        };
        WithinExec::new(self.rows.clone(), self.ranges.clone(), self.what.clone(), self.full.clone(), p)
    }
}

impl DisplayAs for WithinExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let (rows, ranges) = (self.rows.schema(), self.ranges.schema());
        let end = |b: Bound| ranges.field(b.column).name().clone() + if b.itself { " (itself too)" } else { "" };
        let (low, high) = (end(self.what.low), end(self.what.high));
        write!(f, "WithinExec: {} from {low} to {high}", rows.field(self.what.value).name())?;
        if let Some(x) = &self.what.filter {
            write!(f, ", filter={}", x.expression())?;
        }
        Ok(())
    }
}

impl ExecutionPlan for WithinExec {
    fn name(&self) -> &str {
        "WithinExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::UnspecifiedDistribution; 2])
    }
    fn children(&self) -> Vec<&Plan> {
        vec![&self.rows, &self.ranges]
    }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Phys) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(self: Arc<Self>, c: Vec<Plan>, _: ReplaceChildrenOptions) -> Result<Plan> {
        let (what, full) = (self.what.clone(), self.full.clone());
        Ok(Arc::new(WithinExec::new(c[0].clone(), c[1].clone(), what, full, self.projection.clone())?))
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Plan>) -> Result<Plan> {
        self.replace_children(c, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))
    }
    fn try_swapping_with_projection(&self, p: &ProjectionExec) -> Result<Option<Plan>> {
        try_embed_projection(p, self)
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let input = self.rows.execute(partition, ctx.clone())?;
        let size = ctx.session_config().batch_size();
        let (plan, what) = (self.ranges.clone(), self.what.clone());
        let start = || async move { sorted(plan, what, ctx).await.map(Arc::new).map_err(Arc::new) }.boxed().shared();
        let ranges = self.sorted.get_or_init(start).clone();
        let what = self.what.clone();
        let split = if what.flipped { &self.ranges } else { &self.rows }.schema().fields().len();
        let columns: Vec<usize> = self.projection.clone().unwrap_or_else(|| (0..self.full.fields().len()).collect());
        let schema = self.schema();
        let out = schema.clone();
        // One column of the pairs, by its place in the left or the right input.
        let column = move |at: &At, r: &Ranges, left: bool, i: usize, pairs: &(UInt32Array, UInt32Array)| {
            let (from, by) = if left != what.flipped { (&at.rows, &pairs.0) } else { (&r.rows, &pairs.1) };
            take(from.column(i), by, None)
        };
        let what = self.what.clone();
        let join = move |at: &mut At, r: &Ranges| -> Result<RecordBatch> {
            let (a, b) = at.pairs(r, &what, size);
            let pairs = (UInt32Array::from(a), UInt32Array::from(b));
            let batch = |schema: &SchemaRef, cols| {
                let n = RecordBatchOptions::new().with_row_count(Some(pairs.0.len()));
                RecordBatch::try_new_with_options(schema.clone(), cols, &n)
            };
            let cols = columns.iter().map(|i| {
                let left = *i < split;
                column(at, r, left, if left { *i } else { i - split }, &pairs)
            });
            let out = batch(&out, cols.collect::<Result<_, _>>()?)?;
            let Some(f) = what.filter.as_ref().filter(|_| out.num_rows() > 0) else { return Ok(out) };
            let cols = f.column_indices().iter().map(|c| column(at, r, c.side == JoinSide::Left, c.index, &pairs));
            let all = batch(f.schema(), cols.collect::<Result<_, _>>()?)?;
            let keep = f.expression().evaluate(&all)?.into_array(all.num_rows())?;
            Ok(filter_record_batch(&out, keep.as_boolean())?)
        };
        let value = self.what.value;
        let state = (input, None::<At>, join);
        let out = futures::stream::try_unfold(state, move |(mut input, mut at, join)| {
            let ranges = ranges.clone();
            async move {
                let ranges = ranges.await.map_err(DataFusionError::Shared)?;
                loop {
                    if let Some(a) = at.as_mut().filter(|a| a.row < a.rows.num_rows()) {
                        let b = join(a, &ranges)?;
                        if b.num_rows() > 0 {
                            return Ok(Some((b, (input, at, join))));
                        }
                        tokio::task::yield_now().await;
                        continue;
                    }
                    let Some(rows) = input.next().await.transpose()? else { return Ok(None) };
                    at = Some(At { values: numbers(&rows, value)?, rows, row: 0, left: None });
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, out)))
    }
}

/// Puts [`WithinExec`] wherever DataFusion would compare every row to every range.
#[derive(Debug)]
pub struct UseWithinExec;

impl PhysicalOptimizerRule for UseWithinExec {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        let changed = plan.transform_up(|p| {
            let Some(j) = down::<NestedLoopJoinExec>(&p).filter(|j| *j.join_type() == JoinType::Inner) else {
                return Ok(Transformed::no(p));
            };
            let Some(what) = j.filter().and_then(bounds) else { return Ok(Transformed::no(p)) };
            let (l, r) = (j.left().clone(), j.right().clone());
            let fields: Vec<FieldRef> = l.schema().fields().iter().chain(r.schema().fields()).cloned().collect();
            let full = Arc::new(Schema::new_with_metadata(fields, p.schema().metadata().clone()));
            let (rows, ranges) = if what.flipped { (r, l) } else { (l, r) };
            let columns = j.projection().as_ref().map(|p| p.to_vec());
            Ok(Transformed::yes(Arc::new(WithinExec::new(rows, ranges, what, full, columns)?)))
        })?;
        Ok(changed.data)
    }
    fn name(&self) -> &str {
        "use_within_exec"
    }
    fn schema_check(&self) -> bool {
        true
    }
}
