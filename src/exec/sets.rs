//! Steps that repeat a set, or gather many of them, without writing each one out.
//!
//! `orders | select { id, all: products }` gives each order the same set. The engine's joins would write that set once
//! for every row of a batch, and later steps gather small batches into larger ones: thousands of copies of a large set
//! fill any memory, and nobody counts them. So the set of a row stays in one place, which is counted, and the row only
//! has the number of that place while it goes through such steps. After them, the sets are written out for as many rows
//! at a time as there is room for.
use super::Options;
use super::group::GroupExec;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, ListArray, RecordBatch, RecordBatchOptions, new_null_array,
};
use datafusion::arrow::compute::interleave;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, internal_err};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, PartitionMode};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, ReplaceChildrenOptions,
};
use futures::{Stream, StreamExt};
use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

type Plan = Arc<dyn ExecutionPlan>;
type Phys = Arc<dyn PhysicalExpr>;

/// The most bytes of sets to write out at a time.
const STEP: usize = 64 << 20;
/// Marks a column that has numbers in place of sets, and says which of the kept ones these are.
const KEPT: &str = "rustle.set";

/// Sets in one place, by the batch they came in and the row there.
#[derive(Debug)]
pub struct Store {
    sets: DataType,
    batches: Mutex<Vec<ArrayRef>>,
    counted: Mutex<Option<MemoryReservation>>,
}

/// Kept sets, and what still has to be worked out from each. Those have the set as their only column.
#[derive(Clone, Debug)]
struct Kept {
    store: Arc<Store>,
    then: Vec<Phys>,
}

/// A number with 64 bits: the batch in the upper half, and the row in the lower one.
pub fn number(batch: usize, row: usize) -> i64 {
    ((batch as i64) << 32) | row as i64
}
fn place(n: i64) -> (usize, usize) {
    ((n >> 32) as usize, (n & 0xffff_ffff) as usize)
}

/// The numbers of a vector are few enough to copy.
fn is_set(t: &DataType) -> bool {
    matches!(t, DataType::List(x) if !x.data_type().is_primitive())
}
pub fn has_sets(s: &Schema) -> bool {
    s.fields().iter().any(|f| is_set(f.data_type()))
}

/// Changes the steps that rows with sets go through.
pub fn share(plan: Plan, o: &Options) -> Result<Plan> {
    let mut all: Vec<Kept> = vec![];
    let plan = plan.transform_up(turned)?.data;
    let changed = plan.transform_up(|p| {
        let Some(input) = pointed(&p, &mut all)? else { return Ok(Transformed::no(p)) };
        let schema = input.schema();
        let kept = |f: &FieldRef| Some(all[f.metadata().get(KEPT)?.parse::<usize>().ok()?].clone());
        let kept = schema.fields().iter().map(kept).collect();
        // For what comes after, nothing about the rows has changed.
        let properties = p.properties().clone();
        // Every partition has a few of these steps on its way, and nobody counts them.
        let step = o.memory.map_or(STEP, |m| STEP.min(m / 32 / properties.partitioning.partition_count()));
        Ok(Transformed::yes(Arc::new(Unfold { kept, input, properties, step }) as _))
    })?;
    Ok(changed.data)
}

/// Whether a step gives one row at most: totals of everything.
fn single(p: &Plan) -> bool {
    match p.downcast_ref::<AggregateExec>() {
        Some(a) => a.group_expr().is_empty() && !matches!(a.mode(), AggregateMode::Partial),
        None => p.is::<ProjectionExec>() && single(p.children()[0]),
    }
}

/// Whether all rows of a step were in memory at once, to group them.
fn gathered(p: &Plan) -> bool {
    match p.downcast_ref::<AggregateExec>() {
        Some(a) => !matches!(a.mode(), AggregateMode::Partial),
        None if p.is::<GroupExec>() => true,
        None => {
            let passes = p.is::<ProjectionExec>() || p.is::<RepartitionExec>() || p.is::<CoalescePartitionsExec>();
            (passes || p.is::<FilterExec>()) && gathered(p.children()[0])
        }
    }
}

/// A join of all with all goes through the left side row by row. A single row with sets has to be on that side.
fn turned(p: Plan) -> Result<Transformed<Plan>> {
    match p.downcast_ref::<CrossJoinExec>() {
        Some(j)
            if has_sets(&j.right().schema())
                && single(j.right())
                && !single(j.left())
                && p.output_ordering().is_none() =>
        {
            Ok(Transformed::yes(j.swap_inputs()?))
        }
        _ => Ok(Transformed::no(p)),
    }
}

/// The same step for rows with numbers instead of sets, if there are any and it only hands them on.
fn pointed(p: &Plan, all: &mut Vec<Kept>) -> Result<Option<Plan>> {
    let inputs: Vec<Plan> = p.children().into_iter().cloned().collect();
    // Without a condition, or with one that doesn't look at sets.
    let free = |f: Option<&JoinFilter>| !f.is_some_and(|f| has_sets(f.schema()));
    let plain = |e: &Phys| collect_columns(e).iter().all(|c| !is_set(inputs[0].schema().field(c.index()).data_type()));
    let mut start = false;
    let ok = if let Some(j) = p.downcast_ref::<HashJoinExec>() {
        // The left side is in memory as a whole anyway. The right one isn't, unless it was grouped.
        start = *j.partition_mode() == PartitionMode::CollectLeft || *j.partition_mode() == PartitionMode::Partitioned;
        free(j.filter())
    } else if p.is::<CrossJoinExec>() {
        start = true;
        true
    } else if let Some(f) = p.downcast_ref::<FilterExec>() {
        plain(f.predicate())
    } else if let Some(r) = p.downcast_ref::<RepartitionExec>() {
        match r.partitioning() {
            Partitioning::Hash(by, _) => by.iter().all(plain),
            Partitioning::RoundRobinBatch(_) => true,
            _ => false,
        }
    } else if let Some(s) = p.downcast_ref::<SortExec>() {
        s.expr().iter().all(|e| plain(&e.expr))
    } else if let Some(s) = p.downcast_ref::<SortPreservingMergeExec>() {
        s.expr().iter().all(|e| plain(&e.expr))
    } else if let Some(j) = p.downcast_ref::<ProjectionExec>() {
        return projected(j, all);
    } else if let Some(g) = p.downcast_ref::<GroupExec>() {
        return grouped(g, all);
    } else {
        p.is::<CoalescePartitionsExec>() || p.is::<LocalLimitExec>() || p.is::<GlobalLimitExec>()
    };
    if !ok {
        return Ok(None);
    }
    let mut changed = false;
    let mut out = vec![];
    for (i, c) in inputs.into_iter().enumerate() {
        out.push(if let Some(u) = c.downcast_ref::<Unfold>() {
            changed = true;
            u.input.clone()
        } else if start && (i == 0 || gathered(&c)) && has_sets(&c.schema()) {
            changed = true;
            keep(c, all)
        } else {
            c
        });
    }
    if !changed {
        return Ok(None);
    }
    Ok(Some(p.clone().replace_children(out, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))?))
}

/// What is worked out from one set alone can wait until the set is written out.
fn projected(p: &ProjectionExec, all: &mut Vec<Kept>) -> Result<Option<Plan>> {
    let Some(u) = p.input().downcast_ref::<Unfold>() else { return Ok(None) };
    let (was, now) = (u.schema(), u.input.schema());
    let (mut fields, mut exprs) = (vec![], vec![]);
    let mut new = vec![];
    for (x, f) in p.expr().iter().zip(p.schema().fields()) {
        let used = collect_columns(&x.expr);
        let Some(c) = used.iter().find(|c| u.kept[c.index()].is_some()) else {
            fields.push(f.clone());
            exprs.push(x.clone());
            continue;
        };
        if used.len() > 1 || !is_set(&x.expr.data_type(&was)?) {
            return Ok(None);
        }
        let i = c.index();
        let mut mark = now.field(i).metadata()[KEPT].clone();
        if !x.expr.is::<Column>() {
            let alone = x.expr.clone().transform_up(|e| {
                Ok(match e.downcast_ref::<Column>() {
                    Some(c) => Transformed::yes(Arc::new(Column::new(c.name(), 0)) as Phys),
                    None => Transformed::no(e),
                })
            })?;
            let mut kept = u.kept[i].clone().unwrap();
            kept.then.push(alone.data);
            mark = (all.len() + new.len()).to_string();
            new.push(kept);
        }
        fields.push(Arc::new(marked(f, mark)));
        exprs.push(ProjectionExpr::new(Arc::new(Column::new(now.field(i).name(), i)), x.alias.clone()));
    }
    all.append(&mut new);
    let schema = Schema::new_with_metadata(fields, p.schema().metadata().clone());
    Ok(Some(Arc::new(ProjectionExec::try_new_with_schema_metadata(exprs, u.input.clone(), &schema)?)))
}

fn marked(f: &Field, mark: String) -> Field {
    Field::new(f.name(), DataType::Int64, true).with_metadata(HashMap::from([(KEPT.to_string(), mark)]))
}

/// A column of numbers in place of one with sets, and where the sets go.
fn stored(f: &FieldRef, all: &mut Vec<Kept>) -> (FieldRef, Option<Arc<Store>>) {
    if !is_set(f.data_type()) {
        return (f.clone(), None);
    }
    let store = Store::new(f.data_type());
    all.push(Kept { store: store.clone(), then: vec![] });
    (Arc::new(marked(f, (all.len() - 1).to_string())), Some(store))
}

/// Groups are in memory as a whole, and any number of rows can ask for the same one.
fn grouped(g: &GroupExec, all: &mut Vec<Kept>) -> Result<Option<Plan>> {
    let Some(o) = &g.outer else { return Ok(None) };
    let was = o.plan.schema();
    let plain = collect_columns(&o.key).iter().all(|c| !is_set(was.field(c.index()).data_type()));
    let split = was.fields().len();
    let sets = g.wanted().1.iter().any(|i| is_set(g.full.field(split + i).data_type()));
    let inner = o.plan.downcast_ref::<Unfold>();
    if !plain || !(sets || inner.is_some()) {
        return Ok(None);
    }
    let outer = inner.map_or(&o.plan, |u| &u.input).clone();
    let left = outer.schema();
    let left = left.fields().iter().map(|f| (f.clone(), None));
    let right: Vec<_> = g.full.fields()[split..].iter().map(|f| stored(f, all)).collect();
    let (fields, stores): (Vec<FieldRef>, Vec<_>) = left.chain(right).unzip();
    let full = Arc::new(Schema::new_with_metadata(fields, g.full.metadata().clone()));
    Ok(Some(Arc::new(g.with_stores(outer, full, stores)?)))
}

fn keep(input: Plan, all: &mut Vec<Kept>) -> Plan {
    let mut stores = vec![];
    let mut field = |f: &FieldRef| {
        let (f, store) = stored(f, all);
        stores.push(store);
        f
    };
    let was = input.schema();
    let fields: Vec<FieldRef> = was.fields().iter().map(&mut field).collect();
    let schema = Arc::new(Schema::new_with_metadata(fields, was.metadata().clone()));
    let properties = PlanProperties::new(
        EquivalenceProperties::new(schema),
        input.output_partitioning().clone(),
        input.pipeline_behavior(),
        input.boundedness(),
    );
    Arc::new(Keep { input, stores, properties: Arc::new(properties) })
}

/// What both steps below say about themselves.
macro_rules! step {
    ($name:ident, $($same:ident),*) => {
        impl DisplayAs for $name {
            fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, stringify!($name))
            }
        }

        impl ExecutionPlan for $name {
            fn name(&self) -> &str {
                stringify!($name)
            }
            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }
            fn maintains_input_order(&self) -> Vec<bool> {
                vec![true]
            }
            fn benefits_from_input_partitioning(&self) -> Vec<bool> {
                vec![false]
            }
            fn children(&self) -> Vec<&Plan> {
                vec![&self.input]
            }
            fn apply_expressions(
                &self,
                _: &mut dyn FnMut(&Phys) -> Result<TreeNodeRecursion>,
            ) -> Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }
            fn replace_children(self: Arc<Self>, mut c: Vec<Plan>, _: ReplaceChildrenOptions) -> Result<Plan> {
                Ok(Arc::new($name { input: c.remove(0), $($same: self.$same.clone()),* }))
            }
            fn with_new_children(self: Arc<Self>, c: Vec<Plan>) -> Result<Plan> {
                self.replace_children(c, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep))
            }
            fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
                let rows = self.input.execute(partition, ctx.clone())?;
                Ok(self.start(rows, &ctx))
            }
        }
    };
}

/// Puts sets in their place, and hands on numbers.
#[derive(Debug)]
struct Keep {
    input: Plan,
    stores: Vec<Option<Arc<Store>>>,
    properties: Arc<PlanProperties>,
}
step!(Keep, stores, properties);

impl Keep {
    fn start(&self, rows: SendableRecordBatchStream, ctx: &TaskContext) -> SendableRecordBatchStream {
        for s in self.stores.iter().flatten() {
            let new = || MemoryConsumer::new("sets").register(ctx.memory_pool());
            s.counted.lock().unwrap().get_or_insert_with(new);
        }
        let (stores, schema) = (self.stores.clone(), self.schema());
        let into = schema.clone();
        let rows = rows.map(move |b| {
            let b = b?;
            let put = |(a, s): (&ArrayRef, &Option<Arc<Store>>)| match s {
                Some(s) => s.put(a),
                None => Ok(a.clone()),
            };
            let columns = b.columns().iter().zip(&stores).map(put).collect::<Result<_>>()?;
            let count = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
            Ok(RecordBatch::try_new_with_options(into.clone(), columns, &count)?)
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, rows))
    }
}

impl Store {
    fn new(sets: &DataType) -> Arc<Store> {
        Arc::new(Store { sets: sets.clone(), batches: Mutex::default(), counted: Mutex::default() })
    }

    /// Takes sets that somebody else counts, the first time.
    pub fn fill(&self, batches: impl FnOnce() -> Vec<ArrayRef>) {
        let mut here = self.batches.lock().unwrap();
        if here.is_empty() {
            *here = batches();
        }
    }

    fn put(&self, a: &ArrayRef) -> Result<ArrayRef> {
        if let Some(r) = self.counted.lock().unwrap().as_ref() {
            r.try_grow(a.get_array_memory_size())?;
        }
        let mut batches = self.batches.lock().unwrap();
        let n = batches.len();
        batches.push(a.clone());
        Ok(Arc::new(Int64Array::from_iter((0..a.len()).map(|i| a.is_valid(i).then(|| number(n, i))))))
    }
}

/// Writes out the sets for the numbers that came through.
#[derive(Debug)]
struct Unfold {
    input: Plan,
    kept: Vec<Option<Kept>>,
    properties: Arc<PlanProperties>,
    step: usize,
}
step!(Unfold, kept, properties, step);

impl Unfold {
    fn start(&self, input: SendableRecordBatchStream, _: &TaskContext) -> SendableRecordBatchStream {
        let (kept, schema, step) = (self.kept.clone(), self.schema(), self.step);
        Box::pin(Steps { input, kept, schema, step, each: HashMap::new(), rest: None })
    }
}

struct Steps {
    input: SendableRecordBatchStream,
    kept: Vec<Option<Kept>>,
    schema: SchemaRef,
    /// The bytes of sets to write out at a time.
    step: usize,
    /// The bytes that one item of a set takes, by the column and the batch that has the set.
    each: HashMap<(usize, usize), f64>,
    /// Rows to be written out, the bytes that the sets of each one take, and how many are done.
    rest: Option<(RecordBatch, Vec<usize>, usize)>,
}

impl Steps {
    fn weights(&mut self, rows: &RecordBatch) -> Vec<usize> {
        let mut out = vec![0; rows.num_rows()];
        for (i, k) in self.kept.iter().enumerate() {
            let Some(k) = k else { continue };
            let batches = k.store.batches.lock().unwrap();
            for (row, n) in out.iter_mut().zip(rows.column(i).as_primitive::<Int64Type>()) {
                let Some((batch, at)) = n.map(place) else { continue };
                let sets: &ListArray = batches[batch].as_list();
                let each = self.each.entry((i, batch)).or_insert_with(|| {
                    let bytes = sets.values().to_data().get_slice_memory_size().unwrap_or(0);
                    bytes as f64 / sets.values().len().max(1) as f64
                });
                *row += (sets.value_length(at) as f64 * *each) as usize;
            }
        }
        out
    }

    fn part(&mut self) -> Result<Option<RecordBatch>> {
        let Some((rows, weights, done)) = self.rest.take() else { return Ok(None) };
        let mut bytes = 0;
        let fits = |w: &&usize| {
            bytes += **w;
            bytes <= self.step
        };
        let left = &weights[done..];
        let n = left.iter().take_while(fits).count().max(1).min(left.len());
        let part = rows.slice(done, n);
        if n < left.len() {
            self.rest = Some((rows, weights, done + n));
        }
        self.written(&part).map(Some)
    }

    fn written(&self, rows: &RecordBatch) -> Result<RecordBatch> {
        let count = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
        let mut columns = vec![];
        for ((a, k), f) in rows.columns().iter().zip(&self.kept).zip(self.schema.fields()) {
            let Some(k) = k else {
                columns.push(a.clone());
                continue;
            };
            let mut a = k.store.get(a.as_primitive())?;
            for e in &k.then {
                let one = Schema::new(vec![Field::new("set", a.data_type().clone(), true)]);
                let one = RecordBatch::try_new_with_options(Arc::new(one), vec![a], &count)?;
                a = e.evaluate(&one)?.into_array(rows.num_rows())?;
            }
            if a.data_type() != f.data_type() {
                return internal_err!("a set of {} became one of {}", f.data_type(), a.data_type());
            }
            columns.push(a);
        }
        Ok(RecordBatch::try_new_with_options(self.schema.clone(), columns, &count)?)
    }
}

impl Store {
    fn get(&self, numbers: &Int64Array) -> Result<ArrayRef> {
        let batches = self.batches.lock().unwrap().clone();
        // A single set stays where it is, so a very large one isn't copied.
        if numbers.len() == 1 && numbers.is_valid(0) {
            let (batch, at) = place(numbers.value(0));
            return Ok(batches[batch].slice(at, 1));
        }
        // A row without a set takes the one of this last batch, which is none.
        let none = new_null_array(&self.sets, 1);
        let from: Vec<&dyn Array> = batches.iter().map(|b| b.as_ref()).chain([none.as_ref()]).collect();
        let at: Vec<_> = numbers.iter().map(|n| n.map_or((batches.len(), 0), place)).collect();
        Ok(interleave(&from, &at)?)
    }
}

impl Stream for Steps {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Option<Self::Item>> {
        while self.rest.is_none() {
            let Some(rows) = std::task::ready!(self.input.as_mut().poll_next(cx)).transpose()? else {
                return Poll::Ready(None);
            };
            if rows.num_rows() > 0 {
                let weights = self.weights(&rows);
                self.rest = Some((rows, weights, 0));
            }
        }
        Poll::Ready(self.part().transpose())
    }
}

impl RecordBatchStream for Steps {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
