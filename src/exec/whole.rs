//! Room for a set of everything.
//!
//! `{ all: orders | … }` gathers all rows in pieces, and then puts the pieces together, which takes as much memory again.
//! The engine only counts the pieces. So the size of what goes in is measured, and as much is taken from the memory of
//! the query before the last piece is handed on.
use datafusion::arrow::array::{Array, RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    ReplaceChildrenOptions,
};
use futures::Stream;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

type Plan = Arc<dyn ExecutionPlan>;
/// The memory for each partition, from its last input until its result has been used.
type Held = Arc<Vec<Mutex<Option<MemoryReservation>>>>;

/// Puts a step on either side of each total that is a set.
pub fn count(plan: Plan) -> Result<Plan> {
    let changed = plan.transform_up(|p| {
        let Some(a) = p.downcast_ref::<AggregateExec>() else { return Ok(Transformed::no(p)) };
        if !a.group_expr().is_empty() || !a.aggr_expr().iter().any(|f| f.fun().name() == "array_agg") {
            return Ok(Transformed::no(p));
        }
        let parts = a.input().output_partitioning().partition_count();
        let held: Held = Arc::new((0..parts).map(|_| Mutex::default()).collect());
        let input = Arc::new(Whole { input: a.input().clone(), held: held.clone(), before: true });
        let same = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep);
        let input = p.replace_children(vec![input], same)?;
        Ok(Transformed::yes(Arc::new(Whole { input, held, before: false }) as Plan))
    })?;
    Ok(changed.data)
}

/// The bytes that a copy of these rows takes. They may be a small part of something larger.
pub fn bytes(b: &RecordBatch) -> usize {
    b.columns().iter().map(|a| a.to_data().get_slice_memory_size().unwrap_or(0)).sum()
}

/// The same rows without spare room. Sets are often written with twice the room they need, which nobody counts, and here
/// they stay until the end.
fn tight(b: RecordBatch) -> Result<RecordBatch> {
    let (schema, mut columns, rows) = b.into_parts();
    columns.iter_mut().for_each(|a| a.shrink_to_fit());
    Ok(RecordBatch::try_new_with_options(schema, columns, &RecordBatchOptions::new().with_row_count(Some(rows)))?)
}

#[derive(Debug)]
struct Whole {
    input: Plan,
    held: Held,
    /// Whether this is the step before the total.
    before: bool,
}

impl DisplayAs for Whole {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Whole")
    }
}

impl ExecutionPlan for Whole {
    fn name(&self) -> &str {
        "Whole"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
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
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(self: Arc<Self>, mut c: Vec<Plan>, _: ReplaceChildrenOptions) -> Result<Plan> {
        Ok(Arc::new(Whole { input: c.remove(0), held: self.held.clone(), before: self.before }))
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Plan>) -> Result<Plan> {
        self.replace_children(c, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep))
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let seen = self.before.then(|| (0, MemoryConsumer::new("one set of everything").register(ctx.memory_pool())));
        let input = self.input.execute(partition, ctx)?;
        Ok(Box::pin(Rows { input, held: self.held.clone(), partition, seen, given: false }))
    }
}

struct Rows {
    input: SendableRecordBatchStream,
    held: Held,
    partition: usize,
    /// Before the total: the bytes so far, and where to get memory for a copy of them.
    seen: Option<(usize, MemoryReservation)>,
    /// After the total: whether the result was handed on.
    given: bool,
}

impl Stream for Rows {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Option<Self::Item>> {
        // Whoever asks again is done with the result, or counts it.
        if self.given {
            *self.held[self.partition].lock().unwrap() = None;
        }
        let next = ready!(self.input.as_mut().poll_next(cx));
        match (&next, &mut self.seen) {
            (Some(Ok(b)), Some((seen, _))) => {
                *seen += bytes(b);
                return Poll::Ready(next.map(|b| b.and_then(tight)));
            }
            (Some(Ok(_)), None) => self.given = true,
            (None, Some(_)) => {
                let (seen, room) = self.seen.take().unwrap();
                room.try_grow(seen)?;
                *self.held[self.partition].lock().unwrap() = Some(room);
            }
            _ => {}
        }
        Poll::Ready(next)
    }
}

impl RecordBatchStream for Rows {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}
