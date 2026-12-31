//! Lets other work have a turn, and looks at the clock.
//!
//! A task that never waits keeps its thread, so a few of them stop everything else: other queries, and the timer that
//! would end them. DataFusion gives way after every 128 batches it read. But a join can turn one batch into billions of
//! rows, and collecting sets can take many milliseconds a batch, so those parts pause by the clock.
use super::budget::Budget;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::instant::Instant;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, ReplaceChildrenOptions,
};
use futures::Stream;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

type Plan = Arc<dyn ExecutionPlan>;

/// How long a part may work before others get a turn.
const TURN: Duration = Duration::from_millis(20);

/// The last change to a plan, since others look for parts by their type.
pub fn take(plan: Plan, budget: &Arc<Budget>) -> Result<Plan> {
    let pause =
        |p: Plan| -> Plan { if p.is::<Pauses>() { p } else { Arc::new(Pauses { input: p, budget: budget.clone() }) } };
    let changed = plan.transform_up(|p| {
        let grows = p.is::<CrossJoinExec>()
            || p.is::<NestedLoopJoinExec>()
            || p.is::<HashJoinExec>()
            || p.is::<SortMergeJoinExec>()
            || p.is::<UnnestExec>()
            || p.is::<super::within::WithinExec>();
        if grows {
            return Ok(Transformed::yes(pause(p)));
        }
        if p.is::<AggregateExec>() || p.is::<SortExec>() {
            let same = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep);
            let inputs = p.children().into_iter().cloned().map(pause).collect();
            return Ok(Transformed::yes(p.replace_children(inputs, same)?));
        }
        Ok(Transformed::no(p))
    })?;
    Ok(changed.data)
}

/// Changes nothing. Between the steps of the optimizer, it stops a query whose time is up.
#[derive(Debug)]
pub struct Clock(pub Arc<Budget>);

impl OptimizerRule for Clock {
    fn name(&self) -> &str {
        "clock"
    }
    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        match self.0.passed() {
            Some(e) => Err(DataFusionError::External(Box::new(e))),
            None => Ok(Transformed::no(plan)),
        }
    }
}

/// Hands on its rows as they are.
#[derive(Debug)]
struct Pauses {
    input: Plan,
    budget: Arc<Budget>,
}

impl DisplayAs for Pauses {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Pauses")
    }
}

impl ExecutionPlan for Pauses {
    fn name(&self) -> &str {
        "Pauses"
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
        Ok(Arc::new(Pauses { input: c.remove(0), budget: self.budget.clone() }))
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Plan>) -> Result<Plan> {
        self.replace_children(c, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, ctx)?;
        Ok(Box::pin(Turns { input, budget: self.budget.clone(), since: None }))
    }
}

struct Turns {
    input: SendableRecordBatchStream,
    budget: Arc<Budget>,
    /// When this turn began.
    since: Option<Instant>,
}

impl Stream for Turns {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Option<Self::Item>> {
        if self.since.get_or_insert_with(Instant::now).elapsed() > TURN {
            if let Some(e) = self.budget.passed() {
                return Poll::Ready(Some(Err(DataFusionError::External(Box::new(e)))));
            }
            self.since = None;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let next = self.input.as_mut().poll_next(cx);
        if next.is_pending() {
            self.since = None;
        }
        next
    }
}

impl RecordBatchStream for Turns {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}
