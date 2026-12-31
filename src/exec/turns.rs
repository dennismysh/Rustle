//! Lets other work have a turn.
//!
//! A task that never waits keeps its thread, so a few of them stop everything else: other queries, and the clock that
//! would end them. DataFusion makes the parts that read data give way now and then. But a join can turn one batch it
//! read into billions of rows, so these have to give way too.
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::unnest::UnnestExec;
use std::sync::Arc;

/// The last rule, since others look for joins by their type.
#[derive(Debug)]
pub struct TakeTurns;

impl PhysicalOptimizerRule for TakeTurns {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let changed = plan.transform_up(|p| {
            let grows = p.is::<CrossJoinExec>()
                || p.is::<NestedLoopJoinExec>()
                || p.is::<HashJoinExec>()
                || p.is::<SortMergeJoinExec>()
                || p.is::<UnnestExec>()
                || p.is::<super::within::WithinExec>();
            Ok(if grows { Transformed::yes(Arc::new(CooperativeExec::new(p)) as _) } else { Transformed::no(p) })
        })?;
        Ok(changed.data)
    }
    fn name(&self) -> &str {
        "take_turns"
    }
    fn schema_check(&self) -> bool {
        true
    }
}
