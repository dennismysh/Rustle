//! Running plans on DataFusion, including what to do when memory runs out.
mod expand;
pub mod functions;

pub use expand::Expand;

use crate::error::{Error, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{FairSpillPool, TrackConsumersPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::execution::{SendableRecordBatchStream, SessionState};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use std::sync::Arc;

#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Bytes the engine may use for joins, sorts and grouping. Unlimited when absent.
    pub memory: Option<usize>,
    pub threads: Option<usize>,
}

/// How a query is run. Each one needs less memory than the one before, and is slower.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Joins build a hash table in memory, which DataFusion can't move to disk.
    Hash,
    /// Joins sort both sides instead, and sorts can use the disk.
    Sort,
    /// The same with as few parts as DataFusion's sorted joins allow, so less has to share the memory.
    TwoParts,
}

pub struct Engine {
    ctx: SessionContext,
    options: Options,
}

#[derive(Debug)]
struct Planner;

#[async_trait::async_trait]
impl datafusion::execution::context::QueryPlanner for Planner {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        session: &dyn datafusion::catalog::Session,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let p = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(expand::ExpandPlanner)]);
        p.create_physical_plan(plan, session).await
    }
}

fn state(o: &Options, mode: Mode) -> Result<SessionState> {
    let mut config = SessionConfig::new();
    if let Some(n) = o.threads {
        config = config.with_target_partitions(n);
    }
    // With one part, DataFusion joins by hashing whatever it's told.
    if mode == Mode::TwoParts || mode == Mode::Sort && config.target_partitions() < 2 {
        config = config.with_target_partitions(2);
    }
    let opts = config.options_mut();
    opts.optimizer.prefer_hash_join = mode == Mode::Hash;
    if let Some(m) = o.memory {
        // Each sort sets this much aside for its final merge, so it has to shrink with the budget.
        let share = m / (config.target_partitions() * 16);
        config = config.with_sort_spill_reservation_bytes(share.clamp(64 << 10, 10 << 20));
        if mode != Mode::Hash {
            config = config.with_batch_size((m >> 14).clamp(512, 8192));
        }
    }
    let disk = DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory);
    let mut env = RuntimeEnvBuilder::new().with_disk_manager_builder(disk);
    if let Some(m) = o.memory {
        let pool = TrackConsumersPool::new(FairSpillPool::new(m), std::num::NonZeroUsize::new(3).unwrap());
        env = env.with_memory_pool(Arc::new(pool));
    }
    Ok(SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(env.build_arc()?)
        .with_default_features()
        .with_query_planner(Arc::new(Planner))
        .build())
}

fn out_of_memory(e: &DataFusionError) -> bool {
    matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) || e.to_string().contains("Not enough memory")
}

/// `sort | take n` keeps the best `n` rows in memory and can't move them to disk. When `n` is large,
/// sorting everything and stopping early needs less.
fn sort_on_disk(plan: Arc<dyn ExecutionPlan>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    let changed = plan.transform_up(|p| {
        let any: &dyn std::any::Any = p.as_ref();
        let Some(sort) = any.downcast_ref::<SortExec>() else { return Ok(Transformed::no(p)) };
        let Some(n) = sort.fetch().filter(|n| *n > 1000) else { return Ok(Transformed::no(p)) };
        let parts = sort.preserve_partitioning();
        let all = Arc::new(sort.with_fetch(None));
        Ok(Transformed::yes(if parts {
            Arc::new(LocalLimitExec::new(all, n)) as _
        } else {
            Arc::new(GlobalLimitExec::new(all, 0, Some(n))) as _
        }))
    })?;
    Ok(changed.data)
}

impl Engine {
    pub fn new(options: Options) -> Result<Engine> {
        Ok(Engine { ctx: SessionContext::new_with_state(state(&options, Mode::Hash)?), options })
    }

    /// For reading files.
    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }

    pub async fn collect(&self, plan: LogicalPlan) -> Result<Vec<RecordBatch>> {
        let mut out = vec![];
        self.run(plan, |b| {
            out.push(b);
            Ok(())
        })
        .await?;
        Ok(out)
    }

    /// Runs a plan, handing over each batch as it arrives. A run that hits the memory limit before
    /// producing anything starts again in a mode that needs less.
    pub async fn run(&self, plan: LogicalPlan, mut each: impl FnMut(RecordBatch) -> Result<()>) -> Result<()> {
        for mode in [Mode::Hash, Mode::Sort, Mode::TwoParts] {
            let mut sent = false;
            let r = self.attempt(&plan, mode, &mut sent, &mut each).await;
            match r {
                Err(Failure::Engine(e)) if out_of_memory(&e) => {
                    if mode == Mode::TwoParts || sent {
                        let m = self.options.memory.unwrap_or(0) >> 20;
                        return Err(Error::Engine(format!(
                            "this query needs more than the {m} MB it was given: {}",
                            e.strip_backtrace()
                        )));
                    }
                }
                Err(Failure::Engine(e)) => return Err(e.into()),
                Err(Failure::Output(e)) => return Err(e),
                Ok(()) => return Ok(()),
            }
        }
        unreachable!()
    }

    async fn attempt(
        &self,
        plan: &LogicalPlan,
        mode: Mode,
        sent: &mut bool,
        each: &mut impl FnMut(RecordBatch) -> Result<()>,
    ) -> std::result::Result<(), Failure> {
        let mut rows = self.stream(plan, mode).await?;
        while let Some(b) = rows.next().await {
            let b = b?;
            if b.num_rows() > 0 {
                *sent = true;
                each(b).map_err(Failure::Output)?;
            }
        }
        Ok(())
    }

    async fn stream(&self, plan: &LogicalPlan, mode: Mode) -> std::result::Result<SendableRecordBatchStream, Failure> {
        let ctx = if mode == Mode::Hash {
            self.ctx.clone()
        } else {
            SessionContext::new_with_state(state(&self.options, mode).map_err(Failure::Output)?)
        };
        let mut physical = ctx.state().create_physical_plan(plan).await?;
        if mode != Mode::Hash {
            physical = sort_on_disk(physical)?;
        }
        Ok(execute_stream(physical, ctx.task_ctx())?)
    }

    /// The plan DataFusion would run, as text.
    pub async fn explain(&self, plan: LogicalPlan) -> Result<String> {
        let p = self.ctx.state().create_physical_plan(&plan).await?;
        Ok(datafusion::physical_plan::displayable(p.as_ref()).indent(false).to_string())
    }
}

enum Failure {
    Engine(DataFusionError),
    Output(Error),
}

impl From<DataFusionError> for Failure {
    fn from(e: DataFusionError) -> Self {
        Failure::Engine(e)
    }
}
