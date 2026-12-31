//! Running plans on DataFusion, including what to do when memory runs out.
#[cfg(not(target_family = "wasm"))]
mod after;
pub mod arrange;
mod budget;
mod checked;
#[cfg(not(target_family = "wasm"))]
mod codes;
#[cfg(not(target_family = "wasm"))]
mod counted;
pub mod every;
mod expand;
pub mod functions;
pub mod given;
mod group;
pub mod json;
pub mod keys;
#[cfg(not(target_family = "wasm"))]
mod late;
#[cfg(not(target_family = "wasm"))]
mod narrow;
#[cfg(not(target_family = "wasm"))]
mod odds;
#[cfg(not(target_family = "wasm"))]
mod once;
pub mod only;
#[cfg(not(target_family = "wasm"))]
mod order;
#[cfg(not(target_family = "wasm"))]
mod pairs;
pub mod reading;
pub mod room;
mod same;
mod sets;
#[cfg(not(target_family = "wasm"))]
mod share;
#[cfg(not(target_family = "wasm"))]
mod tell;
mod texts;
pub mod total;
mod turns;
pub mod vector;
mod whole;
mod within;

pub use budget::{Budget, Limits};
pub use checked::Checked;
pub use expand::Expand;

use crate::error::{Error, Result};
use datafusion::arrow::array::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::DataFusionError;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool, TrackConsumersPool};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::execution::{SendableRecordBatchStream, SessionState, SessionStateDefaults};
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::{Optimizer, OptimizerRule};
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, execute_stream};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use std::sync::Arc;

#[derive(Clone, Debug, Default)]
pub struct Options {
    /// Bytes the engine may use for joins, sorts and grouping. Unlimited when absent.
    pub memory: Option<usize>,
    pub threads: Option<usize>,
    pub limits: Limits,
    /// Take shortcuts meant for large tables on small ones too, so that tests can reach them.
    pub eager: bool,
    /// Files that are only in memory. If there are any, tables are looked for there first.
    pub files: Option<given::Files>,
}

/// How a query is run. Each one needs less memory than the one before, and is slower.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Groups and hash tables for joins stay in memory.
    Hash,
    /// Joins sort both sides instead, and sorts can use the disk.
    Sort,
    /// The same with as few parts as DataFusion's sorted joins allow, so less has to share the memory.
    TwoParts,
}

/// Rows handled at a time. Twice DataFusion's usual, which suits grouping by many keys.
const BATCH: usize = 16384;

pub struct Engine {
    ctx: SessionContext,
    /// Opens files to see what is in them, which doesn't count as reading data.
    files: SessionContext,
    options: Options,
    memory: Option<Arc<dyn MemoryPool>>,
    pub budget: Arc<Budget>,
}

/// Steps of DataFusion's optimizer that look for what Rustle's plans never have: subqueries, joins that look back at the
/// other side, unions, and fields of nested columns in files. Each one goes over the whole plan to find that out.
const NEVER: [&str; 8] = [
    "rewrite_set_comparison",
    "optimize_unions",
    "unions_to_filter",
    "decorrelate_predicate_subquery",
    "scalar_subquery_to_join",
    "decorrelate_lateral_join",
    "extract_leaf_expressions",
    "push_down_leaf_projections",
];

#[derive(Debug)]
struct Planner;

#[async_trait::async_trait]
impl datafusion::execution::context::QueryPlanner for Planner {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        session: &dyn datafusion::catalog::Session,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let p = DefaultPhysicalPlanner::with_extension_planners(vec![
            Arc::new(expand::ExpandPlanner),
            Arc::new(checked::CheckedPlanner),
        ]);
        p.create_physical_plan(plan, session).await
    }
}

#[cfg_attr(target_family = "wasm", allow(unused_variables))]
/// `nested` says that rows have sets in them, and may be large.
fn state(
    o: &Options,
    mode: Mode,
    nested: bool,
    memory: &Option<Arc<dyn MemoryPool>>,
    budget: &Arc<Budget>,
) -> Result<SessionState> {
    let mut config = SessionConfig::new().with_batch_size(BATCH);
    if let Some(n) = o.threads {
        config = config.with_target_partitions(n);
    }
    // With one part, DataFusion joins by hashing whatever it's told.
    if mode == Mode::TwoParts || mode == Mode::Sort && config.target_partitions() < 2 {
        config = config.with_target_partitions(2);
    }
    let opts = config.options_mut();
    opts.extensions.insert(room::Room::new(o));
    // DataFusion's two planners disagree on whether `if x > y then x else 1` can be missing, and stop at that. It can't.
    opts.execution.skip_physical_aggregate_schema_check = true;
    opts.optimizer.prefer_hash_join = mode == Mode::Hash;
    // Drops rows as they are read. The filter can come from a join, once it knows which keys it needs.
    opts.execution.parquet.pushdown_filters = true;
    opts.execution.parquet.max_in_list_size = keys::FEW;
    if let Some(m) = o.memory {
        // Each sort sets this much aside for its final merge, so it has to shrink with the budget.
        let share = m / (config.target_partitions() * 16);
        config = config.with_sort_spill_reservation_bytes(share.clamp(64 << 10, 10 << 20));
        if mode != Mode::Hash {
            // A sorted join writes out the sets of a whole batch at once, which nobody counts.
            let rows = if nested { (m >> 18).clamp(64, 1024) } else { (m >> 14).clamp(512, 8192) };
            config = config.with_batch_size(rows);
        }
    }
    let disk = DiskManagerBuilder::default().with_mode(DiskManagerMode::OsTmpDirectory);
    let mut env = RuntimeEnvBuilder::new().with_disk_manager_builder(disk);
    if let Some(pool) = memory {
        env = env.with_memory_pool(pool.clone());
    }
    let env = env.build_arc()?;
    if let Some(files) = &o.files {
        env.register_object_store(ObjectStoreUrl::parse(given::PLACE)?.as_ref(), files.0.clone());
    }
    #[cfg(not(target_family = "wasm"))]
    env.register_object_store(
        ObjectStoreUrl::local_filesystem().as_ref(),
        Arc::new(counted::Counted::new(budget.clone())),
    );
    let mut rules = PhysicalOptimizer::new().rules;
    if mode == Mode::Hash {
        let files = env.cache_manager.get_file_metadata_cache();
        rules.insert(1, Arc::new(group::UseGroupExec { eager: o.eager, files }));
        rules.insert(2, Arc::new(within::UseWithinExec));
        #[cfg(not(target_family = "wasm"))]
        rules.push(Arc::new(codes::UseCodes { files: env.cache_manager.get_file_metadata_cache(), eager: o.eager }));
        #[cfg(not(target_family = "wasm"))]
        rules.push(Arc::new(tell::TellKeys { files: env.cache_manager.get_file_metadata_cache(), eager: o.eager }));
    }
    #[cfg(not(target_family = "wasm"))]
    {
        // Small files are cut up too when every table is to be treated as a large one.
        let least = if o.eager { 1 } else { share::LEAST };
        rules.push(Arc::new(late::FilterLate {
            files: env.cache_manager.get_file_metadata_cache(),
            least,
            eager: o.eager,
        }));
    }
    let mut steps = Optimizer::new().rules;
    steps.retain(|r| !NEVER.contains(&r.name()));
    let clock: Arc<dyn OptimizerRule + Send + Sync> = Arc::new(turns::Clock(budget.clone()));
    let steps = steps.into_iter().flat_map(|r| [clock.clone(), r]).collect();
    Ok(SessionStateBuilder::new()
        .with_optimizer_rules(steps)
        .with_config(config)
        .with_runtime_env(env)
        // Registering the hundreds of functions for SQL takes longer than planning a query. Rustle's plans hold the
        // functions they use, and the optimizer only looks up a few totals by name.
        .with_aggregate_functions(SessionStateDefaults::default_aggregate_functions())
        .with_physical_optimizer_rules(rules)
        .with_query_planner(Arc::new(Planner))
        .build())
}

fn out_of_memory(e: &DataFusionError) -> bool {
    matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) || e.to_string().contains("Not enough memory")
}

/// `sort | take n` keeps the best `n` rows in memory and can't move them to disk. When `n` is large, sorting
/// everything and stopping early needs less memory. It's also faster, unless `n` is a tiny share of the rows.
fn sort_everything(plan: Arc<dyn ExecutionPlan>, mode: Mode) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    let changed = plan.transform_up(|p| {
        let any: &dyn std::any::Any = p.as_ref();
        let Some(sort) = any.downcast_ref::<SortExec>() else { return Ok(Transformed::no(p)) };
        let Some(n) = sort.fetch() else { return Ok(Transformed::no(p)) };
        let worth_it = if mode == Mode::Hash {
            n > 20_000 && group::row_count(sort.input())?.is_some_and(|rows| rows / 1000 < n)
        } else {
            n > 1000
        };
        if !worth_it {
            return Ok(Transformed::no(p));
        }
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

/// Whether any step of a plan has rows with sets in them.
fn nested(plan: &LogicalPlan) -> bool {
    plan.exists(|p| Ok(sets::has_sets(p.schema().as_arrow()))).unwrap_or(true)
}

/// Whether a plan gives its rows in an order that was asked for.
fn is_sorted(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort(_) => true,
        LogicalPlan::Projection(p) => is_sorted(&p.input),
        LogicalPlan::Limit(l) => is_sorted(&l.input),
        _ => false,
    }
}

/// DataFusion hands sorted rows out to all threads again if something is left to compute for each of them, and takes
/// them back in whichever order they are done. This leaves that step out.
fn keep_order(plan: Arc<dyn ExecutionPlan>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    if let Some(r) = group::down::<RepartitionExec>(&plan)
        && r.input().output_partitioning().partition_count() == 1
    {
        return keep_order(r.input().clone());
    }
    let passes = group::down::<ProjectionExec>(&plan).is_some() || group::down::<GlobalLimitExec>(&plan).is_some();
    if !passes {
        return Ok(plan);
    }
    let below = keep_order(plan.children()[0].clone())?;
    group::with_children(plan, vec![below])
}

impl Engine {
    pub fn new(options: Options) -> Result<Engine> {
        let memory = options.memory.map(|m| {
            let most = std::num::NonZeroUsize::new(3).unwrap();
            Arc::new(TrackConsumersPool::new(FairSpillPool::new(m), most)) as Arc<dyn MemoryPool>
        });
        Engine::sharing(options, memory)
    }

    /// An engine with its limits unused. Both take from the same memory.
    pub fn again(&self) -> Result<Engine> {
        Engine::sharing(self.options.clone(), self.memory.clone())
    }

    fn sharing(options: Options, memory: Option<Arc<dyn MemoryPool>>) -> Result<Engine> {
        let budget = Budget::new(options.limits);
        let ctx = SessionContext::new_with_state(state(&options, Mode::Hash, false, &memory, &budget)?);
        let free = Budget::new(Limits::default());
        let files = if options.limits.read.is_none() {
            ctx.clone()
        } else {
            SessionContext::new_with_state(state(&options, Mode::Hash, false, &memory, &free)?)
        };
        Ok(Engine { ctx, files, options, memory, budget })
    }

    /// Files that are only in memory.
    pub fn given(&self) -> Option<&given::Files> {
        self.options.files.as_ref()
    }

    /// How many threads to use.
    pub fn threads(&self) -> usize {
        let all =
            if cfg!(target_family = "wasm") { 1 } else { std::thread::available_parallelism().map_or(1, |n| n.get()) };
        self.options.threads.unwrap_or(all)
    }

    /// For opening files.
    pub fn context(&self) -> &SessionContext {
        &self.files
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

    pub fn memory_limit(&self) -> Option<usize> {
        self.options.memory
    }

    /// Waits until the parts of a run that failed have stopped, and gives their memory back to the system. Without this
    /// the next run would need its memory on top of theirs.
    async fn start_over(&self) {
        // Other queries can use the same memory, so it may never be all free.
        #[cfg(not(target_family = "wasm"))]
        for _ in 0..50 {
            if self.memory.as_ref().is_none_or(|m| m.reserved() == 0) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        // SAFETY: this is allowed at any time, and changes nothing that is in use.
        #[cfg(not(target_family = "wasm"))]
        unsafe {
            libmimalloc_sys::mi_collect(true)
        }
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
                        let why = e.strip_backtrace();
                        // What follows is about the settings of DataFusion, which aren't those of Rustle.
                        let why = why.split(" Consider ").next().unwrap();
                        return Err(Error::Engine(format!(
                            "this query needs more than the {m} MB it was given: {why}"
                        )));
                    }
                    self.start_over().await;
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

    async fn physical(ctx: &SessionContext, plan: &LogicalPlan) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let mut state = ctx.state();
        let physical = loop {
            let e = match state.create_physical_plan(plan).await {
                Ok(physical) => break physical,
                Err(e) => e,
            };
            // A step may no longer show how rows are divided or sorted, after an earlier one relied on that. Moving a
            // projection into a join can hide the column that rows are divided by, and reading decimals in 64 bits that
            // a column has a single value. DataFusion checks it in the end and names the step. Without that one such a
            // query runs a little slower, but it runs.
            let text = e.to_string();
            let mut rules = state.physical_optimizers().to_vec();
            let n = rules.len();
            rules.retain(|r| !text.contains(&format!("stopped holding after physical optimizer rule '{}'", r.name())));
            if rules.len() == n {
                return Err(e);
            }
            state = SessionStateBuilder::new_from_existing(state).with_physical_optimizer_rules(rules).build();
        };
        if is_sorted(plan) { keep_order(physical) } else { Ok(physical) }
    }

    async fn stream(&self, plan: &LogicalPlan, mode: Mode) -> std::result::Result<SendableRecordBatchStream, Failure> {
        let ctx = if mode == Mode::Hash {
            self.ctx.clone()
        } else {
            SessionContext::new_with_state(
                state(&self.options, mode, nested(plan), &self.memory, &self.budget).map_err(Failure::Output)?,
            )
        };
        let physical = sort_everything(Engine::physical(&ctx, plan).await?, mode)?;
        if is_sorted(plan) {
            // Threads have to be brought together in order, and nothing above here does that.
            debug_assert_eq!(physical.output_partitioning().partition_count(), 1);
        }
        let physical = turns::take(whole::count(sets::share(physical, &self.options)?)?, &self.budget)?;
        Ok(execute_stream(physical, ctx.task_ctx())?)
    }

    /// The columns a plan needs of each table, once it is as short as it gets.
    pub fn reads(&self, plan: &LogicalPlan) -> Result<Vec<(String, String)>> {
        let mut out = vec![];
        self.ctx.state().optimize(plan)?.apply_with_subqueries(|p| {
            if let LogicalPlan::TableScan(t) = p {
                let table = t.table_name.table().to_string();
                out.extend(t.projected_schema.fields().iter().map(|f| (table.clone(), f.name().clone())));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(out)
    }

    /// The plan DataFusion would run, as text.
    pub async fn explain(&self, plan: LogicalPlan) -> Result<String> {
        let p = Engine::physical(&self.ctx, &plan).await?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Database, compile, write_json};
    use std::fmt::Write;

    /// `WithinExec` against DataFusion comparing everything, where ranges overlap, hold each other, and end early.
    #[tokio::test(flavor = "multi_thread")]
    async fn ranges_agree_with_datafusion() {
        let mut rows = String::from("id,x,low,high\n");
        for i in 0..900i64 {
            let r = (group::mix(i) >> 1) as i64;
            let some = |x: i64| if (r + x) % 11 == 0 { String::new() } else { x.to_string() };
            let low = r / 1000 % 300;
            writeln!(rows, "{i},{},{},{}", some(r % 300), some(low), some(low + r / 7 % 40 - 5)).unwrap();
        }
        let dir = std::env::temp_dir().join(format!("rustle-{}-within", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("t.csv"), rows).unwrap();
        let mut db = Database::open(&dir, Options { threads: Some(4), ..Options::default() }).unwrap();
        db.check = false;
        let ranges = "(t | flatten low as a | flatten high as b | select { id, a, b }) as r";
        for (low, high, more) in [(">=", "<", ""), (">", "<=", ""), (">=", "<=", " && id != r.id"), (">", "<", "")] {
            let inner = format!("t | flatten x as v | where v {low} r.a && v {high} r.b{more}");
            let q = format!(
                "table t {{ key id: Int  x: Int?  low: Int?  high: Int? }}\n{ranges} | flatten ({inner} | select {{ i: id }}) as o | select {{ r.id, o.i }}"
            );
            let plan = db.plan(&compile(&q).unwrap(), &Default::default()).await.unwrap();
            assert!(db.explain(plan.clone()).await.unwrap().contains("WithinExec"), "{q}");
            let mut answers = vec![];
            for mode in [Mode::Hash, Mode::Sort] {
                let mut out = vec![];
                let r = db.engine.attempt(&plan, mode, &mut false, &mut |b| write_json(&b, &mut out)).await;
                assert!(r.is_ok(), "{q}: {mode:?}");
                let mut lines: Vec<String> = String::from_utf8(out).unwrap().lines().map(String::from).collect();
                lines.sort_unstable();
                answers.push(lines);
            }
            assert!(answers[0].len() > 10_000 && answers[0] == answers[1], "{q}");
        }
    }

    /// `GroupExec` against DataFusion's own grouping and joins, on enough rows for threads to share its table and
    /// for keys of every kind: in order, shuffled, far apart, below zero, missing, and short and long texts.
    #[tokio::test(flavor = "multi_thread")]
    async fn grouping_agrees_with_datafusion() {
        let n = 40_000i64;
        let mut rows = String::from("id,ref,near,far,few,word,long,day,x,p\n");
        for i in 0..n {
            let r = (group::mix(i) >> 1) as i64;
            let some = |x: String| if r % 11 == 0 { String::new() } else { x };
            let (near, far) = (some(format!("{}", r % 20_000 - 9)), some(format!("{}", (r % 16_000) << 40)));
            let (word, long) = (some(format!("w{}", r % 12_000)), format!("a long text with number {}", r % 13_000));
            let day = format!("{}-{:02}-{:02}", 1960 + r % 90, 1 + r % 12, 1 + r % 28);
            let p = format!("{}.{:02}", r % 1000, r % 97);
            writeln!(rows, "{i},{},{near},{far},{},{word},{long},{day},{},{p}", r % n, r % 5, r % 1_000_003).unwrap();
        }
        let dir = std::env::temp_dir().join(format!("rustle-{}-group", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("t.csv"), rows).unwrap();
        let mut db = Database::open(&dir, Options { threads: Some(4), ..Options::default() }).unwrap();
        db.check = false;
        let schema = "table t { key id: Id  ref: t  near: Int?  far: Int?  few: Int  word: Text?  long: Text  day: Date
            x: Int  p: Decimal  back: many t via ref }\n";
        let totals = "n: rows | count, s: rows | sum(x), a: rows | avg(p), z: rows | sum(p), m: rows | max(x)";
        let mut queries: Vec<String> = ["near", "far", "few", "word", "long", "day"]
            .iter()
            .map(|k| format!("t | group {k} as k | select {{ k, {totals} }}"))
            .collect();
        queries.push("t | select { id, s: back | sum(x), m: back | min(p), e: back | empty }".into());
        queries.push("t | where few == 3 | select { id, s: back | where x > 9 | sum(x) }".into());
        for q in queries {
            let plan = db.plan(&compile(&format!("{schema}{q}")).unwrap(), &Default::default()).await.unwrap();
            assert!(db.explain(plan.clone()).await.unwrap().contains("GroupExec"), "{q}");
            let mut answers = vec![];
            for mode in [Mode::Hash, Mode::Sort] {
                let mut out = vec![];
                let r = db.engine.attempt(&plan, mode, &mut false, &mut |b| write_json(&b, &mut out)).await;
                if let Err(Failure::Engine(e)) = r {
                    panic!("{q}: {mode:?}: {e}");
                }
                let mut lines: Vec<String> = String::from_utf8(out).unwrap().lines().map(String::from).collect();
                lines.sort_unstable();
                answers.push(lines);
            }
            assert!(!answers[0].is_empty() && answers[0] == answers[1], "{q}");
        }
    }

    /// Threads hand their sets over to 64 parts, and each part once counted the items of all the others.
    #[tokio::test(flavor = "multi_thread")]
    async fn sets_of_groups_are_counted_once() {
        let rows: String = (0..60_000).map(|i| format!("{i},{},{i}\n", i / 3)).collect();
        let dir = std::env::temp_dir().join(format!("rustle-{}-once", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("t.csv"), format!("id,ref,x\n{rows}")).unwrap();
        let options = Options { threads: Some(4), memory: Some(15 << 20), ..Options::default() };
        let mut db = Database::open(&dir, options).unwrap();
        db.check = false;
        let q = "table t { key id: Id  ref: t  x: Int  back: many t via ref }\nt | select { id, b: back | select { id, x } }";
        let plan = db.plan(&compile(q).unwrap(), &Default::default()).await.unwrap();
        assert!(db.explain(plan.clone()).await.unwrap().contains("GroupExec"));
        // The first way to run it, before those that need less.
        let mut n = 0;
        let mut count = |b: RecordBatch| {
            n += b.num_rows();
            Ok(())
        };
        let r = db.engine.attempt(&plan, Mode::Hash, &mut false, &mut count).await;
        if let Err(Failure::Engine(e)) = r {
            panic!("{e}");
        }
        assert_eq!(n, 60_000);
    }
}
