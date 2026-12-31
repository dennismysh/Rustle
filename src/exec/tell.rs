//! Telling the larger side of a join which keys the smaller side has.
//!
//! The smaller side is read first. DataFusion does pass its keys on, but looks each one up by hashing it, which takes
//! longer than reading it did. Here the rows are dropped by a bit for each key, right after reading them, and only the
//! rest have to be looked up.
use super::group::{GroupExec, Outer, Phys, Plan, column, down, with_children};
use super::keys::{Others, Place, Set, Wanted, read_wanted};
use super::odds;
use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{JoinType, NullEquality, Result};
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use futures::StreamExt;
use futures::stream::poll_fn;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::task::{Poll, ready};

/// Groups with a larger share of all keys than this wouldn't drop enough to be worth it.
const MOST: f64 = 0.5;

pub struct TellKeys {
    pub files: Arc<FileMetadataCache>,
    pub eager: bool,
}

impl fmt::Debug for TellKeys {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("TellKeys")
    }
}

impl PhysicalOptimizerRule for TellKeys {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        self.rewrite(plan)
    }
    fn name(&self) -> &str {
        "tell_keys"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

impl TellKeys {
    fn rewrite(&self, plan: Plan) -> Result<Plan> {
        let plan = match (down::<HashJoinExec>(&plan), down::<GroupExec>(&plan)) {
            (Some(j), _) => joined(&plan, j)?,
            (_, Some(g)) => self.grouped(g)?,
            _ => None,
        }
        .unwrap_or(plan);
        let children = plan.children().into_iter().cloned().map(|c| self.rewrite(c)).collect::<Result<Vec<_>>>()?;
        if children.is_empty() { Ok(plan) } else { with_children(plan, children) }
    }

    fn grouped(&self, g: &GroupExec) -> Result<Option<Plan>> {
        let Some(o) = g.outer.as_ref().filter(|o| o.inner && o.first.is_none()) else { return Ok(None) };
        let few = odds::share(&g.rows, &*self.files).is_some_and(|s| s <= MOST);
        let (true, Some(key)) = (few || self.eager, column(&o.key)) else { return Ok(None) };
        if o.key.data_type(&o.plan.schema())? != DataType::Int64 {
            return Ok(None);
        }
        let wanted = Wanted::default();
        let Some(plan) = read_wanted(&o.plan, key, &wanted)? else { return Ok(None) };
        let outer = Outer { plan, tell: Some(wanted), ..o.clone() };
        Ok(Some(Arc::new(g.with(Some(outer), g.rows.clone(), g.full.clone())?)))
    }
}

/// A join, with rows on the right that only the keys on the left can find.
fn joined(plan: &Plan, j: &HashJoinExec) -> Result<Option<Plan>> {
    use JoinType::*;
    let ([(left, right)], false) = (j.on(), j.null_aware) else { return Ok(None) };
    let Some(key) = column(right) else { return Ok(None) };
    if !matches!(j.join_type(), Inner | Left | LeftSemi | LeftAnti | RightSemi)
        || left.data_type(&j.left().schema())? != DataType::Int64
        || right.data_type(&j.right().schema())? != DataType::Int64
    {
        return Ok(None);
    }
    // With several parts, DataFusion waits for the last one before it reads the other side, if that uses its keys.
    let whole = j.left().output_partitioning().partition_count() == 1;
    let wanted: Wanted = Place::beside(if whole { Others::Drop } else { Others::Keep }).into();
    let Some(from) = read_wanted(j.right(), key, &wanted)? else { return Ok(None) };
    let nulls = j.null_equality() == NullEquality::NullEqualsNull;
    let left = Arc::new(TellExec::new(j.left().clone(), left.clone(), nulls, wanted));
    with_children(plan.clone(), vec![left, from]).map(Some)
}

/// Keys seen so far, by how many partitions are done.
#[derive(Debug, Default)]
struct Seen {
    done: usize,
    keys: Vec<Int64Array>,
    mem: Vec<MemoryReservation>,
}

/// Passes rows on as they are, and tells their keys once it has seen all of them. A join waits for all rows of its
/// smaller side before it asks for the first one of the other.
#[derive(Debug)]
struct TellExec {
    rows: Plan,
    key: Phys,
    nulls: bool,
    wanted: Wanted,
    seen: Arc<Mutex<Seen>>,
}

impl TellExec {
    fn new(rows: Plan, key: Phys, nulls: bool, wanted: Wanted) -> TellExec {
        TellExec { rows, key, nulls, wanted, seen: Default::default() }
    }
}

impl DisplayAs for TellExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TellExec: {}", self.key)
    }
}

impl ExecutionPlan for TellExec {
    fn name(&self) -> &str {
        "TellExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.rows.properties()
    }
    fn children(&self) -> Vec<&Plan> {
        vec![&self.rows]
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Phys) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(self: Arc<Self>, mut c: Vec<Plan>, _: ReplaceChildrenOptions) -> Result<Plan> {
        Ok(Arc::new(TellExec::new(c.pop().unwrap(), self.key.clone(), self.nulls, self.wanted.clone())))
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Plan>) -> Result<Plan> {
        self.replace_children(c, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let mut rows = self.rows.execute(partition, ctx.clone())?;
        let (key, nulls, wanted, seen) = (self.key.clone(), self.nulls, self.wanted.clone(), self.seen.clone());
        let mut mem = MemoryConsumer::new("Keys").register(ctx.memory_pool());
        let parts = self.rows.output_partitioning().partition_count();
        let mut keys = Some(vec![]);
        let out = poll_fn(move |ctx| -> Poll<Option<Result<RecordBatch>>> {
            let next = ready!(rows.poll_next_unpin(ctx));
            let Some(b) = next else {
                // Without room for the keys, the other side reads all of its rows.
                let Some(keys) = keys.take() else { return Poll::Ready(None) };
                let mut seen = seen.lock().unwrap();
                seen.done += 1;
                seen.keys.extend(keys);
                seen.mem.push(mem.take());
                if seen.done == parts {
                    let set = Set::new(std::mem::take(&mut seen.keys).iter(), nulls);
                    if mem.try_grow(set.bytes()).is_ok()
                        && let Err(e) = wanted.fill(set)
                    {
                        return Poll::Ready(Some(Err(e)));
                    }
                    seen.mem.push(mem.take());
                }
                return Poll::Ready(None);
            };
            let b = b?;
            if let Some(all) = &mut keys {
                let k = key.evaluate(&b)?.into_array(b.num_rows())?;
                if mem.try_grow(b.num_rows() * 8).is_ok() {
                    all.push(k.as_primitive::<Int64Type>().clone());
                } else {
                    keys = None;
                }
            }
            Poll::Ready(Some(Ok(b)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), out)))
    }
}
