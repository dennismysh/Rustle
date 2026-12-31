//! Grouping by one key, and joining the result back to the rows that asked for it, in one step.
//!
//! Every nested query becomes "group the inner rows by a key, then join to the outer rows on that key". Done as
//! two steps, DataFusion hashes and copies every row several times over. Here all threads share one table of
//! groups, cut into parts with a lock each, and outer rows look their group up where it stands.
//!
//! Keys are found through blocks of slots rather than by hashing each one: IDs mostly count up from one, so
//! neighbouring keys share a block. A table whose keys turn out to be far apart switches to hashing, and each
//! distinct text gets a number first.
use super::keys::{IsWanted, Set, Wanted, read_wanted};
use super::only::{is_unique, only};
#[cfg(not(target_family = "wasm"))]
use super::pairs;
use super::same;
use super::sets::{self, Store};
use super::texts::{Seen, Texts};
use super::total;
use crate::store::scan::RemoteExec;
use datafusion::arrow::array::*;
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{cast, concat, interleave, take};
use datafusion::arrow::datatypes::*;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinSide, JoinType, NullEquality, Result, ScalarValue, Statistics};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::DataFusionError;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{ColumnarValue, EmitTo, GroupsAccumulator, Operator};
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr, conjunction};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ReplaceChildrenOptions,
};
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::filter_pushdown::{ChildFilterDescription, FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::{EmbeddedProjection, ProjectionExec, ProjectionExpr, try_embed_projection};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::*;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use hashbrown::HashTable;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use tokio::task::JoinSet;

pub type Plan = Arc<dyn ExecutionPlan>;
pub type Phys = Arc<dyn PhysicalExpr>;

/// Outer rows are few if there are this many times more inner ones.
pub const MANY: usize = 4;
/// So few rows are always read first when that was planned.
pub const LEAST: usize = 10_000;

/// Keys in a block, as a power of two.
const BLOCK: u32 = 8;
const WIDTH: usize = 1 << BLOCK;
/// Parts of the shared table, each with its own lock.
const PARTS: usize = 64;
/// Blocks a part may have before it has to justify them by filling them.
const BLOCKS: usize = if cfg!(test) { 64 } else { 2048 };
/// Groups a thread collects by itself before handing them over. Few groups mean many threads after the same lock.
const LOCAL: usize = if cfg!(test) { 1 << 10 } else { 1 << 16 };
/// Blocks numbered below this are found by position, which costs four bytes each even if they aren't there.
const NEAR: usize = 1 << 18;
/// Slots or totals past which the caches are too small to count on.
pub const FAR: usize = 1 << 17;
/// Keys to look up together.
const AHEAD: usize = 64;
const NONE: u32 = u32::MAX;

pub fn mix(x: i64) -> u64 {
    let m = (x as u64 ^ 0x2545_f491_4f6c_dd1d) as u128 * 0x9e37_79b9_7f4a_7c15;
    (m >> 64) as u64 ^ m as u64
}
/// Which part a block belongs to. Together with `block / PARTS` it says which block that was.
fn part(block: i64) -> usize {
    (block as u64).wrapping_add(mix(block >> PARTS.ilog2())) as usize % PARTS
}

/// Asks the processor to fetch something it will need soon. With tables far larger than its caches, waiting for
/// memory is most of the work, and this lets it wait for many rows at once.
#[inline(always)]
pub fn fetch_soon<T>(v: &[T], i: usize) {
    #[cfg(target_arch = "x86_64")]
    if i < v.len() {
        use std::arch::x86_64::*;
        // SAFETY: `i` is in bounds, and prefetching reads nothing the program can see.
        unsafe { _mm_prefetch::<_MM_HINT_T0>(v.as_ptr().add(i).cast()) }
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = (v, i);
}

/// Gives each distinct key a small number, in the order they appear.
struct Index {
    /// How many low bits of a block's number are the same for every block here.
    shift: u32,
    /// Where each block starts in `slots`, by its number without those bits.
    near: Vec<u32>,
    /// The same for blocks numbered below zero or above `NEAR`.
    blocks: HashTable<(i64, u32)>,
    /// `WIDTH` for each block: the number of the key that belongs there.
    slots: Vec<u32>,
    /// Used instead of blocks when keys are far apart.
    sparse: Option<HashTable<u32>>,
    keys: Vec<i64>,
    /// The number of the missing key, which has no entry in `keys` that can be trusted.
    null: u32,
}

impl Index {
    fn new(shift: u32) -> Index {
        let blocks = HashTable::new();
        Index { shift, near: vec![], blocks, slots: vec![], sparse: None, keys: vec![], null: NONE }
    }

    #[inline]
    fn base(&self, block: i64) -> Option<usize> {
        let near = (block >> self.shift) as u64;
        let b = if near < NEAR as u64 {
            self.near.get(near as usize).copied().filter(|b| *b != NONE)
        } else {
            self.blocks.find(mix(block), |b| b.0 == block).map(|b| b.1)
        };
        b.map(|b| b as usize * WIDTH)
    }

    /// The slot for a key, or `usize::MAX`.
    #[inline]
    fn slot(&self, key: i64) -> usize {
        let at = self.base(key >> BLOCK).map_or(usize::MAX, |b| b + (key as usize & (WIDTH - 1)));
        fetch_soon(&self.slots, at);
        at
    }

    /// The number of a key, given its slot unless keys are hashed.
    #[inline]
    fn find(&self, key: i64, slot: usize) -> u32 {
        match &self.sparse {
            Some(t) => t.find(mix(key), |i| self.keys[*i as usize] == key).copied().unwrap_or(NONE),
            None => self.slots.get(slot).copied().unwrap_or(NONE),
        }
    }

    fn push(&mut self, key: i64) -> u32 {
        self.keys.push(key);
        self.keys.len() as u32 - 1
    }

    /// Makes room for a block. Fails when keys turn out to be far apart, and switches to hashing.
    #[cold]
    fn add_block(&mut self, block: i64) -> bool {
        let n = self.slots.len() / WIDTH;
        if n >= BLOCKS && self.keys.len() < n * WIDTH / 16 {
            self.spread();
            return false;
        }
        let near = (block >> self.shift) as u64;
        if near < NEAR as u64 {
            let near = near as usize;
            if self.near.len() <= near {
                self.near.resize(near + 1, NONE);
            }
            self.near[near] = n as u32;
        } else {
            self.blocks.insert_unique(mix(block), (block, n as u32), |b| mix(b.0));
        }
        self.slots.resize((n + 1) * WIDTH, NONE);
        true
    }

    /// Numbers keys up to the first new one, and says how many that was. While the table is small enough for the
    /// processor's caches, there's nothing to fetch ahead of time.
    fn number_known(&self, keys: &[i64], out: &mut Vec<usize>) -> usize {
        if self.sparse.is_some() {
            return 0;
        }
        let known = |k: &i64| {
            let n = *self.slots.get(self.base(k >> BLOCK)? + (*k as usize & (WIDTH - 1)))?;
            (n != NONE).then_some(n as usize)
        };
        out.reserve(keys.len());
        out.extend(keys.iter().map_while(known));
        out.len()
    }

    /// Numbers a few keys at once.
    fn number(&mut self, keys: &[i64], out: &mut Vec<usize>) {
        if self.sparse.is_none() {
            let mut at = [0; AHEAD];
            for (at, k) in at.iter_mut().zip(keys) {
                *at = self.slot(*k);
                if *at == usize::MAX {
                    if !self.add_block(k >> BLOCK) {
                        return self.number(keys, out);
                    }
                    *at = self.slot(*k);
                }
            }
            for (at, k) in at.iter_mut().zip(keys) {
                let slot = &mut self.slots[*at];
                if *slot == NONE {
                    *slot = self.keys.len() as u32;
                    self.keys.push(*k);
                }
                *at = *slot as usize;
            }
            out.extend_from_slice(&at[..keys.len()]);
            return;
        }
        for k in keys {
            let h = mix(*k);
            let table = self.sparse.as_mut().unwrap();
            if let Some(i) = table.find(h, |i| self.keys[*i as usize] == *k) {
                out.push(*i as usize);
                continue;
            }
            let i = self.keys.len() as u32;
            self.keys.push(*k);
            let keys = &self.keys;
            table.insert_unique(h, i, |i| mix(keys[*i as usize]));
            out.push(i as usize);
        }
    }

    /// Switches to hashing.
    fn spread(&mut self) {
        let mut t = HashTable::with_capacity(self.keys.len() * 2);
        for (i, k) in self.keys.iter().enumerate() {
            if i as u32 != self.null {
                t.insert_unique(mix(*k), i as u32, |i| mix(self.keys[*i as usize]));
            }
        }
        self.sparse = Some(t);
        self.blocks = HashTable::new();
        (self.near, self.slots) = (vec![], vec![]);
    }

    /// The keys by their numbers.
    fn all(&self) -> Int64Array {
        if self.null == NONE {
            return Int64Array::from(self.keys.clone());
        }
        self.keys.iter().enumerate().map(|(i, k)| (i as u32 != self.null).then_some(*k)).collect()
    }

    fn bytes(&self) -> usize {
        let sparse = self.sparse.as_ref().map_or(0, |t| t.capacity() * 6);
        self.blocks.capacity() * 20
            + (self.near.capacity() + self.slots.capacity()) * 4
            + self.keys.capacity() * 8
            + sparse
    }
}

/// Some groups and their totals so far.
struct Table {
    index: Index,
    totals: Vec<Box<dyn GroupsAccumulator>>,
    numbers: Vec<usize>,
    /// The texts behind the last codes, and the number of the group each code belongs to, once it came up.
    codes: Option<(ArrayRef, Vec<u32>)>,
    /// Bytes set aside so far.
    bytes: usize,
    /// Rows added, and how many of them came after `bytes` was last brought up to date.
    seen: usize,
    fresh: usize,
}

impl Table {
    fn new(what: &What, shift: u32) -> Result<Table> {
        let totals = what.aggs.iter().map(|a| a.create_groups_accumulator()).collect::<Result<_>>()?;
        Ok(Table { index: Index::new(shift), totals, numbers: vec![], codes: None, bytes: 0, seen: 0, fresh: 0 })
    }

    /// Adds rows, or totals from another table when `merge` is set.
    fn add(&mut self, keys: &Int64Array, values: &[Vec<ArrayRef>], merge: bool, mem: &MemoryReservation) -> Result<()> {
        self.numbers.clear();
        if keys.null_count() == 0 {
            let mut from = 0;
            if self.index.slots.len() < FAR {
                from = self.index.number_known(keys.values(), &mut self.numbers);
            }
            for k in keys.values()[from..].chunks(AHEAD) {
                self.index.number(k, &mut self.numbers);
            }
        } else {
            for k in keys {
                if let Some(k) = k {
                    self.index.number(&[k], &mut self.numbers);
                    continue;
                }
                if self.index.null == NONE {
                    self.index.null = self.index.push(0);
                }
                self.numbers.push(self.index.null as usize);
            }
        }
        self.total(values, merge, mem)
    }

    /// Adds rows whose keys are codes for texts, none of them missing. Codes mostly stand for the same texts as in
    /// the rows before, so this goes from a code to its group in one step.
    fn add_codes(
        &mut self,
        keys: &Int32DictionaryArray,
        texts: &Texts,
        seen: &mut Seen,
        values: &[Vec<ArrayRef>],
        merge: bool,
        mem: &MemoryReservation,
    ) -> Result<()> {
        let mut known = match self.codes.take() {
            Some((t, known)) if Arc::ptr_eq(&t, keys.values()) => known,
            _ => vec![NONE; keys.values().len()],
        };
        let codes = keys.keys().values();
        let mut find = |known: &[u32]| {
            let mut last = 0;
            self.numbers.clear();
            self.numbers.extend(codes.iter().map(|c| {
                let n = known[*c as usize];
                last = last.max(n);
                n as usize
            }));
            last != NONE
        };
        if !find(&known) {
            let mut new: Vec<i32> = vec![];
            for c in codes {
                let n = &mut known[*c as usize];
                if *n == NONE {
                    // Anything else will do, so that the same code isn't listed twice.
                    *n = 0;
                    new.push(*c);
                }
            }
            let new = Int32Array::from(new);
            let numbers = texts.number_codes(keys.values(), &new, seen)?;
            let mut groups = Vec::with_capacity(new.len());
            for k in numbers.values().chunks(AHEAD) {
                self.index.number(k, &mut groups);
            }
            for (c, g) in new.values().iter().zip(groups) {
                known[*c as usize] = g as u32;
            }
            find(&known);
        }
        self.codes = Some((keys.values().clone(), known));
        self.total(values, merge, mem)
    }

    /// Adds rows to the groups in `numbers`.
    fn total(&mut self, values: &[Vec<ArrayRef>], merge: bool, mem: &MemoryReservation) -> Result<()> {
        let n = self.index.keys.len();
        for (t, v) in self.totals.iter_mut().zip(values) {
            if merge { t.merge_batch(v, &self.numbers, n)? } else { t.update_batch(v, &self.numbers, None, n)? }
        }
        // Asking a total for its size can take as long as it has batches, so ask less often as they pile up.
        self.fresh += self.numbers.len();
        self.seen += self.numbers.len();
        if self.fresh * 16 < self.seen {
            return Ok(());
        }
        self.fresh = 0;
        let bytes = self.index.bytes() + self.totals.iter().map(|t| t.size()).sum::<usize>();
        if bytes > self.bytes {
            mem.try_grow(bytes - self.bytes)?;
            self.bytes = bytes;
        }
        Ok(())
    }
}

/// Totals can be worked out in two rounds, first by one key and then by another that follows from it. In between they
/// are states, which can have several columns each.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Round {
    Only,
    First,
    /// The states are the last columns of the rows.
    Second,
}

/// What to group by and what to compute for each group.
#[derive(Debug, Clone)]
pub struct What {
    pub key: Phys,
    pub aggs: Vec<Arc<AggregateFunctionExpr>>,
    pub round: Round,
    /// The key, then a column for each of `aggs`, or for each of their states in the first round.
    schema: SchemaRef,
    /// The operator's own columns, computed from those.
    pub out: Vec<Phys>,
}

impl What {
    #[cfg(not(target_family = "wasm"))]
    pub fn new(
        key: Phys,
        aggs: Vec<Arc<AggregateFunctionExpr>>,
        round: Round,
        schema: SchemaRef,
        out: Vec<Phys>,
    ) -> What {
        What { key, aggs, round, schema, out }
    }

    /// The columns each total is worked out from. `constants` are those that came up before, to use again.
    fn values(&self, b: &RecordBatch, constants: &mut Constants) -> Result<Vec<Vec<ArrayRef>>> {
        let n = b.num_rows();
        if self.round != Round::Second {
            let mut array = |e: &Phys| match e.evaluate(b)? {
                ColumnarValue::Scalar(x) => constants.column(x, n),
                a => a.into_array(n),
            };
            return self.aggs.iter().map(|a| a.expressions().iter().map(&mut array).collect()).collect();
        }
        let sizes = self.aggs.iter().map(|a| Ok(a.state_fields()?.len())).collect::<Result<Vec<_>>>()?;
        let mut at = b.num_columns() - sizes.iter().sum::<usize>();
        let states = sizes.iter().map(|n| {
            at += n;
            b.columns()[at - n..at].to_vec()
        });
        Ok(states.collect())
    }

    /// The same with averages worked out from sums, where those are wanted too.
    #[cfg(not(target_family = "wasm"))]
    fn without_averages(&self, rows: &Schema) -> Result<Option<What>> {
        let needless = total::averages_from_sums(&self.aggs, rows);
        if self.round != Round::Only || needless.is_empty() {
            return Ok(None);
        }
        let kept: Vec<usize> = (0..self.aggs.len()).filter(|i| needless.iter().all(|n| n.0 != *i)).collect();
        // The key comes first in the schema.
        let columns: Vec<usize> = std::iter::once(0).chain(kept.iter().map(|i| i + 1)).collect();
        let schema = Arc::new(self.schema.project(&columns)?);
        let column = |i: usize| -> Phys {
            let at = columns.iter().position(|c| *c == i).expect("sums and counts are kept");
            Arc::new(Column::new(schema.field(at).name(), at))
        };
        let new = |e: Phys| {
            let Some(i) = e.downcast_ref::<Column>().map(|c| c.index()) else { return Ok(Transformed::no(e)) };
            let e = match needless.iter().find(|n| n.0 + 1 == i) {
                Some((_, sum, count)) => {
                    let out = self.schema.field(i).data_type().clone();
                    Arc::new(total::FromSum::new(column(sum + 1), column(count + 1), out))
                }
                None => column(i),
            };
            Ok(Transformed::new(e, true, TreeNodeRecursion::Jump))
        };
        let out = self.out.iter().map(|e| Ok(e.clone().transform_down(new)?.data)).collect::<Result<_>>()?;
        let aggs = kept.iter().map(|i| self.aggs[*i].clone()).collect();
        Ok(Some(What { key: self.key.clone(), aggs, round: self.round, out, schema }))
    }

    /// Whether `out` is `schema` as it is.
    fn is_plain(&self) -> bool {
        self.out.len() == self.schema.fields().len()
            && self.out.iter().enumerate().all(|(i, e)| e.downcast_ref::<Column>().is_some_and(|c| c.index() == i))
    }
}

/// Columns with the same value in every row, such as the one that counting rows goes by.
#[derive(Default)]
struct Constants(Vec<(ScalarValue, ArrayRef)>);

impl Constants {
    fn column(&mut self, x: ScalarValue, rows: usize) -> Result<ArrayRef> {
        if let Some((_, a)) = self.0.iter().find(|(y, a)| *y == x && a.len() >= rows) {
            return Ok(a.slice(0, rows));
        }
        let a = x.to_array_of_size(rows)?;
        self.0.retain(|(y, _)| *y != x);
        self.0.push((x, a.clone()));
        Ok(a)
    }
}

struct Shared {
    what: What,
    /// Set when the key is text.
    texts: Option<Texts>,
    parts: Vec<Mutex<Table>>,
    mem: MemoryReservation,
}

impl Shared {
    fn add(&self, keys: &Int64Array, values: &[Vec<ArrayRef>], merge: bool) -> Result<()> {
        let n = keys.len();
        let mut runs: Vec<(usize, usize)> = vec![];
        let mut which: Vec<u8> = Vec::with_capacity(n);
        let mut last = (i64::MIN, NONE as usize);
        for i in 0..n {
            // A missing key goes to the first part, whatever number is stored under it.
            let p = if keys.is_null(i) {
                0
            } else {
                let block = keys.value(i) >> BLOCK;
                if block != last.0 || last.1 == NONE as usize {
                    last = (block, part(block));
                }
                last.1
            };
            if which.last() != Some(&(p as u8)) {
                runs.push((p, i));
            }
            which.push(p as u8);
        }
        let slice = |v: &[Vec<ArrayRef>], at: usize, len: usize| -> Vec<Vec<ArrayRef>> {
            v.iter().map(|v| v.iter().map(|a| own_items(a.slice(at, len))).collect()).collect()
        };
        let mut todo: Vec<(usize, Int64Array, Vec<Vec<ArrayRef>>)> = vec![];
        if runs.len() <= n / 32 + 1 {
            for (j, (p, at)) in runs.iter().enumerate() {
                let len = runs.get(j + 1).map_or(n, |r| r.1) - at;
                todo.push((*p, keys.slice(*at, len), slice(values, *at, len)));
            }
        } else {
            // Neighbours belong to different parts, so bring the rows of each part together first.
            let mut ends = [0usize; PARTS + 1];
            which.iter().for_each(|p| ends[*p as usize + 1] += 1);
            for p in 0..PARTS {
                ends[p + 1] += ends[p];
            }
            let mut at = ends;
            let mut order = vec![0u32; n];
            for (i, p) in which.iter().enumerate() {
                order[at[*p as usize]] = i as u32;
                at[*p as usize] += 1;
            }
            let order = UInt32Array::from(order);
            let keys = take(keys, &order, None)?.as_primitive::<Int64Type>().clone();
            let values = values
                .iter()
                .map(|v| v.iter().map(|a| Ok(take(a, &order, None)?)).collect())
                .collect::<Result<Vec<Vec<ArrayRef>>>>()?;
            for p in 0..PARTS {
                let len = ends[p + 1] - ends[p];
                if len > 0 {
                    todo.push((p, keys.slice(ends[p], len), slice(&values, ends[p], len)));
                }
            }
        }
        // Parts another thread is busy with can wait until the others are done.
        let mut busy = vec![];
        for (p, k, v) in &todo {
            match self.parts[*p].try_lock() {
                Ok(mut t) => t.add(k, v, merge, &self.mem)?,
                Err(_) => busy.push((p, k, v)),
            }
        }
        for (p, k, v) in busy {
            self.parts[*p].lock().unwrap().add(k, v, merge, &self.mem)?;
        }
        Ok(())
    }

    /// Reads one stream of rows to its end.
    async fn read(self: Arc<Self>, mut rows: SendableRecordBatchStream) -> Result<()> {
        let hand_over = |t: &mut Table| -> Result<()> {
            let state = t.totals.iter_mut().map(|a| a.state(EmitTo::All)).collect::<Result<Vec<_>>>()?;
            self.add(&t.index.all(), &state, true)?;
            self.mem.shrink(t.bytes);
            *t = Table::new(&self.what, 0)?;
            Ok(())
        };
        let (mut own, mut seen) = (Some(Table::new(&self.what, 0)?), 0);
        let (mut words, mut constants) = (Seen::default(), Constants::default());
        while let Some(b) = rows.next().await.transpose()? {
            let n = b.num_rows();
            if n == 0 {
                continue;
            }
            let array = |e: &Phys| e.evaluate(&b)?.into_array(n);
            let key = array(&self.what.key)?;
            let values = self.what.values(&b, &mut constants)?;
            let merge = self.what.round == Round::Second;
            let codes = key.as_dictionary_opt::<Int32Type>().filter(|k| k.logical_null_count() == 0);
            if let (Some(t), Some(texts), Some(codes)) = (&mut own, &self.texts, codes) {
                t.add_codes(codes, texts, &mut words, &values, merge, &self.mem)?;
                self.mem.try_grow(texts.new_bytes())?;
            } else {
                let keys = numbers(&key, |a| self.texts.as_ref().map(|t| t.column(a, &mut words, true)))?;
                if let Some(t) = &self.texts {
                    self.mem.try_grow(t.new_bytes())?;
                }
                let Some(t) = &mut own else {
                    self.add(&keys, &values, merge)?;
                    continue;
                };
                t.add(&keys, &values, merge, &self.mem)?;
            }
            let Some(t) = &mut own else { continue };
            seen += n;
            let groups = t.index.keys.len();
            if groups > LOCAL {
                hand_over(t)?;
                if seen < groups * 8 {
                    own = None;
                }
                seen = 0;
            }
        }
        own.as_mut().map_or(Ok(()), hand_over)
    }
}

/// The same sets without the items of others beside them. A total keeps, and counts, all items that come with a set, and
/// each part gets some of the same sets: without this, items are counted once for every part.
fn own_items(a: ArrayRef) -> ArrayRef {
    let Some(sets) = a.as_list_opt::<i32>() else { return a };
    let (first, last) = (sets.value_offsets()[0], sets.value_offsets()[sets.len()]);
    if (last - first) as usize == sets.values().len() {
        return a;
    }
    let DataType::List(item) = sets.data_type() else { unreachable!() };
    let ends = OffsetBuffer::new(sets.value_offsets().iter().map(|o| o - first).collect());
    let items = sets.values().slice(first as usize, (last - first) as usize);
    Arc::new(ListArray::new(item.clone(), ends, items, sets.nulls().cloned()))
}

/// A key column as whole numbers.
fn numbers(a: &ArrayRef, texts: impl FnOnce(&ArrayRef) -> Option<Result<Int64Array>>) -> Result<Int64Array> {
    if a.data_type().is_string() || matches!(a.data_type(), DataType::Dictionary(..)) {
        let n = texts(a);
        return n.unwrap_or_else(|| datafusion::common::internal_err!("a text key among whole numbers"));
    }
    Ok(match a.data_type() {
        DataType::Int64 => a.as_primitive::<Int64Type>().clone(),
        _ => cast(a, &DataType::Int64)?.as_primitive::<Int64Type>().clone(),
    })
}
pub fn is_key(t: &DataType) -> bool {
    t.is_string() || matches!(t, DataType::Int64 | DataType::Int32 | DataType::Date32)
}

/// The finished groups.
struct Groups {
    texts: Option<Arc<Texts>>,
    index: Vec<Index>,
    /// For each part, the wanted output columns.
    cols: Vec<Vec<ArrayRef>>,
    rows: Vec<usize>,
    /// For columns wanted as codes, every part's texts together and where each part starts.
    texts_of: Vec<Option<(ArrayRef, Vec<usize>)>>,
    /// The outer rows, if they were read first.
    first: Vec<Start>,
    mem: MemoryReservation,
    /// The room that sets in `cols` take, for each part.
    sets: Vec<MemoryReservation>,
}

impl fmt::Debug for Groups {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} groups", self.rows.iter().sum::<usize>())
    }
}

/// Reads all rows of a plan, keeping its partitions apart.
pub async fn read_all(plan: &Plan, mem: &MemoryReservation, ctx: &Arc<TaskContext>) -> Result<Vec<Vec<RecordBatch>>> {
    let mut tasks = JoinSet::new();
    for p in 0..plan.output_partitioning().partition_count() {
        let rows = plan.execute(p, ctx.clone())?;
        tasks.spawn(async move { rows.try_collect::<Vec<_>>().await.map(|b| (p, b)) });
    }
    let mut all = vec![vec![]; tasks.len()];
    while let Some(r) = tasks.join_next().await {
        let (p, b) = r.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
        mem.try_grow(b.iter().map(|b| b.get_array_memory_size()).sum())?;
        all[p] = b;
    }
    Ok(all)
}

/// Rows that were read already, and the rest if there were more than expected.
#[derive(Default)]
struct Start(Vec<RecordBatch>, Mutex<Option<SendableRecordBatchStream>>);

/// Reads all rows of a plan, or stops once there are more than `most`. Says whether these are all.
async fn read_some(
    plan: &Plan,
    most: usize,
    mem: &MemoryReservation,
    ctx: &Arc<TaskContext>,
) -> Result<(Vec<Start>, bool)> {
    let seen = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();
    for p in 0..plan.output_partitioning().partition_count() {
        let (mut rows, seen) = (plan.execute(p, ctx.clone())?, seen.clone());
        tasks.spawn(async move {
            let mut got = vec![];
            while seen.load(Relaxed) <= most {
                let Some(b) = rows.next().await else { return Ok((p, got, None)) };
                let b = b?;
                seen.fetch_add(b.num_rows(), Relaxed);
                got.push(b);
            }
            Ok::<_, DataFusionError>((p, got, Some(rows)))
        });
    }
    let mut all: Vec<Start> = (0..tasks.len()).map(|_| Start::default()).collect();
    while let Some(r) = tasks.join_next().await {
        let (p, b, rest) = r.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
        mem.try_grow(b.iter().map(|b| b.get_array_memory_size()).sum())?;
        all[p] = Start(b, Mutex::new(rest));
    }
    let done = all.iter_mut().all(|s| s.1.get_mut().unwrap().is_none());
    Ok((all, done))
}

async fn build(
    outer: Option<Outer>,
    plan: Plan,
    what: What,
    wanted: Vec<usize>,
    kinds: &[DataType],
    ctx: Arc<TaskContext>,
) -> Result<Groups> {
    let mem = MemoryConsumer::new("Group").register(ctx.memory_pool());
    let mut first = vec![];
    if let Some(o) = &outer
        && let Some(f) = &o.first
    {
        let done;
        (first, done) = read_some(&o.plan, f.most, &mem, &ctx).await?;
        let key = |b: &RecordBatch| numbers(&o.key.evaluate(b)?.into_array(b.num_rows())?, |_| None);
        // With so many rows, most of the others are probably wanted, and all of them are read.
        if done {
            let keys = first.iter().flat_map(|s| &s.0).map(key).collect::<Result<Vec<_>>>()?;
            let set = Set::new(keys.iter(), o.nulls);
            mem.try_grow(set.bytes())?;
            f.wanted.fill(set)?;
        }
    }
    let parts = (0..PARTS).map(|_| Ok(Mutex::new(Table::new(&what, PARTS.ilog2())?))).collect::<Result<_>>()?;
    let texts = what.schema.field(0).data_type().is_string().then(Texts::new);
    let shared = Arc::new(Shared { what, texts, parts, mem });
    let mut tasks = JoinSet::new();
    for p in 0..plan.output_partitioning().partition_count() {
        tasks.spawn(shared.clone().read(plan.execute(p, ctx.clone())?));
    }
    while let Some(r) = tasks.join_next().await {
        r.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
    }
    let Ok(Shared { what, texts, parts, mem }) = Arc::try_unwrap(shared).map_err(|_| ()) else {
        return datafusion::common::internal_err!("grouping is still running");
    };
    let mut tasks = JoinSet::new();
    let texts = texts.map(Arc::new);
    for (p, t) in parts.into_iter().enumerate() {
        let (what, wanted, texts) = (what.clone(), wanted.clone(), texts.clone());
        // Sets are put together from pieces of batches that several parts share. Those stay until all parts are done, so
        // there has to be room for both.
        let sets = what.schema.fields().iter().any(|f| f.data_type().is_list());
        let room = sets.then(|| mem.new_empty());
        tasks.spawn(async move {
            let mut t = t.into_inner().unwrap();
            let pieces = t.bytes.saturating_sub(t.index.bytes());
            if let Some(room) = &room {
                room.try_grow(pieces)?;
            }
            let rows = t.index.keys.len();
            let keys = t.index.all();
            let keys: ArrayRef = if let Some(t) = texts { Arc::new(t.texts(&keys)) } else { Arc::new(keys) };
            let mut cols: Vec<ArrayRef> = vec![cast(&keys, what.schema.field(0).data_type())?];
            for a in &mut t.totals {
                if what.round == Round::First {
                    cols.extend(a.state(EmitTo::All)?);
                } else {
                    cols.push(a.evaluate(EmitTo::All)?);
                }
            }
            let b = RecordBatch::try_new_with_options(
                what.schema.clone(),
                cols,
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )?;
            let cols = wanted.iter().map(|i| what.out[*i].evaluate(&b)?.into_array(rows));
            let cols = cols.collect::<Result<Vec<ArrayRef>>>()?;
            if let Some(room) = &room {
                room.try_resize(cols.iter().map(|c| c.get_array_memory_size()).sum())?;
            }
            Ok::<_, DataFusionError>((p, t.index, cols, rows, room.map(|r| (r, pieces))))
        });
    }
    let mut done = vec![];
    while let Some(r) = tasks.join_next().await {
        done.push(r.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??);
    }
    done.sort_by_key(|d| d.0);
    let mut g = Groups { texts, index: vec![], cols: vec![], rows: vec![], texts_of: vec![], first, mem, sets: vec![] };
    for (_, i, c, n, room) in done {
        if let Some((room, pieces)) = room {
            g.mem.shrink(pieces);
            g.sets.push(room);
        }
        g.index.push(i);
        g.cols.push(c);
        g.rows.push(n);
    }
    if let Some(o) = &outer
        && let Some(wanted) = &o.tell
    {
        let keys: Vec<Int64Array> = g.index.iter().map(Index::all).collect();
        let set = Set::new(keys.iter(), o.nulls);
        // Without room for this, the outer rows look for their groups all the same.
        if g.mem.try_grow(set.bytes()).is_ok() {
            wanted.fill(set)?;
        }
    }
    for (c, t) in kinds.iter().enumerate() {
        let DataType::Dictionary(_, text) = t else {
            g.texts_of.push(None);
            continue;
        };
        let from: Vec<&dyn Array> = g.cols.iter().map(|p| p[c].as_ref()).collect();
        let all = cast(&concat(&from)?, text)?;
        g.mem.try_grow(all.get_array_memory_size())?;
        let starts = g.rows.iter().scan(0, |at, n| Some(std::mem::replace(at, *at + n))).collect();
        g.texts_of.push(Some((all, starts)));
    }
    Ok(g)
}

/// The rows that look their groups up.
#[derive(Debug, Clone)]
pub struct Outer {
    pub plan: Plan,
    pub key: Phys,
    /// Whether a missing key finds the group of missing keys.
    pub nulls: bool,
    /// Whether a row without a group is dropped.
    pub inner: bool,
    /// Set when these rows are few. They are read first, and only the rows with their keys after that.
    pub first: Option<First>,
    /// Where these rows look for the keys of the groups, to be dropped early.
    pub tell: Option<Wanted>,
}

#[derive(Debug, Clone)]
pub struct First {
    pub wanted: Wanted,
    /// With more rows than this, they aren't few after all.
    pub most: usize,
}

impl Outer {
    /// `left` and the length of `groups.cols` say which columns of either side are wanted.
    fn join(
        &self,
        b: &RecordBatch,
        g: &Groups,
        left: &[usize],
        types: &[DataType],
        stores: &[Option<Arc<Store>>],
        seen: &mut Seen,
    ) -> Result<(Vec<ArrayRef>, usize)> {
        let keys = self.key.evaluate(b)?.into_array(b.num_rows())?;
        let keys = numbers(&keys, |a| g.texts.as_ref().map(|t| t.column(a, seen, false)))?;
        let mut at: Vec<(usize, usize)> = Vec::with_capacity(keys.len());
        let null = if self.nulls { g.index[0].null } else { NONE };
        for from in (0..keys.len()).step_by(AHEAD) {
            let here = from..keys.len().min(from + AHEAD);
            let mut slots = [(0, 0); AHEAD];
            for (s, k) in slots.iter_mut().zip(&keys.values()[here.clone()]) {
                let p = part(k >> BLOCK);
                *s = (p, g.index[p].slot(*k));
            }
            for (i, (p, slot)) in here.zip(slots) {
                let (p, n) = if keys.is_null(i) { (0, null) } else { (p, g.index[p].find(keys.value(i), slot)) };
                // One past the last part stands for a group that doesn't exist.
                at.push(if n == NONE { (PARTS, 0) } else { (p, n as usize) });
            }
        }
        let mut cols: Vec<ArrayRef> = left.iter().map(|i| b.column(*i).clone()).collect();
        if self.inner && at.iter().any(|a| a.0 == PARTS) {
            let keep: UInt32Array = (0..at.len() as u32).filter(|i| at[*i as usize].0 != PARTS).collect();
            cols = cols.iter().map(|c| Ok(take(c, &keep, None)?)).collect::<Result<_>>()?;
            at.retain(|a| a.0 != PARTS);
        }
        let there = at.iter().map(|a| a.0 != PARTS).collect::<BooleanBuffer>();
        let there = Some(NullBuffer::new(there)).filter(|n| n.null_count() > 0);
        for (c, t) in types.iter().enumerate() {
            if let Some((all, starts)) = &g.texts_of[c] {
                let code = |a: &(usize, usize)| if a.0 < PARTS { (starts[a.0] + a.1) as i32 } else { 0 };
                let codes = Int32Array::new(at.iter().map(code).collect(), there.clone());
                cols.push(Arc::new(Int32DictionaryArray::try_new(codes, all.clone())?));
                continue;
            }
            if stores[c].is_some() {
                let one = |a: &(usize, usize)| if a.0 < PARTS { sets::number(a.0, a.1) } else { 0 };
                cols.push(Arc::new(Int64Array::new(at.iter().map(one).collect(), there.clone())));
                continue;
            }
            let from: Vec<&ArrayRef> = g.cols.iter().map(|p| &p[c]).collect();
            let whole = from.iter().all(|a| a.null_count() == 0);
            cols.push(match (whole, t) {
                (true, DataType::Decimal128(..)) => gather::<Decimal128Type>(&from, &at, there.clone(), t),
                (true, DataType::Int64) => gather::<Int64Type>(&from, &at, there.clone(), t),
                _ => {
                    let none = new_null_array(t, 1);
                    let from: Vec<&dyn Array> = from.iter().map(|a| a.as_ref()).chain([none.as_ref()]).collect();
                    interleave(&from, &at)?
                }
            });
        }
        Ok((cols, at.len()))
    }
}

/// The values at some places, for columns with nothing missing.
fn gather<T: ArrowPrimitiveType>(
    from: &[&ArrayRef],
    at: &[(usize, usize)],
    there: Option<NullBuffer>,
    t: &DataType,
) -> ArrayRef {
    let from: Vec<&[T::Native]> = from.iter().map(|a| &a.as_primitive::<T>().values()[..]).collect();
    let ahead = at.iter().skip(AHEAD / 4).map(Some).chain(std::iter::repeat(None));
    let one = |((p, i), next): (&(usize, usize), Option<&(usize, usize)>)| {
        if let Some((p, i)) = next
            && *p < PARTS
        {
            fetch_soon(from[*p], *i);
        }
        if *p < PARTS { from[*p][*i] } else { T::Native::default() }
    };
    let values: Vec<T::Native> = at.iter().zip(ahead).map(one).collect();
    Arc::new(PrimitiveArray::<T>::new(values.into(), there).with_data_type(t.clone()))
}

/// The groups on their way. Every partition waits for the same ones, and gets the same error if there is one, because
/// the rows can be read only once.
type Building = futures::future::Shared<BoxFuture<'static, Result<Arc<Groups>, Arc<DataFusionError>>>>;

/// Without `outer`, gives a row for each group.
#[derive(Debug)]
pub struct GroupExec {
    pub outer: Option<Outer>,
    pub rows: Plan,
    pub what: What,
    /// Every column there could be: those of `outer`, then those of `what.out`.
    /// A text column of the groups may be codes here, and is then given as such.
    pub full: SchemaRef,
    pub projection: Option<Vec<usize>>,
    props: Arc<PlanProperties>,
    groups: Arc<OnceLock<Building>>,
    /// Whether other steps use the same groups. Those have the same `what`, and rows that are equal to these.
    shared: bool,
    /// For columns of `full` that give numbers instead of sets, where the sets go.
    stores: Vec<Option<Arc<Store>>>,
}

impl GroupExec {
    pub fn new(
        outer: Option<Outer>,
        rows: Plan,
        what: What,
        full: SchemaRef,
        projection: Option<Vec<usize>>,
    ) -> Result<GroupExec> {
        let schema = if let Some(p) = &projection { Arc::new(full.project(p)?) } else { full.clone() };
        let from = outer.as_ref().map_or(&rows, |o| &o.plan);
        let props = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(from.output_partitioning().partition_count()),
            if outer.is_some() { EmissionType::Incremental } else { EmissionType::Final },
            Boundedness::Bounded,
        );
        Ok(GroupExec {
            outer,
            rows,
            what,
            full,
            projection,
            props: props.into(),
            groups: Default::default(),
            shared: false,
            stores: vec![],
        })
    }

    /// The same with numbers for sets, which `full` now has and which stand for what is in `stores`.
    pub fn with_stores(&self, outer: Plan, full: SchemaRef, stores: Vec<Option<Arc<Store>>>) -> Result<GroupExec> {
        let outer = self.outer.clone().map(|o| Outer { plan: outer, ..o });
        Ok(GroupExec { stores, ..self.with(outer, self.rows.clone(), full)? })
    }

    pub fn with(&self, outer: Option<Outer>, rows: Plan, full: SchemaRef) -> Result<GroupExec> {
        let new = GroupExec::new(outer, rows, self.what.clone(), full, self.projection.clone())?;
        // Whoever shared the groups before still does.
        let groups = if self.shared { self.groups.clone() } else { new.groups };
        Ok(GroupExec { groups, shared: self.shared, stores: self.stores.clone(), ..new })
    }

    /// The same with less to add up, if anything is added up twice.
    #[cfg(not(target_family = "wasm"))]
    pub fn slimmer(&self) -> Result<Option<GroupExec>> {
        // Whoever shares these groups goes by the totals they have.
        if self.shared {
            return Ok(None);
        }
        let Some(what) = self.what.without_averages(&self.rows.schema())? else { return Ok(None) };
        let (outer, rows, full) = (self.outer.clone(), self.rows.clone(), self.full.clone());
        GroupExec::new(outer, rows, what, full, self.projection.clone()).map(Some)
    }

    /// The wanted columns of the outer rows, and of the groups.
    pub fn wanted(&self) -> (Vec<usize>, Vec<usize>) {
        let split = self.outer.as_ref().map_or(0, |o| o.plan.schema().fields().len());
        let all = || (0..self.full.fields().len()).collect();
        let (a, b): (Vec<usize>, Vec<usize>) =
            self.projection.clone().unwrap_or_else(all).into_iter().partition(|i| *i < split);
        (a, b.into_iter().map(|i| i - split).collect())
    }
}

impl EmbeddedProjection for GroupExec {
    fn with_projection(&self, p: Option<Vec<usize>>) -> Result<Self> {
        let p = match (&self.projection, p) {
            (Some(old), Some(new)) => Some(new.iter().map(|i| old[*i]).collect()),
            (old, None) => old.clone(),
            (None, new) => new,
        };
        GroupExec::new(self.outer.clone(), self.rows.clone(), self.what.clone(), self.full.clone(), p)
    }
}

impl DisplayAs for GroupExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let aggs: Vec<&str> = self.what.aggs.iter().map(|a| a.name()).collect();
        write!(f, "GroupExec: by={}, aggr=[{}]", self.what.key, aggs.join(", "))?;
        if let Some(o) = &self.outer {
            write!(f, ", {} on={}", if o.inner { "inner" } else { "left" }, o.key)?;
        }
        if self.outer.as_ref().is_some_and(|o| o.first.is_some()) {
            write!(f, ", outer rows first")?;
        }
        if self.shared {
            write!(f, ", shared")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for GroupExec {
    fn name(&self) -> &str {
        "GroupExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }
    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        InputDistributionRequirements::new(vec![Distribution::UnspecifiedDistribution; self.children().len()])
    }
    fn children(&self) -> Vec<&Plan> {
        self.outer.iter().map(|o| &o.plan).chain([&self.rows]).collect()
    }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Phys) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(self: Arc<Self>, mut c: Vec<Plan>, _: ReplaceChildrenOptions) -> Result<Plan> {
        let rows = c.pop().unwrap();
        let outer = self.outer.clone().map(|o| Outer { plan: c.pop().unwrap(), ..o });
        Ok(Arc::new(self.with(outer, rows, self.full.clone())?))
    }
    fn with_new_children(self: Arc<Self>, c: Vec<Plan>) -> Result<Plan> {
        self.replace_children(c, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))
    }
    fn try_swapping_with_projection(&self, p: &ProjectionExec) -> Result<Option<Plan>> {
        // Those who share groups have to agree on their columns.
        if self.shared { Ok(None) } else { try_embed_projection(p, self) }
    }
    /// A join above may find out which outer rows it needs. Their groups stay the same without the others.
    fn gather_filters_for_pushdown(
        &self,
        phase: FilterPushdownPhase,
        filters: Vec<Phys>,
        _: &ConfigOptions,
    ) -> Result<FilterDescription> {
        let none = || ChildFilterDescription::all_unsupported(&filters);
        let Some(o) = self.outer.as_ref().filter(|_| matches!(phase, FilterPushdownPhase::Post)) else {
            return Ok(FilterDescription::all_unsupported(&filters, &self.children()));
        };
        let split = o.plan.schema().fields().len();
        let from = self.projection.clone().unwrap_or_else(|| (0..split).collect());
        let from = from.into_iter().enumerate().filter(|x| x.1 < split).collect();
        let outer = ChildFilterDescription::from_child_with_column_mapping(&filters, from, &o.plan)?;
        Ok(FilterDescription::new().with_child(outer).with_child(none()))
    }
    fn child_stats_requests(&self, _: Option<usize>) -> Vec<ChildStats> {
        self.children().iter().map(|_| ChildStats::At(None)).collect()
    }
    fn statistics_from_inputs(&self, inputs: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> {
        let mut s = Statistics::new_unknown(&self.schema());
        if args.partition().is_none() {
            let exact = self.outer.as_ref().is_some_and(|o| !o.inner);
            s.num_rows = if exact { inputs[0].num_rows } else { inputs[0].num_rows.to_inexact() };
        }
        Ok(Arc::new(s))
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (left, right) = self.wanted();
        let (cell, rows, what) = (self.groups.clone(), self.rows.clone(), self.what.clone());
        // Output columns come as the outer rows' and then the groups', so put them in the order asked for.
        let split = self.full.fields().len() - what.out.len();
        let types: Vec<DataType> = right.iter().map(|i| self.full.field(split + i).data_type().clone()).collect();
        let store = |i: &usize| self.stores.get(split + i).cloned().flatten();
        let stores: Vec<Option<Arc<Store>>> = right.iter().map(store).collect();
        let mut order: Vec<usize> = vec![];
        let (mut a, mut b) = (0, left.len());
        for i in self.projection.clone().unwrap_or_else(|| (0..self.full.fields().len()).collect()) {
            let next = if i < split { &mut a } else { &mut b };
            order.push(*next);
            *next += 1;
        }
        let schema = self.schema();
        let batch = {
            let schema = schema.clone();
            move |cols: Vec<ArrayRef>, rows: usize| {
                let cols = order.iter().map(|i| cols[*i].clone()).collect();
                let rows = RecordBatchOptions::new().with_row_count(Some(rows));
                Ok(RecordBatch::try_new_with_options(schema.clone(), cols, &rows)?)
            }
        };
        let size = ctx.session_config().batch_size();
        let of = self.props.output_partitioning().partition_count();
        let input = self.outer.as_ref().filter(|o| o.first.is_none());
        let input = input.map(|o| o.plan.execute(partition, ctx.clone())).transpose()?;
        let outer = self.outer.clone();
        let (kinds, from) = (types.clone(), self.outer.clone());
        let out = futures::stream::once(async move {
            let start =
                || async move { build(from, rows, what, right, &kinds, ctx).await.map(Arc::new).map_err(Arc::new) };
            let groups = cell.get_or_init(|| start().boxed().shared()).clone();
            let groups = groups.await.map_err(DataFusionError::Shared)?;
            drop(cell);
            for (c, s) in stores.iter().enumerate() {
                if let Some(s) = s {
                    s.fill(|| groups.cols.iter().map(|p| p[c].clone()).collect());
                }
            }
            Ok::<_, DataFusionError>(match outer {
                Some(outer) => {
                    let input = input.unwrap_or_else(|| {
                        let Start(rows, rest) = &groups.first[partition];
                        let rest = futures::stream::iter(rest.lock().unwrap().take()).flatten();
                        let rows = futures::stream::iter(rows.clone()).map(Ok).chain(rest);
                        Box::pin(RecordBatchStreamAdapter::new(outer.plan.schema(), rows))
                    });
                    let mut seen = Seen::default();
                    input
                        .map(move |b| {
                            let (cols, n) = outer.join(&b?, &groups, &left, &types, &stores, &mut seen)?;
                            batch(cols, n)
                        })
                        .boxed()
                }
                None => {
                    let at = (partition..PARTS).step_by(of).flat_map({
                        let rows = groups.rows.clone();
                        move |p| (0..rows[p]).step_by(size).map(move |i| (p, i))
                    });
                    let at: Vec<_> = at.collect();
                    futures::stream::iter(at)
                        .map(move |(p, i)| {
                            let n = size.min(groups.rows[p] - i);
                            batch(groups.cols[p].iter().map(|c| c.slice(i, n)).collect(), n)
                        })
                        .boxed()
                }
            })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, out.try_flatten())))
    }
}

/// Puts [`GroupExec`] wherever it can stand in for grouping, or for grouping and then joining.
pub struct UseGroupExec {
    /// Act as if every table were large.
    pub eager: bool,
    /// What Parquet files say about themselves, which web pages can't read.
    #[cfg_attr(target_family = "wasm", allow(dead_code))]
    pub files: Arc<FileMetadataCache>,
}

impl fmt::Debug for UseGroupExec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("UseGroupExec")
    }
}

impl PhysicalOptimizerRule for UseGroupExec {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        let plan = share_groups(total_before_following(rewrite(plan, self)?, self)?)?;
        #[cfg(not(target_family = "wasm"))]
        let plan = super::order::Order { files: &*self.files, eager: self.eager }.rewrite(plan)?;
        Ok(plan)
    }
    fn name(&self) -> &str {
        "use_group_exec"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

/// What a scan was told to leave out.
pub fn scan_filter(p: &Plan) -> Option<Phys> {
    let any: &dyn std::any::Any = down::<DataSourceExec>(p)?.data_source().as_ref();
    any.downcast_ref::<FileScanConfig>()?.file_source().filter()
}

/// Whether an expression reads column `i`.
pub fn uses(e: &Phys, i: usize) -> bool {
    e.exists(|x| Ok(x.downcast_ref::<Column>().is_some_and(|c| c.index() == i))).unwrap_or(true)
}
/// The column that an expression is, if it's nothing more.
pub fn column(e: &Phys) -> Option<usize> {
    e.downcast_ref::<Column>().map(|c| c.index())
}

pub fn down<T: 'static>(p: &Plan) -> Option<&T> {
    let any: &dyn std::any::Any = p.as_ref();
    any.downcast_ref::<T>()
}

fn rewrite(plan: Plan, how: &UseGroupExec) -> Result<Plan> {
    // The best few rows by a stored column: DataFusion tells the scan which rows still have a chance, and passes
    // their keys on to the joins below. That reads next to nothing, which grouping everything can't beat.
    if let Some(s) = down::<SortExec>(&plan)
        && s.fetch().is_some()
        && down_to_scan(s.input(), &s.expr().first().expr)
    {
        return Ok(plan);
    }
    if let Some(j) = down::<HashJoinExec>(&plan)
        && let Some(once) = found_once(j)?
    {
        return rewrite(once, how);
    }
    if let Some(j) = down::<HashJoinExec>(&plan)
        && let Some((all, test, out)) = beside_group(j)?
    {
        let all = rewrite(all, how)?;
        if down::<GroupExec>(&all).is_some() {
            let rows = FilterExecBuilder::new(test, all).apply_projection(Some(out))?.build()?;
            return Ok(Arc::new(rows));
        }
    }
    if let Some(j) = down::<HashJoinExec>(&plan)
        && matches!(j.join_type(), JoinType::Left | JoinType::Inner)
        && few_outer_rows(j.left(), j.right(), how)?
    {
        let left = rewrite(j.left().clone(), how)?;
        if bottom(&left).is_some() {
            let whole = with_children(plan.clone(), vec![left.clone(), rewrite(j.right().clone(), how)?])?;
            if let Some(p) = down::<HashJoinExec>(&whole).map(join).transpose()?.flatten()
                && bottom(&p).is_some()
            {
                return Ok(p);
            }
        }
        let wanted = Wanted::default();
        if let [(on, key)] = j.on()
            && on.data_type(&left.schema())? == DataType::Int64
            && let Some(key) = key.downcast_ref::<Column>()
            && let Some(right) = read_wanted(j.right(), key.index(), &wanted)?
            && let Some(j) =
                down::<HashJoinExec>(&with_children(plan.clone(), vec![left.clone(), rewrite(right, how)?])?)
            && let Some(p) = join(j)?
            && let Some(g) = down::<GroupExec>(&p)
            && let Some(o) = &g.outer
        {
            let most = row_count(j.right())?.map_or(usize::MAX, |n| (n / MANY).max(LEAST));
            let outer = Outer { first: Some(First { wanted, most }), ..o.clone() };
            return Ok(Arc::new(g.with(Some(outer), g.rows.clone(), g.full.clone())?));
        }
        return with_children(plan.clone(), vec![left, j.right().clone()]);
    }
    let children = plan.children().into_iter().cloned().map(|c| rewrite(c, how)).collect::<Result<Vec<_>>>()?;
    let plan = if children.is_empty() { plan } else { with_children(plan, children)? };
    if let Some(a) = down::<AggregateExec>(&plan) {
        return Ok(group(a, how)?.unwrap_or(plan));
    }
    if let Some(j) = down::<HashJoinExec>(&plan) {
        return Ok(join(j)?.unwrap_or(plan));
    }
    Ok(plan)
}

/// Rows that are kept if there are others with their keys, and then get totals of those. Whoever has totals has others, so
/// looking for the totals is enough.
fn found_once(j: &HashJoinExec) -> Result<Option<Plan>> {
    if *j.join_type() != JoinType::Left || j.filter().is_some() || j.contains_projection() {
        return Ok(None);
    }
    let mut left = j.left().clone();
    let mut names = None;
    if let Some(p) = down::<ProjectionExec>(&left)
        && let Some(only) = p.expr().iter().map(|e| column(&e.expr)).collect::<Option<Vec<_>>>()
    {
        names = Some((p.expr().to_vec(), only));
        left = p.input().clone();
    }
    let Some(semi) = down::<HashJoinExec>(&left) else { return Ok(None) };
    if *semi.join_type() != JoinType::LeftSemi
        || semi.filter().is_some()
        || semi.contains_projection()
        || semi.null_equality() != j.null_equality()
        || semi.on().len() != j.on().len()
    {
        return Ok(None);
    }
    // The totals, and which of their columns the keys are.
    let mut totals = j.right();
    let mut keys: Vec<_> = j.on().iter().map(|(_, r)| column(r)).collect();
    while let Some(p) = down::<ProjectionExec>(totals) {
        keys = keys.into_iter().map(|k| column(&p.expr()[k?].expr)).collect();
        totals = p.input();
    }
    let Some(mut a) = down::<AggregateExec>(totals) else { return Ok(None) };
    if let Some(first) = down::<AggregateExec>(a.input()).filter(|_| *a.mode() != AggregateMode::Single) {
        a = first;
    }
    let by = a.group_expr();
    if !by.is_single()
        || by.expr().len() != keys.len()
        || a.limit_options().is_some()
        || !matches!(a.mode(), AggregateMode::Single | AggregateMode::Partial)
        || !same::is_short(a.input())
        || !same::is_short(semi.right())
        || same::rows(a.input()) != same::rows(semi.right())
    {
        return Ok(None);
    }
    let mut left_keys = vec![];
    for (l, k) in j.on().iter().map(|o| &o.0).zip(keys) {
        let at = column(l).map(|i| names.as_ref().map_or(i, |n| n.1[i]));
        let (Some(at), Some(k)) = (at, k.filter(|k| *k < by.expr().len())) else { return Ok(None) };
        left_keys.push((at, same::value(&by.expr()[k].0, a.input())));
    }
    let theirs: Vec<_> = semi.on().iter().map(|(l, r)| (column(l), same::value(r, semi.right()))).collect();
    let twice = |x: &(usize, String)| left_keys.iter().filter(|y| *y == x).count() > 1;
    if left_keys.iter().any(twice) || !left_keys.iter().all(|(l, r)| theirs.contains(&(Some(*l), r.clone()))) {
        return Ok(None);
    }
    let mut left = semi.left().clone();
    if let Some((exprs, _)) = names {
        left = Arc::new(ProjectionExec::try_new(exprs, left)?);
    }
    let (on, mode, nulls) = (j.on().to_vec(), *j.partition_mode(), j.null_equality());
    let inner = HashJoinExec::try_new(left, j.right().clone(), on, None, &JoinType::Inner, None, mode, nulls, false)?;
    Ok(Some(Arc::new(inner)))
}

/// Something that is put in the place of an expression, without looking for more to replace in it.
fn replaced(e: Phys) -> Transformed<Phys> {
    Transformed::new(e, true, TreeNodeRecursion::Jump)
}

/// Rows that are kept if a test together with their group's totals says so. There is one group for each row at most, so
/// this can put the totals beside the rows and test them after that: gives that join, the test, and the columns to keep.
fn beside_group(j: &HashJoinExec) -> Result<Option<(Plan, Phys, Vec<usize>)>> {
    if *j.join_type() != JoinType::LeftSemi {
        return Ok(None);
    }
    let split = j.left().schema().fields().len();
    // What comes from the groups, written in terms of the step that makes them, and which of them count.
    let mut groups = j.right();
    let mut theirs: Vec<Phys> = j.on().iter().map(|o| o.1.clone()).collect();
    let filter = j.filter().map(|f| {
        let test = f.expression().clone().transform(|e| {
            let Some(at) = column(&e).map(|i| &f.column_indices()[i]) else { return Ok(Transformed::no(e)) };
            let i = if at.side == JoinSide::Left { at.index } else { split + at.index };
            Ok(Transformed::yes(Arc::new(Column::new(f.schema().field(column(&e).unwrap()).name(), i)) as Phys))
        });
        test.map(|t| t.data)
    });
    // Tests of both rows together have the columns of the groups after the others.
    let shift = |e: Phys, by: &dyn Fn(usize) -> Phys| -> Result<Phys> {
        let to = |e: Phys| Ok(column(&e).map_or(Transformed::no(e), |i| replaced(by(i))));
        Ok(e.transform_down(to)?.data)
    };
    let beside = |e: &Phys| {
        let to = |e: Phys| {
            let Some(c) = e.downcast_ref::<Column>() else { return Ok(Transformed::no(e)) };
            Ok(Transformed::yes(Arc::new(Column::new(c.name(), split + c.index())) as Phys))
        };
        e.clone().transform(to).map(|t| t.data)
    };
    let mut both: Vec<Phys> = filter.transpose()?.into_iter().collect();
    loop {
        // Written out, steps that use a column twice would get twice as long each time.
        let mut size = 0;
        for e in theirs.iter().chain(&both) {
            e.apply(|_| {
                size += 1;
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        if size > 1000 {
            return Ok(None);
        }
        if let Some(p) = down::<ProjectionExec>(groups) {
            let from = |i: usize| p.expr()[i].expr.clone();
            for e in &mut theirs {
                *e = shift(e.clone(), &from)?;
            }
            let exprs = p.expr().iter().map(|e| beside(&e.expr)).collect::<Result<Vec<_>>>()?;
            let left = j.left().schema();
            let from = |i: usize| {
                if i < split { Arc::new(Column::new(left.field(i).name(), i)) } else { exprs[i - split].clone() }
            };
            for e in &mut both {
                *e = shift(e.clone(), &from)?;
            }
            groups = p.input();
        } else if let Some(f) = down::<FilterExec>(groups).filter(|f| f.projection().is_none()) {
            both.push(beside(f.predicate())?);
            groups = f.input();
        } else {
            break;
        }
    }
    let single = |a: &AggregateExec| a.group_expr().is_single() && a.group_expr().expr().len() == 1;
    let last = |a: &AggregateExec| *a.mode() != AggregateMode::Partial && *a.mode() != AggregateMode::PartialReduce;
    let Some(key) = theirs.iter().position(|e| column(e) == Some(0)) else { return Ok(None) };
    if !down::<AggregateExec>(groups).is_some_and(|a| single(a) && last(a)) || j.filter().is_none() && theirs.len() < 2
    {
        return Ok(None);
    }
    let nulls = j.null_equality();
    let same = if nulls == NullEquality::NullEqualsNull { Operator::IsNotDistinctFrom } else { Operator::Eq };
    for (i, (l, _)) in j.on().iter().enumerate().filter(|(i, _)| *i != key) {
        both.push(Arc::new(BinaryExpr::new(l.clone(), same, beside(&theirs[i])?)));
    }
    let on = vec![(j.on()[key].0.clone(), theirs[key].clone())];
    let all = HashJoinExec::try_new(
        j.left().clone(),
        groups.clone(),
        on,
        None,
        &JoinType::Inner,
        None,
        *j.partition_mode(),
        nulls,
        false,
    )?;
    let out = j.projection.as_ref().map_or_else(|| (0..split).collect(), |p| p.to_vec());
    Ok(Some((Arc::new(all), conjunction(both), out)))
}

pub fn with_children(plan: Plan, children: Vec<Plan>) -> Result<Plan> {
    datafusion::physical_plan::execution_plan::replace_children_if_necessary(plan, children)
}

/// How many rows a plan gives, as far as can be told without running it.
pub fn row_count(p: &Plan) -> Result<Option<usize>> {
    let s = StatisticsContext::new().compute(p.as_ref(), &StatisticsArgs::new())?;
    Ok(match s.num_rows {
        Precision::Exact(n) | Precision::Inexact(n) => Some(n),
        Precision::Absent => None,
    })
}

/// With few outer rows, an ordinary join skips most of the inner ones by their keys. That takes a filter or a limit:
/// a small table, or the distinct values of a large one, usually has every key.
fn few_outer_rows(outer: &Plan, inner: &Plan, how: &UseGroupExec) -> Result<bool> {
    fn selects(p: &Plan) -> bool {
        p.fetch().is_some()
            || down::<FilterExec>(p).is_some()
            || scan_filter(p).is_some()
            || p.children().into_iter().any(selects)
    }
    if !selects(outer) {
        return Ok(false);
    }
    if how.eager || reads_wanted(outer) {
        return Ok(true);
    }
    let mut inner = inner;
    while let Some(next) =
        down::<ProjectionExec>(inner).map(|p| p.input()).or_else(|| down::<AggregateExec>(inner).map(|a| a.input()))
    {
        inner = next;
    }
    #[cfg(not(target_family = "wasm"))]
    if let (Some(o), Some(i)) = (super::odds::rows(outer, &*how.files), super::odds::rows(inner, &*how.files))
        && o * 20.0 < i
    {
        return Ok(true);
    }
    // A database can look rows up by key, and sending the others is slow.
    Ok(down::<RemoteExec>(inner).is_some()
        || matches!((row_count(outer)?, row_count(inner)?), (Some(o), Some(i)) if o.saturating_mul(20) < i))
}

/// Whether some rows are already limited to the keys of a few others, so there can't be many of them.
fn reads_wanted(p: &Plan) -> bool {
    let test = |f: Phys| f.exists(|e| Ok(e.is::<IsWanted>())).unwrap_or(false);
    scan_filter(p).is_some_and(test)
        || down::<RemoteExec>(p).is_some_and(RemoteExec::reads_wanted)
        || p.children().into_iter().next().is_some_and(reads_wanted)
}

/// Whether an expression is a stored column that reaches the scan through nothing but outer sides of joins.
fn down_to_scan(p: &Plan, e: &Phys) -> bool {
    let Some(c) = e.downcast_ref::<Column>() else { return false };
    if let Some(x) = down::<ProjectionExec>(p) {
        return down_to_scan(x.input(), &x.expr()[c.index()].expr);
    }
    if let Some(j) = down::<HashJoinExec>(p) {
        return c.index() < j.left().schema().fields().len() && down_to_scan(j.left(), e);
    }
    if let Some(f) = down::<FilterExec>(p) {
        return down_to_scan(f.input(), e);
    }
    p.children().is_empty()
}

/// Whether a total takes all rows as they come, and can be worked out for many groups together.
fn is_simple(a: &Arc<AggregateFunctionExpr>) -> bool {
    !a.is_distinct() && !a.ignore_nulls() && a.order_bys().is_empty() && a.groups_accumulator_supported()
}

fn group(last: &AggregateExec, how: &UseGroupExec) -> Result<Option<Plan>> {
    let first = match last.mode() {
        AggregateMode::Final | AggregateMode::FinalPartitioned => match down::<AggregateExec>(last.input()) {
            Some(a) if *a.mode() == AggregateMode::Partial => a,
            _ => return Ok(None),
        },
        AggregateMode::Single | AggregateMode::SinglePartitioned => last,
        _ => return Ok(None),
    };
    let by = first.group_expr();
    let plain = first.aggr_expr().iter().all(is_simple);
    if !by.is_single()
        || by.expr().is_empty()
        || !plain
        || first.filter_expr().iter().any(|f| f.is_some())
        || last.limit_options().is_some()
        || first.limit_options().is_some()
    {
        return Ok(None);
    }
    #[cfg(not(target_family = "wasm"))]
    if by.expr().len() > 1 {
        if let Some(new) = super::after::by_key(last, first)? {
            return Ok(Some(new));
        }
        return by_texts(last, first, how);
    }
    #[cfg(target_family = "wasm")]
    let _ = how;
    if by.expr().len() > 1 || !is_key(last.schema().field(0).data_type()) {
        return Ok(None);
    }
    let schema = last.schema();
    let out = schema.fields().iter().enumerate().map(|(i, f)| Arc::new(Column::new(f.name(), i)) as Phys).collect();
    let what = What {
        key: by.expr()[0].0.clone(),
        aggs: first.aggr_expr().to_vec(),
        round: Round::Only,
        schema: schema.clone(),
        out,
    };
    Ok(Some(Arc::new(GroupExec::new(None, first.input().clone(), what, schema, None)?)))
}

/// Groups by several short texts.
#[cfg(not(target_family = "wasm"))]
fn by_texts(last: &AggregateExec, first: &AggregateExec, how: &UseGroupExec) -> Result<Option<Plan>> {
    let keys: Vec<Phys> = first.group_expr().expr().iter().map(|e| e.0.clone()).collect();
    let Some(columns) = keys.iter().map(column).collect::<Option<Vec<_>>>() else { return Ok(None) };
    let schema = last.schema();
    let fields = schema.fields();
    let short = || pairs::are_short(first.input(), &columns, &*how.files);
    if !fields[..keys.len()].iter().all(|f| f.data_type().is_string()) || !(how.eager || short()) {
        return Ok(None);
    }
    let all = Arc::new(Field::new("together", DataType::Utf8View, false));
    let own = Schema::new([all].into_iter().chain(fields[keys.len()..].iter().cloned()).collect::<Vec<_>>());
    let out = fields.iter().enumerate().map(|(i, f)| -> Phys {
        if i < keys.len() {
            let all = Arc::new(Column::new("together", 0));
            return Arc::new(pairs::Piece { all, at: i, data_type: f.data_type().clone() });
        }
        Arc::new(Column::new(f.name(), i + 1 - keys.len()))
    });
    let what = What {
        out: out.collect(),
        key: Arc::new(pairs::Together::new(keys)),
        aggs: first.aggr_expr().to_vec(),
        round: Round::Only,
        schema: Arc::new(own),
    };
    Ok(Some(Arc::new(GroupExec::new(None, first.input().clone(), what, schema, None)?)))
}

fn join(j: &HashJoinExec) -> Result<Option<Plan>> {
    let inner = match j.join_type() {
        JoinType::Left => false,
        JoinType::Inner => true,
        _ => return Ok(None),
    };
    let ([(left, right)], None, false) = (j.on(), j.filter(), j.contains_projection()) else { return Ok(None) };
    let Some(mut c) = right.downcast_ref::<Column>().map(|c| c.index()) else { return Ok(None) };
    if !is_key(&left.data_type(&j.left().schema())?) {
        return Ok(None);
    }
    let nulls = j.null_equality() == NullEquality::NullEqualsNull;
    let outer = Outer { plan: j.left().clone(), key: left.clone(), nulls, inner, first: None, tell: None };
    if let Some(what) = lookup(j.right(), c)? {
        return Ok(Some(Arc::new(GroupExec::new(Some(outer), j.right().clone(), what, j.schema(), None)?)));
    }
    let (mut g, mut out) = (j.right(), None);
    if let Some(p) = down::<ProjectionExec>(g) {
        let Some(from) = p.expr()[c].expr.downcast_ref::<Column>() else { return Ok(None) };
        (c, g, out) = (from.index(), p.input(), Some(p.expr().iter().map(|e| e.expr.clone()).collect()));
    }
    let Some(g) = down::<GroupExec>(g) else { return Ok(None) };
    if c != 0 || g.outer.is_some() || g.projection.is_some() || !g.what.is_plain() {
        return Ok(None);
    }
    let mut what = What { out: out.unwrap_or(g.what.out.clone()), ..g.what.clone() };
    // The outer rows may be the groups themselves, one for each key in the same rows.
    if let Some(o) = bottom(&outer.plan)
        && o.what.is_plain()
        && o.what.aggs.is_empty()
        && nulls
        && left.downcast_ref::<Column>().is_some()
        && o.what.schema.field(0).data_type() == what.schema.field(0).data_type()
        && same::is_short(&o.rows)
        && same::is_short(&g.rows)
        && same::rows(&o.rows) == same::rows(&g.rows)
        && same::value(&o.what.key, &o.rows) == same::value(&what.key, &g.rows)
    {
        what.out.insert(0, Arc::new(Column::new(what.schema.field(0).name(), 0)));
        let whole = Arc::new(GroupExec::new(None, g.rows.clone(), what, j.schema(), None)?);
        return replace_bottom(&outer.plan, whole).map(Some);
    }
    Ok(Some(Arc::new(GroupExec::new(Some(outer), g.rows.clone(), what, j.schema(), None)?)))
}

/// What a plan sorts or filters, if that is groups by themselves.
fn bottom(p: &Plan) -> Option<&GroupExec> {
    match down::<GroupExec>(p) {
        Some(g) => Some(g).filter(|g| g.outer.is_none() && g.projection.is_none()),
        None => keeps_columns(p).and_then(bottom),
    }
}
fn replace_bottom(p: &Plan, new: Plan) -> Result<Plan> {
    match keeps_columns(p) {
        Some(next) => with_children(p.clone(), vec![replace_bottom(next, new)?]),
        None => Ok(new),
    }
}
/// The input of a step that gives some of its input's rows as they are, so more columns would pass through too.
fn keeps_columns(p: &Plan) -> Option<&Plan> {
    down::<SortExec>(p)
        .map(|s| s.input())
        .or_else(|| down::<SortPreservingMergeExec>(p).map(|s| s.input()))
        .or_else(|| down::<FilterExec>(p).filter(|f| f.projection().is_none()).map(|f| f.input()))
}

/// When rows are grouped by a field of the row they refer to, totals them by the reference first. That leaves only a
/// row for each reference to follow. Sales by category become sales by product, then by the product's category.
fn total_before_following(plan: Plan, how: &UseGroupExec) -> Result<Plan> {
    let children =
        plan.children().into_iter().cloned().map(|c| total_before_following(c, how)).collect::<Result<Vec<_>>>()?;
    let plan = if children.is_empty() { plan } else { with_children(plan, children)? };
    let Some(g) = down::<GroupExec>(&plan).filter(|g| g.what.round == Round::Only) else { return Ok(plan) };
    Ok(two_rounds(g, how)?.unwrap_or(plan))
}

fn two_rounds(g: &GroupExec, how: &UseGroupExec) -> Result<Option<Plan>> {
    let Some(p) = down::<ProjectionExec>(&g.rows) else { return Ok(None) };
    let Some(f) = down::<GroupExec>(p.input()).filter(|f| f.projection.is_none()) else { return Ok(None) };
    let Some(o) = f.outer.as_ref().filter(|o| o.first.is_none()) else { return Ok(None) };
    let split = o.plan.schema().fields().len();
    let from = |i: usize| p.expr()[i].expr.downcast_ref::<Column>().map(|c| c.index());
    let Some(key) = column(&g.what.key).and_then(from).filter(|i| *i >= split) else { return Ok(None) };
    let few = matches!((row_count(&f.rows)?, row_count(&o.plan)?), (Some(a), Some(b)) if a.saturating_mul(20) < b);
    // A reference that drops many rows had better do that before they are totalled.
    #[cfg(not(target_family = "wasm"))]
    let few = few && !(o.inner && super::odds::share(&f.rows, &*how.files).is_some_and(|s| s < 0.5));
    if !few && !how.eager {
        return Ok(None);
    }
    // The rows as they were, without what comes from following the reference, and then the reference itself.
    let mut exprs = vec![];
    for (i, e) in p.expr().iter().enumerate() {
        let theirs = e.expr.exists(|x| Ok(column(x).is_some_and(|c| c >= split)))?;
        if theirs && g.what.aggs.iter().any(|a| a.expressions().iter().any(|e| uses(e, i))) {
            return Ok(None);
        }
        // Nothing reads the others. They only keep the place, and a column of this type takes no room.
        let expr = if theirs { lit(ScalarValue::Null) } else { e.expr.clone() };
        exprs.push(ProjectionExpr { expr, alias: e.alias.clone() });
    }
    let reference = exprs.len();
    exprs.push(ProjectionExpr { expr: o.key.clone(), alias: "#to".into() });
    let rows: Plan = Arc::new(ProjectionExec::try_new(exprs, o.plan.clone())?);
    let mut fields = vec![Arc::new(rows.schema().field(reference).clone())];
    for (i, a) in g.what.aggs.iter().enumerate() {
        for (j, s) in a.state_fields()?.iter().enumerate() {
            fields.push(Arc::new(s.as_ref().clone().with_name(format!("#{i}.{j}")).with_nullable(true)));
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let same = |s: &SchemaRef| {
        s.fields().iter().enumerate().map(|(i, f)| Arc::new(Column::new(f.name(), i)) as Phys).collect()
    };
    let to = Arc::new(Column::new("#to", reference));
    let first =
        What { key: to, aggs: g.what.aggs.clone(), round: Round::First, out: same(&schema), schema: schema.clone() };
    let first = Arc::new(GroupExec::new(None, rows, first, schema.clone(), None)?);
    // Follow the reference from there, keeping only the new key and the states.
    let wide = schema.fields().len();
    let full: Vec<_> = schema.fields().iter().chain(&f.full.fields()[split..]).cloned().collect();
    let outer = Outer { plan: first, key: Arc::new(Column::new("#to", 0)), ..o.clone() };
    let keep = [key - split + wide].into_iter().chain(1..wide).collect();
    let followed =
        GroupExec::new(Some(outer), f.rows.clone(), f.what.clone(), Arc::new(Schema::new(full)), Some(keep))?;
    let key = Arc::new(Column::new(followed.schema().field(0).name(), 0));
    let second = What { key, round: Round::Second, ..g.what.clone() };
    let new = GroupExec::new(g.outer.clone(), Arc::new(followed), second, g.full.clone(), g.projection.clone())?;
    Ok(Some(Arc::new(new)))
}

/// Makes groups only once when different parts of a query want totals of the same ones. Totals of all those rows are
/// then worked out from the totals of the groups.
fn share_groups(plan: Plan) -> Result<Plan> {
    /// Steps by the rows they group and by what, and totals of everything by their rows.
    #[derive(Default)]
    struct Steps {
        groups: BTreeMap<(String, String), Vec<Plan>>,
        all: Vec<(String, Plan)>,
    }
    fn find(p: &Plan, steps: &mut Steps) {
        if let Some(g) = down::<GroupExec>(p).filter(|g| g.outer.is_none() && g.projection.is_none())
            && g.what.is_plain()
            && g.what.round == Round::Only
            && !g.what.aggs.is_empty()
            && same::as_often(&g.rows)
            && same::is_short(&g.rows)
        {
            let name = (same::rows(&g.rows), same::value(&g.what.key, &g.rows));
            steps.groups.entry(name).or_default().push(p.clone());
        }
        if let Some(a) = everything(p).filter(|a| same::as_often(a.input()) && same::is_short(a.input())) {
            steps.all.push((same::rows(a.input()), p.clone()));
        }
        p.children().into_iter().for_each(|c| find(c, steps));
    }
    let mut steps = Steps::default();
    find(&plan, &mut steps);
    let mut new: Vec<(Plan, Plan)> = vec![];
    for ((rows, _), group) in steps.groups {
        let (all, rest) = steps.all.into_iter().partition(|a| a.0 == rows);
        steps.all = rest;
        let all: Vec<(String, Plan)> = all;
        if group.len() + all.len() > 1 {
            new.extend(shared(&group, all.into_iter().map(|a| a.1).collect())?);
        }
    }
    if new.is_empty() {
        return Ok(plan);
    }
    let to = |p: Plan| {
        Ok(match new.iter().find(|n| Arc::ptr_eq(&n.0, &p)) {
            Some((_, new)) => Transformed::new(new.clone(), true, TreeNodeRecursion::Jump),
            None => Transformed::no(p),
        })
    };
    Ok(plan.transform_down(to)?.data)
}

/// The step that reads the rows, if a plan is totals of everything that can be put together from those of groups.
fn everything(p: &Plan) -> Option<&AggregateExec> {
    let last = down::<AggregateExec>(p).filter(|a| a.group_expr().expr().is_empty() && !a.aggr_expr().is_empty())?;
    let first = match last.mode() {
        AggregateMode::Final => {
            let from = down::<CoalescePartitionsExec>(last.input()).map_or(last.input(), |c| c.input());
            down::<AggregateExec>(from).filter(|a| *a.mode() == AggregateMode::Partial)?
        }
        AggregateMode::Single => last,
        _ => return None,
    };
    let known = |a: &Arc<AggregateFunctionExpr>| is_simple(a) && total::of_groups(a.fun()).is_some();
    (first.aggr_expr().iter().all(known) && first.filter_expr().iter().all(|f| f.is_none())).then_some(first)
}

/// Totals of everything, put together from those in columns `at` of some groups.
fn of_groups(old: &Plan, groups: Plan, at: &[usize]) -> Result<Plan> {
    let (schema, old) = (groups.schema(), down::<AggregateExec>(old).unwrap());
    let aggs = old.aggr_expr().iter().zip(at).map(|(a, i)| {
        let from = Arc::new(Column::new(schema.field(*i).name(), *i)) as Phys;
        let new = AggregateExprBuilder::new(total::of_groups(a.fun()).unwrap(), vec![from]);
        Ok(Arc::new(new.schema(schema.clone()).alias(a.name()).build()?))
    });
    let aggs = aggs.collect::<Result<Vec<_>>>()?;
    let none = vec![None; aggs.len()];
    let by = PhysicalGroupBy::new_single(vec![]);
    let step = |mode, from| AggregateExec::try_new(mode, by.clone(), aggs.clone(), none.clone(), from, schema.clone());
    let parts = Arc::new(step(AggregateMode::Partial, groups)?);
    Ok(Arc::new(step(AggregateMode::Final, Arc::new(CoalescePartitionsExec::new(parts)))?))
}

/// Each of these steps, and what to put in its place so that they share their groups. `all` are totals of everything.
fn shared(steps: &[Plan], all: Vec<Plan>) -> Result<Vec<(Plan, Plan)>> {
    let steps: Vec<(&Plan, &GroupExec)> = steps.iter().map(|p| (p, down::<GroupExec>(p).unwrap())).collect();
    // One that reads more columns can stand in for one that reads fewer.
    let first = steps.iter().map(|s| s.1).max_by_key(|g| g.rows.schema().fields().len()).unwrap();
    let here = first.rows.schema();
    let col = |i: usize| Arc::new(Column::new(here.field(i).name(), i)) as Phys;
    let names: Vec<String> = (0..here.fields().len()).map(|i| same::value(&col(i), &first.rows)).collect();
    let (mut aggs, mut known, mut fields) = (vec![], vec![], vec![first.what.schema.fields()[0].clone()]);
    // The columns of the shared groups that hold some totals. `None` if those need a column that isn't read.
    let mut find = |wanted: &[Arc<AggregateFunctionExpr>], rows: &Plan, schema: &[FieldRef]| {
        let mut new = vec![];
        for (a, field) in wanted.iter().zip(schema) {
            // The same total over the columns of the first step's rows.
            let mut missing = false;
            let mut to = |e: Phys| {
                if column(&e).is_none() {
                    return Ok(Transformed::no(e));
                }
                let name = same::value(&e, rows);
                let Some(i) = names.iter().position(|n| *n == name) else {
                    missing = true;
                    return Ok(Transformed::no(e));
                };
                Ok(Transformed::yes(col(i)))
            };
            let args =
                a.expressions().into_iter().map(|e| Ok(e.transform(&mut to)?.data)).collect::<Result<Vec<_>>>()?;
            if missing {
                return Ok(None);
            }
            let name = (a.fun().clone(), args.clone(), a.field());
            let Some(a) = a.with_new_expressions(args, vec![]) else { return Ok(None) };
            new.push((name, Arc::new(a), field.clone()));
        }
        let mut at = vec![];
        for (name, a, field) in new {
            let j = known.iter().position(|k| *k == name).unwrap_or(known.len());
            if j == known.len() {
                aggs.push(a);
                fields.push(Arc::new(field.as_ref().clone().with_name(format!("#{j}"))));
                known.push(name);
            }
            at.push(j + 1);
        }
        Ok::<_, DataFusionError>(Some(at))
    };
    let mut places = vec![];
    for (_, g) in &steps {
        let Some(at) = find(&g.what.aggs, &g.rows, &g.what.schema.fields()[1..])? else { return Ok(vec![]) };
        places.push([vec![0], at].concat());
    }
    let mut totals = vec![];
    for p in all {
        let from = everything(&p).unwrap();
        if let Some(at) = find(from.aggr_expr(), from.input(), p.schema().fields())? {
            totals.push((p, at));
        }
    }
    if steps.len() + totals.len() < 2 {
        return Ok(vec![]);
    }
    let schema = Arc::new(Schema::new(fields));
    let field = |i: usize| Arc::new(Column::new(schema.field(i).name(), i)) as Phys;
    let out = (0..schema.fields().len()).map(field).collect();
    let what = What { aggs, schema: schema.clone(), out, ..first.what.clone() };
    let groups = GroupExec::new(None, first.rows.clone(), what, schema.clone(), None)?;
    let groups = GroupExec { shared: true, ..groups };
    let another = || Ok::<_, DataFusionError>(Arc::new(groups.with(None, first.rows.clone(), schema.clone())?));
    let mut new = vec![];
    for ((old, g), at) in steps.iter().zip(places) {
        let mut exprs = vec![];
        for (e, f) in g.what.out.iter().zip(g.full.fields()) {
            let to = |e: Phys| Ok(column(&e).map_or(Transformed::no(e), |i| Transformed::yes(field(at[i]))));
            exprs.push(ProjectionExpr { expr: e.clone().transform(to)?.data, alias: f.name().clone() });
        }
        new.push(((*old).clone(), Arc::new(ProjectionExec::try_new(exprs, another()?)?) as Plan));
    }
    for (old, at) in totals {
        let all = of_groups(&old, another()?, &at)?;
        new.push((old, all));
    }
    Ok(new)
}

/// Treats a table as groups of one row, when column `c` is its key.
pub fn lookup(table: &Plan, c: usize) -> Result<Option<What>> {
    let mut below = table;
    while let Some(next) =
        down::<ProjectionExec>(below).map(|p| p.input()).or_else(|| down::<FilterExec>(below).map(|f| f.input()))
    {
        below = next;
    }
    let schema = table.schema();
    if !is_unique(schema.field(c)) || !is_key(schema.field(c).data_type()) || !below.children().is_empty() {
        return Ok(None);
    }
    self::table(&schema, c).map(Some)
}

/// Finds rows by column `c`, and gives all their columns.
pub fn table(schema: &SchemaRef, c: usize) -> Result<What> {
    let rest: Vec<usize> = (0..schema.fields().len()).filter(|i| *i != c).collect();
    let aggs = rest.iter().map(|i| only(schema, *i)).collect::<Result<_>>()?;
    let order: Vec<usize> = [c].into_iter().chain(rest).collect();
    let at = |i: usize| order.iter().position(|x| *x == i).unwrap();
    let name = |i: usize| schema.field(i).name();
    let out = (0..order.len()).map(|i| Arc::new(Column::new(name(i), at(i))) as Phys).collect();
    let key = Arc::new(Column::new(name(c), c));
    Ok(What { key, aggs, round: Round::Only, schema: Arc::new(schema.project(&order)?), out })
}

/// The same groups, to see only whether a row has one.
#[cfg(not(target_family = "wasm"))]
pub fn only_key(what: &What) -> Result<What> {
    let schema = Arc::new(what.schema.project(&[0])?);
    Ok(What { key: what.key.clone(), aggs: vec![], round: what.round, schema, out: vec![] })
}

/// Only the distinct values of a column.
#[cfg(not(target_family = "wasm"))]
pub fn keys(rows: &SchemaRef, c: usize) -> Result<What> {
    let key = Arc::new(Column::new(rows.field(c).name(), c));
    let schema = Arc::new(rows.project(&[c])?);
    Ok(What { key, aggs: vec![], round: Round::Only, schema, out: vec![] })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_get_the_same_number_every_time() {
        // Close together, far apart, and a mix that starts dense and has to switch.
        let close = (0..100_000).map(|i| i * 7 % 100_000 - 5_000).collect::<Vec<i64>>();
        let far = (0..100_000).map(|i| mix(i % 60_000) as i64).collect();
        let mixed = close.iter().copied().chain((0..50_000).map(|i| i << 40)).chain([i64::MIN, i64::MAX]).collect();
        for (keys, sparse) in [(close, false), (far, true), (mixed, true)] {
            let mut index = Index::new(0);
            let mut want = std::collections::HashMap::new();
            for k in keys.chunks(AHEAD) {
                let mut got = vec![];
                index.number(k, &mut got);
                for (k, got) in k.iter().zip(got) {
                    let next = want.len();
                    assert_eq!(got, *want.entry(*k).or_insert(next));
                }
            }
            assert_eq!(index.sparse.is_some(), sparse);
            assert!(want.iter().all(|(k, n)| index.find(*k, index.slot(*k)) as usize == *n));
            assert_eq!(index.find(123_456_789, index.slot(123_456_789)), NONE);
        }
    }
}
