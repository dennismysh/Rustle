//! Reading only the rows whose keys are wanted.
//!
//! When a query starts from a few rows, their keys are known before the rows that refer to them are read. DataFusion
//! can pass keys on too, but it compares each one with the smallest and largest, hashes it, and looks it up. Most
//! keys count up from one, so a bit for each number in the range answers the same question in one step.
#[cfg(not(target_family = "wasm"))]
use super::codes::with_filter;
use super::group::{GroupExec, Phys, Plan, column, down, mix, with_children};
use crate::store::scan::RemoteExec;
use datafusion::arrow::array::*;
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::datatypes::*;
use datafusion::common::{JoinType, Result};
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, DynamicFilterPhysicalExpr, InListExpr, lit};
#[cfg(not(target_family = "wasm"))]
use datafusion::physical_expr::{conjunction, split_conjunction};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use hashbrown::HashTable;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, OnceLock};

/// Bits to spend on a range of keys, whatever their number. This is two megabytes.
const BITS: u64 = 1 << 24;
/// Bits to spend on each key, up to this many in all, which is 16 megabytes. Rows are often in the order of their keys,
/// and then even a large set is fast to go through, where hashing jumps around.
const EACH: u64 = 1 << 10;
const MOST: u64 = 1 << 27;

/// How many keys to check one by one against each part of a file.
pub const FEW: usize = 200;

/// A set of whole numbers.
#[derive(Debug)]
enum Numbers {
    Near { from: i64, bits: Vec<u64> },
    Far(HashTable<i64>),
}

impl Numbers {
    fn new(keys: &[i64]) -> Numbers {
        let (from, to) = (keys.iter().min().copied().unwrap_or(0), keys.iter().max().copied().unwrap_or(0));
        let range = to.wrapping_sub(from) as u64;
        let n = keys.len() as u64;
        if range >= BITS.max(n * 64).max((n * EACH).min(MOST)) {
            let mut t = HashTable::with_capacity(keys.len());
            keys.iter().for_each(|k| {
                t.entry(mix(*k), |x| x == k, |x| mix(*x)).or_insert(*k);
            });
            return Numbers::Far(t);
        }
        // The last word stays empty, and answers for every key past the end.
        let mut bits = vec![0; range as usize / 64 + 2];
        for k in keys {
            let at = k.wrapping_sub(from) as usize;
            bits[at / 64] |= 1 << (at % 64);
        }
        Numbers::Near { from, bits }
    }

    pub fn bytes(&self) -> usize {
        match self {
            Numbers::Near { bits, .. } => bits.len() * 8,
            Numbers::Far(t) => t.capacity() * 9,
        }
    }

    fn has(&self, keys: &[i64]) -> BooleanBuffer {
        match self {
            Numbers::Near { from, bits } => {
                let last = bits.len() as u64 - 1;
                // A whole word of answers at a time, and nothing for the processor to guess.
                let word = |keys: &[i64]| {
                    keys.iter().enumerate().fold(0u64, |word, (i, k)| {
                        let at = k.wrapping_sub(*from) as u64;
                        word | (bits[(at / 64).min(last) as usize] >> (at % 64) & 1) << i
                    })
                };
                let words: Vec<u64> = keys.chunks(64).map(word).collect();
                BooleanBuffer::new(words.into(), 0, keys.len())
            }
            Numbers::Far(t) => {
                BooleanBuffer::collect_bool(keys.len(), |i| t.find(mix(keys[i]), |x| *x == keys[i]).is_some())
            }
        }
    }
}

/// The keys some rows have, once those are known.
#[derive(Debug)]
pub struct Set {
    numbers: Numbers,
    /// The smallest and largest.
    ends: (i64, i64),
    all: Vec<i64>,
    /// Whether a missing key is wanted.
    null: bool,
}

impl Set {
    pub fn new<'a>(keys: impl Iterator<Item = &'a Int64Array>, nulls: bool) -> Set {
        let (mut all, mut null) = (vec![], false);
        for k in keys {
            null |= nulls && k.null_count() > 0;
            if k.null_count() == 0 { all.extend_from_slice(k.values()) } else { all.extend(k.iter().flatten()) }
        }
        let ends = (all.iter().min().copied().unwrap_or(0), all.iter().max().copied().unwrap_or(0));
        Set { numbers: Numbers::new(&all), ends, all, null }
    }
    /// The keys, and whether a missing one is wanted.
    pub fn list(&self) -> (&[i64], bool) {
        (&self.all, self.null)
    }
    pub fn bytes(&self) -> usize {
        self.numbers.bytes() + self.all.len() * 8
    }
}

/// What to make of the filter by which DataFusion passes the same keys on.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Others {
    /// There is none.
    #[default]
    None,
    /// It has become needless.
    Drop,
    /// It has to stay, and is enough to skip whole parts of a file.
    Keep,
}

/// Where the keys go once they are known.
#[derive(Debug, Default)]
pub struct Place {
    #[cfg_attr(target_family = "wasm", allow(dead_code))]
    others: Others,
    set: OnceLock<Set>,
    /// Filters by the keys themselves or the smallest and largest, with the column they test and its table's schema.
    /// DataFusion uses these to skip whole parts of a file.
    ends: Mutex<Vec<(Phys, SchemaRef, Arc<DynamicFilterPhysicalExpr>)>>,
}

pub type Wanted = Arc<Place>;

impl Place {
    #[cfg(not(target_family = "wasm"))]
    pub fn beside(others: Others) -> Place {
        Place { others, ..Place::default() }
    }
    pub fn keys(&self) -> Option<&Set> {
        self.set.get()
    }
    pub fn fill(&self, set: Set) -> Result<()> {
        for (key, schema, filter) in self.ends.lock().unwrap().iter().filter(|_| !set.null) {
            let end = |op, x: i64| Arc::new(BinaryExpr::new(key.clone(), op, lit(x))) as Phys;
            let range = set.ends.1.wrapping_sub(set.ends.0) as u64;
            if (1..=FEW).contains(&set.all.len()) {
                let all = Arc::new(Int64Array::from(set.all.clone()));
                filter.update(Arc::new(InListExpr::try_new_from_array(key.clone(), all, false, schema)?))?;
            } else if range / 64 <= set.all.len() as u64 {
                // Otherwise the keys are all over the place, so every part of a file has some.
                filter.update(and(end(Operator::GtEq, set.ends.0), end(Operator::LtEq, set.ends.1)))?;
            }
        }
        // Running the same plan twice reads the same rows.
        let _ = self.set.set(set);
        Ok(())
    }

    /// The test for a column with these keys.
    #[cfg(not(target_family = "wasm"))]
    fn test(self: &Arc<Self>, key: Phys, schema: &SchemaRef) -> Phys {
        let test = Arc::new(IsWanted { key: key.clone(), wanted: self.clone() });
        if self.others == Others::Keep {
            return test;
        }
        let ends = Arc::new(DynamicFilterPhysicalExpr::new(vec![key.clone()], lit(true)));
        self.ends.lock().unwrap().push((key, schema.clone(), ends.clone()));
        and(ends, test)
    }

    /// What has to be tested besides.
    #[cfg(not(target_family = "wasm"))]
    fn others(&self, key: &Phys, tests: Phys) -> Vec<Phys> {
        let same = |e: &Phys| e.is::<DynamicFilterPhysicalExpr>() && e.children().into_iter().eq([key]);
        let tests = split_conjunction(&tests).into_iter().cloned();
        tests.filter(|e| self.others != Others::Drop || !same(e)).collect()
    }
}

/// Whether a key is one of those wanted.
#[derive(Debug, Clone)]
pub struct IsWanted {
    key: Phys,
    wanted: Wanted,
}

#[cfg(not(target_family = "wasm"))]
impl IsWanted {
    pub fn key(&self) -> &Phys {
        &self.key
    }
    /// The keys, once they are known.
    pub fn keys(&self) -> Option<&Set> {
        self.wanted.keys()
    }
}

impl PartialEq for IsWanted {
    fn eq(&self, other: &Self) -> bool {
        self.key.eq(&other.key) && Arc::ptr_eq(&self.wanted, &other.wanted)
    }
}
impl Eq for IsWanted {}
impl Hash for IsWanted {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.key.hash(h);
        Arc::as_ptr(&self.wanted).hash(h);
    }
}
impl fmt::Display for IsWanted {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "wanted({})", self.key)
    }
}

impl PhysicalExpr for IsWanted {
    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(false)
    }
    fn evaluate(&self, b: &RecordBatch) -> Result<ColumnarValue> {
        let Some(set) = self.wanted.set.get() else { return lit(true).evaluate(b) };
        let key = self.key.evaluate(b)?.into_array(b.num_rows())?;
        let key = key.as_primitive::<Int64Type>();
        let mut has = set.numbers.has(key.values());
        if let Some(n) = key.nulls().map(NullBuffer::inner) {
            has = if set.null { &has | &!n } else { &has & n };
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(has, None))))
    }
    fn children(&self) -> Vec<&Phys> {
        vec![&self.key]
    }
    fn with_new_children(self: Arc<Self>, mut c: Vec<Phys>) -> Result<Phys> {
        Ok(Arc::new(IsWanted { key: c.pop().unwrap(), wanted: self.wanted.clone() }))
    }
    fn fmt_sql(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{self}")
    }
}

fn and(a: Phys, b: Phys) -> Phys {
    Arc::new(BinaryExpr::new(a, Operator::And, b))
}

/// The same plan reading only rows where column `i` is wanted, if that can be told while reading them.
pub fn read_wanted(p: &Plan, i: usize, wanted: &Wanted) -> Result<Option<Plan>> {
    if let Some(x) = down::<ProjectionExec>(p) {
        let Some(from) = column(&x.expr()[i].expr) else { return Ok(None) };
        return first_child(p, from, wanted);
    }
    if down::<FilterExec>(p).is_some_and(|f| f.projection().is_none()) {
        return first_child(p, i, wanted);
    }
    if let Some(a) = down::<AggregateExec>(p) {
        let Some(from) = a.group_expr().expr().get(i).filter(|_| a.group_expr().is_single()) else { return Ok(None) };
        // The last step of grouping has the keys where the first one put them.
        return column(&from.0).map_or(Ok(None), |from| first_child(p, from, wanted));
    }
    if down::<RepartitionExec>(p).is_some()
        || down::<CoalescePartitionsExec>(p).is_some()
        || down::<SortExec>(p).is_some_and(|s| s.fetch().is_none())
    {
        return first_child(p, i, wanted);
    }
    if let Some(j) = down::<HashJoinExec>(p)
        && matches!(j.join_type(), JoinType::Left | JoinType::Inner | JoinType::LeftSemi | JoinType::LeftAnti)
        && !j.contains_projection()
        && i < j.left().schema().fields().len()
    {
        return first_child(p, i, wanted);
    }
    if let Some(g) = down::<GroupExec>(p)
        && let Some(o) = g.outer.as_ref().filter(|o| o.first.is_none())
    {
        let i = g.projection.as_ref().map_or(i, |p| p[i]);
        return if i < o.plan.schema().fields().len() { first_child(p, i, wanted) } else { Ok(None) };
    }
    if let Some(r) = down::<RemoteExec>(p) {
        return Ok(r.with_wanted(i, wanted).map(|r| Arc::new(r) as Plan));
    }
    if p.children().is_empty() && *p.schema().field(i).data_type() == DataType::Int64 {
        #[cfg(not(target_family = "wasm"))]
        return with_filter(p, i, |old, key, schema| {
            // This drops most rows, and takes the least time to tell.
            let mut others = old.map_or(vec![], |old| wanted.others(&key, old));
            others.insert(0, wanted.test(key, schema));
            conjunction(others)
        });
    }
    Ok(None)
}

fn first_child(p: &Plan, i: usize, wanted: &Wanted) -> Result<Option<Plan>> {
    let mut children: Vec<Plan> = p.children().into_iter().cloned().collect();
    let Some(new) = read_wanted(&children[0], i, wanted)? else { return Ok(None) };
    children[0] = new;
    with_children(p.clone(), children).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::physical_expr::expressions::Column;

    #[test]
    fn sets_have_what_was_put_in() {
        let near: Vec<_> = (-50..900).step_by(7).map(Some).collect();
        let far = vec![Some(i64::MIN), Some(-1), Some(0), Some(1 << 40), Some(i64::MAX)];
        let odd = [Some(1 << 41), Some(i64::MIN + 1), None];
        let rows: Int64Array = (-100..1000).map(Some).chain(far.clone()).chain(odd).collect();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let b = RecordBatch::try_new(schema, vec![Arc::new(rows.clone())]).unwrap();
        for (list, nulls) in
            [near, far, vec![Some(5), None], vec![]].into_iter().flat_map(|l| [(l.clone(), true), (l, false)])
        {
            let keys = Int64Array::from(list.clone());
            let test = IsWanted { key: Arc::new(Column::new("k", 0)), wanted: Default::default() };
            test.wanted.fill(Set::new([&keys].into_iter(), nulls)).unwrap();
            let has = test.evaluate(&b).unwrap().into_array(b.num_rows()).unwrap();
            for (k, has) in rows.iter().zip(has.as_boolean()) {
                assert_eq!(has, Some(list.contains(&k) && (nulls || k.is_some())), "{k:?}");
            }
        }
    }
}
