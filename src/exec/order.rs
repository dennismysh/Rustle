//! Choosing the order in which to follow references.
//!
//! A query follows references in the order it mentions them. Steps that drop many rows had better come first, so that
//! the others have fewer rows to look at. A reference of a row that was itself found by one can be followed from there:
//! the country of each customer is found once, and not again for each order. If only some countries count, then only
//! their customers are looked up at all.
use super::group::{
    First, GroupExec, LEAST, MANY, Outer, Phys, Plan, What, column, down, lookup, table, with_children,
};
use super::keys::{Wanted, read_wanted};
use super::odds;
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use std::sync::Arc;

/// How much longer it takes to put a row in a table of rows by key than to look one up.
const STORE: f64 = 3.0;
/// How long it takes to copy a value of a row, if looking up a row takes one.
const COPY: f64 = 0.3;

/// One reference to follow.
struct Step {
    key: Phys,
    nulls: bool,
    inner: bool,
    rows: Plan,
    what: What,
    /// The column that `rows` are found by, if they are found as they are.
    unique: Option<usize>,
    /// Where the columns that this step adds were at first.
    cols: Vec<usize>,
}

impl Step {
    /// The share of rows that are left.
    fn share(&self, files: &FileMetadataCache) -> f64 {
        if self.inner { odds::share(&self.rows, files).unwrap_or(1.0) } else { 1.0 }
    }
}

pub struct Order<'a> {
    pub files: &'a FileMetadataCache,
    /// Change everything that can be changed.
    pub eager: bool,
}

impl Order<'_> {
    pub fn rewrite(&self, plan: Plan) -> Result<Plan> {
        // Columns that nothing reads any more are left out on the way.
        let (exprs, top) = match down::<ProjectionExec>(&plan) {
            Some(p) => (Some(p.expr().to_vec()), p.input()),
            None => (None, &plan),
        };
        let Chain { from, steps, fields, out } = flat(top)?;
        if steps.is_empty() {
            let children = plan.children().into_iter().cloned().map(|c| self.rewrite(c)).collect::<Result<Vec<_>>>()?;
            return if children.is_empty() { Ok(plan) } else { with_children(plan, children) };
        }
        let steps = self.nest(&from, steps, &fields)?;
        let (from, own, steps) = self.sink(from, steps, &fields)?;
        let steps = self.sort(steps, &own);
        let from = self.rewrite(from)?;
        let exprs = exprs.unwrap_or_else(|| {
            let schema = top.schema();
            let all = schema.fields().iter().enumerate();
            all.map(|(i, f)| ProjectionExpr { expr: Arc::new(Column::new(f.name(), i)), alias: f.name().clone() })
                .collect()
        });
        let mut wanted: Vec<bool> = vec![false; fields.len()];
        for c in exprs.iter().flat_map(|e| collect_columns(&e.expr)) {
            wanted[out[c.index()]] = true;
        }
        let (plan, at) = self.join((from, own), steps, &fields, wanted)?;
        let place =
            |i: usize| Arc::new(Column::new(fields[i].name(), at.iter().position(|x| *x == i).unwrap())) as Phys;
        let exprs = exprs.into_iter().map(|e| Ok(ProjectionExpr { expr: moved(e.expr, |i| place(out[i]))?, ..e }));
        let exprs = exprs.collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
    }

    /// Follows references from the table they are in, where that takes less work.
    fn nest(&self, from: &Plan, mut steps: Vec<Step>, fields: &[FieldRef]) -> Result<Vec<Step>> {
        for i in (1..steps.len()).rev() {
            let Some(key) = column(&steps[i].key) else { continue };
            let Some((s, k)) = (0..i).find_map(|s| Some((s, steps[s].cols.iter().position(|c| *c == key)?))) else {
                continue;
            };
            let Some(unique) = steps[s].unique else { continue };
            // A row that wasn't found has no reference either, which mustn't find anything.
            let missing = steps[i].nulls && !steps[s].inner;
            if missing && steps[i].what.key.nullable(&steps[i].rows.schema())? || !self.worth_it(from, &steps, s, i) {
                continue;
            }
            let new = steps.remove(i);
            let old = &mut steps[s];
            old.cols.extend(new.cols);
            let full = Arc::new(Schema::new(old.cols.iter().map(|c| fields[*c].clone()).collect::<Vec<_>>()));
            let key = Arc::new(Column::new(fields[key].name(), k));
            let outer =
                Outer { plan: old.rows.clone(), key, nulls: new.nulls, inner: new.inner, first: None, tell: None };
            old.rows = Arc::new(GroupExec::new(Some(outer), new.rows, new.what, full, None)?);
            old.what = table(&old.rows.schema(), unique)?;
            old.inner |= new.inner;
        }
        Ok(steps)
    }

    /// Whether to follow step `i` from the rows of step `s`, which has the reference.
    fn worth_it(&self, from: &Plan, steps: &[Step], s: usize, i: usize) -> bool {
        if self.eager {
            return true;
        }
        let (Some(rows), Some(there)) = (odds::rows(from, self.files), odds::rows(&steps[s].rows, self.files)) else {
            return false;
        };
        let others = steps.iter().enumerate().filter(|(j, _)| *j != i).map(|(_, s)| s.share(self.files));
        let here = rows * others.product::<f64>();
        // What is found has to be stored with the rows there, too.
        let more = COPY * steps[i].cols.len() as f64;
        there + (STORE + more) * there * steps[i].share(self.files) < STORE * there + here
    }

    /// Where two tables were joined and steps follow references of one of them, follows those before joining if that
    /// takes less work. Gives where the columns of the new rows were at first, and the steps that are left.
    fn sink(&self, from: Plan, steps: Vec<Step>, fields: &[FieldRef]) -> Result<(Plan, Vec<usize>, Vec<Step>)> {
        let own: Vec<usize> = (0..from.schema().fields().len()).collect();
        let Some(j) =
            down::<HashJoinExec>(&from).filter(|j| *j.join_type() == JoinType::Inner && !j.contains_projection())
        else {
            return Ok((from, own, steps));
        };
        let split = j.left().schema().fields().len();
        let mut sides = [(j.left().clone(), own[..split].to_vec()), (j.right().clone(), own[split..].to_vec())];
        let all = odds::rows(&from, self.files);
        let mut rest = vec![];
        for s in steps {
            let key = column(&s.key);
            let side = sides.iter_mut().find_map(|(p, cols)| {
                let k = cols.iter().position(|c| Some(*c) == key)?;
                Some((p, cols, k))
            });
            // With as many rows on this side it only helps if that is a join too, which may have a better side.
            let fewer = |p: &Plan| {
                let here = odds::rows(p, self.files).zip(all);
                here.is_some_and(|(here, all)| here < all || here == all && down::<HashJoinExec>(p).is_some())
            };
            let Some((plan, cols, k)) = side.filter(|(p, ..)| self.eager || fewer(p)) else {
                rest.push(s);
                continue;
            };
            cols.extend(&s.cols);
            let full = Arc::new(Schema::new(cols.iter().map(|c| fields[*c].clone()).collect::<Vec<_>>()));
            let key = Arc::new(Column::new(plan.schema().field(k).name(), k));
            let outer = Outer { plan: plan.clone(), key, nulls: s.nulls, inner: s.inner, first: None, tell: None };
            *plan = Arc::new(GroupExec::new(Some(outer), s.rows, s.what, full, None)?);
        }
        let [(left, mut own), (right, more)] = sides;
        own.extend(more);
        Ok((with_children(from, vec![left, right])?, own, rest))
    }

    /// Puts the steps that drop the most rows first, but not before the steps they take their reference from. The columns
    /// in `own` are there from the start.
    fn sort(&self, steps: Vec<Step>, own: &[usize]) -> Vec<Step> {
        let mut left: Vec<(f64, Step)> = steps.into_iter().map(|s| (s.share(self.files), s)).collect();
        if self.eager {
            left.reverse();
        }
        let mut sorted: Vec<Step> = vec![];
        while !left.is_empty() {
            let known = |i: usize| own.contains(&i) || sorted.iter().any(|s| s.cols.contains(&i));
            let ready = |s: &Step| collect_columns(&s.key).iter().all(|c| known(c.index()));
            let next = left.iter().enumerate().filter(|(_, s)| ready(&s.1)).min_by(|a, b| a.1.0.total_cmp(&b.1.0));
            let next = next.unwrap().0;
            sorted.push(left.remove(next).1);
        }
        sorted
    }

    /// What a step reads. If the rows that come to it are probably few, those go first, and then this reads only rows
    /// with their keys.
    fn first(&self, rows: Option<f64>, key: &Phys, plan: &Plan, s: &Step) -> Result<(Plan, Option<First>)> {
        let there = odds::rows(&s.rows, self.files);
        let few = rows.zip(there).is_some_and(|(r, t)| t > LEAST as f64 && r * (MANY as f64) < t);
        if (few || self.eager)
            && key.data_type(&plan.schema())? == DataType::Int64
            && let Some(c) = column(&s.what.key)
        {
            let wanted = Wanted::default();
            if let Some(from) = read_wanted(&s.rows, c, &wanted)? {
                // Tests take both ways: some of their tables have more rows than this, and some don't.
                let most = there.map_or(usize::MAX, |t| (t as usize / MANY).max(LEAST));
                let most = if self.eager { 5 } else { most };
                return Ok((from, Some(First { wanted, most })));
            }
        }
        Ok((s.rows.clone(), None))
    }

    /// Joins the steps again. Gives the columns that are left too, by where they were at first.
    fn join(
        &self,
        (mut plan, mut at): (Plan, Vec<usize>),
        steps: Vec<Step>,
        fields: &[FieldRef],
        wanted: Vec<bool>,
    ) -> Result<(Plan, Vec<usize>)> {
        let mut rows = odds::rows(&plan, self.files);
        let mut later: Vec<Vec<usize>> =
            steps.iter().map(|s| collect_columns(&s.key).iter().map(|c| c.index()).collect()).collect();
        for s in steps {
            later.remove(0);
            let key = moved(s.key.clone(), |i| {
                Arc::new(Column::new(fields[i].name(), at.iter().position(|x| *x == i).unwrap())) as Phys
            })?;
            at.extend(&s.cols);
            let full = Arc::new(Schema::new(at.iter().map(|i| fields[*i].clone()).collect::<Vec<_>>()));
            let keep = |i: &usize| wanted[*i] || later.iter().any(|l| l.contains(i));
            let keep: Vec<usize> = (0..at.len()).filter(|i| keep(&at[*i])).collect();
            let (from, first) = self.first(rows, &key, &plan, &s)?;
            rows = rows.map(|r| r * s.share(self.files));
            let outer = Outer { plan, key, nulls: s.nulls, inner: s.inner, first, tell: None };
            let from = self.rewrite(from)?;
            let some = (keep.len() < at.len()).then(|| keep.clone());
            plan = Arc::new(GroupExec::new(Some(outer), from, s.what, full, some)?);
            at = keep.into_iter().map(|i| at[i]).collect();
        }
        Ok((plan, at))
    }
}

/// An expression with its columns replaced.
fn moved(e: Phys, to: impl Fn(usize) -> Phys) -> Result<Phys> {
    Ok(e.transform(|e| Ok(column(&e).map_or(Transformed::no(e), |i| Transformed::yes(to(i)))))?.data)
}

/// References that are followed one after the other.
struct Chain {
    from: Plan,
    steps: Vec<Step>,
    /// The columns of `from`, and then those that each step adds.
    fields: Vec<FieldRef>,
    /// Which of them the plan gives.
    out: Vec<usize>,
}

fn flat(plan: &Plan) -> Result<Chain> {
    if let Some(p) = down::<ProjectionExec>(plan)
        && let Some(only) = p.expr().iter().map(|e| column(&e.expr)).collect::<Option<Vec<_>>>()
    {
        let c = flat(p.input())?;
        // Steps can go below a join, but not below the choice of its columns.
        if !c.steps.is_empty() || down::<HashJoinExec>(&c.from).is_some() {
            let out = only.into_iter().map(|i| c.out[i]).collect();
            return Ok(Chain { out, ..c });
        }
    }
    if let Some(g) = down::<GroupExec>(plan)
        && let Some(o) = g.outer.as_ref().filter(|o| o.first.is_none() && g.projection.is_none())
    {
        let mut c = flat(&o.plan)?;
        let split = c.fields.len();
        let mut unique = None;
        if let Some(k) = column(&g.what.key)
            && let Some(as_is) = lookup(&g.rows, k)?
            && as_is.out.len() == g.what.out.len()
            && as_is.aggs.len() == g.what.aggs.len()
            && as_is.out.iter().zip(&g.what.out).all(|(a, b)| column(a) == column(b))
        {
            unique = Some(k);
        }
        c.fields.extend(g.full.fields()[c.out.len()..].iter().cloned());
        let cols: Vec<usize> = (split..c.fields.len()).collect();
        let place = |i: usize| Arc::new(Column::new(c.fields[c.out[i]].name(), c.out[i])) as Phys;
        c.steps.push(Step {
            key: moved(o.key.clone(), place)?,
            nulls: o.nulls,
            inner: o.inner,
            rows: g.rows.clone(),
            what: g.what.clone(),
            unique,
            cols: cols.clone(),
        });
        c.out.extend(cols);
        return Ok(c);
    }
    let fields: Vec<FieldRef> = plan.schema().fields().iter().cloned().collect();
    Ok(Chain { from: plan.clone(), steps: vec![], out: (0..fields.len()).collect(), fields })
}
