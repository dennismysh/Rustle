//! Grouping by a key alone, when the other columns to group by follow from it.
//!
//! Sales by customer, with the name and address of each: all rows with the same customer have the same name, so looking
//! at the name of every row says nothing new. The rows are totalled by customer, and only then is the name fetched,
//! once for each customer.
use super::group::{GroupExec, Outer, Phys, Plan, Round, What, column, down, is_key, uses};
use super::order::{Chain, Step, flat, moved};
use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::common::{Result, ScalarValue};
use datafusion::physical_expr::expressions::{Column, lit};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use std::collections::HashSet;
use std::sync::Arc;

/// The same groups with fewer columns to group by, if some of them follow from another one. `last` gives the totals of
/// what `first` reads.
pub fn by_key(last: &AggregateExec, first: &AggregateExec) -> Result<Option<Plan>> {
    let Some(keys) = first.group_expr().expr().iter().map(|e| column(&e.0)).collect::<Option<Vec<_>>>() else {
        return Ok(None);
    };
    // Each column that the groups are made of, in terms of the tables below.
    let Some(p) = down::<ProjectionExec>(first.input()) else { return Ok(None) };
    let (mut exprs, mut below) = (p.expr().to_vec(), p.input());
    // What several of them have in common is computed a step before. Going back further could make them very long.
    if let Some(p) = down::<ProjectionExec>(below) {
        for e in &mut exprs {
            e.expr = moved(e.expr.clone(), |i| p.expr()[i].expr.clone())?;
        }
        below = p.input();
    }
    let Chain { from, steps, fields, out } = flat(below)?;
    if steps.is_empty() {
        return Ok(None);
    }
    let exprs = exprs.into_iter().map(|e| {
        let expr = moved(e.expr, |i| Arc::new(Column::new(fields[out[i]].name(), out[i])) as Phys)?;
        Ok(ProjectionExpr { expr, alias: e.alias })
    });
    let exprs = exprs.collect::<Result<Vec<_>>>()?;
    // Everything that is the same for all rows with the same key.
    let follows = |key: usize| {
        let mut all = HashSet::from([key]);
        for s in &steps {
            if column(&s.key).is_some_and(|k| all.contains(&k)) {
                all.extend(&s.cols);
            }
        }
        all
    };
    let read = |e: &Phys| collect_columns(e).into_iter().map(|c| c.index()).collect::<HashSet<_>>();
    let found = keys.iter().enumerate().find_map(|(at, k)| {
        let key = column(&exprs[*k].expr).filter(|key| is_key(fields[*key].data_type()))?;
        let all = follows(key);
        let same = |k: &usize| !is_volatile(&exprs[*k].expr) && read(&exprs[*k].expr).is_subset(&all);
        keys.iter().all(same).then_some((at, key, all))
    });
    let Some((place, key, all)) = found else { return Ok(None) };

    // References that no total needs are followed later. One that drops rows had better do that early.
    let mut needed = HashSet::from([key]);
    for e in first.aggr_expr().iter().flat_map(|a| a.expressions()) {
        for c in collect_columns(&e) {
            needed.extend(read(&exprs[c.index()].expr));
        }
    }
    let (mut now, mut later): (Vec<Step>, Vec<Step>) = (vec![], vec![]);
    for s in steps.into_iter().rev() {
        let follows = column(&s.key).is_some_and(|k| all.contains(&k));
        if follows && !s.inner && s.cols.iter().all(|c| !needed.contains(c)) {
            later.insert(0, s);
        } else {
            needed.extend(read(&s.key));
            now.insert(0, s);
        }
    }
    let known: HashSet<usize> = later.iter().flat_map(|s| s.cols.iter().copied()).chain([key]).collect();
    // What was found before the totals is gone after them.
    let mut after = keys.iter().map(|k| &exprs[*k].expr).chain(later.iter().map(|s| &s.key));
    if !after.all(|e| read(e).is_subset(&known)) {
        return Ok(None);
    }

    // Totals find their columns where they were. A column of nothing takes no room.
    let mut at: Vec<usize> = (0..from.schema().fields().len()).collect();
    let rows = follow(from, now, &mut at, &fields)?;
    let read_later = |i: usize| {
        let total = first.aggr_expr().iter().flat_map(|a| a.expressions()).any(|e| uses(&e, i));
        !total && i != keys[place]
    };
    let input = exprs.iter().enumerate().map(|(i, e)| {
        let expr = if read_later(i) { lit(ScalarValue::Null) } else { placed(&e.expr, &at, &fields)? };
        Ok(ProjectionExpr { expr, alias: e.alias.clone() })
    });
    let rows: Plan = Arc::new(ProjectionExec::try_new(input.collect::<Result<Vec<_>>>()?, rows)?);

    let (schema, input) = (last.schema(), rows.schema());
    let mut own = vec![fields[key].clone()];
    own.extend(schema.fields()[keys.len()..].iter().cloned());
    let own = Arc::new(Schema::new(own));
    let same = own.fields().iter().enumerate().map(|(i, f)| Arc::new(Column::new(f.name(), i)) as Phys).collect();
    let by = Arc::new(Column::new(input.field(keys[place]).name(), keys[place]));
    let what = What::new(by, first.aggr_expr().to_vec(), Round::Only, own.clone(), same);
    let groups: Plan = Arc::new(GroupExec::new(None, rows, what, own.clone(), None)?);

    // The totals get places of their own after all the other columns.
    let mut fields = fields;
    let mut at = vec![key];
    for f in &own.fields()[1..] {
        at.push(fields.len());
        fields.push(f.clone());
    }
    let all = follow(groups, later, &mut at, &fields)?;
    let result = schema.fields().iter().enumerate().map(|(i, f)| {
        let expr = match keys.get(i) {
            Some(k) => placed(&exprs[*k].expr, &at, &fields)?,
            None => Arc::new(Column::new(f.name(), 1 + i - keys.len())),
        };
        Ok(ProjectionExpr { expr, alias: f.name().clone() })
    });
    let result: Plan = Arc::new(ProjectionExec::try_new(result.collect::<Result<Vec<_>>>()?, all)?);
    let equal = |(a, b): (&FieldRef, &FieldRef)| a.data_type() == b.data_type() && a.is_nullable() <= b.is_nullable();
    Ok(result.schema().fields().iter().zip(schema.fields()).all(equal).then_some(result))
}

/// An expression over all fields, read from a plan that has the ones in `at`.
fn placed(e: &Phys, at: &[usize], fields: &[FieldRef]) -> Result<Phys> {
    let place = |i: usize| Arc::new(Column::new(fields[i].name(), at.iter().position(|x| *x == i).unwrap())) as Phys;
    moved(e.clone(), place)
}

/// Follows references, which adds their columns to `at`.
fn follow(mut plan: Plan, steps: Vec<Step>, at: &mut Vec<usize>, fields: &[FieldRef]) -> Result<Plan> {
    for s in steps {
        let key = placed(&s.key, at, fields)?;
        at.extend(&s.cols);
        let full = Arc::new(Schema::new(at.iter().map(|i| fields[*i].clone()).collect::<Vec<_>>()));
        let outer = Outer { plan, key, nulls: s.nulls, inner: s.inner, first: None, tell: None };
        plan = Arc::new(GroupExec::new(Some(outer), s.rows, s.what, full, None)?);
    }
    Ok(plan)
}
