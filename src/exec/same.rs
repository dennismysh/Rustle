//! Telling that two parts of a plan read the same rows.
//!
//! `group` makes a row for each distinct key, and each total over its rows then groups the same rows again by the
//! same key. Seeing that they are the same saves reading them twice.
use super::group::{GroupExec, Phys, Plan, down, scan_filter};
use super::keys::IsWanted;
use datafusion::common::JoinType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use std::sync::Arc;

/// The rows of a plan, written so that equal text means equal rows, apart from how often each one appears.
/// Joins that keep every row on their left are left out, since they change nothing else about those rows.
pub fn rows(p: &Plan) -> String {
    if let Some(p) = down::<ProjectionExec>(p) {
        return rows(p.input());
    }
    if let Some(f) = down::<FilterExec>(p) {
        return format!("({} where {})", rows(f.input()), value(f.predicate(), f.input()));
    }
    if let Some(j) = down::<HashJoinExec>(p)
        && j.filter().is_none()
        && !j.contains_projection()
    {
        match j.join_type() {
            JoinType::Left => return rows(j.left()),
            JoinType::Inner => return format!("({} join {})", rows(j.left()), matched(j)),
            _ => {}
        }
    }
    if let Some(g) = down::<GroupExec>(p)
        && let Some(o) = &g.outer
    {
        let left = rows(&o.plan);
        return if o.inner { format!("({left} join {})", groups(g)) } else { left };
    }
    if let Some(s) = down::<DataSourceExec>(p) {
        let any: &dyn std::any::Any = s.data_source().as_ref();
        if let Some(c) = any.downcast_ref::<FileScanConfig>()
            && c.limit.is_none()
        {
            let only = c.file_source().filter().map(|f| f.to_string());
            return format!("{:?} {only:?}", c.file_groups);
        }
    }
    // Something else, which equals only itself.
    format!("{:p}", Arc::as_ptr(p))
}

/// Whether equal text from [`rows`] also means that each row appears as often, which only joins can change. It also has
/// to be settled which rows there are: a filter by keys that are found on the way looks like any other of its kind.
pub fn as_often(p: &Plan) -> bool {
    let known = down::<ProjectionExec>(p).is_some()
        || down::<FilterExec>(p).is_some()
        || down::<GroupExec>(p).is_some_and(|g| g.outer.as_ref().is_some_and(|o| o.first.is_none()))
        || down::<DataSourceExec>(p).is_some();
    let waits = scan_filter(p).is_some_and(|f| f.exists(|e| Ok(e.is::<IsWanted>())).unwrap_or(true));
    known && !waits && p.children().into_iter().all(as_often)
}

/// What an expression over the rows of a plan computes, written the same way.
pub fn value(e: &Phys, p: &Plan) -> String {
    let named = e.clone().transform_down(|x| {
        let Some(c) = x.downcast_ref::<Column>() else { return Ok(Transformed::no(x)) };
        let name = Arc::new(Column::new(&column(p, c.index()), 0)) as Arc<dyn PhysicalExpr>;
        Ok(Transformed::new(name, true, datafusion::common::tree_node::TreeNodeRecursion::Jump))
    });
    named.map_or_else(|_| format!("{:p}", Arc::as_ptr(e)), |t| t.data.to_string())
}

fn matched(j: &HashJoinExec) -> String {
    let on = j.on().iter().map(|(l, r)| format!("{} = {}", value(l, j.left()), value(r, j.right())));
    format!("{} on {} {:?}", rows(j.right()), on.collect::<Vec<_>>().join(" and "), j.null_equality())
}

fn groups(g: &GroupExec) -> String {
    let on = g.outer.as_ref().map(|o| format!("{} {}", value(&o.key, &o.plan), o.nulls));
    format!("{} by {} on {on:?}", rows(&g.rows), value(&g.what.key, &g.rows))
}

fn column(p: &Plan, i: usize) -> String {
    if let Some(p) = down::<ProjectionExec>(p) {
        return value(&p.expr()[i].expr, p.input());
    }
    if let Some(f) = down::<FilterExec>(p)
        && f.projection().is_none()
    {
        return column(f.input(), i);
    }
    if let Some(j) = down::<HashJoinExec>(p)
        && j.filter().is_none()
        && !j.contains_projection()
    {
        let n = j.left().schema().fields().len();
        match j.join_type() {
            JoinType::Left | JoinType::Inner if i < n => return column(j.left(), i),
            JoinType::Left | JoinType::Inner => return format!("{} of {}", column(j.right(), i - n), matched(j)),
            _ => {}
        }
    }
    if let Some(g) = down::<GroupExec>(p)
        && let (Some(o), None) = (&g.outer, &g.projection)
    {
        let n = o.plan.schema().fields().len();
        if i < n {
            return column(&o.plan, i);
        }
        let named = g.what.out[i - n].clone().transform_down(|x| {
            let Some(c) = x.downcast_ref::<Column>() else { return Ok(Transformed::no(x)) };
            let name = match c.index().checked_sub(1) {
                None => "key".into(),
                Some(a) => {
                    let a = &g.what.aggs[a];
                    let args: Vec<String> = a.expressions().iter().map(|e| value(e, &g.rows)).collect();
                    format!("{}({})", a.fun().name(), args.join(", "))
                }
            };
            Ok(Transformed::new(
                Arc::new(Column::new(&name, 0)) as Phys,
                true,
                datafusion::common::tree_node::TreeNodeRecursion::Jump,
            ))
        });
        if let Ok(named) = named {
            return format!("{} of {}", named.data, groups(g));
        }
    }
    if down::<DataSourceExec>(p).is_some() {
        return p.schema().field(i).name().clone();
    }
    format!("{i} of {:p}", Arc::as_ptr(p))
}
