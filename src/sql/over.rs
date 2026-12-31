//! Functions with `OVER`: they look at other rows, and leave every row there.
use super::select::Sort;
use super::*;
use sqlparser::ast::{
    Function, FunctionArgExpr, FunctionArguments, OrderByExpr, OrderBySort, Select, SelectItem, Value as Lit,
    WindowFrameBound, WindowFrameUnits, WindowSpec, WindowType,
};
use std::ops::ControlFlow;

/// The functions with `OVER` that belong to this query, and not to one inside it.
pub fn find(exprs: &[&Expr]) -> Vec<Function> {
    struct Find(usize, Vec<Function>);
    impl sqlparser::ast::Visitor for Find {
        type Break = ();
        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.0 += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.0 -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
            if let Expr::Function(f) = e
                && self.0 == 0
                && f.over.is_some()
                && !self.1.contains(f)
            {
                self.1.push(f.clone());
            }
            ControlFlow::Continue(())
        }
    }
    let mut f = Find(0, vec![]);
    for e in exprs {
        let _ = sqlparser::ast::Visit::visit(*e, &mut f);
    }
    f.1
}

/// Those in the columns of a query.
pub fn selected(s: &Select) -> Vec<Function> {
    let all = s.projection.iter().filter_map(|p| match p {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
        _ => None,
    });
    find(&all.collect::<Vec<_>>())
}

const TIES: &str =
    "Rows that sort the same each have their own running total here. In SQL they share one, unless it says ROWS.";

/// How one of them is written.
struct Window {
    stage: String,
    /// What to sort by first, or none if it is a total of all rows.
    sorts: Option<Vec<Sort>>,
    /// The value, for a row that went through the stage.
    value: Value,
}

fn spec(f: &Function) -> Result<&WindowSpec> {
    match &f.over {
        Some(WindowType::WindowSpec(w)) if w.window_name.is_none() => Ok(w),
        _ => cant(f, "write out what stands in WINDOW"),
    }
}

impl Writer<'_> {
    /// Adds the stages that work them out, before the columns are chosen.
    pub fn windows(
        &mut self,
        items: &[(Option<String>, Expr)],
        orders: &[(&Expr, bool, Option<bool>)],
        stages: &mut Vec<String>,
    ) -> Result<()> {
        let all: Vec<&Expr> = items.iter().map(|i| &i.1).chain(orders.iter().map(|o| o.0)).collect();
        let mut left = find(&all);
        // Groups need a set, and the others leave a list.
        left.sort_by_key(|f| spec(f).is_ok_and(|w| w.partition_by.is_empty()));
        while let Some(first) = left.first() {
            // Those with the same groups go together.
            let by = spec(first)?.partition_by.clone();
            let (now, later) = left.into_iter().partition(|f| spec(f).is_ok_and(|w| w.partition_by == by));
            left = later;
            self.over_rows(now, &by, items, stages)?;
        }
        Ok(())
    }

    fn over_rows(
        &mut self,
        all: Vec<Function>,
        by: &[Expr],
        items: &[(Option<String>, Expr)],
        stages: &mut Vec<String>,
    ) -> Result<()> {
        let mut keys = vec![];
        for e in by {
            let v = self.value(e)?;
            if matches!(v.plain(), Ty::Json | Ty::Vector | Ty::Never) {
                return cant(e, "it can't be grouped by");
            }
            self.told_apart(&v.ty);
            keys.push(v);
        }
        let (mut listed, mut totals): (Vec<String>, Vec<String>) = (vec![], vec![]);
        let mut known: Vec<(String, Value, bool)> = vec![];
        let mut sorted = String::new();
        for f in &all {
            if (0..self.scope().sources.len()).any(|s| self.late(s)) {
                return cant(f, "OVER together with a LEFT JOIN to many rows");
            }
            let like = items.iter().find(|i| i.1 == Expr::Function(f.clone())).and_then(|i| i.0.clone());
            let taken: Vec<String> = known.iter().map(|k| k.1.text.split('?').next().unwrap().to_string()).collect();
            let of = if keys.is_empty() {
                let name = if self.scope().named { format!(" as {}", self.scope().name) } else { String::new() };
                stages.join(" | ").replace(NAME, &name)
            } else {
                "rows".into()
            };
            let w = self.window(f, spec(f)?, like, taken, of)?;
            if w.sorts.is_none() {
                totals.push(w.stage);
                known.push((f.to_string(), w.value, false));
                continue;
            }
            let sort = self.sort(&w.sorts.unwrap())?.unwrap_or_else(|| "sort 1".into());
            if sort != sorted {
                listed.push(sort.clone());
                sorted = sort;
            }
            listed.push(w.stage);
            known.push((f.to_string(), w.value, true));
        }
        if keys.is_empty() {
            self.scope().list |= !listed.is_empty();
            stages.extend(listed);
            stages.extend(totals);
            for (f, v, _) in known {
                let head = v.text.split(['.', '?']).next().unwrap();
                let text = format!("{}{}", self.first(head), &v.text[head.len()..]);
                self.scope().windows.push((f, Value::atom(text, v.ty)));
            }
            return Ok(());
        }
        let part = self.fresh("part");
        stages.push(match &keys[..] {
            [one] => format!("group {} as {part}", one.at(tight::OR)),
            all => {
                let all: Vec<_> = all.iter().enumerate().map(|(i, v)| format!("p{}: {}", i + 1, v.text)).collect();
                format!("group {{ {} }} as {part}", all.join(", "))
            }
        });
        let row = self.fresh("row");
        stages.extend(totals);
        stages.push(if listed.is_empty() {
            format!("flatten rows as {row}")
        } else {
            format!("flatten (rows | {}) as {row}", listed.join(" | "))
        });
        let scope = self.scope();
        for x in &mut scope.sources {
            x.reach = match &x.reach {
                Reach::Row => Reach::Field(row.clone()),
                Reach::Field(n) => Reach::Field(format!("{row}.{n}")),
                r => r.clone(),
            };
        }
        for w in &mut scope.windows {
            let old = w.1.text.strip_prefix("this.").unwrap_or(&w.1.text);
            w.1.text = format!("{row}.{old}");
        }
        for (f, v, inside) in known {
            let text = if inside { format!("{row}.{}", v.text) } else { v.text };
            scope.windows.push((f, Value::atom(text, v.ty)));
        }
        scope.regrouped = true;
        Ok(())
    }

    fn window(
        &mut self,
        f: &Function,
        w: &WindowSpec,
        like: Option<String>,
        others: Vec<String>,
        of: String,
    ) -> Result<Window> {
        let name = f.name.to_string().to_ascii_lowercase();
        if f.filter.is_some() || f.null_treatment.is_some() {
            return cant(f, "Rustle has nothing like it");
        }
        let grouped = self.scope().totals.is_some();
        if grouped && !w.partition_by.is_empty() {
            return cant(f, "PARTITION BY after GROUP BY. Put the groups in a query in FROM, and use OVER around it");
        }
        let mut sorts = self.sorts(&w.order_by)?;
        let mut taken = self.fields_there();
        taken.extend(others);
        let like = like.unwrap_or(match name.as_str() {
            "row_number" => "number".into(),
            "rank" | "lag" | "lead" => name.clone(),
            _ => "total".into(),
        });
        let given = self.field(&like, &taken);

        match name.as_str() {
            "row_number" | "rank" => {
                if sorts.is_empty() && name == "rank" {
                    return cant(f, "it needs an ORDER BY in its OVER");
                }
                if sorts.is_empty() {
                    self.note("SQL numbers rows in any order when OVER has no ORDER BY. Here they are sorted first, so they stay the same.");
                }
                let stage = format!("{} as {given}", if name == "rank" { "rank" } else { "number" });
                Ok(Window { stage, sorts: Some(sorts), value: Value::atom(given, Ty::Int) })
            }
            "lag" | "lead" => {
                let args = value::arguments(f)?;
                let Some(x) = args.first() else { return cant(f, "it needs a column") };
                let one = |e: &Expr| matches!(value::literal(e), Some(Lit::Number(n, _)) if n == "1");
                if args.len() > 2 || args.get(1).is_some_and(|n| !one(n)) || sorts.is_empty() || grouped {
                    return cant(f, "`lag` gives the row right before this one, in a sorted list");
                }
                if name == "lead" {
                    // The next row is the one before it, the other way round.
                    for s in &mut sorts {
                        s.desc = !s.desc;
                        s.nulls_first = s.nulls_first.map(|n| !n);
                    }
                }
                let v = self.value(x)?;
                let path = v.text.strip_prefix("this.").unwrap_or(&v.text);
                if !path.chars().all(|c| c.is_alphanumeric() || "_.?".contains(c)) || v.text == "none" {
                    return cant(f, "it needs a column");
                }
                let path = path.replace("?.", ".").replace('.', "?.");
                let ty = if v.optional() { v.ty.clone() } else { v.ty.clone().opt() };
                let value = Value::atom(format!("{given}?.{path}"), ty);
                Ok(Window { stage: format!("lag as {given}"), sorts: Some(sorts), value })
            }
            "sum" | "count" | "avg" | "min" | "max" | "total" if grouped => {
                cant(f, "a total of totals. Put the groups in a query in FROM, and use OVER around it")
            }
            "sum" | "count" | "avg" | "min" | "max" | "total" if sorts.is_empty() => {
                if w.window_frame.is_some() {
                    return cant(f, "it needs an ORDER BY to say which rows come first");
                }
                let plain = Function { over: None, ..f.clone() };
                let scope = self.scope();
                let before = (scope.totals.replace(Totals::Of(of)), scope.groups.replace(vec![]));
                let v = self.total(&plain, &name);
                (self.scope().totals, self.scope().groups) = before;
                let v = v?;
                if v.rows.is_some() {
                    self.note(value::NOTHING);
                }
                let stage = format!("with {given} = {}", v.at(tight::OR));
                Ok(Window { stage, sorts: None, value: Value::atom(given, v.ty) })
            }
            "sum" | "count" => {
                let rows = match &w.window_frame {
                    None => false,
                    Some(w)
                        if w.start_bound == WindowFrameBound::Preceding(None)
                            && matches!(w.end_bound, None | Some(WindowFrameBound::CurrentRow)) =>
                    {
                        w.units == WindowFrameUnits::Rows
                    }
                    Some(_) => return cant(f, "only a running total from the first row works"),
                };
                if !rows {
                    self.note(TIES);
                }
                let v = self.running(f, &name)?;
                let zero = if v.ty == Ty::Decimal { "0.0" } else { "0" };
                let x = self.once("over", &[f.to_string()], v.at(tight::MULTIPLY));
                let stage = format!("scan {given} = {zero} then {given} + {x}");
                Ok(Window { stage, sorts: Some(sorts), value: Value::atom(given, v.ty) })
            }
            _ => cant(f, "Rustle has `number`, `rank`, `lag`, the total of a group, and running sums and counts"),
        }
    }

    /// What a running total adds for each row.
    fn running(&mut self, f: &Function, name: &str) -> Result<Value> {
        let FunctionArguments::List(l) = &f.args else { return cant(f, "it needs an argument") };
        if l.duplicate_treatment.is_none() && name == "count" {
            let star = matches!(&l.args[..], [sqlparser::ast::FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]);
            if star {
                return Ok(Value::atom("1", Ty::Int));
            }
        }
        let args = value::arguments(f)?;
        match (&args[..], name) {
            ([x], "sum") if l.duplicate_treatment.is_none() => {
                let v = self.value(x)?;
                if v.optional() || !v.plain().is_num() {
                    return cant(f, "only a number that is always there can be added up as rows go by");
                }
                Ok(v)
            }
            _ => cant(f, "Rustle has running sums and counts"),
        }
    }

    /// Names that a new field of the row can't have.
    fn fields_there(&mut self) -> Vec<String> {
        let mut out: Vec<String> = vec!["rows".into()];
        let scope = self.scopes.last().unwrap();
        for s in &scope.sources {
            out.extend(s.columns.iter().map(|c| c.name.clone()));
            if let Some(t) = s.table.as_ref().and_then(|t| self.schema.table(t)) {
                out.extend(t.fields.iter().map(|f| f.0.clone()));
                out.extend(t.many.iter().map(|f| f.0.clone()));
            }
            if let Reach::Field(n) = &s.reach {
                out.push(n.split('.').next().unwrap().into());
            }
        }
        for (_, w) in &scope.windows {
            out.extend(w.text.split(['.', '?']).map(|x| x.to_string()));
        }
        for g in scope.groups.iter().flatten() {
            out.extend(g.out.text.split(['.', '?']).map(|x| x.to_string()));
        }
        out.extend(RESERVED.map(String::from));
        out.extend(self.scopes.iter().map(|s| s.name.clone()));
        out
    }

    fn sorts(&mut self, by: &[OrderByExpr]) -> Result<Vec<Sort>> {
        let mut out = vec![];
        for o in by {
            let desc = match &o.options.sort {
                None | Some(OrderBySort::Asc) => false,
                Some(OrderBySort::Desc) => true,
                Some(_) => return cant(o, "Rustle sorts up or down"),
            };
            let v = self.value(&o.expr)?;
            if matches!(v.open, Open::Number | Open::Text(_)) {
                continue;
            }
            out.push(Sort { text: v.text, ty: v.ty, desc, nulls_first: o.options.nulls_first });
        }
        Ok(out)
    }
}
