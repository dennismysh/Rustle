//! The rows behind a number: which ones a total counted, and what each gave it.
//!
//! This rewrites the checked query. Where a field is worked out from a total, the rewritten row carries the rows of that
//! total beside it, and the stages after it pass them along like any other field. So the rows are found by the same
//! planner that found the number, with the same filters, references and rules.
use crate::check::{Checked, Schema, Ty};
use crate::core::{Core, Slot};
use crate::error::{Error, Result};
use crate::syntax::ast::{Agg, Lit, Op};
use crate::{Database, parameter, write_json};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, col};
use std::collections::HashMap;

/// Values are JSON text, because reading a long decimal back would round it.
#[derive(Debug)]
pub struct Why {
    /// The number that was asked about, such as `sales`.
    pub field: String,
    pub value: String,
    /// The plain fields of the result's row that it stands in.
    pub row: Vec<(String, String)>,
    pub parts: Vec<Part>,
}

/// One total that the number is made of.
#[derive(Debug)]
pub struct Part {
    /// The total, such as `sum`, and the field it was found in.
    pub total: &'static str,
    pub field: String,
    /// What it came to. `first` gives a row, which is not repeated here.
    pub value: Option<String>,
    pub count: u64,
    /// The first of its rows, as JSON objects. Those that matter most to the total come first. What a row gave the
    /// total is in `value`, or in `value_` if the row has a field of that name.
    pub rows: Vec<String>,
}

fn ask<T>(m: impl Into<String>) -> Result<T> {
    Err(Error::Usage(m.into()))
}
fn name_of(a: Option<Agg>) -> &'static str {
    match a {
        None => "first",
        Some(Agg::Count) => "count",
        Some(Agg::Sum) => "sum",
        Some(Agg::Min) => "min",
        Some(Agg::Max) => "max",
        Some(Agg::Avg) => "avg",
        Some(Agg::Any) => "any",
        Some(Agg::All) => "all",
        Some(Agg::Empty) => "empty",
    }
}

/// What stands around a total: a variable it may use, or a test that decides whether it is used.
#[derive(Clone)]
enum Around {
    Let(Slot, Core),
    If(Core),
}

#[derive(Clone, Copy)]
enum Want {
    /// Each total and how many rows it has.
    Values,
    /// The rows of one total.
    Rows(usize),
}

/// A total that a number is made of.
struct Found {
    agg: Option<Agg>,
    field: String,
    /// It is in a branch, so it may have had no part in the number.
    maybe: bool,
}

struct Trace {
    want: Want,
    found: Vec<Found>,
    /// Variables, with what they stand for.
    lets: Vec<(Slot, Core)>,
    slots: Slot,
}

fn bx(c: Core) -> Box<Core> {
    Box::new(c)
}
fn get(c: Core, path: &[String]) -> Core {
    path.iter().fold(c, |c, f| Core::Get(c.into(), f.clone()))
}
fn yes_no(b: bool) -> Core {
    Core::Lit(Lit::Bool(b))
}
fn uses(c: &Core, s: Slot) -> bool {
    format!("{c:?}").contains(&format!("Var({s})"))
}

/// Added to every row that a rewritten stage gives.
type Extra = Vec<(String, Core)>;

impl Trace {
    fn new(want: Want) -> Trace {
        // Far above any that the checker gave out.
        Trace { want, found: vec![], lets: vec![], slots: 1 << 30 }
    }

    fn slot(&mut self) -> Slot {
        self.slots += 1;
        self.slots
    }

    /// Rewrites a query so that the totals behind the field at `path` stand beside it. `None` if there are none.
    fn at(&mut self, c: &Core, path: &[String]) -> Result<Option<Core>> {
        let Some((head, rest)) = path.split_first() else { return Ok(None) };
        let merged = |c: Option<Core>, how: &str| match c {
            None => Ok(None),
            Some(_) => Err(Error::Unsupported(format!("`why` for a number that has been through `{how}`"))),
        };
        Ok(match c {
            Core::Where(s, slot, p) => self.at(s, path)?.map(|s| Core::Where(s.into(), *slot, p.clone())),
            Core::Sort(s, slot, by) => self.at(s, path)?.map(|s| Core::Sort(s.into(), *slot, by.clone())),
            Core::Take(s, n) => self.at(s, path)?.map(|s| Core::Take(s.into(), n.clone())),
            Core::Skip(s, n) => self.at(s, path)?.map(|s| Core::Skip(s.into(), n.clone())),
            Core::Number(s, n, _) if n == head => merged(self.at(s, rest)?, "number` or `rank")?,
            Core::Number(s, n, r) => self.at(s, path)?.map(|s| Core::Number(s.into(), n.clone(), *r)),
            Core::First(s) => self.at(s, path)?.map(|s| Core::First(s.into())),
            // Rows that were several rows before.
            Core::Distinct(s) => merged(self.at(s, path)?, "distinct")?,
            Core::Set(_, a, b) => {
                let a = self.at(a, path)?;
                merged(a.or(self.at(b, path)?), "union`, `minus` or `intersect")?
            }
            Core::Lag(s, n) if n == head => merged(self.at(s, rest)?, "lag")?,
            Core::Lag(s, n) => self.at(s, path)?.map(|s| Core::Lag(s.into(), n.clone())),
            Core::Scan(_, _, _, n, ..) if n == head => {
                return Err(Error::Unsupported(
                    "`why` for a running total; ask about the field that it adds up".into(),
                ));
            }
            Core::Scan(s, row, acc, n, a, b) => {
                self.at(s, path)?.map(|s| Core::Scan(s.into(), *row, *acc, n.clone(), a.clone(), b.clone()))
            }
            Core::Group(s, slot, k, n) if head == "rows" => {
                self.at(s, rest)?.map(|s| Core::Group(s.into(), *slot, k.clone(), n.clone()))
            }
            Core::Let(s, x, b) => {
                self.lets.push((*s, (**x).clone()));
                self.at(b, path)?.map(|b| Core::Let(*s, x.clone(), b.into()))
            }
            Core::Var(s) => match self.lets.iter().rev().find(|l| l.0 == *s) {
                Some((_, x)) => self.at(&x.clone(), path)?,
                None => None,
            },
            Core::Record(fs) => {
                let Some(i) = fs.iter().position(|f| f.0 == *head) else { return Ok(None) };
                let mut fs = fs.clone();
                match self.field(&fs[i].1, head, rest, None)? {
                    None => return Ok(None),
                    Some((e, extra, _)) => {
                        fs[i].1 = e;
                        fs.extend(extra);
                    }
                }
                Some(Core::Record(fs))
            }
            Core::Select(s, slot, fs) => {
                let Some(i) = fs.iter().position(|f| f.0 == *head) else { return Ok(None) };
                let Some((e, extra, src)) = self.field(&fs[i].1, head, rest, Some((*slot, s)))? else {
                    return Ok(None);
                };
                let mut fs = fs.clone();
                fs[i].1 = e;
                fs.extend(extra);
                Some(Core::Select(src.into(), *slot, fs))
            }
            Core::With(s, slot, n, e) if n == head => {
                let Some((e, extra, src)) = self.field(e, head, rest, Some((*slot, s)))? else { return Ok(None) };
                let with = |s: Core, (n, e): (String, Core)| Core::With(s.into(), *slot, n, e.into());
                Some(extra.into_iter().fold(with(src, (n.clone(), e)), with))
            }
            Core::With(s, slot, n, e) => self.at(s, path)?.map(|s| Core::With(s.into(), *slot, n.clone(), e.clone())),
            Core::Flatten(s, slot, e, n, opt) if n == head => {
                let Some((e, extra, src)) = self.field(e, head, rest, Some((*slot, s)))? else { return Ok(None) };
                if !extra.is_empty() {
                    return Err(Error::Unsupported("`why` for an option that was flattened".into()));
                }
                Some(Core::Flatten(src.into(), *slot, e.into(), n.clone(), *opt))
            }
            Core::Flatten(s, slot, e, n, opt) => {
                self.at(s, path)?.map(|s| Core::Flatten(s.into(), *slot, e.clone(), n.clone(), *opt))
            }
            _ => None,
        })
    }

    /// The same for one field with the expression `e`: the field, what to put beside it, and the rows it came from.
    /// With more of the path left, the totals are inside the field, so nothing goes beside it.
    fn field(
        &mut self,
        e: &Core,
        name: &str,
        rest: &[String],
        from: Option<(Slot, &Core)>,
    ) -> Result<Option<(Core, Extra, Core)>> {
        let (slot, src) = from.map_or((None, Core::None), |(s, c)| (Some(s), c.clone()));
        // Handed on from the row before, under this name or another.
        if let Some(s) = slot
            && let Some(p) = self.path(e, s)
            && !p.is_empty()
        {
            let old = self.found.len();
            let whole = [&p[..], rest].concat();
            let Some(src) = self.at(&src, &whole)? else { return Ok(None) };
            let beside = if rest.is_empty() { self.added(old, s, &p) } else { vec![] };
            return Ok(Some((e.clone(), beside, src)));
        }
        if !rest.is_empty() {
            return Ok(self.at(e, rest)?.map(|e| (e, vec![], src)));
        }
        let (mut src, mut extra, mut used) = (src, vec![], vec![]);
        self.totals(e, name, slot, &mut vec![], &mut used, &mut extra)?;
        for p in used {
            let old = self.found.len();
            if let Some(new) = self.at(&src, &p)? {
                src = new;
                extra.extend(self.added(old, slot.unwrap(), &p));
            }
        }
        Ok(if extra.is_empty() && !self.just_found(name) { None } else { Some((e.clone(), extra, src)) })
    }

    /// Whether the rows of another total are wanted, so that this one was found but adds nothing.
    fn just_found(&self, name: &str) -> bool {
        matches!(self.want, Want::Rows(_)) && self.found.iter().any(|f| f.field == name)
    }

    /// What the rewritten rows below carry beside the field at `path`, handed on.
    fn added(&self, old: usize, slot: Slot, path: &[String]) -> Extra {
        let beside = get(Core::Var(slot), &path[..path.len() - 1]);
        let names = (old..self.found.len()).flat_map(|i| self.names(i));
        names.map(|n| (n.clone(), Core::Get(beside.clone().into(), n))).collect()
    }

    fn names(&self, i: usize) -> Vec<String> {
        match self.want {
            Want::Values => {
                let (has_value, maybe) = (self.found[i].agg.is_some(), self.found[i].maybe);
                let names = [("#n", true), ("#v", has_value), ("#if", maybe)];
                names.iter().filter(|n| n.1).map(|n| format!("{}{i}", n.0)).collect()
            }
            Want::Rows(j) if i == j => vec!["#rows".into()],
            Want::Rows(_) => vec![],
        }
    }

    /// The path of `e` within the row in `slot`, if it is only that.
    fn path(&self, e: &Core, slot: Slot) -> Option<Vec<String>> {
        match e {
            Core::Var(s) if *s == slot => Some(vec![]),
            Core::Var(s) => self.path(&self.lets.iter().rev().find(|l| l.0 == *s)?.1, slot),
            Core::Get(x, f) => {
                let mut p = self.path(x, slot)?;
                p.push(f.clone());
                Some(p)
            }
            _ => None,
        }
    }

    /// Finds the totals in an expression, and the fields of the row that it uses.
    fn totals(
        &mut self,
        e: &Core,
        name: &str,
        slot: Option<Slot>,
        around: &mut Vec<Around>,
        used: &mut Vec<Vec<String>>,
        out: &mut Extra,
    ) -> Result<()> {
        if let Some(p) = slot.and_then(|s| self.path(e, s)) {
            if !p.is_empty() && !used.contains(&p) {
                used.push(p);
            }
            return Ok(());
        }
        let mut go = |me: &mut Self, e: &Core, more: Option<Around>| {
            let n = around.len();
            around.extend(more);
            let r = me.totals(e, name, slot, around, used, out);
            around.truncate(n);
            r
        };
        match e {
            Core::Fold(agg, rows, row, body) => {
                let shown = body
                    .as_ref()
                    .map_or((**rows).clone(), |b| Core::With(rows.clone(), *row, "#value".into(), b.clone()));
                self.found(Some(*agg), name, shown, Some(e.clone()), around, out);
            }
            Core::First(rows) => {
                let one = Core::Take(rows.clone(), bx(Core::Lit(Lit::Int(1))));
                self.found(None, name, one, None, around, out);
            }
            Core::Get(x, _) | Core::Deref(x, _) | Core::DerefLoose(x, _) => go(self, x, None)?,
            Core::Json(x, ..) | Core::Parts(x, _) => go(self, x, None)?,
            Core::Some(x) | Core::Not(x) | Core::Neg(x) | Core::Duration(x, _) => go(self, x, None)?,
            Core::Bin(_, a, b) | Core::Every(_, _, a, b) => {
                go(self, a, None)?;
                go(self, b, None)?;
            }
            Core::Func(_, xs) => {
                for x in xs {
                    go(self, x, None)?;
                }
            }
            Core::Record(fs) => {
                for f in fs {
                    go(self, &f.1, None)?;
                }
            }
            Core::Let(s, x, b) => {
                go(self, x, None)?;
                self.lets.push((*s, (**x).clone()));
                go(self, b, Some(Around::Let(*s, (**x).clone())))?;
            }
            Core::If(c, a, b) => {
                go(self, c, None)?;
                go(self, a, Some(Around::If((**c).clone())))?;
                go(self, b, Some(Around::If(Core::Not(c.clone()))))?;
            }
            Core::CaseOption(x, none, s, some) => {
                go(self, x, None)?;
                let is = |b: bool| Around::If(Core::CaseOption(x.clone(), bx(yes_no(!b)), *s, bx(yes_no(b))));
                go(self, none, Some(is(false)))?;
                let old = self.found.len();
                go(self, some, Some(is(true)))?;
                if self.found.len() > old && uses(some, *s) {
                    let m = "`why` for a total that uses the value inside an option";
                    return Err(Error::Unsupported(m.into()));
                }
            }
            Core::CaseEnum(x, arms) => {
                go(self, x, None)?;
                for (i, (_, body)) in arms.iter().enumerate() {
                    let this = arms.iter().enumerate().map(|(j, a)| (a.0.clone(), yes_no(i == j))).collect();
                    go(self, body, Some(Around::If(Core::CaseEnum(x.clone(), this))))?;
                }
            }
            // Rows themselves, or a value that is just there.
            _ => {}
        }
        Ok(())
    }

    fn found(
        &mut self,
        agg: Option<Agg>,
        name: &str,
        rows: Core,
        value: Option<Core>,
        around: &[Around],
        out: &mut Extra,
    ) {
        let i = self.found.len();
        let tests = around.iter().filter_map(|a| if let Around::If(t) = a { Some(t.clone()) } else { None });
        let taken = tests.reduce(|a, b| Core::Bin(Op::And, a.into(), b.into()));
        self.found.push(Found { agg, field: name.into(), maybe: taken.is_some() });
        let wrap = |c: Core| {
            around.iter().rev().fold(c, |c, a| match a {
                Around::Let(s, x) => Core::Let(*s, x.clone().into(), c.into()),
                Around::If(_) => c,
            })
        };
        match self.want {
            Want::Values => {
                out.push((format!("#n{i}"), wrap(Core::Fold(Agg::Count, rows.into(), self.slot(), None))));
                out.extend(value.map(|v| (format!("#v{i}"), wrap(v))));
                out.extend(taken.map(|t| (format!("#if{i}"), wrap(t))));
            }
            Want::Rows(j) if i == j => out.push(("#rows".into(), wrap(rows))),
            Want::Rows(_) => {}
        }
    }
}

/// `first` as a list of its one row.
fn as_list(c: &Core) -> Core {
    match c {
        Core::First(s) => Core::Take(s.clone(), bx(Core::Lit(Lit::Int(1)))),
        Core::Let(s, x, b) => Core::Let(*s, x.clone(), as_list(b).into()),
        c => c.clone(),
    }
}

/// A place in the result where rows stand: the fields that lead to it, and its type.
struct Level {
    path: Vec<String>,
    ty: Ty,
    keys: Option<Vec<String>>,
}

/// The kinds of rows on the way to a field, and the field's own type. `None` if there is no such field.
fn levels(schema: &Schema, main: &Ty, path: &[String]) -> Option<(Vec<Level>, Ty)> {
    let mut out = vec![];
    let mut now = main.clone();
    let mut enter = |t: Ty, at: &[String]| match t {
        Ty::Coll(k) => {
            // The shortest key says least, so it is the easiest to give.
            let key = k.keys.iter().min_by_key(|k| k.len()).map(|k| k.iter().cloned().collect());
            out.push(Level { path: at.to_vec(), ty: k.elem.clone(), keys: key });
            k.elem
        }
        t => t,
    };
    for (i, f) in path.iter().enumerate() {
        now = enter(now, &path[..i]);
        let r = schema.record(&now)?;
        now = r.fields.into_iter().find(|x| x.0 == *f)?.1;
    }
    Some((out, now))
}

/// The type at a path inside one row, without going into the sets it holds.
fn inside(schema: &Schema, row: &Ty, path: &[String]) -> Option<Ty> {
    path.iter().try_fold(row.clone(), |t, f| Some(schema.record(&t)?.fields.into_iter().find(|x| x.0 == *f)?.1))
}

/// Every plain field of the result, however deep.
fn leaves(t: &Ty, at: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
    let t = if let Ty::Coll(k) = t { &k.elem } else { t };
    match t {
        // A stored row has nothing to explain.
        Ty::Row(_) => {}
        Ty::Record(r) => {
            for (n, t) in &r.fields {
                at.push(n.clone());
                leaves(t, at, out);
                at.pop();
            }
        }
        _ => out.push(at.clone()),
    }
}

fn quoted(names: impl IntoIterator<Item = Vec<String>>) -> String {
    names.into_iter().map(|n| format!("`{}`", n.join("."))).collect::<Vec<_>>().join(", ")
}

fn split(s: &str) -> Vec<String> {
    s.split('.').map(String::from).collect()
}

impl Database {
    /// The rows behind one number of a query's result. `field` names the number, with dots for a field inside a nested
    /// result, and can be left out when there is only one. `at` says which row of the result it is in, as values of its
    /// fields. Each part gives up to `rows` rows.
    pub async fn why(
        &self,
        q: &Checked,
        params: &HashMap<String, String>,
        field: Option<&str>,
        at: &[(String, String)],
        rows: usize,
    ) -> Result<Why> {
        self.anew();
        self.steady(self.engine.budget.keep(self.explained(q, params, field, at, rows)).await)
    }

    async fn explained(
        &self,
        q: &Checked,
        params: &HashMap<String, String>,
        field: Option<&str>,
        at: &[(String, String)],
        most: usize,
    ) -> Result<Why> {
        let given = self.given(q, params).await?;
        // A query that gives one value, or one row, becomes one that gives a row.
        let (mut main, mut ty) = (q.main.clone(), q.ty.clone());
        if let Ty::Option(t) = &ty
            && q.schema.record(t).is_some()
        {
            main = as_list(&main);
            ty = Ty::Coll(crate::check::Coll { list: true, ..one_row((**t).clone()) }.into());
        }
        let single = q.schema.record(&ty).is_none() && !matches!(ty, Ty::Coll(_));
        if single {
            main = Core::Record(vec![("value".into(), main)]);
            ty = Ty::Record(crate::check::Record { fields: vec![("value".into(), ty)], virt: Default::default() });
        }

        let path = match field {
            Some(f) => split(f),
            None => {
                let mut all = vec![];
                leaves(&ty, &mut vec![], &mut all);
                all.retain(|p| matches!(Trace::new(Want::Values).at(&main, p), Ok(Some(_))));
                match all.len() {
                    0 => return ask("nothing in this result is worked out from other rows"),
                    1 => all.remove(0),
                    _ => return ask(format!("which number? This result has {}", quoted(all))),
                }
            }
        };
        let label = path.join(".");
        let Some((levels, leaf)) = levels(&q.schema, &ty, &path) else {
            return ask(format!("the result has no field `{label}`; its type is `{}`", q.ty));
        };
        if matches!(leaf, Ty::Coll(_) | Ty::Record(_) | Ty::Row(_)) {
            let (mut inner, mut start) = (vec![], path.clone());
            leaves(&leaf, &mut start, &mut inner);
            let inner = if inner.is_empty() { String::new() } else { format!(", such as {}", quoted(inner)) };
            return ask(format!("`{label}` holds more than one value; ask about a field inside it{inner}"));
        }
        let mut trace = Trace::new(Want::Values);
        let Some(values) = trace.at(&main, &path)? else {
            return ask(format!("`{label}` isn't worked out from other rows; it is read from the row itself"));
        };
        let found = trace.found;
        if let Some(l) = levels.iter().find(|l| l.keys.is_none()) {
            let what = if l.path.is_empty() { "this result".into() } else { format!("`{}`", l.path.join(".")) };
            return ask(format!(
                "equal rows of {what} may have merged into one, so select a field that tells them apart"
            ));
        }
        let tests = tests(&q.schema, &levels, at)?;

        let main_of = |c: Core| focus(c, &path, &levels, &tests);
        let (c, inner) = main_of(values);
        let rows_type = |list| if list { Ty::set(Ty::Bool, []) } else { Ty::Bool };
        let listed = !levels.is_empty();
        let p = self.planned(q, &given, (&c, &rows_type(listed), &inner), self.check, None).await?;
        let p = plain(p)?;
        let mut got = vec![];
        self.engine
            .run(LogicalPlanBuilder::from(p).limit(0, Some(2))?.build()?, |b| {
                got.push(b);
                Ok(())
            })
            .await?;
        let number: usize = got.iter().map(RecordBatch::num_rows).sum();
        if number != 1 {
            if number == 0 {
                return ask(if at.is_empty() {
                    "the result has no rows"
                } else {
                    "no row of the result has these values"
                });
            }
            let keys = levels.iter().flat_map(|l| l.keys.iter().flatten().map(|k| [&l.path[..], &split(k)].concat()));
            let missing: Vec<_> = keys.filter(|k| !tests.iter().any(|t| t.whole == *k)).collect();
            let example = missing.first().map_or(String::new(), |k| format!(", as in `{}=VALUE`", k.join(".")));
            let m = format!("the result has more than one `{label}`; say which with a value for {}", quoted(missing));
            return ask(m + &example);
        }
        let mut cells = cells(got.iter().find(|b| b.num_rows() > 0).unwrap())?;
        let mut take = |n: &str| cells.iter().position(|c| c.0 == n).map(|i| cells.remove(i).1);
        let mut parts = vec![];
        for (i, f) in found.iter().enumerate() {
            let count = take(&format!("#n{i}")).and_then(|n| n.parse().ok()).unwrap_or(0);
            let part = Part {
                total: name_of(f.agg),
                field: if single { String::new() } else { f.field.clone() },
                value: take(&format!("#v{i}")),
                count,
                rows: vec![],
            };
            if take(&format!("#if{i}")).is_none_or(|t| t == "true") {
                parts.push((i, part));
            }
        }
        let value = take(path.last().unwrap()).unwrap_or("null".into());
        for (i, part) in &mut parts {
            if part.count == 0 || most == 0 {
                continue;
            }
            let main = Trace::new(Want::Rows(*i)).at(&main, &path)?.expect("found before");
            let (c, mut inner) = main_of(main);
            let c = if listed {
                let s = usize::MAX - 1;
                let set = Core::Get(get(Core::Var(s), &inner).into(), "#rows".into());
                inner = vec!["#row".into()];
                Core::Flatten(c.into(), s, set.into(), "#row".into(), false)
            } else {
                Core::Get(get(c, &std::mem::take(&mut inner)).into(), "#rows".into())
            };
            // The data was checked a moment ago.
            let p = self.planned(q, &given, (&c, &rows_type(true), &inner), false, None).await?;
            let p = ranked(p, part.total, most)?;
            let mut out = vec![];
            self.engine.run(p, |b| write_json(&b, &mut out)).await?;
            part.rows = String::from_utf8(out).expect("JSON is valid text").lines().map(String::from).collect();
        }
        Ok(Why { field: label, value, row: cells, parts: parts.into_iter().map(|p| p.1).collect() })
    }
}

/// Only the row of the result that was asked for, and where in it the record with the field stands.
fn focus(main: Core, path: &[String], levels: &[Level], tests: &[Test]) -> (Core, Vec<String>) {
    let (mut now, mut here) = (main, vec![]);
    for (i, l) in levels.iter().enumerate() {
        let s = usize::MAX - 10 - 2 * i;
        let before = if i == 0 { 0 } else { levels[i - 1].path.len() };
        let steps = &l.path[before..];
        if i > 0 {
            let name = format!("#level{i}");
            let set = get(get(Core::Var(s), &here), steps);
            now = Core::Flatten(now.into(), s, set.into(), name.clone(), false);
            here = vec![name];
        } else {
            now = get(now, steps);
        }
        for t in tests.iter().filter(|t| t.level == i) {
            let field = get(get(Core::Var(s - 1), &here), &t.path);
            let same = Core::Bin(Op::Eq, field.into(), t.value.clone().into());
            now = Core::Where(now.into(), s - 1, same.into());
        }
    }
    let beside = levels.last().map_or(0, |l| l.path.len());
    here.extend_from_slice(&path[beside..path.len() - 1]);
    (now, here)
}

fn one_row(elem: Ty) -> crate::check::Coll {
    let Ty::Coll(k) = Ty::set(elem, [Default::default()]) else { unreachable!() };
    *k
}

/// A field of the result that has to have a value.
struct Test {
    level: usize,
    path: Vec<String>,
    /// From the top of the result.
    whole: Vec<String>,
    value: Core,
}

fn tests(schema: &Schema, levels: &[Level], at: &[(String, String)]) -> Result<Vec<Test>> {
    let mut out: Vec<Test> = vec![];
    for (name, text) in at {
        let p = split(name);
        // The whole path, or only the last part of it, from the innermost rows outwards.
        let whole = levels.iter().enumerate().rev().find_map(|(i, l)| {
            let path = p.strip_prefix(&l.path[..])?;
            Some((i, path.to_vec(), inside(schema, &l.ty, path)?))
        });
        let short = || {
            let of = |(i, l): (usize, &Level)| Some((i, p.clone(), inside(schema, &l.ty, &p)?));
            levels.iter().enumerate().rev().find_map(of)
        };
        let Some((level, path, ty)) = whole.or_else(short) else {
            return ask(format!("the rows of this result have no field `{name}`"));
        };
        let value = if text == "none" && matches!(ty, Ty::Option(_)) {
            Core::None
        } else {
            parameter(schema, name, &ty, text).map_err(|e| match e {
                Error::Unsupported(_) => Error::Usage(format!("`{name}` can't be given as text; its type is `{ty}`")),
                Error::Usage(_) => Error::Usage(format!("`{name}` is a `{ty}`, and `{text}` isn't one")),
                e => e,
            })?
        };
        let whole = [&levels[level].path[..], &path].concat();
        if out.iter().any(|t| t.whole == whole) {
            return ask(format!("`{name}` is given twice"));
        }
        out.push(Test { level, path, whole, value });
    }
    Ok(out)
}

/// Without the sets inside each row, which say nothing about which row it is.
fn plain(p: LogicalPlan) -> Result<LogicalPlan> {
    let cols: Vec<Expr> = p
        .schema()
        .fields()
        .iter()
        .filter(|f| !matches!(f.data_type(), DataType::List(_) | DataType::LargeList(_)))
        .map(|f| quiet(f.name()))
        .collect();
    Ok(LogicalPlanBuilder::from(p).project(cols)?.build()?)
}

fn quiet(name: &str) -> Expr {
    Expr::Column(datafusion::common::Column::from_name(name))
}

/// The rows that matter most to a total first, and the rest in an order that is the same every time.
fn ranked(p: LogicalPlan, total: &str, most: usize) -> Result<LogicalPlan> {
    let names: Vec<(String, DataType)> =
        p.schema().fields().iter().map(|f| (f.name().clone(), f.data_type().clone())).collect();
    let up = matches!(total, "min" | "all");
    let mut by = vec![];
    if names.iter().any(|n| n.0 == "#value") {
        by.push(quiet("#value").sort(up, false));
    }
    let sortable = |t: &DataType| !t.is_nested();
    by.extend(names.iter().filter(|n| n.0 != "#value" && sortable(&n.1)).map(|n| quiet(&n.0).sort(true, true)));
    let shown = if names.iter().any(|n| n.0 == "value") { "value_" } else { "value" };
    let hidden = |n: &str| n.starts_with('#') && n != "#value";
    let cols: Vec<Expr> = names
        .iter()
        .filter(|n| !hidden(&n.0))
        .map(|n| if n.0 == "#value" { col("\"#value\"").alias(shown) } else { quiet(&n.0) })
        .collect();
    let b = LogicalPlanBuilder::from(p);
    let b = if by.is_empty() { b.limit(0, Some(most))? } else { b.sort_with_limit(by, Some(most))? };
    Ok(b.project(cols)?.build()?)
}

/// The fields of a row, each as JSON.
fn cells(b: &RecordBatch) -> Result<Vec<(String, String)>> {
    let one = |i: usize| {
        let mut out = vec![];
        write_json(&b.project(&[i]).map_err(|e| Error::Engine(e.to_string()))?.slice(0, 1), &mut out)?;
        let text = String::from_utf8(out).expect("JSON is valid text");
        // `{"name":value}` on a line of its own.
        let name = b.schema().field(i).name().clone();
        let start = serde_json::Value::from(name.as_str()).to_string().len() + 2;
        Ok((name, text.trim_end()[start..].strip_suffix('}').expect("a JSON object").to_string()))
    };
    (0..b.num_columns()).map(one).collect()
}

impl Why {
    /// Keeps the first rows of each total, up to about this much text in all.
    pub fn shorten(&mut self, bytes: usize) {
        let each = bytes / self.parts.len().max(1);
        for p in &mut self.parts {
            let mut left = each;
            let fits = p.rows.iter().take_while(|r| {
                let ok = r.len() <= left;
                left = left.saturating_sub(r.len());
                ok
            });
            let n = fits.count();
            p.rows.truncate(n);
        }
    }

    pub fn json(&self) -> String {
        let text = |s: &str| serde_json::Value::from(s).to_string();
        let row: Vec<_> = self.row.iter().map(|(n, v)| format!("{}:{v}", text(n))).collect();
        let part = |p: &Part| {
            let of = if p.field.is_empty() { String::new() } else { format!("\"field\":{},", text(&p.field)) };
            let value = p.value.as_ref().map_or(String::new(), |v| format!("\"value\":{v},"));
            format!(
                "{{\"total\":{},{of}{value}\"count\":{},\"more\":{},\"rows\":[{}]}}",
                text(p.total),
                p.count,
                p.count > p.rows.len() as u64,
                p.rows.join(",")
            )
        };
        let parts: Vec<_> = self.parts.iter().map(part).collect();
        format!(
            "{{\"field\":{},\"value\":{},\"row\":{{{}}},\"parts\":[{}]}}",
            text(&self.field),
            self.value,
            row.join(","),
            parts.join(",")
        )
    }
}

impl std::fmt::Display for Why {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let whole = self.parts.iter().all(|p| p.field.is_empty());
        let name = if whole { "the result".into() } else { format!("`{}`", self.field) };
        write!(f, "{name} is {}", self.value)?;
        let row: Vec<_> = self.row.iter().map(|(n, v)| format!("{n}: {v}")).collect();
        if !row.is_empty() {
            write!(f, ", in the row with {}", row.join(", "))?;
        }
        for p in &self.parts {
            let rows = if p.count == 1 { "1 row".into() } else { format!("{} rows", p.count) };
            write!(f, "\n\n`{}`", p.total)?;
            if self.parts.len() > 1 && !p.field.is_empty() {
                write!(f, " in `{}`", p.field)?;
            }
            write!(f, " looked at {rows}")?;
            if let Some(v) = &p.value {
                write!(f, " and gave {v}")?;
            }
            if p.count > p.rows.len() as u64 && !p.rows.is_empty() {
                write!(f, "; the first {}:", p.rows.len())?;
            } else if !p.rows.is_empty() {
                write!(f, ":")?;
            }
            for r in &p.rows {
                write!(f, "\n{r}")?;
            }
        }
        Ok(())
    }
}
