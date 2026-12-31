//! Name resolution, types and key tracking. Turns a parsed program into core.
mod ask;
mod look;
mod repeat;
mod rules;
mod schema;
mod types;

pub use ask::Ask;
pub(crate) use look::{Look, Offer, Spot, What, look};
pub use rules::{Rules, needs};
pub use schema::{NAMEABLE, Schema, Table};
pub use types::{Coll, Fields, Record, Ty};

use repeat::{Finder, Repeats, Source};

use crate::core::{Core, Expand, Func, Read, Slot, Step};
use crate::error::{Error, Pos, Result};
use crate::exec::functions::{MAX_QUOTIENT_SCALE, QUOTIENT_SCALE};
use crate::exec::json::MAX_PLACES;
use crate::syntax::ast::*;
use crate::test::Test;
use std::collections::BTreeSet;

/// A checked program, ready to be planned.
pub struct Checked {
    pub schema: Schema,
    pub params: Vec<(String, Ty, Option<Core>)>,
    pub ty: Ty,
    /// The type of the result as the program writes it, with the names it gave to plain types.
    pub shown: Ty,
    pub main: Core,
    pub metrics: Vec<Metric>,
    /// What has to be known about whoever is asking, by names such as `user.region`.
    pub asking: Vec<(String, Ty)>,
    pub rules: Rules,
    pub asks: Vec<Ask>,
    pub tests: Vec<Test>,
}

/// A metric that was checked. It gives one plain value for any rows of its table.
#[derive(Clone, Debug)]
pub struct Metric {
    pub name: String,
    pub about: Option<String>,
    pub table: String,
    pub ty: Ty,
}

impl Metric {
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "name": self.name, "about": self.about, "measures": self.table, "type": self.ty.to_string()
        })
    }
}

/// Where a value came from: a field path in the current row, with `Some("")` for the row itself.
type Path = Option<String>;

#[derive(Clone)]
enum Scope {
    Row(Ty, Slot),
    /// A name, and whether it stands for the row in the same slot.
    Var(String, Ty, Slot, bool),
}

/// How many expressions the functions and lets of a query may come to, all written out.
const GROWN: usize = 100_000;

/// The microseconds in a day.
const DAY: i64 = 86_400_000_000;

/// How many fields a row may have, with those of the rows and records inside it.
const WIDEST: usize = 10_000;

struct Checker<'a> {
    d: &'a Program,
    schema: Schema,
    params: Vec<(String, Ty)>,
    slots: Slot,
    /// How many expressions came from functions and lets.
    grown: usize,
    /// Functions and lets being expanded, to catch definitions that use themselves.
    stack: Vec<String>,
    /// Those that something uses, which were checked there.
    used: BTreeSet<String>,
    metrics: Vec<Metric>,
    /// What the schema knows about whoever is asking: the name for it, and its fields.
    asking: Option<(String, Vec<(String, Ty)>)>,
    /// While a rule is checked: the text can use less there.
    rule: bool,
    /// Set just before looking at a part of a rule where a "yes" can only show more rows. Two missing values are not
    /// equal there, or someone about whom nothing is known would see every row about which nothing is known.
    shows: bool,
    /// While a metric measures some rows: its table, and the rows that stand for it.
    given: Option<(String, Ty, Slot)>,
    /// The tables read by name so far, which is how a metric's own table is found.
    read: Vec<String>,
    /// For an editor, what was seen so far.
    look: Option<Box<look::Seen>>,
}

fn err<T>(pos: Pos, m: impl Into<String>) -> Result<T> {
    Err(Error::Type(pos, m.into()))
}

fn join_path(p: &str, f: &str) -> String {
    if p.is_empty() { f.to_string() } else { format!("{p}.{f}") }
}

pub fn check(d: &Program) -> Result<Checked> {
    let schema = Schema::new(d)?;
    let asking = rules::asking(d, &schema)?;
    let mut used = BTreeSet::new();
    let rules = rules::check(d, &schema, &asking, &mut used)?;
    let asks = ask::check(d, &schema, &rules, &mut used)?;
    let mut c = Checker::new(d, schema, asking);
    c.used = used;
    let mut params = vec![];
    for p in &d.params {
        let ty = c.schema.ty(&p.ty)?;
        let default = match &p.default {
            None => None,
            Some(e) => {
                let (t, x, _) = c.expr(e, &[])?;
                let t = c.adopt(e, t, &ty);
                c.assignable(&t, &ty, e.pos, &format!("the default of `{}`", p.name))?;
                Some(x)
            }
        };
        params.push((p.name.clone(), ty.clone(), default));
        c.params.push((p.name.clone(), ty));
    }
    for m in &d.metrics {
        c.metric(&m.name, m.pos)?;
    }
    c.read.clear();
    let main = d.main.as_ref().map(|e| c.expr(e, &[])).transpose()?;
    c.unused()?;
    let Some((ty, main, _)) = main else { return err(Pos::default(), "there is no query here, only definitions") };
    let asking = rules::hidden(&c.asking);
    // From here on only how values are stored matters.
    let base = |all: Vec<(String, Ty)>| -> Vec<_> { all.into_iter().map(|(n, t)| (n, t.base())).collect() };
    let (schema, shown, ty, asking) = (c.schema.base(), ty.clone(), ty.base(), base(asking));
    let params: Vec<_> = params.into_iter().map(|(n, t, d)| (n, t.base(), d)).collect();
    let tests = crate::test::check(d, &schema, &base(c.params), &asking, &ty)?;
    Ok(Checked { schema, params, ty, shown, main, metrics: c.metrics, asking, rules, asks, tests })
}

fn both(a: Core, b: Core) -> Core {
    Core::Bin(Op::And, a.into(), b.into())
}

impl<'a> Checker<'a> {
    fn new(d: &'a Program, schema: Schema, asking: Option<(String, Vec<(String, Ty)>)>) -> Self {
        Checker {
            d,
            schema,
            params: vec![],
            slots: 0,
            grown: 0,
            stack: vec![],
            used: BTreeSet::new(),
            metrics: vec![],
            asking,
            rule: false,
            shows: false,
            given: None,
            read: vec![],
            look: None,
        }
    }
}

impl Checker<'_> {
    /// Checks the definitions that nothing used. A function is given just what its parameters ask for.
    fn unused(&mut self) -> Result<()> {
        let d = self.d;
        self.grown = 0;
        for (n, e) in &d.lets {
            if !self.used.contains(n) {
                self.stack.push(n.clone());
                let r = self.expr(e, &[]);
                self.stack.pop();
                if self.grown > GROWN {
                    // Too long to run, but nobody does.
                    return Ok(());
                }
                r?;
            }
        }
        for f in &d.functions {
            if self.used.contains(&f.name) {
                continue;
            }
            let mut sc = vec![];
            for (p, t) in &f.params {
                self.schema.ty(t)?;
                let ty = look::assumed(&self.schema, t).unwrap_or(Ty::Never);
                sc.push(Scope::Var(p.clone(), ty, self.slot(), false));
            }
            self.stack.push(f.name.clone());
            let r = self.expr(&f.body, &sc);
            self.stack.pop();
            if self.grown > GROWN {
                return Ok(());
            }
            r?;
        }
        Ok(())
    }

    fn slot(&mut self) -> Slot {
        self.slots += 1;
        self.slots
    }

    fn want(&self, t: &Ty, u: &Ty, pos: Pos, what: &str) -> Result<()> {
        if self.schema.same(t, u) { Ok(()) } else { err(pos, format!("{what} must be `{u}`, found `{t}`")) }
    }
    fn number(&self, t: &Ty, pos: Pos, what: &str) -> Result<()> {
        if t.is_num() {
            return Ok(());
        }
        let hint = if is_json(t) { "; read one from it with `.int()` or `.decimal()`" } else { "" };
        err(pos, format!("{what} needs a number, found `{t}`{hint}"))
    }
    /// Comparing the text would call 1 and 1.0 different, and sort 10 before 9.
    fn comparable(&self, t: &Ty, pos: Pos) -> Result<()> {
        let hint = match self.schema.incomparable(t) {
            None => return Ok(()),
            Some(Ty::Vector) => "measure how far apart two of them are with `near(a, b)`",
            _ => "it can hold anything, so read a type from it first, as in `data.age.int()`",
        };
        let t = self.schema.incomparable(t).unwrap();
        err(pos, format!("`{t}` can't be compared, grouped or sorted; {hint}"))
    }
    fn assignable(&self, t: &Ty, u: &Ty, pos: Pos, what: &str) -> Result<()> {
        if self.schema.join(t, u).is_none_or(|j| !self.schema.same(&j, u)) {
            return err(pos, format!("{what} must be `{u}`, found `{t}`"));
        }
        Ok(())
    }

    /// A value that is written out takes a named type from what it stands beside, as in `weight > 5`.
    fn adopt(&self, e: &Expr, t: Ty, beside: &Ty) -> Ty {
        fn like(s: &Schema, t: &Ty, beside: &Ty) -> Option<Ty> {
            match (t, beside) {
                (t, Ty::Option(b)) if !matches!(t, Ty::Option(_)) => like(s, t, b),
                (Ty::Option(t), Ty::Option(b)) => Some(like(s, t, b)?.opt()),
                (Ty::Option(t), b) => Some(like(s, t, b)?.opt()),
                (t, Ty::Named(_, of)) => (s.join(t, of)? == **of).then(|| beside.clone()),
                _ => None,
            }
        }
        if written(e) { like(&self.schema, &t, beside).unwrap_or(t) } else { t }
    }

    /// What `+`, `*` and so on give, where one of the sides has a named type.
    fn measured(&self, op: Op, a: &Ty, b: &Ty, pos: Pos) -> Result<Ty> {
        let what = |t: &Ty| format!("`{t}`");
        match (op, a, b) {
            (Op::Mul, t @ Ty::Named(_, of), o) | (Op::Mul, o, t @ Ty::Named(_, of)) if !matches!(o, Ty::Named(..)) => {
                // Half an Int is no longer one.
                let whole = self.schema.join(of, o).is_none_or(|j| j != **of);
                Ok(if whole { Ty::Decimal } else { t.clone() })
            }
            (Op::Div, Ty::Named(..), Ty::Named(..)) if a == b => Ok(Ty::Decimal.opt()),
            (Op::Div, Ty::Named(_, of), o) if !matches!(o, Ty::Named(..)) => {
                Ok(if **of == Ty::Decimal { a.clone() } else { Ty::Decimal }.opt())
            }
            (Op::Mul | Op::Div, ..) => {
                let m = format!(
                    "`{}` between {} and {} has no type; turn one into a plain number first, as in `Decimal(x)`",
                    op.text(),
                    what(a),
                    what(b)
                );
                err(pos, m)
            }
            _ if a == b => Ok(a.clone()),
            _ => err(pos, format!("`{}` can't mix {} and {}{}", op.text(), what(a), what(b), hint(a, b))),
        }
    }

    /// `Weight(x)` gives a plain value the type `Weight`, and `Decimal(x)` takes it off again.
    fn retype(&mut self, to: Ty, x: &Expr, sc: &[Scope], pos: Pos) -> Result<(Ty, Core, Path)> {
        let (t, c, _) = self.expr(x, sc)?;
        let (from, optional) = if let Ty::Option(t) = &t { (&**t, true) } else { (&t, false) };
        if let (Ty::Named(..), Ty::Named(_, of)) = (from, &to)
            && *from != to
        {
            let way = match self.schema.join(&from.base(), of) {
                Some(j) if j == **of => format!("; write `{to}({of}(…))` if that is what you mean"),
                _ => String::new(),
            };
            return err(pos, format!("`{to}(…)` needs a plain `{of}`, found `{from}`{way}"));
        }
        let fits = self.schema.join(&from.base(), &to.base()).is_some_and(|j| j == to.base());
        if !fits {
            return err(pos, format!("`{to}(…)` needs a `{}`, found `{t}`", to.base()));
        }
        Ok((if optional { to.opt() } else { to }, c, None))
    }

    fn name(&mut self, n: &str, sc: &[Scope], pos: Pos) -> Result<(Ty, Core, Path)> {
        let cur = sc.iter().rev().find_map(|x| if let Scope::Row(t, s) = x { Some((t, *s)) } else { None });
        let mut outer = false;
        for x in sc.iter().rev() {
            match x {
                Scope::Var(m, t, s, row) if m == n => {
                    let here = *row && cur.is_some_and(|c| c.1 == *s);
                    return Ok((t.clone(), Core::Var(*s), here.then(String::new)));
                }
                Scope::Row(t, s) => {
                    let mine = cur.is_some_and(|c| c.1 == *s);
                    let Some(r) = self.schema.record(t) else { continue };
                    if n == "this" && mine {
                        return Ok((t.clone(), Core::Var(*s), Some(String::new())));
                    }
                    if let Some((_, ft)) = r.fields.iter().find(|f| f.0 == n) {
                        if mine && self.schema.table(n).is_some() {
                            let m =
                                format!("`{n}` is both a field of this row and a table; write `this.{n}` or `db.{n}`");
                            return err(pos, m);
                        }
                        if self.rule && self.asking.iter().any(|a| a.0 == n) {
                            let m = format!(
                                "`{n}` is both a field of this row and who is asking; pick another name after `asking`"
                            );
                            return err(pos, m);
                        }
                        if mine {
                            return Ok((ft.clone(), Core::Get(Core::Var(*s).into(), n.into()), Some(n.into())));
                        }
                        outer = true;
                    }
                }
                _ => {}
            }
        }
        // `this` for a row that isn't a record, such as a set of numbers
        if n == "this"
            && let Some((t, s)) = cur
        {
            return Ok((t.clone(), Core::Var(s), Some(String::new())));
        }
        if let Some((_, t)) = self.params.iter().find(|p| p.0 == n) {
            return Ok((t.clone(), Core::Param(n.into()), None));
        }
        if let Some((_, fields)) = self.asking.iter().find(|a| a.0 == n) {
            let of = |f: &str| rules::hidden_name(n, f);
            let row = Core::Record(fields.iter().map(|(f, _)| (f.clone(), Core::Param(of(f)))).collect());
            return Ok((Ty::Record(Record { fields: fields.clone(), virt: Fields::new() }), row, None));
        }
        let d = self.d;
        if let Some((_, e)) = d.lets.iter().find(|l| l.0 == n) {
            if self.stack.iter().any(|x| x == n) {
                return err(pos, format!("`{n}` is defined in terms of itself"));
            }
            self.used.insert(n.into());
            self.stack.push(n.into());
            let r = self.expr(e, &[]);
            self.stack.pop();
            return r.map(|(t, c, _)| (t, c, None));
        }
        if let Some(m) = d.metrics.iter().find(|m| m.name == n) {
            let table = self.metric(n, pos)?.table;
            // Beside other fields it would be the same total in every row, which is rarely what was meant.
            if !sc.is_empty() {
                let m = format!(
                    "`{n}` needs the rows to measure, as in `rows | {n}`; for the whole table, write `db.{table} | {n}`"
                );
                return err(pos, m);
            }
            let (t, c, _) = self.expr(&m.body, &[])?;
            return Ok((t, c, None));
        }
        if let Some((t, c)) = self.table(n) {
            return Ok((t, c, None));
        }
        if outer {
            return err(pos, format!("`{n}` belongs to an outer row; name that row with `as`"));
        }
        let owners: Vec<_> = self.schema.enums.iter().filter(|e| e.1.iter().any(|c| c == n)).collect();
        match owners[..] {
            [(e, cases)] => {
                let i = cases.iter().position(|c| c == n).unwrap();
                Ok((Ty::Enum(e.clone()), Core::Case(e.clone(), i as u32), None))
            }
            [(a, _), (b, _), ..] => err(pos, format!("`{n}` is a case of both `{a}` and `{b}`")),
            [] => {
                let hint = cur
                    .and_then(|c| self.schema.record(c.0))
                    .map_or(String::new(), |r| format!("; this row has {}", names(&r)));
                err(pos, format!("unknown name `{n}`{hint}"))
            }
        }
    }

    /// All rows of a table, or the rows being measured if this is inside a metric.
    fn table(&mut self, n: &str) -> Option<(Ty, Core)> {
        let t = self.schema.table(n)?;
        if let Some((table, ty, s)) = &self.given
            && table == n
        {
            return Some((ty.clone(), Core::Var(*s)));
        }
        let ty = Ty::set(Ty::Row(n.into()), [t.key_set()]);
        self.read.push(n.into());
        Some((ty, Core::Table(n.into())))
    }

    /// Checks a metric's definition, once.
    fn metric(&mut self, n: &str, pos: Pos) -> Result<Metric> {
        if let Some(m) = self.metrics.iter().find(|m| m.name == n) {
            return Ok(m.clone());
        }
        let d = self.d;
        let m = d.metrics.iter().find(|m| m.name == n).unwrap();
        if self.stack.iter().any(|x| x == n) {
            return err(pos, format!("`{n}` is defined in terms of itself"));
        }
        let at = m.pos;
        self.stack.push(n.into());
        let (given, read) = (self.given.take(), std::mem::take(&mut self.read));
        let r = self.expr(&m.body, &[]);
        self.given = given;
        let mut tables = std::mem::replace(&mut self.read, read);
        self.stack.pop();
        let (ty, ..) = r?;
        let plain = if let Ty::Option(t) = &ty { t } else { &ty };
        use Ty::*;
        if !matches!(plain.base(), Bool | Int | Decimal | Text | Date | Instant | Duration | Enum(_)) {
            return err(m.pos, format!("the metric `{n}` must be one plain value, found `{ty}`"));
        }
        tables.sort();
        tables.dedup();
        let table = match &tables[..] {
            [t] => t.clone(),
            [] => return err(m.pos, format!("the metric `{n}` reads no table, so there are no rows to measure")),
            [a, b, ..] => {
                let m = format!(
                    "the metric `{n}` reads both `{a}` and `{b}`; start from one, and follow its references to the other"
                );
                return err(at, m);
            }
        };
        self.metrics.push(Metric { name: n.into(), about: m.about.clone(), table, ty });
        Ok(self.metrics.last().unwrap().clone())
    }

    /// `rows | revenue`: the metric's definition, with these rows in place of its table.
    fn measure(&mut self, n: &str, t: Ty, c: Core, pos: Pos) -> Result<(Ty, Core)> {
        let table = self.metric(n, pos)?.table;
        let whole = self.schema.table(&table).unwrap().key_set();
        let fits = |k: &Coll| {
            if k.elem == Ty::Row(table.clone()) {
                return true;
            }
            // Rows with fields added by `with` will do, as long as each still stands once.
            let (Some(r), Some(all)) = (self.schema.record(&k.elem), self.schema.record(&Ty::Row(table.clone())))
            else {
                return false;
            };
            k.keys.iter().any(|key| key.is_subset(&whole))
                && all.fields.iter().all(|(f, t)| r.fields.iter().any(|x| x.0 == *f && self.schema.same(&x.1, t)))
        };
        let t = match t {
            Ty::Coll(k) if fits(&k) => Coll { det: None, via: None, ..*k }.into(),
            t => {
                let m = format!("`{n}` measures rows of `{table}`, each standing once, and these are `{t}`");
                return err(pos, m);
            }
        };
        let s = self.slot();
        let given = self.given.replace((table, t, s));
        let d = self.d;
        let r = self.expr(&d.metrics.iter().find(|m| m.name == n).unwrap().body, &[]);
        self.given = given;
        let (t, body, _) = r.map_err(|e| match e {
            Error::Type(_, m) => Error::Type(pos, format!("in `{n}`: {m}")),
            e => e,
        })?;
        Ok((t, Core::Let(s, c.into(), body.into())))
    }

    /// Field access on a value that is present.
    fn field(&self, t: &Ty, c: Core, p: Path, f: &str, pos: Pos) -> Result<(Ty, Core, Path)> {
        if let Some(r) = self.schema.record(t) {
            let Some((_, u)) = r.fields.iter().find(|x| x.0 == f) else {
                return err(pos, format!("no field `{f}`; this row has {}", names(&r)));
            };
            let mut u = u.clone();
            if let Ty::Coll(k) = &mut u
                && p.as_deref() != Some("")
            {
                k.det = k.det.take().zip(p.as_ref()).map(|(d, p)| d.iter().map(|x| join_path(p, x)).collect());
                k.via = k.via.take().zip(p.as_ref()).map(|((a, b), p)| (a, join_path(p, &b)));
            }
            return Ok((u, Core::Get(c.into(), f.into()), p.map(|p| join_path(&p, f))));
        }
        match (t, f) {
            (Ty::Id(tab), _) => {
                let r = self.schema.record(&Ty::Row(tab.clone())).unwrap();
                let Some((_, u)) = r.fields.iter().find(|x| x.0 == f) else {
                    return err(pos, format!("`{tab}` has no field `{f}`"));
                };
                let mut u = u.clone();
                if let Ty::Coll(k) = &mut u {
                    (k.det, k.via) = (None, None);
                }
                let is_key = self.schema.table(tab).unwrap().key == [f];
                let q = p.map(|p| if is_key { p } else { join_path(&p, f) });
                Ok((u, Core::Get(Core::Deref(c.into(), tab.clone()).into(), f.into()), q))
            }
            (Ty::Json, _) => Ok((Ty::Json, Core::Json(c.into(), vec![Step::Field(f.into())], Read::Json), None)),
            (Ty::Int, "days") => Ok((Ty::Duration, Core::Duration(c.into(), DAY), None)),
            (Ty::Int, "hours") => Ok((Ty::Duration, Core::Duration(c.into(), 3_600_000_000), None)),
            (Ty::Int, "minutes") => Ok((Ty::Duration, Core::Duration(c.into(), 60_000_000), None)),
            _ => err(pos, format!("`{t}` has no field `{f}`")),
        }
    }

    fn expr(&mut self, e: &Expr, sc: &[Scope]) -> Result<(Ty, Core, Path)> {
        let r = if self.look.is_some() { self.looked(e, sc) } else { self.typed(e, sc) };
        self.shows = false;
        r
    }

    fn typed(&mut self, e: &Expr, sc: &[Scope]) -> Result<(Ty, Core, Path)> {
        let pos = e.pos;
        let shows = std::mem::take(&mut self.shows);
        // Each use of a name is written out, so a few that use each other twice would never end.
        self.grown += !self.stack.is_empty() as usize;
        if self.grown > GROWN {
            return err(pos, "this uses functions and `let` inside each other so often that it gets too long to run");
        }
        let plain = |t, c| Ok((t, c, None));
        match &e.kind {
            ExprKind::Lit(l) => {
                let t = match l {
                    Lit::Bool(_) => Ty::Bool,
                    Lit::Int(_) => Ty::Int,
                    Lit::Decimal(..) => Ty::Decimal,
                    Lit::Text(_) => Ty::Text,
                    Lit::Date(_) => Ty::Date,
                    Lit::Instant(_) => Ty::Instant,
                    Lit::Vector(_) => Ty::Vector,
                };
                plain(t, Core::Lit(l.clone()))
            }
            ExprKind::None => plain(Ty::Never.opt(), Core::None),
            ExprKind::Some(x) => {
                let (t, c, _) = self.expr(x, sc)?;
                plain(t.opt(), Core::Some(c.into()))
            }
            ExprKind::Name(n) => {
                self.shows = shows;
                self.name(n, sc, pos)
            }
            ExprKind::Get(x, f, opt, _) => {
                if let ExprKind::Name(db) = &x.kind
                    && db == "db"
                {
                    let Some((t, c)) = self.table(f) else { return err(pos, format!("no table `{f}`")) };
                    return plain(t, c);
                }
                let (mut t, mut c, mut p) = self.expr(x, sc)?;
                if let Ty::Loose(tab) = &t {
                    if !opt {
                        return err(pos, format!("the `{tab}` row may be missing; use `?.{f}`"));
                    }
                    c = Core::DerefLoose(c.into(), tab.clone());
                    t = Ty::Row(tab.clone()).opt();
                    p = None;
                }
                match (t, opt) {
                    (Ty::Option(t), true) => {
                        let s = self.slot();
                        // A loose reference inside an option has two ways to be missing.
                        let (t, v) = match *t {
                            Ty::Loose(tab) => {
                                let row = Core::DerefLoose(Core::Var(s).into(), tab.clone());
                                let s2 = self.slot();
                                let (u, g, _) = self.field(&Ty::Row(tab), Core::Var(s2), None, f, pos)?;
                                let (u, g) = lift(u, g);
                                (u, Core::CaseOption(row.into(), Core::None.into(), s2, g.into()))
                            }
                            t => {
                                let (u, g, _) = self.field(&t, Core::Var(s), None, f, pos)?;
                                lift(u, g)
                            }
                        };
                        let c = Core::CaseOption(c.into(), Core::None.into(), s, v.into());
                        Ok((t, c, p.map(|p| join_path(&p, f))))
                    }
                    (_, true) => err(pos, format!("`?.{f}` is only for options; use `.`")),
                    (Ty::Option(_), false) => err(pos, format!("value may be `none`; use `?.{f}`")),
                    (t, false) => self.field(&t, c, p, f, pos),
                }
            }
            ExprKind::Method(x, f, a, _) => {
                let mut all = vec![(**x).clone()];
                all.extend(a.iter().cloned());
                self.builtin(f, &all, sc, pos)
            }
            ExprKind::Call(f, a) => {
                if self.d.functions.iter().any(|x| x.name == *f) {
                    let a = self.arguments(f, a, 0, sc)?;
                    self.shows = shows;
                    let (t, c) = self.call(f, a, pos)?;
                    return plain(t, c);
                }
                if let [x] = &a[..] {
                    let plain = NAMEABLE.contains(&f.as_str());
                    if let Some(to) = plain.then(|| self.schema.ty(&TypeExpr::Name(pos, f.clone())).unwrap()) {
                        return self.retype(to, x, sc, pos);
                    }
                    if let Some(to) = self.schema.named(f) {
                        return self.retype(to, x, sc, pos);
                    }
                }
                self.builtin(f, a, sc, pos)
            }
            ExprKind::Every(n, unit, a, b) => {
                let (ta, ca, _) = self.expr(a, sc)?;
                let (tb, cb, _) = self.expr(b, sc)?;
                let inner = |t: Ty| if let Ty::Option(t) = t.base() { *t } else { t.base() };
                let (ta, tb) = (inner(ta), inner(tb));
                let t = if ta == Ty::Never { tb.clone() } else { ta.clone() };
                if !matches!(t, Ty::Date | Ty::Instant) {
                    return err(a.pos, format!("`every` goes from one Date or Instant to another, not from `{t}`"));
                }
                if tb != t && tb != Ty::Never {
                    return err(b.pos, format!("`every` has to start and end alike, not go from `{t}` to `{tb}`"));
                }
                if t == Ty::Date && matches!(unit, Unit::Minute | Unit::Hour) {
                    return err(pos, "a `Date` moves only by whole days; use an `Instant` for hours and minutes");
                }
                let fields = ["start", "next"].map(|f| (f.to_string(), t.clone())).to_vec();
                let elem = Ty::Record(Record { fields, virt: Fields::new() });
                let keys = ["start", "next"].map(|f| [f.to_string()].into());
                plain(Ty::set(elem, keys), Core::Every(*n, *unit, ca.into(), cb.into()))
            }
            ExprKind::Record(fs) => {
                let (mut ts, mut cs) = (vec![], vec![]);
                for (n, x) in fs {
                    self.before(x, None, fs.iter().map(|f| &f.0).filter(|_| n.is_empty()));
                    let (t, c, _) = self.expr(x, sc)?;
                    self.defined(x.pos, &t);
                    ts.push((n.clone(), t));
                    cs.push((n.clone(), c));
                }
                let r = Record { fields: ts, virt: Fields::new() };
                narrow(&r, pos)?;
                plain(Ty::Record(r), Core::Record(cs))
            }
            ExprKind::Not(x) => {
                let (t, c, _) = self.expr(x, sc)?;
                self.want(&t, &Ty::Bool, pos, "the value after `!`")?;
                plain(Ty::Bool, Core::Not(c.into()))
            }
            ExprKind::Neg(x) => {
                let (t, c, _) = self.expr(x, sc)?;
                self.number(&t, pos, "`-`")?;
                plain(t, Core::Neg(c.into()))
            }
            ExprKind::Is(x, some) => {
                let (t, c, _) = self.expr(x, sc)?;
                if !matches!(t, Ty::Option(_)) {
                    let w = if *some { "some" } else { "none" };
                    let hint = if t == Ty::Json { "; read a type from it, or use `.kind()`" } else { "" };
                    return err(pos, format!("`is {w}` needs an option, found `{t}`{hint}"));
                }
                let b = |b| Box::new(Core::Lit(Lit::Bool(b)));
                plain(Ty::Bool, Core::CaseOption(c.into(), b(!some), self.slot(), b(*some)))
            }
            ExprKind::In(x, s) => {
                let (a, x, _) = self.expr(x, sc)?;
                self.shows = shows;
                let (b, s, _) = self.expr(s, sc)?;
                let Ty::Coll(k) = &b else {
                    return err(pos, format!("`in` needs a set on the right, found `{b}`"));
                };
                if self.schema.join(&a, &k.elem).is_none() {
                    return err(pos, format!("cannot look for `{a}` in `{b}`"));
                }
                self.comparable(&a, pos)?;
                let (v, row) = (self.slot(), self.slot());
                let eq = Core::Bin(Op::Eq, Core::Var(v).into(), Core::Var(row).into());
                let any = Core::Fold(Agg::Any, s.into(), row, Some(eq.into()));
                let any = if shows { self.known(&a, &Core::Var(v)).into_iter().fold(any, both) } else { any };
                plain(Ty::Bool, Core::Let(v, x.into(), any.into()))
            }
            ExprKind::Bin(op, a, b) => {
                let (t, c) = self.binary(*op, a, b, sc, pos, shows)?;
                plain(t, c)
            }
            ExprKind::If(c, ea, eb) => {
                let (t, c, _) = self.expr(c, sc)?;
                self.want(&t, &Ty::Bool, pos, "the condition of `if`")?;
                self.shows = shows;
                let (ta, a, _) = self.expr(ea, sc)?;
                self.shows = shows;
                let (tb, b, _) = self.expr(eb, sc)?;
                let (ta, tb) = (self.adopt(ea, ta.clone(), &tb), self.adopt(eb, tb, &ta));
                let Some(t) = self.schema.join(&ta, &tb) else {
                    return err(pos, format!("the branches of `if` differ: `{ta}` and `{tb}`"));
                };
                plain(drop_keys(t), Core::If(c.into(), a.into(), b.into()))
            }
            ExprKind::Match(x, arms) => self.matches(x, arms, sc, pos, shows),
            ExprKind::Pipe(x, alias, stages) => {
                // Through these, more rows that go in can only give more that come out, or a `true`.
                let more = |s: &Stage| {
                    use StageKind::*;
                    matches!(s.kind, Where(_) | With(..) | Select(_) | Distinct | Flatten(..) | Agg(self::Agg::Any, _))
                };
                let shows = shows && stages.iter().all(more);
                self.shows = shows;
                let (mut t, mut c, _) = self.expr(x, sc)?;
                for s in stages {
                    self.shows = shows && matches!(s.kind, StageKind::Where(_) | StageKind::Agg(..));
                    (t, c) = if self.look.is_some() {
                        self.looked_stage(s, t, c, sc, alias.as_deref())?
                    } else {
                        self.stage(s, t, c, sc, alias.as_deref())?
                    };
                }
                plain(t, c)
            }
        }
    }

    fn binary(&mut self, op: Op, l: &Expr, r: &Expr, sc: &[Scope], pos: Pos, shows: bool) -> Result<(Ty, Core)> {
        let each = shows && matches!(op, Op::And | Op::Or);
        self.shows = each;
        let (a, x, _) = self.expr(l, sc)?;
        self.before(r, Some(if let (Op::Default, Ty::Option(t)) = (op, &a) { t } else { &a }), [].iter());
        self.shows = each;
        let (b, y, _) = self.expr(r, sc)?;
        let o = op.text();
        let (a, b) = match op {
            Op::Mul | Op::Div => (a, b),
            Op::Default => {
                let b = self.adopt(r, b, &a);
                (a, b)
            }
            _ => (self.adopt(l, a.clone(), &b), self.adopt(r, b, &a)),
        };
        let bin = |op, x: Core, y: Core| Core::Bin(op, x.into(), y.into());
        match op {
            Op::And | Op::Or => {
                self.want(&a, &Ty::Bool, l.pos, &format!("each side of `{o}`"))?;
                self.want(&b, &Ty::Bool, r.pos, &format!("each side of `{o}`"))?;
                Ok((Ty::Bool, bin(op, x, y)))
            }
            Op::Eq | Op::Ne | Op::Lt | Op::Gt | Op::Le | Op::Ge => {
                self.comparable(&a, l.pos)?;
                self.comparable(&b, r.pos)?;
                if self.schema.join(&a, &b).is_none() {
                    let opt = matches!(a, Ty::Option(_)) != matches!(b, Ty::Option(_));
                    let hint = match op {
                        _ if !opt => return err(pos, format!("cannot compare `{a}` with `{b}`{}", hint(&a, &b))),
                        Op::Eq | Op::Ne => "; wrap the value in `some(...)`",
                        _ => "; give the option a default with `??`",
                    };
                    return err(pos, format!("cannot compare `{a}` with `{b}`{hint}"));
                }
                let plain = !matches!(a, Ty::Option(_) | Ty::Coll(_) | Ty::Record(_) | Ty::Row(_));
                if !matches!(op, Op::Eq | Op::Ne) && !plain {
                    return err(pos, format!("`{a}` has no `{o}`"));
                }
                // Whoever writes `== none` means it.
                if shows && op == Op::Eq && !matches!((&x, &y), (Core::None, _) | (_, Core::None)) {
                    let t = if matches!(b, Ty::Option(_)) { &a } else { &b };
                    let known = self.known(t, &x);
                    return Ok((Ty::Bool, known.into_iter().fold(bin(op, x, y), both)));
                }
                Ok((Ty::Bool, bin(op, x, y)))
            }
            Op::Default => {
                let Ty::Option(t) = a else {
                    return err(pos, format!("`??` needs an option on the left, found `{a}`"));
                };
                let Some(j) = self.schema.join(&t, &b) else {
                    return err(r.pos, format!("the default is `{b}` but the value is `{t}`"));
                };
                let s = self.slot();
                Ok((drop_keys(j), Core::CaseOption(x.into(), y.into(), s, Core::Var(s).into())))
            }
            _ => {
                let (pa, pb) = (a.base(), b.base());
                match (&pa, &pb, op) {
                    (Ty::Date | Ty::Instant, Ty::Date | Ty::Instant, Op::Sub) if a != b => {
                        return err(pos, format!("`-` can't mix `{a}` and `{b}`{}", hint(&a, &b)));
                    }
                    (Ty::Date, Ty::Duration, Op::Add | Op::Sub) => {
                        if !matches!(y, Core::Duration(_, DAY)) {
                            return err(r.pos, "a `Date` moves only by whole days; use an `Instant` for hours");
                        }
                        return Ok((a, bin(op, x, y)));
                    }
                    (Ty::Instant, Ty::Duration, Op::Add | Op::Sub) => return Ok((a, bin(op, x, y))),
                    (Ty::Date, Ty::Date, Op::Sub) | (Ty::Instant, Ty::Instant, Op::Sub) => {
                        return Ok((Ty::Duration, bin(op, x, y)));
                    }
                    (Ty::Text, Ty::Text, Op::Add) => return Ok((Ty::Text, bin(op, x, y))),
                    _ => {}
                }
                self.number(&a, l.pos, &format!("`{o}`"))?;
                self.number(&b, r.pos, &format!("`{o}`"))?;
                if matches!(a, Ty::Named(..)) || matches!(b, Ty::Named(..)) {
                    return Ok((self.measured(op, &a, &b, pos)?, bin(op, x, y)));
                }
                if op == Op::Div {
                    return Ok((Ty::Decimal.opt(), bin(op, x, y)));
                }
                Ok((self.schema.join(&a, &b).unwrap(), bin(op, x, y)))
            }
        }
    }

    /// Tests that this value isn't missing, and neither is any part of it.
    fn known(&mut self, t: &Ty, c: &Core) -> Vec<Core> {
        match t {
            Ty::Option(_) => {
                let b = |b| Box::new(Core::Lit(Lit::Bool(b)));
                vec![Core::CaseOption(c.clone().into(), b(false), self.slot(), b(true))]
            }
            Ty::Record(r) => {
                r.fields.iter().flat_map(|(n, t)| self.known(t, &Core::Get(c.clone().into(), n.clone()))).collect()
            }
            _ => vec![],
        }
    }

    fn matches(&mut self, x: &Expr, arms: &[Arm], sc: &[Scope], pos: Pos, shows: bool) -> Result<(Ty, Core, Path)> {
        let (t, c, _) = self.expr(x, sc)?;
        let cases: Vec<String> = match &t {
            Ty::Option(_) => vec!["none".into(), "some".into()],
            Ty::Enum(n) => self.schema.cases(n).to_vec(),
            _ => return err(pos, format!("cannot match on `{t}`")),
        };
        let mut seen: Vec<u32> = vec![];
        let mut out: Vec<(Vec<u32>, Slot, Core)> = vec![];
        let mut tt = Ty::Never;
        // Whether all arms so far are written out.
        let mut loose = true;
        for arm in arms {
            let mut which = vec![];
            let mut bind = None;
            for (n, b) in &arm.cases {
                if n.is_empty() {
                    return self.arms(&t, &cases, &seen);
                }
                let Some(i) = cases.iter().position(|c| c == n).map(|i| i as u32) else {
                    return err(arm.body.pos, format!("`{n}` is not a case of `{t}`"));
                };
                if seen.contains(&i) {
                    return err(arm.body.pos, format!("the case `{n}` appears twice"));
                }
                if b.is_some() && (n != "some" || !matches!(t, Ty::Option(_)) || arm.cases.len() > 1) {
                    return err(arm.body.pos, "only `some(x)` on its own can name its value");
                }
                seen.push(i);
                which.push(i);
                bind = b.clone();
            }
            let s = self.slot();
            let mut inner = sc.to_vec();
            if let (Some(b), Ty::Option(v)) = (bind, &t) {
                inner.push(Scope::Var(b, (**v).clone(), s, false));
            }
            self.shows = shows;
            let (bt, bc, _) = self.expr(&arm.body, &inner)?;
            let bt = self.adopt(&arm.body, bt, &tt);
            if loose {
                tt = arms.first().map_or(tt.clone(), |a| self.adopt(&a.body, tt, &bt));
            }
            loose &= written(&arm.body);
            let Some(j) = self.schema.join(&tt, &bt) else {
                return err(arm.body.pos, format!("the match arms differ: `{tt}` and `{bt}`"));
            };
            tt = j;
            out.push((which, s, bc));
        }
        let missing: Vec<_> = cases
            .iter()
            .enumerate()
            .filter(|(i, _)| !seen.contains(&(*i as u32)))
            .map(|c| format!("`{}`", c.1))
            .collect();
        if !missing.is_empty() {
            return err(pos, format!("this match is missing {}", missing.join(", ")));
        }
        let core = if matches!(t, Ty::Option(_)) {
            let none = out.iter().find(|a| a.0.contains(&0)).unwrap().2.clone();
            let (_, s, some) = out.iter().find(|a| a.0.contains(&1)).unwrap().clone();
            Core::CaseOption(c.into(), none.into(), s, some.into())
        } else {
            Core::CaseEnum(c.into(), out.into_iter().map(|(w, _, c)| (w, c)).collect())
        };
        Ok((drop_keys(tt), core, None))
    }

    fn builtin(&mut self, n: &str, args: &[Expr], sc: &[Scope], pos: Pos) -> Result<(Ty, Core, Path)> {
        let (mut ts, mut cs) = (vec![], vec![]);
        for a in args {
            let (t, c, _) = self.expr(a, sc)?;
            ts.push(t);
            cs.push(c);
        }
        if ts.first().is_some_and(is_json) {
            return self.json(n, args, &ts, cs.swap_remove(0), pos);
        }
        // Text functions read a named text as any other. Those that give the same kind of value keep its type.
        let kept =
            ts.first().filter(|t| ["lower", "upper", "trim"].contains(&n) && matches!(t, Ty::Named(..))).cloned();
        if !["divide", "repeated"].contains(&n) {
            ts.iter_mut().for_each(|t| *t = t.base());
        }
        let (t, f) = match (n, &ts[..]) {
            ("divide", [a, b, _]) => {
                self.number(a, args[0].pos, "`divide`")?;
                self.number(b, args[1].pos, "`divide`")?;
                let named = matches!(a, Ty::Named(..)) || matches!(b, Ty::Named(..));
                let t = if named { self.measured(Op::Div, a, b, pos)? } else { Ty::Decimal.opt() };
                // The digits decide how the result is stored, so they can't come from the data.
                let digits = if let ExprKind::Lit(Lit::Int(n)) = args[2].kind { u8::try_from(n).ok() } else { None };
                let Some(digits) = digits.filter(|n| *n <= MAX_QUOTIENT_SCALE) else {
                    let what = format!("a whole number from 0 to {MAX_QUOTIENT_SCALE}, written out");
                    return err(args[2].pos, format!("the digits in `divide` must be {what}"));
                };
                cs.pop();
                (t, Func::Divide(digits))
            }
            ("repeated", [a]) => {
                self.number(a, args[0].pos, "`repeated`")?;
                (a.clone(), Func::Repeated)
            }
            ("month", [Ty::Date | Ty::Instant]) => (Ty::Date, Func::Month),
            ("year", [Ty::Date | Ty::Instant]) => (Ty::Date, Func::Year),
            ("date", [Ty::Instant]) => (Ty::Date, Func::Date),
            ("date", [Ty::Text]) => (Ty::Date.opt(), Func::Read(Read::Date)),
            ("instant", [Ty::Text]) => (Ty::Instant.opt(), Func::Read(Read::Instant)),
            ("int", [Ty::Text]) => (Ty::Int.opt(), Func::Read(Read::Int)),
            ("decimal", [Ty::Text, _]) => {
                let ExprKind::Lit(Lit::Int(n @ 0..=20)) = args[1].kind else {
                    let what = format!("a whole number from 0 to {MAX_PLACES}, written out");
                    return err(args[1].pos, format!("the digits in `decimal` must be {what}"));
                };
                cs.pop();
                (Ty::Decimal.opt(), Func::Read(Read::Decimal(n as u8)))
            }
            ("text", [Ty::Int | Ty::Date]) => (Ty::Text, Func::Text),
            ("length", [Ty::Text]) => (Ty::Int, Func::Length),
            ("substring", [Ty::Text, Ty::Int] | [Ty::Text, Ty::Int, Ty::Int]) => (Ty::Text, Func::Substring),
            ("like", [Ty::Text, Ty::Text]) => (Ty::Bool, Func::Like),
            ("lower", [Ty::Text]) => (Ty::Text, Func::Lower),
            ("upper", [Ty::Text]) => (Ty::Text, Func::Upper),
            ("trim", [Ty::Text]) => (Ty::Text, Func::Trim),
            ("contains", [Ty::Text, Ty::Text]) => (Ty::Bool, Func::Contains),
            ("starts_with", [Ty::Text, Ty::Text]) => (Ty::Bool, Func::StartsWith),
            ("ends_with", [Ty::Text, Ty::Text]) => (Ty::Bool, Func::EndsWith),
            ("mentions", [Ty::Text, Ty::Text]) => (Ty::Int, Func::Mentions),
            ("near", [Ty::Vector, Ty::Vector]) => (Ty::Decimal, Func::Near),
            ("near", [a, b]) if [a, b].iter().all(|t| matches!(t, Ty::Vector) || **t == Ty::Vector.opt()) => {
                let m = "`near` needs vectors that are there; leave out the rows without one first, as in";
                return err(pos, format!("{m} `flatten embedding as e | sort near(e, question)`"));
            }
            ("matches", [Ty::Text, Ty::Text]) => return Err(Error::Unsupported("`matches`".into())),
            ("date", [Ty::Instant, Ty::Text]) => return Err(Error::Unsupported("`date` with a time zone".into())),
            _ => {
                let given: Vec<_> = ts.iter().map(|t| t.to_string()).collect();
                return err(pos, format!("no function `{n}` for ({})", given.join(", ")));
            }
        };
        Ok((kept.unwrap_or(t), Core::Func(f, cs), None))
    }

    /// Functions on JSON, or on an option of it.
    fn json(&mut self, n: &str, args: &[Expr], ts: &[Ty], c: Core, pos: Pos) -> Result<(Ty, Core, Path)> {
        // What these say decides the type or the plan, so it can't come from the data.
        let written = |what: &str| err(args[1].pos, format!("`{n}` needs {what}, written out"));
        let number = |most: i64| match args.get(1).map(|a| &a.kind) {
            Some(ExprKind::Lit(Lit::Int(i))) => Some(*i).filter(|i| (0..=most).contains(i)),
            _ => None,
        };
        let step = match (n, args.len()) {
            ("get", 2) => match &args[1].kind {
                ExprKind::Lit(Lit::Text(s)) => Step::Field(s.clone()),
                _ => return written("the name of a field in quotes"),
            },
            ("at", 2) => match number(u32::MAX as i64) {
                Some(i) => Step::At(i as u32),
                None => return written("a place in a list, counting from 0"),
            },
            ("items" | "entries", 1) => {
                let names = n == "entries";
                let (key, t) = if names { ("name", Ty::Text) } else { ("at", Ty::Int) };
                let fields = vec![(key.to_string(), t), ("value".to_string(), Ty::Json)];
                let elem = Ty::Record(Record { fields, virt: Fields::new() });
                return Ok((Ty::set(elem, [[key.to_string()].into()]), Core::Parts(c.into(), names), None));
            }
            ("decimal", 2) => {
                let Some(places) = number(MAX_PLACES as i64) else {
                    return written(&format!("the digits after the point, from 0 to {MAX_PLACES}"));
                };
                return Ok((Ty::Decimal.opt(), Core::Json(c.into(), vec![], Read::Decimal(places as u8)), None));
            }
            (_, 1) => {
                let (t, read) = match n {
                    "text" => (Ty::Text, Read::Text),
                    "int" => (Ty::Int, Read::Int),
                    "decimal" => (Ty::Decimal, Read::Decimal(QUOTIENT_SCALE as u8)),
                    "bool" => (Ty::Bool, Read::Bool),
                    "date" => (Ty::Date, Read::Date),
                    "instant" => (Ty::Instant, Read::Instant),
                    "kind" => return Ok((Ty::Text, Core::Json(c.into(), vec![], Read::Kind), None)),
                    _ => return err(pos, no_json(n, ts)),
                };
                return Ok((t.opt(), Core::Json(c.into(), vec![], read), None));
            }
            _ => return err(pos, no_json(n, ts)),
        };
        let go = |c: Core| Core::Json(c.into(), vec![step], Read::Json);
        if ts[0] == Ty::Json {
            return Ok((Ty::Json, go(c), None));
        }
        let s = self.slot();
        let some = Core::Some(go(Core::Var(s)).into());
        Ok((Ty::Json.opt(), Core::CaseOption(c.into(), Core::None.into(), s, some.into()), None))
    }

    /// Checks an argument against a declared parameter. Returns the table whose row must be looked up first.
    fn fits(&self, t: &Ty, want: &TypeExpr, pos: Pos, what: &str) -> Result<Option<String>> {
        match want {
            TypeExpr::Name(_, n) if self.schema.table(n).is_some() => {
                if *t == Ty::Id(n.clone()) {
                    return Ok(Some(n.clone()));
                }
                let Some(r) = self.schema.record(t) else {
                    return err(pos, format!("{what} must be a row of `{n}`, found `{t}`"));
                };
                for (f, ft) in self.schema.record(&Ty::Row(n.clone())).unwrap().fields {
                    if r.fields.iter().any(|x| x.0 == f && !self.schema.same(&x.1, &ft)) {
                        return err(pos, format!("{what}: field `{f}` has the wrong type"));
                    }
                }
            }
            TypeExpr::Record(fs, open) => {
                let Some(r) = self.schema.record(t) else {
                    return err(pos, format!("{what} must be a record, found `{t}`"));
                };
                for (f, w) in fs {
                    let Some((_, ft)) = r.fields.iter().find(|x| x.0 == *f) else {
                        return err(pos, format!("{what} needs field `{f}`"));
                    };
                    if self.fits(ft, w, pos, what)?.is_some() {
                        return err(pos, format!("{what}: `{f}` is a reference, not a row"));
                    }
                }
                if !open && r.fields.iter().any(|x| !r.virt.contains(&x.0) && !fs.iter().any(|f| f.0 == x.0)) {
                    return err(pos, format!("{what} has extra fields; add `..` to accept them"));
                }
            }
            TypeExpr::Set(w) | TypeExpr::List(w) => {
                let list = matches!(want, TypeExpr::List(_));
                match t {
                    Ty::Coll(c) if c.list == list => {
                        if self.fits(&c.elem, w, pos, what)?.is_some() {
                            return err(pos, format!("{what} holds references, not rows"));
                        }
                    }
                    _ => {
                        let k = if list { "list" } else { "set" };
                        return err(pos, format!("{what} must be a {k}, found `{t}`"));
                    }
                }
            }
            _ => self.assignable(t, &self.schema.ty(want)?, pos, what)?,
        }
        Ok(None)
    }

    /// What a function is given, from its parameter number `first` on.
    fn arguments(&mut self, n: &str, args: &[Expr], first: usize, sc: &[Scope]) -> Result<Vec<(Ty, Core)>> {
        let d = self.d;
        let f = d.functions.iter().find(|f| f.name == n).unwrap();
        let mut out = vec![];
        for (i, x) in args.iter().enumerate() {
            let (t, c, _) = self.expr(x, sc)?;
            let want = f.params.get(first + i).and_then(|p| self.schema.ty(&p.1).ok());
            out.push((want.map_or(t.clone(), |w| self.adopt(x, t, &w)), c));
        }
        Ok(out)
    }

    fn call(&mut self, n: &str, args: Vec<(Ty, Core)>, pos: Pos) -> Result<(Ty, Core)> {
        let d = self.d;
        let f = d.functions.iter().find(|f| f.name == n).unwrap();
        if self.stack.iter().any(|x| x == n) {
            return err(pos, format!("`{n}` calls itself; recursion is not allowed"));
        }
        if f.params.len() != args.len() {
            return err(pos, format!("`{n}` takes {} arguments, got {}", f.params.len(), args.len()));
        }
        let (mut sc, mut lets) = (vec![], vec![]);
        for ((p, want), (mut t, mut c)) in f.params.iter().zip(args) {
            if let Some(tab) = self.fits(&t, want, pos, &format!("`{n}`: `{p}`"))? {
                c = Core::Deref(c.into(), tab.clone());
                t = Ty::Row(tab);
            }
            let s = self.slot();
            sc.push(Scope::Var(p.clone(), t, s, false));
            lets.push((s, c));
        }
        self.used.insert(n.into());
        self.stack.push(n.into());
        let r = self.expr(&f.body, &sc);
        self.stack.pop();
        let (t, body, _) = r.map_err(|e| match e {
            Error::Type(_, m) if !m.starts_with("in `") => Error::Type(pos, format!("in `{n}`: {m}")),
            Error::Type(_, m) => Error::Type(pos, m),
            e => e,
        })?;
        let t = match t {
            Ty::Coll(c) => Coll { det: None, via: None, ..*c }.into(),
            t => t,
        };
        Ok((t, lets.into_iter().rev().fold(body, |b, (s, c)| Core::Let(s, c.into(), b.into()))))
    }

    fn stage(&mut self, st: &Stage, t: Ty, c: Core, sc: &[Scope], alias: Option<&str>) -> Result<(Ty, Core)> {
        let pos = st.pos;
        if let StageKind::Call(n, args) = &st.kind {
            if self.d.metrics.iter().any(|m| m.name == *n) {
                if !args.is_empty() {
                    return err(pos, format!("the metric `{n}` takes no arguments"));
                }
                return self.measure(n, t, c, pos);
            }
            if !self.d.functions.iter().any(|f| f.name == *n) {
                return err(pos, format!("unknown stage `{n}`"));
            }
            let mut a = vec![(t, c)];
            a.extend(self.arguments(n, args, 1, sc)?);
            return self.call(n, a, pos);
        }
        let word = stage_name(&st.kind);
        let Ty::Coll(k) = t else { return err(pos, format!("`{word}` needs a set or list, found `{t}`")) };
        let k = *k;
        let src = Box::new(c);
        let row = self.slot();
        let mut inner = sc.to_vec();
        inner.push(Scope::Row(k.elem.clone(), row));
        if let Some(a) = alias {
            inner.push(Scope::Var(a.into(), k.elem.clone(), row, true));
        }
        let like = |elem: Ty| -> Ty { Coll { elem, ..k.clone() }.into() };
        let rec = self.schema.record(&k.elem);
        let need_rec = || match &rec {
            Some(r) => Ok(r),
            None => err(pos, format!("`{word}` needs records, found `{}`", k.elem)),
        };
        let ext = |n: &str, t: Ty| -> Result<Ty> {
            let mut r = need_rec()?.clone();
            if r.fields.iter().any(|f| f.0 == n) {
                return err(pos, format!("field `{n}` already exists"));
            }
            r.fields.push((n.into(), t));
            narrow(&r, pos)?;
            Ok(Ty::Record(r))
        };
        let keyed = || {
            if k.keys.is_empty() {
                let m = format!(
                    "`{word}` after the key was lost, so equal rows may have merged; keep the key or add `distinct`"
                );
                return err(pos, m);
            }
            Ok(())
        };
        let once = |s: Source, pos: Pos| {
            let Source::Shared(what, r) = s else { return Ok(()) };
            let fix = "add it up where each value stands once, or wrap it in `repeated(...)` if you mean this";
            err(pos, format!("`{word}` would count a value more than once: {what} {}; {fix}", r.why))
        };
        let must_be_set = || {
            if k.list { err(pos, format!("`{word}` needs a set, not a list")) } else { Ok(()) }
        };
        let must_be_list = || {
            if k.list { Ok(()) } else { err(pos, format!("`{word}` needs a sorted list; add `sort` first")) }
        };
        let ends_in = |name: &str, t: &Ty| {
            if st.dedent && matches!(t, Ty::Coll(_)) {
                return err(pos, format!("the next stage could belong to `{name}`; write `end {name}` before it"));
            }
            Ok(())
        };
        match &st.kind {
            StageKind::Where(p) => {
                let (u, x, _) = self.expr(p, &inner)?;
                self.want(&u, &Ty::Bool, p.pos, "the condition of `where`")?;
                Ok((like(k.elem.clone()), Core::Where(src, row, x.into())))
            }
            StageKind::With(n, e) => {
                need_rec()?;
                let (u, x, _) = self.expr(e, &inner)?;
                ends_in(n, &u)?;
                self.defined(pos, &u);
                let repeats = Finder::new(row, &k).extended(n, &x);
                let apart = Finder::apart(row, &k).map(|mut f| f.extended(n, &x));
                let t = Coll { elem: ext(n, u)?, repeats, apart, ..k.clone() };
                Ok((t.into(), Core::With(src, row, n.clone(), x.into())))
            }
            StageKind::Select(fs) => {
                need_rec()?;
                let mut out = vec![];
                for (n, e) in fs {
                    self.before(e, None, fs.iter().map(|f| &f.0).filter(|_| n.is_empty()));
                    let (u, x, p) = self.expr(e, &inner)?;
                    self.defined(e.pos, &u);
                    out.push((n.clone(), u, x, p));
                }
                if let Some((n, u, ..)) = out.last() {
                    ends_in(n, u)?;
                }
                // Where a path of the old row can be found in the new one.
                let moved = |p: &str| -> Option<String> {
                    out.iter().find_map(|(n, _, _, q)| {
                        let q = q.as_deref()?;
                        if q == p {
                            return Some(n.clone());
                        }
                        let rest = if q.is_empty() { Some(p) } else { p.strip_prefix(q)?.strip_prefix('.') };
                        rest.map(|r| format!("{n}.{r}"))
                    })
                };
                let all = |ps: &Fields| ps.iter().map(|p| moved(p)).collect::<Option<Fields>>();
                let keys: std::collections::BTreeSet<Fields> = k.keys.iter().filter_map(all).collect();
                let mut r = Record::default();
                let mut cs = vec![];
                let mut found = [Some(Finder::new(row, &k)), Finder::apart(row, &k)].map(|f| {
                    let mut f = f?;
                    let mut repeats = Repeats::new();
                    for (n, _, x, _) in &out {
                        for (p, mut r) in f.field(n, x) {
                            r.by = r.by.and_then(|by| all(&by));
                            repeats.insert(p, r);
                        }
                    }
                    Some(repeats)
                });
                let (repeats, apart) = (found[0].take().unwrap(), found[1].take());
                for (n, u, x, _) in &out {
                    let mut u = u.clone();
                    if let Ty::Coll(c) = &mut u {
                        c.via = c.via.take().and_then(|(a, b)| Some((a, moved(&b)?)));
                        c.det = c.det.take().and_then(|d| all(&d));
                    }
                    r.fields.push((n.clone(), u));
                    cs.push((n.clone(), x.clone()));
                }
                narrow(&r, pos)?;
                let det = if keys.is_empty() { None } else { k.det.clone() };
                let t = Coll { list: k.list, elem: Ty::Record(r), keys, det, via: None, repeats, apart };
                Ok((t.into(), Core::Select(src, row, cs)))
            }
            StageKind::Group(e, n) => {
                must_be_set()?;
                need_rec()?;
                let (u, x, p) = self.expr(e, &inner)?;
                self.comparable(&u, e.pos)?;
                self.defined(pos, &u);
                if n == "rows" {
                    return err(pos, "a group key cannot be called `rows`");
                }
                let rows = Coll { det: Some([n.clone()].into()), via: p.map(|p| (p, n.clone())), ..k.clone() };
                let fields = vec![(n.clone(), u), ("rows".to_string(), rows.into())];
                let elem = Ty::Record(Record { fields, virt: Fields::new() });
                let mut t = Coll { elem, det: None, via: None, repeats: Repeats::new(), ..k.clone() };
                (t.keys, t.apart) = ([[n.clone()].into()].into(), Some(Repeats::new()));
                Ok((t.into(), Core::Group(src, row, x.into(), n.clone())))
            }
            StageKind::Flatten(e, n) => {
                must_be_set()?;
                need_rec()?;
                let (u, x, _) = self.expr(e, &inner)?;
                // A loose reference gives the row it finds, or nothing.
                let (u, x) = match u {
                    Ty::Loose(t) => (Ty::Row(t.clone()).opt(), Core::DerefLoose(x.into(), t)),
                    u => (u, x),
                };
                let core = |x: Core, opt| Core::Flatten(src, row, x.into(), n.clone(), opt);
                match u {
                    Ty::Option(u) => {
                        self.defined(pos, &u);
                        let elem = ext(n, *u)?;
                        let repeats = Finder::new(row, &k).extended(n, &x);
                        let apart = Finder::apart(row, &k).map(|mut f| f.extended(n, &x));
                        Ok((Coll { elem, det: None, via: None, repeats, apart, ..k.clone() }.into(), core(x, true)))
                    }
                    Ty::Coll(u) => {
                        self.defined(pos, &u.elem);
                        let mut keys = std::collections::BTreeSet::new();
                        for a in &k.keys {
                            for b in &u.keys {
                                let mut c: Fields = match &u.det {
                                    Some(d) if d.is_subset(a) => a - d,
                                    _ => a.clone(),
                                };
                                c.extend(b.iter().map(|x| join_path(n, x)));
                                if let Some((p, q)) = &u.via {
                                    let p = join_path(n, p);
                                    if c.contains(&p) {
                                        let mut c = c.clone();
                                        c.remove(&p);
                                        c.insert(q.clone());
                                        keys.insert(c);
                                    }
                                }
                                keys.insert(c);
                            }
                        }
                        let fields = &need_rec()?.fields;
                        let whole = if let Ty::Row(t) = &u.elem { self.schema.table(t) } else { None };
                        let whole = whole.map(|t| t.key_set());
                        let whole = whole.as_ref();
                        let repeats = Finder::new(row, &k).flattened(n, &x, &u, whole, fields);
                        let apart = Finder::apart(row, &k).map(|mut f| f.flattened(n, &x, &u, whole, fields));
                        let elem = ext(n, u.elem)?;
                        let t = Coll { list: false, elem, keys, det: None, via: None, repeats, apart };
                        Ok((t.into(), core(x, false)))
                    }
                    u => {
                        let hint = if is_json(&u) { "; list its parts with `.items()` or `.entries()`" } else { "" };
                        err(e.pos, format!("`flatten` needs a set, list or option, found `{u}`{hint}"))
                    }
                }
            }
            StageKind::Expand(e, depth, to) => {
                let Ty::Row(table) = &k.elem else {
                    return err(pos, "`expand` starts from stored rows, with no added or dropped fields");
                };
                must_be_set()?;
                let (u, step, _) = self.expr(e, &inner)?;
                if !matches!(&u, Ty::Coll(c) if !c.list && c.elem == k.elem) {
                    return err(e.pos, format!("`expand` must step to stored `{table}` rows, found `{u}`"));
                }
                let limit = match to {
                    None => None,
                    Some(l) => {
                        let (t, c, _) = self.expr(l, sc)?;
                        self.want(&t, &Ty::Int, l.pos, "the limit after `to`")?;
                        Some(c)
                    }
                };
                self.defined(pos, &Ty::Int);
                let elem = if let Some(d) = depth { ext(d, Ty::Int)? } else { k.elem.clone() };
                let key = self.schema.table(table).unwrap().key_set();
                let x = Expand { table: table.clone(), start: *src, row, step, depth: depth.clone(), limit };
                Ok((Ty::set(elem, [key]), Core::Expand(x.into())))
            }
            StageKind::Distinct => {
                // Of a list it gives the set of its rows.
                let mut c = k.clone();
                c.list = false;
                if c.keys.is_empty() && c.apart.is_none() {
                    c.apart = Some(c.repeats.clone());
                }
                match &rec {
                    Some(r) => {
                        let real: Vec<_> = r.fields.iter().map(|f| &f.0).filter(|f| !r.virt.contains(*f)).collect();
                        c.repeats = repeat::distinct(&c.repeats, &real);
                        c.keys.insert(real.into_iter().cloned().collect());
                    }
                    None => {
                        c.keys.insert([String::new()].into());
                    }
                }
                Ok((c.into(), Core::Distinct(src)))
            }
            StageKind::Set(op, e) => {
                must_be_set()?;
                let (u, x, _) = self.expr(e, sc)?;
                let mut k = k.clone();
                let filled = match (op, &u) {
                    (SetOp::Union, Ty::Coll(u)) if !u.list => self.schema.filled(&k.elem, &u.elem),
                    _ => None,
                };
                let fits = filled.is_some() || self.schema.same(&k.clone().into(), &u);
                k.elem = filled.unwrap_or(k.elem);
                let me: Ty = k.clone().into();
                if !fits {
                    return err(pos, format!("`{word}` needs two sets of the same type, found `{me}` and `{u}`"));
                }
                let t = match (op, u) {
                    (SetOp::Union, Ty::Coll(u)) => {
                        let mut apart = None;
                        if k.apart.is_some() || u.apart.is_some() {
                            let mut all = k.apart.as_ref().unwrap_or(&k.repeats).clone();
                            all.extend(u.apart.as_ref().unwrap_or(&u.repeats).clone());
                            apart = Some(all);
                        }
                        let mut repeats = k.repeats.clone();
                        repeats.extend(u.repeats);
                        Coll { keys: Default::default(), det: None, via: None, repeats, apart, ..k.clone() }.into()
                    }
                    _ => me,
                };
                Ok((t, Core::Set(*op, src, x.into())))
            }
            StageKind::Sort(keys) => {
                let mut out = vec![];
                for (e, desc) in keys {
                    let (u, x, _) = self.expr(e, &inner)?;
                    self.comparable(&u, e.pos)?;
                    if matches!(u, Ty::Coll(_) | Ty::Record(_) | Ty::Row(_)) {
                        return err(e.pos, format!("cannot sort by `{u}`"));
                    }
                    out.push((x, *desc));
                }
                Ok((Coll { list: true, ..k.clone() }.into(), Core::Sort(src, row, out)))
            }
            StageKind::Take(e) => {
                must_be_list()?;
                let (u, x, _) = self.expr(e, sc)?;
                self.want(&u, &Ty::Int, e.pos, "the number after `take`")?;
                Ok((like(k.elem.clone()), Core::Take(src, x.into())))
            }
            StageKind::Skip(e) => {
                must_be_list()?;
                let (u, x, _) = self.expr(e, sc)?;
                self.want(&u, &Ty::Int, e.pos, "the number after `skip`")?;
                Ok((like(k.elem.clone()), Core::Skip(src, x.into())))
            }
            StageKind::Number(n, shared) => {
                must_be_list()?;
                Ok((like(ext(n, Ty::Int)?), Core::Number(src, n.clone(), *shared)))
            }
            StageKind::First => {
                must_be_list()?;
                Ok((k.elem.clone().opt(), Core::First(src)))
            }
            StageKind::Lag(n) => {
                must_be_list()?;
                let mut c = k.clone();
                self.defined(pos, &k.elem.clone().opt());
                c.elem = ext(n, k.elem.clone().opt())?;
                let before =
                    |all: &Repeats| -> Vec<_> { all.iter().map(|(p, r)| (join_path(n, p), r.clone())).collect() };
                c.repeats.extend(before(&k.repeats));
                c.apart.iter_mut().for_each(|a| a.extend(before(k.apart.as_ref().unwrap())));
                Ok((c.into(), Core::Lag(src, n.clone())))
            }
            StageKind::Scan(n, a, e) => {
                must_be_list()?;
                keyed()?;
                let (mut acc, start, _) = self.expr(a, sc)?;
                ext(n, acc.clone())?;
                let s = self.slot();
                let mut step = Core::None;
                if written(a) {
                    // `scan total = 0 then total + price` starts as whatever type `price` has.
                    let mut sc = inner.clone();
                    sc.push(Scope::Var(n.clone(), acc.clone(), s, false));
                    if self.expr(e, &sc).is_err() {
                        let all: Vec<Ty> = self.schema.types.iter().filter_map(|t| self.schema.named(&t.0)).collect();
                        let all: Vec<Ty> = all.iter().map(|t| self.adopt(a, acc.clone(), t)).collect();
                        for t in all.into_iter().filter(|t| *t != acc) {
                            *sc.last_mut().unwrap() = Scope::Var(n.clone(), t.clone(), s, false);
                            if self.expr(e, &sc).is_ok_and(|r| r.0 == t) {
                                acc = t;
                                break;
                            }
                        }
                    }
                }
                for _ in 0..2 {
                    let mut sc = inner.clone();
                    sc.push(Scope::Var(n.clone(), acc.clone(), s, false));
                    let (u, x, _) = self.expr(e, &sc)?;
                    let Some(j) = self.schema.join(&acc, &u) else {
                        return err(e.pos, format!("`scan` starts as `{acc}` but steps to `{u}`"));
                    };
                    (acc, step) = (j, x);
                }
                self.defined(pos, &acc);
                once(Finder::new(row, &k).added(&step, s), e.pos)?;
                Ok((like(ext(n, acc)?), Core::Scan(src, row, s, n.clone(), start.into(), step.into())))
            }
            StageKind::Agg(a, e) => {
                if matches!(a, Agg::Count | Agg::Sum | Agg::Avg) {
                    keyed()?;
                }
                let Some(e) = e else {
                    let t = if *a == Agg::Count { Ty::Int } else { Ty::Bool };
                    return Ok((t, Core::Fold(*a, src, row, None)));
                };
                let (u, x, _) = self.expr(e, &inner)?;
                let t = match a {
                    Agg::Any | Agg::All => {
                        self.want(&u, &Ty::Bool, e.pos, &format!("the test inside `{word}`"))?;
                        Ty::Bool
                    }
                    Agg::Sum | Agg::Avg => {
                        self.number(&u, e.pos, &format!("`{word}`"))?;
                        once(Finder::new(row, &k).source(&x), e.pos)?;
                        match (a, &u) {
                            (Agg::Sum, _) => u,
                            (_, Ty::Named(_, of)) if **of == Ty::Decimal => u.opt(),
                            _ => Ty::Decimal.opt(),
                        }
                    }
                    _ => {
                        self.comparable(&u, e.pos)?;
                        if matches!(u, Ty::Option(_) | Ty::Coll(_) | Ty::Record(_) | Ty::Row(_)) {
                            return err(e.pos, format!("`{word}` needs plain values, found `{u}`"));
                        }
                        u.opt()
                    }
                };
                Ok((t, Core::Fold(*a, src, row, Some(x.into()))))
            }
            StageKind::Call(..) => unreachable!(),
        }
    }
}

/// Rows made of each other can double in size with each stage, so a short query could be endless work.
fn narrow(r: &Record, pos: Pos) -> Result<()> {
    fn count(t: &Ty, left: &mut usize) {
        match t {
            _ if *left == 0 => {}
            Ty::Option(t) => count(t, left),
            Ty::Coll(c) => count(&c.elem, left),
            Ty::Record(r) => r.fields.iter().for_each(|f| {
                *left = left.saturating_sub(1);
                count(&f.1, left)
            }),
            _ => {}
        }
    }
    let mut left = WIDEST;
    r.fields.iter().for_each(|f| count(&f.1, &mut left));
    if left == 0 {
        return err(pos, format!("rows with more than {WIDEST} fields inside each other are too large to run"));
    }
    Ok(())
}

/// Whether a value is written out, and not read or worked out from something.
fn written(e: &Expr) -> bool {
    match &e.kind {
        ExprKind::Lit(_) | ExprKind::None => true,
        ExprKind::Some(e) | ExprKind::Neg(e) => written(e),
        ExprKind::Bin(_, a, b) => written(a) && written(b),
        _ => false,
    }
}

/// How to bring two types together, where one of them has a name.
fn hint(a: &Ty, b: &Ty) -> String {
    let inner = |t: &Ty| if let Ty::Option(t) = t { (**t).clone() } else { t.clone() };
    match (inner(a), inner(b)) {
        (Ty::Named(n, x), Ty::Named(m, y)) if n != m && x == y => {
            format!("; they mean different things, and `{x}(…)` gives the plain value of either")
        }
        (Ty::Named(n, x), t) | (t, Ty::Named(n, x)) if *x == t || (*x == Ty::Decimal && t == Ty::Int) => {
            format!("; write `{n}(…)` around the `{t}` if it is one")
        }
        _ => String::new(),
    }
}

fn is_json(t: &Ty) -> bool {
    matches!(t, Ty::Json) || matches!(t, Ty::Option(t) if **t == Ty::Json)
}

fn no_json(n: &str, ts: &[Ty]) -> String {
    let given: Vec<_> = ts.iter().map(|t| t.to_string()).collect();
    let all = "text, int, decimal, bool, date, instant, kind, get, at, items, entries";
    format!("no function `{n}` for ({}); `Json` has {all}", given.join(", "))
}

/// `e?.f` is an option already when the field is one.
fn lift(t: Ty, c: Core) -> (Ty, Core) {
    if matches!(t, Ty::Option(_)) { (t, c) } else { (t.opt(), Core::Some(c.into())) }
}

/// Which keys hold depends on the branch taken, so a merged collection claims none.
fn drop_keys(t: Ty) -> Ty {
    match t {
        Ty::Coll(c) => Coll { keys: Default::default(), det: None, via: None, ..*c }.into(),
        Ty::Option(t) => drop_keys(*t).opt(),
        t => t,
    }
}

fn names(r: &Record) -> String {
    r.fields.iter().map(|f| f.0.as_str()).collect::<Vec<_>>().join(", ")
}

fn stage_name(s: &StageKind) -> &str {
    match s {
        StageKind::Where(_) => "where",
        StageKind::With(..) => "with",
        StageKind::Select(_) => "select",
        StageKind::Group(..) => "group",
        StageKind::Flatten(..) => "flatten",
        StageKind::Distinct => "distinct",
        StageKind::Set(SetOp::Union, _) => "union",
        StageKind::Set(SetOp::Minus, _) => "minus",
        StageKind::Set(SetOp::Intersect, _) => "intersect",
        StageKind::Sort(_) => "sort",
        StageKind::Take(_) => "take",
        StageKind::Skip(_) => "skip",
        StageKind::Number(_, shared) => {
            if *shared {
                "rank"
            } else {
                "number"
            }
        }
        StageKind::First => "first",
        StageKind::Scan(..) => "scan",
        StageKind::Lag(_) => "lag",
        StageKind::Expand(..) => "expand",
        StageKind::Agg(a, _) => match a {
            Agg::Count => "count",
            Agg::Sum => "sum",
            Agg::Min => "min",
            Agg::Max => "max",
            Agg::Avg => "avg",
            Agg::Any => "any",
            Agg::All => "all",
            Agg::Empty => "empty",
        },
        StageKind::Call(n, _) => n,
    }
}
