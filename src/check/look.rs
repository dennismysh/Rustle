//! What an editor asks about a program that may be unfinished or wrong: what each name in it stands for, and what could
//! be written where it breaks off.
//!
//! The checker does the work, as for a program that runs. While it looks, a mistake doesn't stop it: a part that can't
//! be understood gets the type `Never`, and a stage that doesn't fit is passed over.
use super::{Checker, Path, Schema, Scope, rules};
use super::{Coll, Fields, Record, Ty, err};
use crate::core::Core;
use crate::error::{Pos, Result};
use crate::syntax::ast::*;

/// What stands at a place in a program.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum What {
    /// A row, or a value that a part of the program gave a name.
    Name,
    Field,
    Param,
    Let,
    Metric,
    Function,
    Table,
    Case,
    /// A stage. The type is what it gives.
    Stage,
    /// The place of a stage, or of a field's value. The type is that of the name it defines.
    Defined,
    /// The first stage after `rows as r`. The type is that of a row.
    Row,
}

#[derive(Clone, Debug)]
pub struct Note {
    pub pos: Pos,
    pub what: What,
    pub ty: Ty,
}

/// A name that fits where the program breaks off, as it has to be written.
#[derive(Clone, Debug)]
pub struct Offer {
    pub name: String,
    pub what: What,
    pub ty: Option<Ty>,
}

/// What kind of thing is missing where the program breaks off.
#[derive(Clone, Debug)]
pub enum Spot {
    Value,
    /// Something of a value of this type.
    Member(Ty),
    /// A stage for this.
    Stage(Ty),
    /// A case, in a `match`.
    Arm,
    /// The name of a field, in a value written out.
    Named,
    /// A value written out.
    Written,
}

#[derive(Clone, Debug, Default)]
pub struct Look {
    pub schema: Schema,
    pub notes: Vec<Note>,
    pub spot: Option<Spot>,
    pub offers: Vec<Offer>,
}

#[derive(Default)]
pub(super) struct Seen {
    notes: Vec<Note>,
    found: Option<(Spot, Vec<Offer>)>,
    /// What the missing value is compared with.
    expected: Option<Ty>,
    /// Fields that the record there has already.
    taken: Vec<String>,
}

fn missing(e: &Expr) -> bool {
    matches!(&e.kind, ExprKind::Name(n) if n.is_empty())
}

pub fn look(d: &Program) -> Look {
    let mut d = d.clone();
    let schema = loop {
        if let Ok(s) = Schema::new(&d) {
            break s;
        }
        // Without the table that is wrong, or without the last one if several are.
        let without = |i: usize| {
            let mut d = d.clone();
            d.tables.remove(i);
            d
        };
        let alone = (0..d.tables.len()).rev().map(without).find(|d| Schema::new(d).is_ok());
        d = alone.unwrap_or_else(|| without(d.tables.len() - 1));
    };
    let asking = rules::asking(&d, &schema).unwrap_or(None);
    let mut c = Checker::new(&d, schema, asking);
    c.look = Some(Default::default());
    c.all(&d);
    let seen = c.look.take().unwrap();
    let (spot, offers) = seen.found.map_or((None, vec![]), |(s, o)| (Some(s), o));
    Look { schema: c.schema, notes: seen.notes, spot, offers }
}

impl<'a> Checker<'a> {
    /// Looks at every definition, also those that nothing uses.
    fn all(&mut self, d: &'a Program) {
        for p in &d.params {
            if let Some(e) = &p.default {
                self.alone("", e, &[]);
            }
            if let Ok(ty) = self.schema.ty(&p.ty) {
                self.params.push((p.name.clone(), ty));
            }
        }
        for f in &d.functions {
            let mut sc = vec![];
            for (n, t) in &f.params {
                let ty = assumed(&self.schema, t).unwrap_or(Ty::Never);
                sc.push(Scope::Var(n.clone(), ty, self.slot(), false));
            }
            self.alone(&f.name, &f.body, &sc);
        }
        // A rule or a question can't use parameters.
        let params = std::mem::take(&mut self.params);
        self.rule = true;
        for r in &d.rules {
            let row = Scope::Row(Ty::Row(r.table.clone()), self.slot());
            self.alone("", &r.test, &[row]);
        }
        self.rule = false;
        let asking = self.asking.take();
        for a in &d.asks {
            self.alone("", &a.rows, &[]);
        }
        (self.params, self.asking) = (params, asking);
        let named = d.lets.iter().map(|l| (&l.0, &l.1)).chain(d.metrics.iter().map(|m| (&m.name, &m.body)));
        for (n, e) in named {
            if let Some(ty) = self.alone(n, e, &[]) {
                self.defined(e.pos, &ty);
            }
        }
        let ty = d.main.as_ref().and_then(|e| self.alone("", e, &[]));
        for g in d.given.iter().chain(d.tests.iter().flat_map(|t| &t.given)) {
            let table = self.schema.table(&g.name).map(|t| Ty::set(Ty::Row(t.name.clone()), []));
            let param = self.params.iter().find(|p| p.0 == g.name).map(|p| p.1.clone());
            if let Some(ty) = table.or(param) {
                self.written(&g.value, &ty);
            }
        }
        if let Some(ty) = ty {
            d.tests.iter().for_each(|t| self.written(&t.expect, &ty));
        }
    }

    /// Looks at one definition, by its name.
    fn alone(&mut self, name: &str, e: &Expr, sc: &[Scope]) -> Option<Ty> {
        if self.found() {
            return None;
        }
        self.stack.push(name.into());
        let r = self.expr(e, sc);
        self.stack.pop();
        r.ok().map(|r| r.0)
    }

    fn found(&self) -> bool {
        self.look.as_ref().is_some_and(|l| l.found.is_some())
    }

    fn note(&mut self, pos: Pos, what: What, ty: &Ty) {
        if let Some(l) = &mut self.look
            && *ty != Ty::Never
        {
            l.notes.push(Note { pos, what, ty: ty.clone() });
        }
    }

    /// Notes the type of the name that the stage or the field at this place defines.
    pub(super) fn defined(&mut self, pos: Pos, ty: &Ty) {
        self.note(pos, What::Defined, ty);
    }

    /// Says what is known about a value that comes next, in case it is the one still to be written.
    pub(super) fn before<'b>(&mut self, e: &Expr, like: Option<&Ty>, taken: impl Iterator<Item = &'b String>) {
        if let Some(l) = &mut self.look
            && missing(e)
        {
            l.expected = like.cloned();
            l.taken = taken.filter(|n| !n.is_empty()).cloned().collect();
        }
    }

    fn offer<T>(&mut self, spot: Spot, offers: Vec<Offer>) -> Result<T> {
        self.look.as_mut().unwrap().found = Some((spot, offers));
        err(Pos::default(), "this is where the program breaks off")
    }

    /// Checks an expression, whatever is wrong with it.
    pub(super) fn looked(&mut self, e: &Expr, sc: &[Scope]) -> Result<(Ty, Core, Path)> {
        if missing(e) {
            let offers = self.values(sc);
            return self.offer(Spot::Value, offers);
        }
        if let ExprKind::Get(x, f, ..) = &e.kind
            && f.is_empty()
        {
            if matches!(&x.kind, ExprKind::Name(n) if n == "db") {
                let table = |t: &super::Table| Offer { name: t.name.clone(), what: What::Table, ty: None };
                let tables = self.schema.tables.iter().map(table).collect();
                return self.offer(Spot::Member(Ty::Never), tables);
            }
            let t = self.expr(x, sc)?.0;
            let offers = self.members(&t);
            return self.offer(Spot::Member(t), offers);
        }
        let r = self.typed(e, sc);
        if self.found() {
            return r;
        }
        let Ok(r) = r else { return Ok((Ty::Never, Core::None, None)) };
        match &e.kind {
            ExprKind::Name(n) => self.note(e.pos, self.what(n, &r.1), &r.0),
            ExprKind::Get(_, _, _, at) => self.note(*at, What::Field, &r.0),
            ExprKind::Method(.., at) => self.note(*at, What::Function, &r.0),
            ExprKind::Call(..) => self.note(e.pos, What::Function, &r.0),
            _ => {}
        }
        Ok(r)
    }

    /// What a name stands for, by what the checker made of it.
    fn what(&self, n: &str, c: &Core) -> What {
        match c {
            Core::Var(_) if self.given.as_ref().is_some_and(|g| g.0 == n) => What::Table,
            Core::Var(_) => What::Name,
            Core::Get(..) => What::Field,
            Core::Param(_) => What::Param,
            _ if self.d.lets.iter().any(|l| l.0 == n) => What::Let,
            _ if self.d.metrics.iter().any(|m| m.name == n) => What::Metric,
            Core::Table(_) => What::Table,
            Core::Case(..) => What::Case,
            _ => What::Param,
        }
    }

    /// Checks a stage, or passes over it.
    pub(super) fn looked_stage(
        &mut self,
        st: &Stage,
        t: Ty,
        c: Core,
        sc: &[Scope],
        alias: Option<&str>,
    ) -> Result<(Ty, Core)> {
        if let (Some(_), Ty::Coll(k)) = (alias, &t) {
            self.note(st.pos, What::Row, &k.elem);
        }
        if matches!(&st.kind, StageKind::Call(n, _) if n.is_empty()) {
            let offers = self.stages(&t, &c, st.pos);
            return self.offer(Spot::Stage(t), offers);
        }
        let as_it_was = (t.clone(), c.clone());
        match self.stage(st, t, c, sc, alias) {
            Err(e) if self.found() => Err(e),
            Err(_) => Ok(as_it_was),
            Ok(r) => {
                self.note(st.pos, What::Stage, &r.0);
                Ok(r)
            }
        }
    }

    /// The names that can be used here.
    fn values(&mut self, sc: &[Scope]) -> Vec<Offer> {
        // Names are tried out as if this was a program to run.
        let mut look = self.look.take().unwrap();
        let taken = std::mem::take(&mut look.taken);
        let mut out = vec![];
        if let Some(t) = look.expected.take() {
            self.literals(&t, &mut out);
        }
        let row = sc.iter().rev().find_map(|x| if let Scope::Row(t, _) = x { Some(t) } else { None });
        let fields: Vec<_> = row.and_then(|t| self.schema.record(t)).map_or(vec![], |r| r.fields);
        let d = self.d;
        let vars = sc.iter().rev().filter_map(|x| if let Scope::Var(n, ..) = x { Some(n.clone()) } else { None });
        let near: Vec<_> = fields.iter().map(|f| f.0.clone()).filter(|f| !taken.contains(f)).chain(vars).collect();
        let far = d.params.iter().map(|p| &p.name).chain(self.asking.iter().map(|a| &a.0));
        let far = far.chain(d.lets.iter().map(|l| &l.0)).cloned();
        let metrics = d.metrics.iter().map(|m| m.name.clone());
        // Without a row there is nothing to compare a case with.
        let cases = self.schema.enums.iter().filter(|_| row.is_some()).flat_map(|e| e.1.clone());
        let tables = self.schema.tables.iter().map(|t| t.name.clone());
        let all: Vec<_> = near
            .into_iter()
            .chain(row.map(|_| "this".into()))
            .chain(far)
            .chain(tables)
            .chain(metrics)
            .chain(cases)
            .collect();
        for n in all {
            if out.iter().any(|o: &Offer| o.name == n || o.name.strip_prefix("this.") == Some(&n)) {
                continue;
            }
            if let Ok((t, c, _)) = self.name(&n, sc, Pos::default()) {
                out.push(Offer { what: self.what(&n, &c), ty: Some(t), name: n });
            } else if let Some((_, t)) = fields.iter().find(|f| f.0 == n)
                && self.schema.table(&n).is_some()
            {
                out.push(Offer { name: format!("this.{n}"), what: What::Field, ty: Some(t.clone()) });
                out.push(Offer { name: format!("db.{n}"), what: What::Table, ty: None });
            }
        }
        for f in &d.functions {
            if !self.stack.contains(&f.name) {
                out.push(Offer { name: f.name.clone(), what: What::Function, ty: None });
            }
        }
        self.look = Some(look);
        out
    }

    /// The names that stand for a value of this type.
    fn literals(&self, t: &Ty, out: &mut Vec<Offer>) {
        let mut add = |name: &str| out.push(Offer { name: name.into(), what: What::Case, ty: Some(t.clone()) });
        match t {
            Ty::Enum(e) => self.schema.cases(e).iter().for_each(|c| add(c)),
            Ty::Bool => ["true", "false"].into_iter().for_each(add),
            Ty::Option(_) => add("none"),
            _ => {}
        }
    }

    /// The fields that can be read from a value of this type.
    fn members(&self, t: &Ty) -> Vec<Offer> {
        let there = if let Ty::Option(t) = t { t } else { t };
        let row = match there {
            Ty::Id(n) | Ty::Loose(n) => Ty::Row(n.clone()),
            t => t.clone(),
        };
        let fields = match &row {
            Ty::Int => ["days", "hours", "minutes"].map(|f| (f.to_string(), Ty::Duration)).to_vec(),
            t => self.schema.record(t).map_or(vec![], |r| r.fields),
        };
        fields.into_iter().map(|(name, t)| Offer { name, what: What::Field, ty: Some(t) }).collect()
    }

    /// The program's own functions and metrics that can follow these rows.
    fn stages(&mut self, t: &Ty, c: &Core, pos: Pos) -> Vec<Offer> {
        let look = self.look.take();
        let d = self.d;
        let mut out = vec![];
        for m in d.metrics.iter().filter(|m| !m.name.is_empty()) {
            if let Ok((t, _)) = self.measure(&m.name, t.clone(), c.clone(), pos) {
                out.push(Offer { name: m.name.clone(), what: What::Metric, ty: Some(t) });
            }
        }
        for f in &d.functions {
            let first = f.params.first().is_some_and(|p| self.fits(t, &p.1, pos, "").is_ok());
            if first && !self.stack.contains(&f.name) {
                out.push(Offer { name: f.name.clone(), what: What::Function, ty: None });
            }
        }
        self.look = look;
        out
    }

    /// Offers the cases of a `match` that have no arm yet.
    pub(super) fn arms<T>(&mut self, t: &Ty, cases: &[String], seen: &[u32]) -> Result<T> {
        let left = cases.iter().enumerate().filter(|(i, _)| !seen.contains(&(*i as u32)));
        let offers = left.map(|(_, n)| Offer { name: n.clone(), what: What::Case, ty: Some(t.clone()) }).collect();
        self.offer(Spot::Arm, offers)
    }

    /// Looks at a value written out, of this type.
    fn written(&mut self, v: &Value, t: &Ty) {
        if self.found() {
            return;
        }
        match (&v.kind, t) {
            (ValueKind::Word(w), _) if w.is_empty() => {
                let mut out = vec![];
                self.literals(t, &mut out);
                if let Ty::Option(t) = t {
                    self.literals(t, &mut out);
                }
                _ = self.offer::<()>(Spot::Written, out);
            }
            (_, Ty::Option(t)) => self.written(v, t),
            (ValueKind::List(all), Ty::Coll(k)) => all.iter().for_each(|v| self.written(v, &k.elem)),
            (ValueKind::Record(all), t) => {
                let Some(r) = self.schema.record(t) else { return };
                let real = || r.fields.iter().filter(|f| !r.virt.contains(&f.0));
                for (_, n, v) in all {
                    if n.is_empty() {
                        let left = real().filter(|f| !all.iter().any(|x| x.1 == f.0));
                        let field =
                            |f: &(String, Ty)| Offer { name: f.0.clone(), what: What::Field, ty: Some(f.1.clone()) };
                        _ = self.offer::<()>(Spot::Named, left.map(field).collect());
                        return;
                    }
                    if let Some((_, t)) = real().find(|f| f.0 == *n) {
                        self.written(v, t);
                    }
                }
            }
            _ => {}
        }
    }
}

/// The type a function's parameter has inside it, if it gets just what it asks for.
pub(super) fn assumed(s: &Schema, t: &TypeExpr) -> Option<Ty> {
    Some(match t {
        TypeExpr::Name(_, n) if s.table(n).is_some() => Ty::Row(n.clone()),
        TypeExpr::Option(t) => assumed(s, t)?.opt(),
        TypeExpr::Set(of) | TypeExpr::List(of) => {
            let elem = assumed(s, of)?;
            // Without a key nothing could be added up.
            let key = match &elem {
                Ty::Row(n) => s.table(n)?.key_set(),
                Ty::Record(r) => r.fields.iter().map(|f| f.0.clone()).collect(),
                _ => Default::default(),
            };
            // Records could be told apart by any one of their fields.
            let each: Vec<Fields> = match &elem {
                Ty::Record(r) => r.fields.iter().map(|f| [f.0.clone()].into()).collect(),
                _ => vec![],
            };
            match Ty::set(elem, each.into_iter().chain([key])) {
                Ty::Coll(c) => Coll { list: matches!(t, TypeExpr::List(_)), ..*c }.into(),
                t => t,
            }
        }
        TypeExpr::Record(fs, _) => {
            let fields = fs.iter().map(|(n, t)| Some((n.clone(), assumed(s, t)?))).collect::<Option<_>>()?;
            Ty::Record(Record { fields, virt: Default::default() })
        }
        t => s.ty(t).ok()?,
    })
}
