//! Finds totals that would count one value several times.
//!
//! After `orders | flatten items as i`, an order's fee stands in one row for each of its items, so adding up the
//! fee there counts it once per item. The same happens when many rows refer to one: `order_items | sum(order.fee)`.
//! A collection's type remembers which of its fields repeat, and `Source` works out where a value came from.
use super::types::*;
use crate::core::{Core, Func, Slot};
use crate::syntax::ast::Op;
use std::collections::BTreeMap;

/// The fields that repeat, by path. Everything below a path repeats with it.
pub type Repeats = BTreeMap<String, Repeat>;

#[derive(Clone, Debug, PartialEq)]
pub struct Repeat {
    /// Rows that agree on these paths hold the same value. `None` when no such paths are known.
    pub by: Option<Fields>,
    /// How the value repeats, to follow its name in a message.
    pub why: String,
}

#[derive(Clone, Debug)]
pub enum Source {
    /// The same whatever the row, such as a literal.
    Fixed,
    /// Belongs to this row, or was computed from something that does.
    Own,
    /// Can stand in several rows. The text names it.
    Shared(String, Repeat),
}
use Source::*;

impl Source {
    /// For values multiplied together: `qty * order.rate` belongs to the item.
    fn times(self, o: Source) -> Source {
        match (self, o) {
            (Own, _) | (_, Own) => Own,
            (Shared(n, a), Shared(_, b)) => {
                let by = a.by.zip(b.by).map(|(a, b)| &a | &b);
                Shared(n, Repeat { by, why: a.why })
            }
            (Fixed, s) | (s, Fixed) => s,
        }
    }
    /// For values added together, or chosen between: a total of `price + order.fee` still repeats the fee.
    fn plus(self, o: Source) -> Source {
        match (self, o) {
            (Shared(n, r), Own) | (Own, Shared(n, r)) => Shared(n, Repeat { by: None, ..r }),
            (Own, _) | (_, Own) => Own,
            (a, b) => a.times(b),
        }
    }
}

fn under<'a>(path: &'a str, top: &str) -> Option<&'a str> {
    if top.is_empty() { Some(path) } else { path.strip_prefix(top)?.strip_prefix('.') }
}

fn join(p: &str, f: &str) -> String {
    if p.is_empty() { f.into() } else { format!("{p}.{f}") }
}

/// A value's source, and its path in the row when it is stored there unchanged.
type Found = (Source, Option<String>);

pub struct Finder<'a> {
    coll: &'a Coll,
    vars: Vec<(Slot, Found)>,
}

impl<'a> Finder<'a> {
    /// Looks at expressions over one row, held in `row`, of a collection.
    pub fn new(row: Slot, coll: &'a Coll) -> Self {
        Finder { coll, vars: vec![(row, (Own, Some(String::new())))] }
    }

    pub fn source(&mut self, c: &Core) -> Source {
        self.find(c).0
    }

    fn at(&self, path: String) -> Found {
        let r = self.coll.repeats.iter().find(|(p, _)| *p == &path || under(&path, p).is_some());
        (r.map_or(Own, |(_, r)| Shared(format!("`{path}`"), r.clone())), Some(path))
    }

    fn with<T>(&mut self, s: Slot, f: Found, go: impl FnOnce(&mut Self) -> T) -> T {
        self.vars.push((s, f));
        let r = go(self);
        self.vars.pop();
        r
    }

    /// The row that a reference points at. Other rows may point there too, unless the reference is a key.
    fn deref(&mut self, c: &Core) -> Found {
        let shared =
            |name, by, on: &str| Shared(name, Repeat { by, why: format!("is shared by every row with the same {on}") });
        match self.find(c) {
            (Own, Some(p)) if self.coll.keys.iter().any(|k| k.iter().eq([&p])) => (Own, None),
            (Own, Some(p)) => (shared(format!("`{p}`"), Some([p.clone()].into()), &format!("`{p}`")), None),
            (Own, None) => (shared("the row referred to".into(), None, "reference"), None),
            (s, _) => (s, None),
        }
    }

    fn find(&mut self, c: &Core) -> Found {
        let s = match c {
            Core::Lit(_) | Core::Case(..) | Core::None | Core::Param(_) => Fixed,
            Core::Table(t) => same_everywhere(format!("`{t}`")),
            Core::Var(s) => {
                let outer = || (same_everywhere("a value from outside this query".into()), None);
                return self.vars.iter().rev().find(|v| v.0 == *s).map_or_else(outer, |v| v.1.clone());
            }
            Core::Get(x, f) => {
                return match self.find(x) {
                    (_, Some(p)) => self.at(join(&p, f)),
                    (Shared(n, r), None) => (Shared(name(&n, f), r), None),
                    found => found,
                };
            }
            Core::Deref(x, _) | Core::DerefLoose(x, _) => return self.deref(x),
            Core::Some(x) => return self.find(x),
            Core::Let(s, x, body) => {
                let x = self.find(x);
                return self.with(*s, x, |f| f.find(body));
            }
            Core::CaseOption(x, none, s, some) => {
                let x = self.find(x);
                let some = self.with(*s, x, |f| f.find(some));
                return match **none {
                    Core::None => some,
                    _ => (self.source(none).plus(some.0), None),
                };
            }
            Core::Every(_, _, a, b) => self.source(a).times(self.source(b)),
            Core::If(_, a, b) => self.source(a).plus(self.source(b)),
            Core::CaseEnum(_, arms) => arms.iter().fold(Fixed, |s, a| s.plus(self.source(&a.1))),
            Core::Bin(Op::Add | Op::Sub, a, b) => self.source(a).plus(self.source(b)),
            Core::Bin(_, a, b) => self.source(a).times(self.source(b)),
            Core::Not(x) | Core::Neg(x) | Core::Duration(x, _) => self.source(x),
            // The author has said that repeating is right.
            Core::Func(Func::Repeated, _) => Own,
            Core::Func(_, xs) => self.all(xs.iter()),
            Core::Json(x, ..) | Core::Parts(x, _) => self.source(x),
            Core::Record(fs) => self.all(fs.iter().map(|f| &f.1)),

            // A nested query belongs to the row when anything it reads does.
            Core::Where(x, s, e) | Core::With(x, s, _, e) | Core::Group(x, s, e, _) | Core::Flatten(x, s, e, ..) => {
                self.over(x, &[*s], [&**e])
            }
            Core::Select(x, s, fs) => self.over(x, &[*s], fs.iter().map(|f| &f.1)),
            Core::Sort(x, s, ks) => self.over(x, &[*s], ks.iter().map(|k| &k.0)),
            Core::Scan(x, s, acc, _, a, e) => self.over(x, &[*s, *acc], [&**a, &**e]),
            Core::Fold(_, x, s, e) => self.over(x, &[*s], e.iter().map(|e| &**e)),
            Core::Expand(x) => self.over(&x.start, &[x.row], [&x.step].into_iter().chain(&x.limit)),
            Core::Distinct(x) | Core::First(x) | Core::Lag(x, _) | Core::Number(x, ..) => self.source(x),
            Core::Set(_, a, b) | Core::Take(a, b) | Core::Skip(a, b) => self.source(a).times(self.source(b)),
        };
        (s, None)
    }

    fn all<'c>(&mut self, xs: impl IntoIterator<Item = &'c Core>) -> Source {
        xs.into_iter().fold(Fixed, |s, x| s.times(self.source(x)))
    }

    fn over<'c>(&mut self, x: &Core, slots: &[Slot], es: impl IntoIterator<Item = &'c Core>) -> Source {
        let x = self.source(x);
        let n = self.vars.len();
        self.vars.extend(slots.iter().map(|s| (*s, (Fixed, None))));
        let e = self.all(es);
        self.vars.truncate(n);
        x.times(e)
    }

    /// Whether each element of a collection turns up under one row only.
    fn owned(&mut self, c: &Core) -> bool {
        match c {
            Core::Where(x, ..)
            | Core::With(x, ..)
            | Core::Select(x, ..)
            | Core::Group(x, ..)
            | Core::Flatten(x, ..)
            | Core::Sort(x, ..)
            | Core::Scan(x, ..)
            | Core::Distinct(x)
            | Core::Take(x, _)
            | Core::Skip(x, _)
            | Core::Number(x, ..)
            | Core::Lag(x, _)
            | Core::Set(_, x, _) => self.owned(x),
            Core::Let(s, x, body) => {
                let x = self.find(x);
                self.with(*s, x, |f| f.owned(body))
            }
            Core::Expand(_) => false,
            Core::If(_, a, b) => self.owned(a) && self.owned(b),
            Core::CaseOption(x, none, s, some) => {
                let x = self.find(x);
                self.owned(none) && self.with(*s, x, |f| f.owned(some))
            }
            Core::CaseEnum(_, arms) => arms.iter().all(|a| self.owned(&a.1)),
            c => matches!(self.source(c), Own),
        }
    }

    /// What `scan` adds to its running value `acc` at each row, if adding is what it does.
    pub fn added(&mut self, step: &Core, acc: Slot) -> Source {
        fn has(c: &Core, acc: Slot) -> bool {
            match c {
                Core::Var(s) => *s == acc,
                Core::Bin(Op::Add | Op::Sub, a, b) => has(a, acc) || has(b, acc),
                _ => false,
            }
        }
        if has(step, acc) { self.with(acc, (Fixed, None), |f| f.source(step)) } else { Fixed }
    }

    /// What repeats once a field `n` is added to the row.
    pub fn extended(&mut self, n: &str, value: &Core) -> Repeats {
        let mut out = self.coll.repeats.clone();
        out.extend(self.field(n, value));
        out
    }

    /// What repeats in a field `n` that holds this value, with paths into the row it was computed from.
    pub fn field(&mut self, n: &str, value: &Core) -> Repeats {
        match self.find(value) {
            (Shared(_, r), _) => [(n.to_string(), r)].into(),
            (_, Some(p)) => {
                let inside = self.coll.repeats.iter().filter_map(|(q, r)| Some((join(n, under(q, &p)?), r.clone())));
                inside.collect()
            }
            _ => Repeats::new(),
        }
    }

    /// What repeats after `flatten value as n`, where `value` holds collections of type `of`.
    pub fn flattened(&mut self, n: &str, value: &Core, of: &Coll, fields: &[(String, Ty)]) -> Repeats {
        let why = format!("repeats for each `{n}`");
        let by = self.coll.keys.first().cloned();
        let mut out = self.coll.repeats.clone();
        for (f, _) in fields {
            out.entry(f.clone()).or_insert(Repeat { by: by.clone(), why: why.clone() });
        }
        if self.owned(value) {
            out.extend(of.repeats.iter().map(|(p, r)| (join(n, p), Repeat { by: None, why: r.why.clone() })));
        } else {
            let by = of.keys.first().map(|k| k.iter().map(|p| join(n, p)).collect());
            out.insert(n.into(), Repeat { by, why: "can turn up under several rows".into() });
        }
        out
    }
}

fn same_everywhere(name: String) -> Source {
    Shared(name, Repeat { by: Some(Fields::new()), why: "is the same in every row here".into() })
}

fn name(n: &str, f: &str) -> String {
    match n.strip_suffix('`') {
        Some(n) => format!("{n}.{f}`"),
        None => n.into(),
    }
}

/// What still repeats after `distinct`. A value no longer does once the row is only the value and what decides it.
pub fn distinct(repeats: &Repeats, fields: &[&String]) -> Repeats {
    let decided = |by: &Fields, f: &String| {
        by.contains(f) || repeats.get(f).and_then(|r| r.by.as_ref()).is_some_and(|b| b.is_subset(by))
    };
    let still = |r: &Repeat| !r.by.as_ref().is_some_and(|by| fields.iter().all(|f| decided(by, f)));
    repeats.iter().filter(|(_, r)| still(r)).map(|(p, r)| (p.clone(), r.clone())).collect()
}
