//! Finds totals that would count one value several times.
//!
//! After `orders | flatten items as i`, an order's fee stands in one row for each of its items, so adding up the
//! fee there counts it once per item. The same happens when many rows refer to one: `order_items | sum(order.fee)`.
//! A collection's type remembers which of its fields repeat, and `Source` works out where a value came from.
use super::types::*;
use crate::core::{Core, Func, Slot};
use crate::syntax::ast::{Op, SetOp};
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
            // Once for each pair is still too often for either.
            (Shared(n, a), Shared(_, b)) if a.by != b.by => Shared(n, Repeat { by: None, ..a }),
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

struct Known<'a> {
    slot: Slot,
    found: Found,
    /// What it stands for, if that is known.
    is: Option<&'a Core>,
}

pub struct Finder<'a> {
    repeats: &'a Repeats,
    /// Sets of paths that no two rows share.
    keys: Vec<&'a Fields>,
    vars: Vec<Known<'a>>,
    /// How many more times to look inside a record, since records made from each other can be endless work.
    left: usize,
}

impl<'a> Finder<'a> {
    /// Looks at expressions over one row, held in `row`, of a collection.
    pub fn new(row: Slot, coll: &'a Coll) -> Self {
        Self::over_rows(row, &coll.repeats, coll.keys.iter().collect())
    }

    /// The same for several such collections put together, if that makes a difference.
    pub fn apart(row: Slot, coll: &'a Coll) -> Option<Self> {
        Some(Self::over_rows(row, coll.apart.as_ref()?, vec![]))
    }

    fn over_rows(row: Slot, repeats: &'a Repeats, keys: Vec<&'a Fields>) -> Self {
        let row = Known { slot: row, found: (Own, Some(String::new())), is: None };
        Finder { repeats, keys, vars: vec![row], left: 10_000 }
    }

    pub fn source(&mut self, c: &'a Core) -> Source {
        self.find(c).0
    }

    fn at(&self, path: String) -> Found {
        // The longest path says most about the value.
        let r = self.repeats.iter().rev().find(|(p, _)| *p == &path || under(&path, p).is_some());
        (r.map_or(Own, |(_, r)| Shared(format!("`{path}`"), r.clone())), Some(path))
    }

    fn with<T>(&mut self, slot: Slot, found: Found, is: Option<&'a Core>, go: impl FnOnce(&mut Self) -> T) -> T {
        self.vars.push(Known { slot, found, is });
        let r = go(self);
        self.vars.pop();
        r
    }

    /// Finds the records that a value is made from, one for each way it can turn out. Says whether those are all. What
    /// they need to know stays in `vars`, for the caller to take out.
    fn records(&mut self, c: &'a Core, out: &mut Vec<&'a [(String, Core)]>) -> bool {
        if self.left == 0 {
            return false;
        }
        self.left -= 1;
        match c {
            Core::Record(fs) => out.push(fs),
            Core::None => {}
            Core::Some(x) => return self.records(x, out),
            Core::Var(s) => {
                let is = self.vars.iter().rev().find(|v| v.slot == *s).and_then(|v| v.is);
                return is.is_some_and(|c| self.records(c, out));
            }
            Core::Get(x, f) => {
                let mut of = vec![];
                return self.records(x, &mut of)
                    && of.iter().all(|r| r.iter().find(|x| x.0 == *f).is_some_and(|x| self.records(&x.1, out)));
            }
            Core::Let(slot, x, body) => {
                let found = self.find(x);
                self.vars.push(Known { slot: *slot, found, is: Some(x) });
                return self.records(body, out);
            }
            Core::CaseOption(x, none, slot, some) => {
                let found = self.find(x);
                self.vars.push(Known { slot: *slot, found, is: Some(x) });
                return self.records(none, out) && self.records(some, out);
            }
            Core::If(_, a, b) => return self.records(a, out) && self.records(b, out),
            Core::CaseEnum(_, arms) => return arms.iter().all(|a| self.records(&a.1, out)),
            _ => return false,
        }
        true
    }

    /// What `go` makes of the records that a value is made from, if it is made from records.
    fn inside<T>(&mut self, c: &'a Core, go: impl FnOnce(&mut Self, Vec<&'a [(String, Core)]>) -> T) -> Option<T> {
        let (n, mut all) = (self.vars.len(), vec![]);
        let r = (self.records(c, &mut all) && !all.is_empty()).then(|| go(self, all));
        self.vars.truncate(n);
        r
    }

    /// The row that a reference points at. Other rows may point there too, unless the reference is a key.
    fn deref(&mut self, c: &'a Core) -> Found {
        let shared =
            |name, by, on: &str| Shared(name, Repeat { by, why: format!("is shared by every row with the same {on}") });
        match self.find(c) {
            (Own, Some(p)) if self.keys.iter().any(|k| k.iter().eq([&p])) => (Own, None),
            (Own | Shared(..), Some(p)) => {
                (shared(format!("`{p}`"), Some([p.clone()].into()), &format!("`{p}`")), None)
            }
            (Own, None) => (shared("the row referred to".into(), None, "reference"), None),
            // What decides the reference says too much: other values of it can lead to the same row.
            (Shared(n, r), None) => (Shared(n, Repeat { by: None, ..r }), None),
            (Fixed, _) => (Fixed, None),
        }
    }

    fn find(&mut self, c: &'a Core) -> Found {
        let s = match c {
            Core::Lit(_) | Core::Case(..) | Core::None | Core::Param(_) => Fixed,
            Core::Table(t) => same_everywhere(format!("`{t}`")),
            Core::Var(s) => {
                let outer = || (same_everywhere("a value from outside this query".into()), None);
                return self.vars.iter().rev().find(|v| v.slot == *s).map_or_else(outer, |v| v.found.clone());
            }
            Core::Get(x, f) => {
                let found = self.find(x);
                if found.1.is_none() {
                    // One field of a record can repeat where the others don't.
                    let one = |r: &&'a [(String, Core)]| r.iter().find(|x| x.0 == *f).map(|x| &x.1);
                    let field = self.inside(x, |me, all| match all[..] {
                        [r] => one(&r).map(|x| me.find(x)),
                        _ => Some((all.iter().filter_map(one).fold(Fixed, |s, x| s.plus(me.source(x))), None)),
                    });
                    if let Some(Some(field)) = field {
                        return field;
                    }
                }
                return match found {
                    (_, Some(p)) => self.at(join(&p, f)),
                    (Shared(n, r), None) => (Shared(name(&n, f), r), None),
                    found => found,
                };
            }
            Core::Deref(x, _) | Core::DerefLoose(x, _) => return self.deref(x),
            Core::Some(x) => return self.find(x),
            Core::Let(s, x, body) => {
                let found = self.find(x);
                return self.with(*s, found, Some(x), |f| f.find(body));
            }
            Core::CaseOption(x, none, s, some) => {
                let found = self.find(x);
                let some = self.with(*s, found, Some(x), |f| f.find(some));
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

    fn all(&mut self, xs: impl IntoIterator<Item = &'a Core>) -> Source {
        xs.into_iter().fold(Fixed, |s, x| s.times(self.source(x)))
    }

    fn over(&mut self, x: &'a Core, slots: &[Slot], es: impl IntoIterator<Item = &'a Core>) -> Source {
        let x = self.source(x);
        let n = self.vars.len();
        self.vars.extend(slots.iter().map(|s| Known { slot: *s, found: (Fixed, None), is: None }));
        let e = self.all(es);
        self.vars.truncate(n);
        x.times(e)
    }

    /// Whether each element of a collection turns up under one row only.
    fn owned(&mut self, c: &'a Core) -> bool {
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
            | Core::Set(SetOp::Minus | SetOp::Intersect, x, _) => self.owned(x),
            Core::Set(SetOp::Union, a, b) => self.owned(a) && self.owned(b),
            Core::Let(s, x, body) => {
                let found = self.find(x);
                self.with(*s, found, Some(x), |f| f.owned(body))
            }
            Core::Expand(_) => false,
            Core::If(_, a, b) => self.owned(a) && self.owned(b),
            Core::CaseOption(x, none, s, some) => {
                let found = self.find(x);
                self.owned(none) && self.with(*s, found, Some(x), |f| f.owned(some))
            }
            Core::CaseEnum(_, arms) => arms.iter().all(|a| self.owned(&a.1)),
            c => matches!(self.source(c), Own),
        }
    }

    /// What `scan` adds to its running value `acc` at each row, if adding is what it does.
    pub fn added(&mut self, step: &'a Core, acc: Slot) -> Source {
        fn has(c: &Core, acc: Slot) -> bool {
            match c {
                Core::Var(s) => *s == acc,
                Core::Bin(Op::Add | Op::Sub, a, b) => has(a, acc) || has(b, acc),
                _ => false,
            }
        }
        if has(step, acc) { self.with(acc, (Fixed, None), None, |f| f.source(step)) } else { Fixed }
    }

    /// What repeats once a field `n` is added to the row.
    pub fn extended(&mut self, n: &str, value: &'a Core) -> Repeats {
        let mut out = self.repeats.clone();
        out.extend(self.field(n, value));
        out
    }

    /// What repeats in a field `n` that holds this value, with paths into the row it was computed from.
    pub fn field(&mut self, n: &str, value: &'a Core) -> Repeats {
        match self.find(value) {
            (s, Some(p)) => {
                let inside = self.repeats.iter().filter_map(|(q, r)| Some((join(n, under(q, &p)?), r.clone())));
                let whole = if let Shared(_, r) = s { Some((n.to_string(), r)) } else { None };
                inside.chain(whole).collect()
            }
            (s, None) => {
                let fields = |me: &mut Self, all: Vec<&'a [(String, Core)]>| {
                    let mut out = Repeats::new();
                    let ways = all.len();
                    for (f, x) in all.into_iter().flatten() {
                        for (p, r) in me.field(&join(n, f), x) {
                            out.insert(p, if ways > 1 { Repeat { by: None, ..r } } else { r });
                        }
                    }
                    out
                };
                let mut out = self.inside(value, fields).unwrap_or_default();
                if let Shared(_, r) = s {
                    out.insert(n.to_string(), r);
                }
                out
            }
        }
    }

    /// What repeats after `flatten value as n`, where `value` holds collections of type `of`.
    /// `whole` is the key of their table, if they are rows of one.
    pub fn flattened(
        &mut self,
        n: &str,
        value: &'a Core,
        of: &Coll,
        whole: Option<&Fields>,
        fields: &[(String, Ty)],
    ) -> Repeats {
        let why = format!("repeats for each `{n}`");
        let by = self.keys.first().map(|k| (*k).clone());
        let mut out = self.repeats.clone();
        for (f, _) in fields {
            out.entry(f.clone()).or_insert(Repeat { by: by.clone(), why: why.clone() });
        }
        let inside = of.apart.as_ref().unwrap_or(&of.repeats);
        out.extend(inside.iter().map(|(p, r)| (join(n, p), Repeat { by: None, why: r.why.clone() })));
        if !self.owned(value) {
            // A key tells apart what is in one collection. Another one can hold something else with the same key, unless
            // both hold rows of a table, or every row here has the same collection.
            let same = match self.source(value) {
                Fixed => true,
                Shared(_, r) => r.by.is_some_and(|by| by.is_empty()),
                Own => false,
            };
            let key = whole.or(of.keys.first().filter(|_| same));
            let by = key.map(|k| k.iter().map(|p| join(n, p)).collect());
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
