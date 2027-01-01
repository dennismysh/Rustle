//! Values while a query is being written as SQL: trees whose leaves are expressions.
use super::text::{Block, Sql, column, fill, quoted, raw};
use crate::core::{Core, Slot};
use crate::error::{Error, Result};
use crate::syntax::literal::civil;
use std::collections::HashMap;
use std::rc::Rc;

pub type Env = Rc<HashMap<Slot, Val>>;

/// A type, as far as SQL cares.
#[derive(Clone, Debug, PartialEq)]
pub enum Type {
    Bool,
    Int,
    Decimal,
    Text,
    Date,
    Instant,
    /// Microseconds.
    Duration,
    Enum(String),
    /// Text that holds JSON.
    Json,
}

/// How Postgres holds a value, where that isn't the usual way for its type.
#[derive(Clone, Debug, PartialEq)]
pub enum Held {
    Usual,
    /// A whole number of less than 64 bits.
    Small,
    Uuid,
    /// One of Postgres' own enum types, with the same cases in the same order.
    Enum,
    /// A moment without a time zone, which counts as UTC.
    Local,
    /// Written in the query.
    Written(Lit),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Lit {
    Int(i64),
    Text(String),
    Instant(i64),
    /// The case of an enum, and its place.
    Case(String, u32),
}

#[derive(Clone, Debug)]
pub struct Scalar {
    pub sql: Sql,
    pub ty: Type,
    pub held: Held,
}

#[derive(Clone, Debug)]
pub enum Val {
    S(Scalar),
    /// The value inside a literal `none`, which nothing can read.
    Never,
    /// Whether there is a value, and the value. When there isn't, the value is meaningless.
    Opt(Sql, Box<Val>),
    Rec(Vec<Field>),
    /// Rows that haven't been asked for, and what the names in them stand for.
    Later(Rc<Core>, Env),
    /// Rows of a table whose column equals this row's key.
    Many {
        table: String,
        via: String,
        key: Scalar,
    },
    /// The rows of a group.
    Rows(Rc<Group>),
    /// A collection as JSON, and a form of it where equal ones are equal.
    Array {
        json: Sql,
        key: Sql,
    },
    /// Something that was there before rows were merged.
    Gone,
}

#[derive(Clone, Debug)]
pub struct Field {
    pub name: String,
    pub val: Val,
    /// A `many` field, left out when rows are compared or printed.
    pub virt: bool,
}

/// Groups, and how to get at the rows in one.
#[derive(Debug)]
pub struct Group {
    /// The query that makes the groups, where totals can still be added, and its name in the one around it.
    pub block: Block,
    pub name: String,
    /// The queries around it.
    pub around: Vec<Block>,
    /// A row before grouping.
    pub row: Val,
    /// What is grouped, and by what.
    pub from: Rc<Core>,
    pub slot: Slot,
    pub by: Core,
    pub env: Env,
    /// The value that the rows of a group share.
    pub key: Val,
}

impl Scalar {
    pub fn new(sql: Sql, ty: Type) -> Scalar {
        Scalar { sql, ty, held: Held::Usual }
    }
    pub fn bool(sql: Sql) -> Scalar {
        Scalar::new(sql, Type::Bool)
    }
    pub fn lit(l: Lit, ty: Type) -> Scalar {
        let sql = match &l {
            Lit::Int(n) if *n < 0 => raw(format!("({n})")),
            Lit::Int(n) => raw(n.to_string()),
            Lit::Text(s) | Lit::Case(s, _) => raw(quoted(s)),
            Lit::Instant(t) => raw(format!("'{}+00'::timestamptz", moment(*t))),
        };
        Scalar { sql, ty, held: Held::Written(l) }
    }

    /// The value held the usual way, to work with.
    pub fn usual(&self) -> Sql {
        let form = match &self.held {
            Held::Usual | Held::Written(Lit::Instant(_)) => return self.sql.clone(),
            Held::Small | Held::Written(Lit::Int(_)) => "{}::bigint",
            Held::Uuid | Held::Enum | Held::Written(Lit::Text(_) | Lit::Case(..)) => "{}::text",
            Held::Local => "({} AT TIME ZONE 'UTC')",
        };
        fill(form, &[&self.sql])
    }
    pub fn made_usual(&self) -> Scalar {
        Scalar::new(self.usual(), self.ty.clone())
    }
    pub fn with(&self, sql: Sql) -> Scalar {
        Scalar { sql, ..self.clone() }
    }
}

/// A moment in UTC as Postgres reads it.
pub fn moment(t: i64) -> String {
    let (day, rest) = (t.div_euclid(86_400_000_000), t.rem_euclid(86_400_000_000));
    let (y, m, d) = civil(day);
    let s = rest / 1_000_000;
    format!("{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{:06}", s / 3600, s / 60 % 60, s % 60, rest % 1_000_000)
}

pub fn and(a: &Sql, b: &Sql) -> Sql {
    match () {
        _ if a.yes() || b.no() => b.clone(),
        _ if b.yes() || a.no() => a.clone(),
        // Postgres may look at either side first, except in a CASE.
        _ if b.is_risky() => fill("(CASE WHEN {} THEN {} ELSE false END)", &[a, b]),
        _ => fill("({} AND {})", &[a, b]),
    }
}
pub fn or(a: &Sql, b: &Sql) -> Sql {
    match () {
        _ if a.yes() || b.no() => a.clone(),
        _ if b.yes() || a.no() => b.clone(),
        _ if b.is_risky() => fill("(CASE WHEN {} THEN true ELSE {} END)", &[a, b]),
        _ => fill("({} OR {})", &[a, b]),
    }
}
pub fn not(a: &Sql) -> Sql {
    match () {
        _ if a.yes() => raw("false"),
        _ if a.no() => raw("true"),
        _ => fill("(NOT {})", &[a]),
    }
}
pub fn some(a: &Sql) -> Sql {
    fill("({} IS NOT NULL)", &[a])
}
pub fn choose(c: &Sql, a: &Sql, b: &Sql) -> Sql {
    match () {
        _ if a == b || c.yes() => a.clone(),
        _ if c.no() => b.clone(),
        _ if a.yes() && b.no() => c.clone(),
        _ if a.no() && b.yes() => not(c),
        _ if b.no() => and(c, a),
        _ => fill("(CASE WHEN {} THEN {} ELSE {} END)", &[c, a, b]),
    }
}

/// `is` says no more than that the value isn't NULL, so one column can hold both.
pub fn simple(is: &Sql, v: &Scalar) -> bool {
    *is == some(&v.sql)
}

/// An optional value as one that is NULL where it's missing.
pub fn or_null(is: &Sql, v: &Scalar) -> Scalar {
    if is.yes() || simple(is, v) {
        return v.clone();
    }
    let v = v.made_usual();
    v.with(fill("(CASE WHEN {} THEN {} END)", &[is, &v.sql]))
}

impl Val {
    pub fn bool(sql: Sql) -> Val {
        Val::S(Scalar::bool(sql))
    }
    /// An option held in one column that is NULL for `none`.
    pub fn nullable(s: Scalar) -> Val {
        Val::Opt(some(&s.sql), Val::S(s).into())
    }

    pub fn field(&self, n: &str) -> Option<&Val> {
        match self {
            Val::Rec(fs) => fs.iter().find(|f| f.name == n).map(|f| &f.val),
            _ => None,
        }
    }

    pub fn is_rows(&self) -> bool {
        matches!(self, Val::Later(..) | Val::Many { .. } | Val::Rows(_) | Val::Array { .. })
    }

    /// Columns that can be read back from the row as they are, which decides whether its key survived.
    pub fn visible(&self, out: &mut Vec<Sql>) {
        match self {
            Val::S(s) => out.push(s.sql.clone()),
            Val::Opt(is, v) => {
                if let Val::S(s) = &**v
                    && (simple(is, s) || is.yes())
                {
                    out.push(s.sql.clone());
                }
            }
            Val::Rec(fs) => fs.iter().filter(|f| !f.virt).for_each(|f| f.val.visible(out)),
            _ => {}
        }
    }

    /// Gives a field that is always `none` the columns that it has in another record.
    pub fn fill(&mut self, other: &Val) {
        let (Val::Rec(fs), Val::Rec(others)) = (self, other) else { return };
        for f in fs {
            if let (Val::Opt(_, v), Some(Val::Opt(_, o))) =
                (&mut f.val, others.iter().find(|x| x.name == f.name).map(|x| &x.val))
                && matches!(**v, Val::Never)
            {
                **v = o.empty();
            }
        }
    }
    fn empty(&self) -> Val {
        match self {
            Val::S(s) => Val::S(Scalar::new(fill(&format!("NULL::{}", stored(&s.ty)), &[]), s.ty.clone())),
            Val::Opt(_, v) => Val::Opt(raw("false"), v.empty().into()),
            Val::Rec(fs) => Val::Rec(fs.iter().map(|x| Field { val: x.val.empty(), ..x.clone() }).collect()),
            _ => Val::Never,
        }
    }
}

/// The type Postgres has for it, when it's held the usual way.
pub fn stored(t: &Type) -> &'static str {
    match t {
        Type::Bool => "boolean",
        Type::Int | Type::Duration => "bigint",
        Type::Decimal => "numeric",
        Type::Text | Type::Enum(_) | Type::Json => "text",
        Type::Date => "date",
        Type::Instant => "timestamptz",
    }
}

fn is_id(s: &str) -> bool {
    s.len() == 36
        && s.bytes()
            .enumerate()
            .all(|(i, c)| if [8, 13, 18, 23].contains(&i) { c == b'-' } else { c.is_ascii_hexdigit() })
}

/// Two scalars in forms that can stand on both sides of a comparison. A column stays as it is wherever that works,
/// because only then can Postgres use an index on it.
pub fn beside(a: &Scalar, b: &Scalar) -> (Sql, Sql) {
    use Held::*;
    let written = |col: &Scalar, l: &Lit| -> Option<Sql> {
        Some(match (&col.held, &col.ty, l) {
            (Usual | Small, Type::Int | Type::Decimal | Type::Duration, Lit::Int(_)) => {
                Scalar::lit(l.clone(), Type::Int).sql
            }
            // A number given for an id that is text.
            (Usual, Type::Text, Lit::Int(n)) => raw(quoted(&n.to_string())),
            (Uuid, _, Lit::Text(s)) if is_id(s) => raw(quoted(s)),
            (Usual, Type::Text | Type::Enum(_), Lit::Text(s) | Lit::Case(s, _)) | (Enum, _, Lit::Case(s, _)) => {
                raw(quoted(s))
            }
            (Local, _, Lit::Instant(t)) => raw(format!("'{}'::timestamp", moment(*t))),
            (Usual, Type::Instant, Lit::Instant(_)) => Scalar::lit(l.clone(), Type::Instant).sql,
            _ => return None,
        })
    };
    match (&a.held, &b.held) {
        (Written(Lit::Instant(_)), Written(_)) => (a.usual(), b.usual()),
        (_, Written(l)) if let Some(l) = written(a, l) => (a.sql.clone(), l),
        (Written(l), _) if let Some(l) = written(b, l) => (l, b.sql.clone()),
        (Small, Small | Usual) | (Usual, Small) => (a.sql.clone(), b.sql.clone()),
        (x, y) if x == y && !matches!(x, Written(_)) && !(*x == Enum && a.ty != b.ty) => (a.sql.clone(), b.sql.clone()),
        _ => (a.usual(), b.usual()),
    }
}

fn is_text(s: &Scalar) -> bool {
    matches!(s.ty, Type::Text | Type::Json) && s.held != Held::Uuid
}

pub fn equals(a: &Scalar, b: &Scalar) -> Sql {
    let (x, y) = beside(a, b);
    fill("({} = {})", &[&x, &y])
}

/// `a < b` and so on. Texts go by the codes of their characters, and enums by the order of their cases.
pub fn compare(op: &str, a: &Scalar, b: &Scalar, cases: &dyn Fn(&str) -> Vec<String>) -> Sql {
    if let (Type::Enum(_), true) = (&a.ty, a.held != Held::Enum && b.held != Held::Enum) {
        let (x, y) = (rank(a, cases), rank(b, cases));
        return fill(&format!("({{}} {op} {{}})"), &[&x, &y]);
    }
    let (x, y) = beside(a, b);
    let c = if is_text(a) || is_text(b) { " COLLATE \"C\"" } else { "" };
    fill(&format!("({{}}{c} {op} {{}})"), &[&x, &y])
}

/// The place of an enum's case, for cases that Postgres only knows as text.
fn rank(s: &Scalar, cases: &dyn Fn(&str) -> Vec<String>) -> Sql {
    let Type::Enum(n) = &s.ty else { return s.usual() };
    if let Held::Written(Lit::Case(_, i)) = &s.held {
        return raw(i.to_string());
    }
    let all: Vec<String> = cases(n).iter().enumerate().map(|(i, c)| format!("WHEN {} THEN {i}", quoted(c))).collect();
    let mut out = fill("(CASE {} ", &[&s.usual()]);
    out.0.extend(raw(format!("{} END)", all.join(" "))).0);
    out
}

/// What to sort by.
pub fn ordered(s: &Scalar, cases: &dyn Fn(&str) -> Vec<String>) -> Sql {
    match &s.ty {
        Type::Enum(_) if s.held != Held::Enum => rank(s, cases),
        _ if is_text(s) => fill("{} COLLATE \"C\"", &[&s.usual()]),
        _ => s.sql.clone(),
    }
}

/// `if c then a else b`, pushed down to the leaves.
pub fn merge(c: &Sql, a: &Val, b: &Val) -> Result<Val> {
    Ok(match (a, b) {
        (Val::Never, x) | (x, Val::Never) => x.clone(),
        (Val::S(x), Val::S(y)) => {
            let (x, y) = if x.held == y.held && !matches!(x.held, Held::Written(_)) && x.ty == y.ty {
                (x.clone(), y.clone())
            } else if x.ty == Type::Text && y.ty == Type::Int {
                (x.made_usual(), Scalar::new(fill("{}::text", &[&y.usual()]), Type::Text))
            } else if x.ty == Type::Int && y.ty == Type::Text {
                (Scalar::new(fill("{}::text", &[&x.usual()]), Type::Text), y.made_usual())
            } else {
                (x.made_usual(), y.made_usual())
            };
            let ty = if y.ty == Type::Decimal { Type::Decimal } else { x.ty.clone() };
            let sql = if *c == some(&x.sql) {
                fill("coalesce({}, {})", &[&x.sql, &y.sql])
            } else {
                choose(c, &x.sql, &y.sql)
            };
            Val::S(Scalar { sql, ty, held: x.held })
        }
        (Val::Opt(i, x), Val::Opt(j, y)) => Val::Opt(choose(c, i, j), merge(c, x, y)?.into()),
        (Val::Array { json: a, key: x }, Val::Array { json: b, key: y }) => {
            Val::Array { json: choose(c, a, b), key: choose(c, x, y) }
        }
        (Val::Rec(xs), Val::Rec(_)) => {
            let mut out = vec![];
            for x in xs {
                match b.field(&x.name) {
                    Some(y) if !x.virt => out.push(Field { val: merge(c, &x.val, y)?, ..x.clone() }),
                    Some(Val::Many { key: k2, .. }) => {
                        if let Val::Many { table, via, key } = &x.val {
                            let Val::S(key) = merge(c, &Val::S(key.clone()), &Val::S(k2.clone()))? else { continue };
                            let val = Val::Many { table: table.clone(), via: via.clone(), key };
                            out.push(Field { val, ..x.clone() });
                        }
                    }
                    _ => {}
                }
            }
            Val::Rec(out)
        }
        _ => return Err(Error::Unsupported("choosing between two sets with `if`, `match` or `??`".into())),
    })
}

pub fn equal(a: &Val, b: &Val) -> Result<Sql> {
    Ok(match (a, b) {
        (Val::Never, _) | (_, Val::Never) => raw("true"),
        (Val::S(x), Val::S(y)) => equals(x, y),
        (Val::Opt(i, x), Val::Opt(j, y)) => {
            if j.no() {
                return Ok(not(i));
            }
            if i.no() {
                return Ok(not(j));
            }
            if let (Val::S(p), Val::S(q)) = (&**x, &**y)
                && !i.yes()
                && !j.yes()
            {
                let (x, y) = beside(&or_null(i, p), &or_null(j, q));
                return Ok(fill("({} IS NOT DISTINCT FROM {})", &[&x, &y]));
            }
            let v = equal(x, y)?;
            if j.yes() {
                return Ok(and(i, &v));
            }
            if i.yes() {
                return Ok(and(j, &v));
            }
            fill("({} = {} AND (NOT {} OR {}))", &[i, j, i, &v])
        }
        (Val::Rec(xs), Val::Rec(_)) => {
            let mut out = raw("true");
            for x in xs.iter().filter(|x| !x.virt) {
                let Some(y) = b.field(&x.name) else {
                    return Err(Error::Unsupported("comparing these records".into()));
                };
                out = and(&out, &equal(&x.val, y)?);
            }
            out
        }
        _ => return Err(Error::Unsupported("comparing two sets with `==`".into())),
    })
}

/// The JSON of a collection goes beside the column that compares it.
pub fn beside_key(name: &str) -> String {
    format!("j{name}")
}

/// A value read from columns of another query, which were made in the same order.
pub fn passed(v: &Val, table: &str, names: &mut impl Iterator<Item = String>) -> Val {
    let mut name = || names.next().expect("a name for each column");
    let mut next = || column(table, &name());
    match v {
        Val::S(s) => Val::S(s.with(next())),
        Val::Array { .. } => {
            let n = name();
            Val::Array { json: column(table, &beside_key(&n)), key: column(table, &n) }
        }
        Val::Opt(_, x) => match &**x {
            Val::S(s) => Val::nullable(s.with(next())),
            x => Val::Opt(next(), passed(x, table, names).into()),
        },
        Val::Rec(fs) => Val::Rec(
            fs.iter()
                .map(|x| Field { val: if x.virt { x.val.clone() } else { passed(&x.val, table, names) }, ..x.clone() })
                .collect(),
        ),
        v => v.clone(),
    }
}
