//! Expressions. SQL has true, false and unknown; Rustle has only the first two. So a condition is written as "this is
//! true" or as "this is false", and `NOT` turns one into the other on its way down to the comparisons.
use super::*;
use crate::exec::every;
use crate::syntax::literal;
use sqlparser::ast::{
    BinaryOperator, CaseWhen, CeilFloorKind, CharacterLength, DataType, DateTimeField, DuplicateTreatment,
    ExactNumberInfo, Function, FunctionArg, FunctionArgExpr, FunctionArguments, UnaryOperator, Value as Lit,
};

const TODAY: &str = "today";
const NOW: &str = "now";
pub(super) const ALPHABET: &str =
    "Texts are ordered by their characters' numbers here, so `Z` comes before `a`. A database can have another order.";
pub(super) const SEVERAL: &str = "it can give several rows. Ask for a total, or sort it and add LIMIT 1";
/// What MySQL's own collations do, for a comparison, a group or `DISTINCT`.
const ALIKE: &str = "Texts that differ in capitals or accents are different here. In MySQL they are usually equal.";
const ZONE: &str = "Days, months and years start at midnight in UTC. A database can use its own time zone.";
const ROUND: &str = "`divide(a, b, digits)` rounds a half to the even neighbour. SQL rounds it away from 0.";
pub(super) const NOTHING: &str = "A `sum` of nothing is 0 here, and NULL in SQL.";

pub(super) fn yes(b: bool) -> Value {
    Value::atom(if b { "true" } else { "false" }, Ty::Bool)
}

pub(super) fn and(all: Vec<Value>) -> Value {
    chain(all, "true", "false", " && ", tight::AND)
}

pub(super) fn or(all: Vec<Value>) -> Value {
    chain(all, "false", "true", " || ", tight::OR)
}

fn chain(all: Vec<Value>, nothing: &str, everything: &str, sign: &str, level: u8) -> Value {
    if all.iter().any(|v| v.text == everything) {
        return Value::atom(everything, Ty::Bool);
    }
    let mut kept: Vec<Value> = vec![];
    for v in all {
        if v.text != nothing && !kept.iter().any(|k| k.text == v.text) {
            kept.push(v);
        }
    }
    match &kept[..] {
        [] => Value::atom(nothing, Ty::Bool),
        [one] => one.clone(),
        _ => Value::new(kept.iter().map(|v| v.at(level)).collect::<Vec<_>>().join(sign), Ty::Bool, level),
    }
}

fn not(v: &Value) -> Value {
    match v.text.as_str() {
        "true" => yes(false),
        "false" => yes(true),
        _ => Value::new(format!("!{}", v.at(tight::ATOM)), Ty::Bool, tight::UNARY),
    }
}

/// The value inside `some`.
pub(super) fn some(v: &Value) -> Value {
    if v.optional() { v.clone() } else { Value::atom(format!("some({})", v.text), v.ty.clone().opt()) }
}

/// The same comparison with its sides swapped.
fn flipped(op: &BinaryOperator) -> BinaryOperator {
    use BinaryOperator::*;
    match op {
        Lt => Gt,
        LtEq => GtEq,
        Gt => Lt,
        GtEq => LtEq,
        op => op.clone(),
    }
}

fn negated(op: &BinaryOperator) -> BinaryOperator {
    use BinaryOperator::*;
    match op {
        Eq => NotEq,
        NotEq => Eq,
        Lt => GtEq,
        LtEq => Gt,
        Gt => LtEq,
        _ => Lt,
    }
}

/// A day, and a time on it if there is one.
fn day(s: &str) -> Option<(&str, &str)> {
    let shape = |s: &str, like: &str| {
        s.len() == like.len()
            && s.chars().zip(like.chars()).all(|(c, l)| if l == '0' { c.is_ascii_digit() } else { c == l })
    };
    let (d, t) = s.split_at_checked(10)?;
    let t = t.strip_prefix(['T', ' ']).unwrap_or(t).trim_end_matches('Z');
    let t = t.strip_suffix("+00:00").or(t.strip_suffix("+00")).unwrap_or(t);
    let whole = t.split('.').next().unwrap();
    (shape(d, "0000-00-00") && (t.is_empty() || shape(whole, "00:00:00") || shape(whole, "00:00"))).then_some((d, t))
}

pub(super) fn literal(e: &Expr) -> Option<&Lit> {
    match e {
        Expr::Nested(e) => literal(e),
        Expr::Value(v) => Some(&v.value),
        _ => None,
    }
}

/// A part of a pattern for LIKE.
#[derive(PartialEq)]
enum Piece {
    Any,
    One,
    Is(char),
}

fn pieces(pattern: &str, escape: Option<char>) -> Option<Vec<Piece>> {
    let mut out = vec![];
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        out.push(match c {
            c if Some(c) == escape => Piece::Is(chars.next()?),
            '%' => Piece::Any,
            '_' => Piece::One,
            c => Piece::Is(c),
        });
    }
    Some(out)
}

/// Whether this is how a number is written in Rustle as well.
fn whole(s: &str, fraction: bool) -> bool {
    let digits = |s: &str| !s.is_empty() && s.len() < 19 && s.bytes().all(|b| b.is_ascii_digit());
    match s.split_once('.') {
        Some((a, b)) => fraction && digits(a) && digits(b),
        None => digits(s),
    }
}

fn text_of(e: &Expr) -> Option<String> {
    match literal(e)? {
        Lit::SingleQuotedString(s) | Lit::DoubleQuotedString(s) | Lit::EscapedStringLiteral(s) => Some(s.clone()),
        _ => None,
    }
}

fn quoted(s: &str) -> Result<String> {
    if s.contains(['"', '\n', '\r']) {
        return cant(
            format!("'{s}'"),
            "a text in Rustle can't hold a double quote or a line break; pass it as a parameter",
        );
    }
    Ok(format!("\"{s}\""))
}

/// Whether SQLite has this as a number with a fraction for sure, even if that is 0.
fn real(e: &Expr) -> bool {
    match e {
        Expr::Nested(e) | Expr::UnaryOp { expr: e, .. } => real(e),
        Expr::Value(v) => matches!(&v.value, Lit::Number(n, _) if n.contains('.')),
        Expr::BinaryOp { left, right, .. } => real(left) || real(right),
        Expr::Cast { data_type, .. } => {
            let to = data_type.to_string().to_ascii_lowercase();
            ["real", "float", "double"].iter().any(|x| to.starts_with(x))
        }
        Expr::Function(f) => ["avg", "total", "round"].contains(&f.name.to_string().to_ascii_lowercase().as_str()),
        _ => false,
    }
}

/// The arguments of a function that takes plain ones.
pub(super) fn arguments(f: &Function) -> Result<Vec<&Expr>> {
    let FunctionArguments::List(l) = &f.args else { return Ok(vec![]) };
    let plain = |a: &FunctionArg| matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Expr(_)));
    if !l.clauses.is_empty() || !l.args.iter().all(plain) {
        return cant(f, "it has arguments that Rustle doesn't know");
    }
    let mut out = vec![];
    for a in &l.args {
        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = a {
            out.push(e);
        }
    }
    Ok(out)
}

pub(super) fn is_total(f: &Function) -> bool {
    let n = f.name.to_string().to_ascii_lowercase();
    let one = !matches!(&f.args, FunctionArguments::List(l) if l.args.len() > 1);
    f.over.is_none()
        && (["count", "sum", "avg", "total"].contains(&n.as_str()) || (one && ["min", "max"].contains(&n.as_str())))
}

impl Writer<'_> {
    /// Whether a condition is true, or whether it is false. It can be neither if a value is missing.
    pub fn holds(&mut self, e: &Expr, truth: bool) -> Result<Value> {
        use BinaryOperator as Op;
        match e {
            Expr::Nested(e) => self.holds(e, truth),
            Expr::UnaryOp { op: UnaryOperator::Not, expr } => self.holds(expr, !truth),
            Expr::BinaryOp { left, op: op @ (Op::And | Op::Or), right } => {
                let both = vec![self.holds(left, truth)?, self.holds(right, truth)?];
                Ok(if (*op == Op::And) == truth { and(both) } else { or(both) })
            }
            Expr::BinaryOp { left, op: op @ (Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq), right } => {
                let op = if truth { op.clone() } else { negated(op) };
                if let Some(v) = self.any_of(left, &op, right)? {
                    return Ok(v);
                }
                let (a, b) = (self.value(left)?, self.value(right)?);
                self.compare(&op, a, b)
            }
            Expr::IsNull(x) => self.missing(x, truth),
            Expr::IsNotNull(x) => self.missing(x, !truth),
            Expr::IsTrue(x) => Ok(self.whether(x, true, truth)?),
            Expr::IsNotTrue(x) => Ok(self.whether(x, true, !truth)?),
            Expr::IsFalse(x) => Ok(self.whether(x, false, truth)?),
            Expr::IsNotFalse(x) => Ok(self.whether(x, false, !truth)?),
            Expr::IsDistinctFrom(a, b) => self.same(a, b, !truth),
            Expr::IsNotDistinctFrom(a, b) => self.same(a, b, truth),
            Expr::BinaryOp { left, op: Op::Spaceship, right } => self.same(left, right, truth),
            Expr::InList { expr, list, negated } => {
                let is = *negated != truth;
                let mut all = vec![];
                for x in list {
                    let (a, b) = (self.value(expr)?, self.value(x)?);
                    all.push(self.compare(if is { &Op::Eq } else { &Op::NotEq }, a, b)?);
                }
                Ok(if is { or(all) } else { and(all) })
            }
            Expr::Between { expr, negated, low, high } => {
                let is = *negated != truth;
                let (x, low, high) = (self.value(expr)?, self.value(low)?, self.value(high)?);
                let (from, to) = if is { (Op::GtEq, Op::LtEq) } else { (Op::Lt, Op::Gt) };
                let both = vec![self.compare(&from, x.clone(), low)?, self.compare(&to, x, high)?];
                Ok(if is { and(both) } else { or(both) })
            }
            Expr::Like { negated, any: false, expr, pattern, escape_char } => {
                let fold = match self.flavour {
                    Flavour::Postgres => false,
                    Flavour::MySql | Flavour::Sqlite => true,
                    Flavour::Any => {
                        self.note("`LIKE` tells capitals apart here, as in Postgres. Give `--from mysql` or `--from sqlite` for theirs.");
                        false
                    }
                };
                self.like(expr, pattern, escape_char.as_deref(), fold, *negated != truth)
            }
            Expr::ILike { negated, any: false, expr, pattern, escape_char } => {
                self.like(expr, pattern, escape_char.as_deref(), true, *negated != truth)
            }
            Expr::Exists { subquery, negated } => {
                let set = self.inside(subquery, |_, _| Ok(None))?.0;
                let empty = Value::new(format!("{set} | empty"), Ty::Bool, tight::LOOSE);
                Ok(if *negated == truth { empty } else { not(&empty) })
            }
            Expr::InSubquery { expr, subquery, negated } => {
                let is = *negated != truth;
                let test = |w: &mut Self, column: Option<&Expr>| {
                    let y = match column {
                        Some(e) => w.value(e)?,
                        None => w.column(0, 0, 0)?,
                    };
                    w.scope().hidden = true;
                    let x = w.value(expr);
                    w.scope().hidden = false;
                    w.compare(if is { &Op::Eq } else { &Op::NotEq }, y, x?).map(Some)
                };
                let (set, test) = self.inside(subquery, test)?;
                let how = if is { "any" } else { "all" };
                Ok(Value::new(format!("{set} | {how}({})", test.unwrap().text), Ty::Bool, tight::LOOSE))
            }
            e => {
                let v = self.value(e)?;
                Ok(match (&v.ty, v.text.as_str()) {
                    (Ty::Option(t), _) if !matches!(**t, Ty::Bool | Ty::Never) => {
                        return cant(e, "it stands where a condition should, and isn't one");
                    }
                    (_, "none") => yes(false),
                    (_, "true") => yes(truth),
                    (_, "false") => yes(!truth),
                    (Ty::Option(_), _) => {
                        self.unsure = true;
                        Value::new(format!("{} == some({truth})", v.at(tight::DEFAULT)), Ty::Bool, tight::COMPARE)
                    }
                    (Ty::Bool, _) if truth => v,
                    (Ty::Bool, _) => not(&v),
                    _ => return cant(e, "it stands where a condition should, and isn't one"),
                })
            }
        }
    }

    /// `(…) IS TRUE` and the like, which are never unknown.
    fn whether(&mut self, e: &Expr, value: bool, is: bool) -> Result<Value> {
        let v = self.holds(e, value)?;
        Ok(if is { v } else { not(&v) })
    }

    fn missing(&mut self, e: &Expr, is: bool) -> Result<Value> {
        let v = self.value(e)?;
        if v.text == "none" {
            return Ok(yes(is));
        }
        if let Some(r) = &v.rows {
            let empty = r.empty();
            let rest = Value { rows: None, ..v.clone() };
            let gone = |v: &Value, is| {
                let what = if is { "none" } else { "some" };
                Value::new(format!("{} is {what}", v.at(tight::DEFAULT)), Ty::Bool, tight::COMPARE)
            };
            return Ok(match (is, rest.optional()) {
                (true, false) => empty,
                (true, true) => or(vec![empty, gone(&rest, true)]),
                (false, false) => not(&empty),
                (false, true) => and(vec![not(&empty), gone(&rest, false)]),
            });
        }
        if !v.optional() {
            return Ok(yes(!is));
        }
        let what = if is { "none" } else { "some" };
        Ok(Value::new(format!("{} is {what}", v.at(tight::DEFAULT)), Ty::Bool, tight::COMPARE))
    }

    /// `x = (SELECT …)`, where nothing says that there is only one row.
    fn any_of(&mut self, left: &Expr, op: &BinaryOperator, right: &Expr) -> Result<Option<Value>> {
        let inner = |mut e: &Expr| loop {
            match e {
                Expr::Nested(x) => e = x,
                Expr::Subquery(q) => return Some(q.clone()),
                _ => return None,
            }
        };
        let (x, op, q) = match (inner(left), inner(right)) {
            (None, Some(q)) => (left, flipped(op), q),
            (Some(q), None) => (right, op.clone(), q),
            _ => return Ok(None),
        };
        let before = (self.notes.len(), self.params.len(), self.taken.clone(), self.given.clone(), self.scopes.len());
        let several = self.scalar(&q).is_err_and(|e| e.to_string().contains(SEVERAL));
        self.notes.truncate(before.0);
        self.params.truncate(before.1);
        (self.taken, self.given) = (before.2, before.3);
        self.scopes.truncate(before.4);
        if !several {
            return Ok(None);
        }
        let (set, test) = self.inside(&q, |w, column| {
            let Some(e) = column else { return cant(&q, "it has to give one column") };
            let y = w.value(e)?;
            w.scope().hidden = true;
            let x = w.value(x);
            w.scope().hidden = false;
            w.compare(&op, y, x?).map(Some)
        })?;
        self.note(
            "Where a query in brackets gives several rows, any of them will do here. Postgres and MySQL stop there, and SQLite takes one.",
        );
        Ok(Some(Value::new(format!("{set} | any({})", test.unwrap().text), Ty::Bool, tight::LOOSE)))
    }

    /// Equality for which NULL is a value like any other.
    fn same(&mut self, a: &Expr, b: &Expr, is: bool) -> Result<Value> {
        let (a, b) = (self.value(a)?, self.value(b)?);
        let (a, b) = self.fit(a, b)?;
        self.comparable(&a, &b)?;
        let (a, b) = if a.optional() || b.optional() { (some(&a), some(&b)) } else { (a, b) };
        let sign = if is { "==" } else { "!=" };
        Ok(Value::new(format!("{} {sign} {}", a.at(tight::DEFAULT), b.at(tight::DEFAULT)), Ty::Bool, tight::COMPARE))
    }

    fn comparable(&self, a: &Value, b: &Value) -> Result<()> {
        if [a, b].iter().any(|v| matches!(v.open, Open::Param(_))) {
            return cant(&a.text, "nothing says which type the parameter has");
        }
        if self.schema.join(a.plain(), b.plain()).is_none() {
            let signs = format!("{} and {}", a.text, b.text);
            return cant(signs, format!("a `{}` and a `{}` can't be compared", a.plain(), b.plain()));
        }
        Ok(())
    }

    /// Whether both are there and compare like this.
    pub fn compare(&mut self, op: &BinaryOperator, a: Value, b: Value) -> Result<Value> {
        // A sum of nothing compares with nothing.
        let sums = [&a, &b].into_iter().filter_map(|v| v.rows.as_ref());
        let mut all: Vec<Value> = sums.map(|r| not(&r.empty())).collect();
        self.unsure |= !all.is_empty();
        all.push(self.compare_values(op, a, b)?);
        Ok(and(all))
    }

    fn compare_values(&mut self, op: &BinaryOperator, a: Value, b: Value) -> Result<Value> {
        let (a, b) = self.fit(a, b)?;
        self.unsure |= a.optional() || b.optional();
        if a.text == "none" || b.text == "none" {
            return Ok(yes(false));
        }
        self.comparable(&a, &b)?;
        let equal = matches!(op, BinaryOperator::Eq | BinaryOperator::NotEq);
        if self.flavour == Flavour::Postgres && *a.plain() == Ty::Text && !equal {
            self.note(ALPHABET);
        }
        if self.flavour == Flavour::MySql && *a.plain() == Ty::Text {
            if !equal {
                self.note(ALPHABET);
            }
            self.note(ALIKE);
        }
        if !equal && matches!(a.plain(), Ty::Enum(_)) {
            return cant(&a.text, "the cases of an enum have no order in Rustle; list the ones you mean");
        }
        let sign = match op {
            BinaryOperator::Eq => "==".to_string(),
            BinaryOperator::NotEq => "!=".to_string(),
            op => op.to_string(),
        };
        let put = |a: &Value, b: &Value| {
            Value::new(format!("{} {sign} {}", a.at(tight::DEFAULT), b.at(tight::DEFAULT)), Ty::Bool, tight::COMPARE)
        };
        if !a.optional() && !b.optional() {
            return Ok(put(&a, &b));
        }
        if !equal {
            let (a, b) = (Value { rows: None, ..a }, Value { rows: None, ..b });
            return self.lift(&[a, b], yes(false), |v| Ok(put(&v[0], &v[1])));
        }
        let there = |v: &Value| Value::new(format!("{} is some", v.at(tight::DEFAULT)), Ty::Bool, tight::COMPARE);
        let mut all: Vec<Value> = vec![];
        if *op == BinaryOperator::NotEq {
            all.extend([&a, &b].into_iter().filter(|v| v.optional()).map(there));
        } else if a.optional() && b.optional() {
            all.push(there(&a));
        }
        all.push(put(&some(&a), &some(&b)));
        Ok(and(all))
    }

    /// Says so where texts are kept apart that the database may take for the same one.
    pub fn told_apart(&mut self, ty: &Ty) {
        if self.flavour == Flavour::MySql && *plain(ty) == Ty::Text {
            self.note(ALIKE);
        }
    }

    /// Works something out from values that are there, or gives `none` if one isn't.
    fn lift(&mut self, vs: &[Value], none: Value, f: impl FnOnce(&[Value]) -> Result<Value>) -> Result<Value> {
        let mut plain = vs.to_vec();
        let mut around = vec![];
        // What is worked out from a sum of nothing is NULL in SQL as well.
        let strict = none.text == "none";
        let mut of: Vec<String> = vec![];
        for r in vs.iter().filter_map(|v| v.rows.as_ref()) {
            of.extend(r.of.iter().filter(|r| !of.contains(r)).cloned().collect::<Vec<_>>());
        }
        if !of.is_empty() && !strict {
            self.note(NOTHING);
        }
        let rows = (strict && !of.is_empty()).then_some(Rows { of, zero: false });
        for v in &mut plain {
            if v.text == "none" {
                return Ok(none);
            }
            if v.optional() {
                self.unsure = true;
                let name = self.fresh("v");
                around.push((v.at(tight::OR), name.clone()));
                *v = Value::atom(name, v.plain().clone());
            }
        }
        let mut r = f(&plain)?;
        self.taken.retain(|t| !around.iter().any(|a| a.1 == *t));
        if around.is_empty() {
            return Ok(Value { rows, ..r });
        }
        if none.optional() {
            r = some(&r);
        }
        for (v, name) in around.into_iter().rev() {
            r = Value::atom(format!("match {v} {{ some({name}) => {}, none => {} }}", r.text, none.text), r.ty);
        }
        Ok(Value { rows, ..r })
    }

    fn like(&mut self, e: &Expr, pattern: &Expr, escape: Option<&Expr>, fold: bool, is: bool) -> Result<Value> {
        // SQLite takes a pattern in double quotes as a text too, unless a column is called that.
        let named = match pattern {
            Expr::Identifier(n) if n.quote_style == Some('"') && self.flavour == Flavour::Sqlite => {
                self.find(None, n)?.is_none().then(|| n.value.clone())
            }
            _ => None,
        };
        let Some(p) = text_of(pattern).or(named) else {
            return cant(pattern, "a pattern has to be written out");
        };
        // SQLite has no way to write a plain `%`, unless the query says which.
        let escape = match escape.map(|e| (e, text_of(e))) {
            None => (self.flavour != Flavour::Sqlite).then_some('\\'),
            Some((_, Some(s))) if s.chars().count() < 2 => s.chars().next(),
            Some((e, _)) => return cant(format!("ESCAPE {e}"), "it has to be one character"),
        };
        let Some(pattern) = pieces(&p, escape) else {
            return cant(format!("LIKE '{p}'"), "nothing follows the character that escapes the next one");
        };
        let v = self.value(e)?;
        let v = self.bare(v);
        // A pattern for the day of a time, such as `2024-01-%`. More would be about its time of day.
        let by_day =
            matches!(&pattern[..], [start @ .., Piece::Any] if start.len() <= 10 && !start.contains(&Piece::Any));
        let v = match (v.plain(), self.flavour) {
            (Ty::Text, _) => v,
            (Ty::Instant, Flavour::Sqlite) if !by_day => {
                return cant(e, "it is a time, and Rustle writes only its day as a text");
            }
            (_, Flavour::Sqlite) => self.written(e, v)?,
            _ => return cant(e, "LIKE needs a text"),
        };
        self.told_apart(v.plain());
        if self.flavour == Flavour::Sqlite && p.chars().any(|c| !c.is_ascii() && c.is_alphabetic()) {
            self.note("`LIKE` ignores capitals in all letters here. In SQLite it does so only from A to Z.");
        }
        let (starts, ends) = (pattern.first() == Some(&Piece::Any), pattern.last() == Some(&Piece::Any));
        let mut inner = &pattern[..];
        while let [Piece::Any, rest @ ..] = inner {
            inner = rest;
        }
        while let [rest @ .., Piece::Any] = inner {
            inner = rest;
        }
        let same = |c: char| if fold { c.to_lowercase().collect::<String>() } else { c.to_string() };
        let simple: Option<String> =
            inner.iter().map(|p| if let Piece::Is(c) = p { Some(same(*c)) } else { None }).collect();
        let part = match &simple {
            Some(s) => quoted(s)?,
            None => {
                let whole = pattern.iter().map(|p| match p {
                    Piece::Any => "%".to_string(),
                    Piece::One => "_".to_string(),
                    Piece::Is(c @ ('%' | '_' | '\\')) => format!("\\{c}"),
                    Piece::Is(c) => same(*c),
                });
                quoted(&whole.collect::<String>())?
            }
        };
        let r = self.lift(&[v], yes(false), |v| {
            let x = if fold { format!("lower({})", v[0].text) } else { v[0].text.clone() };
            let r = match (starts, ends) {
                _ if simple.is_none() => Value::atom(format!("like({x}, {part})"), Ty::Bool),
                _ if inner.is_empty() && !pattern.is_empty() => yes(true),
                (true, true) => Value::atom(format!("contains({x}, {part})"), Ty::Bool),
                (true, false) => Value::atom(format!("ends_with({x}, {part})"), Ty::Bool),
                (false, true) => Value::atom(format!("starts_with({x}, {part})"), Ty::Bool),
                (false, false) => {
                    let sign = if is { "==" } else { "!=" };
                    return Ok(Value::new(format!("{x} {sign} {part}"), Ty::Bool, tight::COMPARE));
                }
            };
            Ok(if is { r } else { not(&r) })
        })?;
        Ok(r)
    }

    /// Writes a value that takes its type from the other one as that type, and follows a reference to compare its key.
    pub fn fit(&mut self, a: Value, b: Value) -> Result<(Value, Value)> {
        let (x, y) = (self.beside(a.clone(), &b)?, self.beside(b, &a)?);
        Ok((x, y))
    }

    fn beside(&mut self, v: Value, other: &Value) -> Result<Value> {
        let want = other.plain().clone();
        match (&v.open, &want) {
            (Open::Param(p), _) if other.open == Open::No => return self.param(&p.clone(), &want, &other.text),
            (Open::Text(_) | Open::Number, Ty::Id(t) | Ty::Loose(t)) if !self.has_plain_key(t) => {
                return self.param(&format!("={}", v.text), &want, &other.text);
            }
            (Open::Number, _) if other.open == Open::YearText => {
                return cant(
                    &v.text,
                    "SQLite's `strftime` gives a text, which never equals a number; write the year in quotes, or cast it",
                );
            }
            (Open::Number, _) if other.open == Open::Year && v.text.len() == 4 => {
                return Ok(Value::atom(format!("@{}-01-01", v.text), Ty::Date));
            }
            (Open::Text(s), _)
                if matches!(other.open, Open::Year | Open::YearText)
                    && s.len() == 4
                    && s.bytes().all(|b| b.is_ascii_digit()) =>
            {
                return Ok(Value::atom(format!("@{s}-01-01"), Ty::Date));
            }
            (Open::Text(s), Ty::Date | Ty::Instant) => return self.moment(s, &want),
            (Open::Text(s), Ty::Enum(n)) => {
                let cases = self.schema.cases(n);
                if !cases.contains(s) {
                    return cant(format!("'{s}'"), format!("{n} has no such case; it has {}", cases.join(", ")));
                }
                return Ok(Value::atom(s.clone(), want));
            }
            // A number in quotes, beside a column of numbers.
            (Open::Text(s), Ty::Int | Ty::Decimal) if whole(s, want == Ty::Decimal) => {
                return Ok(Value { open: Open::No, ..Value::atom(s.clone(), want) });
            }
            // SQLite writes a number as a text to compare it with a column of texts.
            (Open::Number, Ty::Text)
                if self.flavour == Flavour::Sqlite
                    && !other.text.contains([' ', '(', '"'])
                    && v.text.bytes().all(|b| b.is_ascii_digit())
                    && (v.text == "0" || !v.text.starts_with('0')) =>
            {
                self.note(
                    "SQLite compares a column of texts with a number as two texts, so `\"10\"` comes before `\"9\"`.",
                );
                return Ok(Value::atom(format!("\"{}\"", v.text), Ty::Text));
            }
            _ => {}
        }
        // `product = 'A1'`, where the key of the table is an ordinary text.
        if let Ty::Id(t) | Ty::Loose(t) = v.plain()
            && self.has_plain_key(t)
            && !matches!(want, Ty::Id(_) | Ty::Loose(_) | Ty::Never)
        {
            let key = self.schema.table(t).unwrap().key[0].clone();
            let loose = matches!(v.plain(), Ty::Loose(_));
            let optional = v.optional() || loose;
            let ty = self.schema.table(t).unwrap().fields.iter().find(|f| f.0 == key).unwrap().1.clone();
            let text = format!("{}{}{key}", v.at(tight::ATOM), if optional { "?." } else { "." });
            return Ok(Value::atom(text, if optional { ty.opt() } else { ty }));
        }
        Ok(v)
    }

    /// A reference as the key it holds, to stand in a set with that key.
    pub fn bare(&mut self, v: Value) -> Value {
        let (Ty::Id(t) | Ty::Loose(t)) = v.plain() else { return v };
        if !self.has_plain_key(t) {
            return v;
        }
        let loose = matches!(v.plain(), Ty::Loose(_));
        let t = self.schema.table(t).unwrap();
        let ty = t.fields.iter().find(|f| f.0 == t.key[0]).unwrap().1.clone();
        let optional = v.optional() || loose;
        let text = format!("{}{}{}", v.at(tight::ATOM), if optional { "?." } else { "." }, t.key[0]);
        Value::atom(text, if optional { ty.opt() } else { ty })
    }

    /// Whether the key of a table is an ordinary value, and not an `Id`.
    fn has_plain_key(&self, table: &str) -> bool {
        let Some(t) = self.schema.table(table) else { return false };
        t.key.len() == 1 && t.fields.iter().any(|f| f.0 == t.key[0] && !matches!(f.1, Ty::Id(_) | Ty::Loose(_)))
    }

    fn moment(&mut self, s: &str, ty: &Ty) -> Result<Value> {
        let Some((d, t)) = day(s) else {
            return cant(format!("'{s}'"), "it stands for a time, and isn't written like one");
        };
        if *ty == Ty::Date {
            if t.chars().any(|c| c.is_ascii_digit() && c != '0') {
                return cant(format!("'{s}'"), "it has a time of day, and is compared with a day");
            }
            return Ok(Value::atom(format!("@{d}"), Ty::Date));
        }
        self.note("Times without a zone are read as UTC.");
        if t.is_empty() && self.flavour == Flavour::Sqlite {
            self.note(format!(
                "SQLite compares times as texts, so `{d} 00:00:00` comes after `{d}` there. Here both are the same moment."
            ));
        }
        let t = match t.len() {
            0 => "00:00:00".into(),
            5 => format!("{t}:00"),
            _ => t.to_string(),
        };
        Ok(Value::atom(format!("@{d}T{t}Z"), Ty::Instant))
    }

    /// A parameter for a placeholder, or for the id `=5`, whose type is known by now.
    fn param(&mut self, sql: &str, ty: &Ty, beside: &str) -> Result<Value> {
        let table = if let Ty::Id(t) | Ty::Loose(t) = ty { Some(t.clone()) } else { None };
        // The same id of another table is another parameter.
        let known = if sql.starts_with('=') { format!("{sql} {ty}") } else { sql.to_string() };
        if let Some((name, t)) = self.given.get(&known) {
            return Ok(Value::atom(name.clone(), t.clone()));
        }
        if matches!(ty, Ty::Never | Ty::Row(_) | Ty::Record(_) | Ty::Coll(_)) {
            return cant(sql, "nothing says which type it has");
        }
        let named = sql.trim_start_matches([':', '@', '$', '?', '=']);
        let like = if !sql.starts_with('=') && named.starts_with(|c: char| c.is_ascii_alphabetic()) {
            named.to_string()
        } else {
            let last = |s: &str| s.rsplit(['.', ' ', '(']).next().unwrap().trim_end_matches(')').to_string();
            match &table {
                Some(t) => format!("the_{}", t.strip_suffix('s').unwrap_or(t)),
                None => format!("the_{}", last(beside)),
            }
        };
        let name = self.fresh(&like);
        let ty = if let Some(t) = &table { Ty::Id(t.clone()) } else { ty.clone() };
        self.params.push((name.clone(), table.unwrap_or_else(|| ty.to_string())));
        if sql.starts_with('=') {
            self.note(format!(
                "An id only comes from outside, as a parameter. Run this with `--{name} {}`.",
                sql.trim_start_matches('=').replace('"', "'")
            ));
        }
        self.given.insert(known, (name.clone(), ty.clone()));
        Ok(Value::atom(name, ty))
    }

    /// Today or now, which Rustle takes from outside, so that a query gives the same answer again.
    fn clock(&mut self, name: &str, ty: Ty) -> Value {
        if let Some((n, t)) = self.given.get(name) {
            return Value::atom(n.clone(), t.clone());
        }
        let own = self.fresh(name);
        self.params.push((own.clone(), ty.to_string()));
        self.note(format!(
            "A query doesn't know the time by itself. Give it as `--{own}`, such as {}.",
            match ty {
                Ty::Date => "2026-01-31",
                _ => "2026-01-31T09:30:00Z",
            }
        ));
        self.given.insert(name.into(), (own.clone(), ty.clone()));
        Value::atom(own, ty)
    }

    /// The value of a column.
    pub fn column(&mut self, depth: usize, s: usize, c: usize) -> Result<Value> {
        let scope = &self.scopes[self.scopes.len() - 1 - depth];
        let source = &scope.sources[s];
        let ty = source.columns[c].ty.clone();
        if source.reach == Reach::Missing {
            return Ok(Value::none());
        }
        // A query inside a total: these names are not in the group around it.
        if scope.groups.is_some() {
            return cant(
                &source.columns[c].known_as[0],
                if depth > 0 {
                    "a query inside another one can't use the groups of that one"
                } else {
                    "it is neither in GROUP BY nor inside a total"
                },
            );
        }
        let name = source.columns[c].name.clone();
        let optional = self.path(depth, s)?.1;
        let text = self.member(depth, s, &name)?;
        // A table that is reached by a reference shows its key as that reference.
        Ok(Value::atom(text, if optional && !matches!(ty, Ty::Option(_)) { ty.opt() } else { ty }))
    }

    pub fn value(&mut self, e: &Expr) -> Result<Value> {
        // In a query with groups, whatever is grouped by goes by its name there.
        if self.scopes.last().is_some_and(|s| s.groups.is_some() && !s.hidden) && !matches!(e, Expr::Nested(_)) {
            let groups = self.scope().groups.take().unwrap();
            let counted = (self.notes.len(), self.params.len());
            let row = if self.has_total(e) { None } else { self.value(e).ok() };
            self.scope().groups = Some(groups.clone());
            if let Some(g) = row.and_then(|v| groups.into_iter().find(|g| g.row == v.text)) {
                return Ok(g.out);
            }
            self.notes.truncate(counted.0);
            if self.params.len() > counted.1 {
                let gone: Vec<_> = self.params.drain(counted.1..).map(|p| p.0).collect();
                self.given.retain(|_, v| !gone.contains(&v.0));
                self.taken.retain(|t| !gone.contains(t));
            }
        }
        match e {
            Expr::Nested(e) => self.value(e),
            Expr::Identifier(n) => match self.find(None, n)? {
                Some((d, s, c)) => self.column(d, s, c),
                // SQLite takes an unknown name in double quotes as a text.
                None if n.quote_style == Some('"') && self.flavour == Flavour::Sqlite => self.text(&n.value),
                None => cant(n, "there is no such column"),
            },
            Expr::CompoundIdentifier(ids) => {
                let [.., t, n] = &ids[..] else { return cant(e, "odd name") };
                match self.find(Some(t), n)? {
                    Some((d, s, c)) => self.column(d, s, c),
                    None => cant(e, "there is no such column"),
                }
            }
            Expr::Value(v) => match &v.value {
                Lit::Number(n, _) if n.contains(['e', 'E']) => cant(n, "write the number out"),
                Lit::Number(n, _) => {
                    let n = if n.starts_with('.') { format!("0{n}") } else { n.trim_end_matches('.').to_string() };
                    let ty = if n.contains('.') { Ty::Decimal } else { Ty::Int };
                    Ok(Value { open: Open::Number, ..Value::atom(n, ty) })
                }
                Lit::Boolean(b) => Ok(yes(*b)),
                Lit::Null => Ok(Value::none()),
                Lit::Placeholder(p) => {
                    if let Some((n, t)) = self.given.get(p) {
                        return Ok(Value::atom(n.clone(), t.clone()));
                    }
                    let p = if p == "?" {
                        format!("?{}", v.span.start.column + 1000 * v.span.start.line)
                    } else {
                        p.clone()
                    };
                    Ok(Value { open: Open::Param(p.clone()), ..Value::atom(p, Ty::Never) })
                }
                _ => match text_of(e) {
                    Some(s) => self.text(&s),
                    None => cant(e, "Rustle has no such literal"),
                },
            },
            Expr::TypedString(t) => {
                let Some(s) = text_of(&Expr::Value(t.value.clone())) else { return cant(e, "odd literal") };
                match &t.data_type {
                    DataType::Date => self.moment(&s, &Ty::Date),
                    DataType::Timestamp(..) | DataType::Datetime(_) => self.moment(&s, &Ty::Instant),
                    _ => cant(e, "Rustle has no such type"),
                }
            }
            Expr::UnaryOp { op: UnaryOperator::Minus, expr } => {
                let v = self.value(expr)?;
                self.lift(&[v], Value::none(), |v| {
                    Ok(Value::new(format!("-{}", v[0].at(tight::ATOM)), v[0].ty.clone(), tight::UNARY))
                })
            }
            Expr::UnaryOp { op: UnaryOperator::Plus, expr } => self.value(expr),
            Expr::BinaryOp { left, op, right } => self.arithmetic(e, left, op, right),
            Expr::Cast { expr, data_type, .. } => self.cast(e, expr, data_type),
            Expr::Case { operand, conditions, else_result, .. } => {
                self.case(operand.as_deref(), conditions, else_result.as_deref())
            }
            Expr::Extract { field: DateTimeField::Year, expr, .. } => self.year(expr),
            Expr::Extract { field: DateTimeField::Month, expr, .. } => self.part_of(expr, 6),
            Expr::Extract { field: DateTimeField::Day, expr, .. } => self.part_of(expr, 9),
            Expr::Extract { .. } => cant(e, "Rustle has only the year, the month and the day of a date"),
            Expr::Substring { expr, substring_from, substring_for, .. } => {
                self.substring(e, expr, substring_from.as_deref(), substring_for.as_deref())
            }
            Expr::Floor { field: CeilFloorKind::DateTimeField(DateTimeField::NoDateTime), .. }
            | Expr::Ceil { .. }
            | Expr::Floor { .. } => cant(e, "Rustle has no rounding up or down"),
            Expr::Trim { trim_where: None, trim_what: None, expr, trim_characters: None } => self.call("trim", expr),
            Expr::Function(f) => self.function(f),
            Expr::Subquery(q) => self.scalar(q),
            Expr::Interval(_) => cant(e, "a length of time can only be added to a date"),
            Expr::Collate { expr, collation } => {
                let v = self.value(expr)?;
                let name = collation.to_string().to_ascii_lowercase();
                let name = name.trim_matches(['"', '`', '\'']).to_string();
                // These compare texts by their characters, as Rustle does.
                let same = ["c", "posix", "ucs_basic", "binary"].contains(&name.as_str())
                    || name.starts_with("c.")
                    || name.ends_with("_bin");
                if same {
                    return Ok(v);
                }
                if self.flavour == Flavour::MySql {
                    self.told_apart(&v.ty);
                    self.note(ALPHABET);
                    return Ok(v);
                }
                let folds =
                    ["nocase", "rtrim"].contains(&name.as_str()) || name.contains("_ci") || name.contains("-ks-");
                if folds || self.flavour == Flavour::Sqlite {
                    return cant(
                        e,
                        "Rustle compares texts exactly; for one that ignores capitals, compare `lower(…)` of both",
                    );
                }
                self.note(ALPHABET);
                Ok(v)
            }
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsDistinctFrom(..)
            | Expr::IsNotDistinctFrom(..)
            | Expr::InList { .. }
            | Expr::InSubquery { .. }
            | Expr::Between { .. }
            | Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::Exists { .. }
            | Expr::UnaryOp { op: UnaryOperator::Not, .. } => self.verdict(e),
            _ => cant(e, "Rustle has nothing like it"),
        }
    }

    /// A condition as a value, which is missing where it is neither true nor false.
    fn verdict(&mut self, e: &Expr) -> Result<Value> {
        let before = std::mem::replace(&mut self.unsure, false);
        let t = self.holds(e, true)?;
        let unsure = std::mem::replace(&mut self.unsure, before) && !matches!(e, Expr::IsNull(_) | Expr::IsNotNull(_));
        if !unsure {
            return Ok(t);
        }
        let f = self.holds(e, false)?;
        if t.text == "false" && f.text == "false" {
            return Ok(Value::none());
        }
        let text =
            format!("if {} then some(true) else if {} then some(false) else none", t.at(tight::OR), f.at(tight::OR));
        Ok(Value::new(text, Ty::Bool.opt(), tight::LOOSE))
    }

    fn text(&mut self, s: &str) -> Result<Value> {
        // One that turns out to be a date or a case is never written as a text.
        let text = quoted(s)?;
        Ok(Value { open: Open::Text(s.into()), ..Value::atom(text, Ty::Text) })
    }

    fn arithmetic(&mut self, e: &Expr, l: &Expr, op: &BinaryOperator, r: &Expr) -> Result<Value> {
        use BinaryOperator::*;
        if let (Plus | Minus, Expr::Interval(i)) = (op, r) {
            let v = self.value(l)?;
            let (n, unit) = match (text_of(&i.value), &i.leading_field) {
                (Some(s), None) => {
                    let mut p = s.split_whitespace().map(String::from);
                    match (p.next(), p.next(), p.next()) {
                        (Some(n), Some(u), None) => (n, u),
                        _ => return cant(e, "write the interval as one number and a unit"),
                    }
                }
                (Some(s), Some(f)) => (s, f.to_string()),
                (None, Some(f)) => (i.value.to_string(), f.to_string()),
                _ => return cant(e, "write the interval as one number and a unit"),
            };
            let unit = unit.to_ascii_lowercase();
            let unit = unit.trim_end_matches('s');
            let known = v.text.strip_prefix('@').and_then(literal::parse_date).filter(|_| *v.plain() == Ty::Date);
            let (n, unit) = match (n.parse::<u32>(), unit) {
                // A day that is written out can be worked out here. The 31st becomes the last day of a shorter month.
                (Ok(n), "month" | "quarter" | "year") if known.is_some() => {
                    let n = n as i64
                        * if unit == "month" {
                            1
                        } else if unit == "quarter" {
                            3
                        } else {
                            12
                        };
                    if n > 12 * 2000 {
                        return cant(e, "that is too far away");
                    }
                    let day = every::months(known.unwrap() as i64, if *op == Plus { n } else { -n });
                    let (y, m, d) = literal::civil(day);
                    let day = format!("{y:04}-{m:02}-{d:02}");
                    if literal::parse_date(&day).is_none() {
                        return cant(e, "that is too far away");
                    }
                    return Ok(Value::atom(format!("@{day}"), Ty::Date));
                }
                (Ok(n), "week") if n <= u32::MAX / 7 => (n * 7, "day"),
                (Ok(n), "day" | "hour" | "minute") => (n, unit),
                _ => return cant(e, "Rustle adds whole weeks, days, hours and minutes, but not months or years"),
            };
            if !matches!(v.plain(), Ty::Date | Ty::Instant) {
                return cant(e, "only a date or a time can move by an interval");
            }
            if *v.plain() == Ty::Date && unit != "day" {
                return cant(e, "a Date moves only by whole days");
            }
            return self.lift(&[v], Value::none(), |v| {
                Ok(Value::new(format!("{} {op} {n}.{unit}s", v[0].at(tight::ADD)), v[0].ty.clone(), tight::ADD))
            });
        }
        let (a, b) = match op {
            Plus | Minus | Multiply | Divide | StringConcat => (self.value(l)?, self.value(r)?),
            And | Or | Eq | NotEq | Lt | LtEq | Gt | GtEq | Spaceship => return self.verdict(e),
            _ => return cant(e, format!("Rustle has no `{op}`")),
        };
        if *op == StringConcat && self.flavour == Flavour::MySql {
            return cant(e, "`||` means OR in MySQL, unless PIPES_AS_CONCAT is set; write CONCAT(…) or OR");
        }
        let (a, b) = self.fit(a, b)?;
        let (sign, level, ok): (&str, u8, fn(&Ty) -> bool) = match op {
            Plus => ("+", tight::ADD, Ty::is_num),
            Minus => ("-", tight::ADD, Ty::is_num),
            Multiply => ("*", tight::MULTIPLY, Ty::is_num),
            Divide => ("/", tight::MULTIPLY, Ty::is_num),
            _ => ("+", tight::ADD, |t| *t == Ty::Text),
        };
        for (v, e) in [(&a, l), (&b, r)] {
            if v.text != "none" && !ok(v.plain()) {
                return cant(e, format!("`{op}` can't take a value of type `{}` here", v.plain()));
            }
        }
        if *op == Divide {
            if self.flavour != Flavour::MySql && *a.plain() == Ty::Int && *b.plain() == Ty::Int {
                self.note("`/` between whole numbers keeps the fraction here. Postgres and SQLite cut it off.");
            } else if self.flavour == Flavour::Sqlite && !real(l) && !real(r) {
                self.note(
                    "SQLite keeps a decimal such as 10.00 as the whole number 10, and then `/` can cut off the fraction. \
                     Here it never does.",
                );
            }
            // It gives an option by itself, because the divisor can be 0.
            let sure = b.open == Open::Number && b.text.chars().any(|c| ('1'..='9').contains(&c));
            let r = self.lift(&[a, b], Value::none(), |v| {
                Ok(Value::new(format!("{} / {}", v[0].at(level), v[1].at(level + 1)), Ty::Decimal.opt(), level))
            })?;
            return Ok(if sure && r.tight == level {
                Value { rows: r.rows, ..Value::new(format!("{} ?? 0", r.text), Ty::Decimal, tight::DEFAULT) }
            } else {
                r
            });
        }
        let zero = *op == Multiply && [&a, &b].iter().any(|v| v.rows.as_ref().is_some_and(|r| r.zero));
        let v = self.lift(&[a, b], Value::none(), |v| {
            let ty = if v.iter().any(|v| v.ty == Ty::Decimal) { Ty::Decimal } else { v[0].ty.clone() };
            Ok(Value::new(format!("{} {sign} {}", v[0].at(level), v[1].at(level + 1)), ty, level))
        })?;
        Ok(Value { rows: v.rows.map(|r| Rows { zero, ..r }), ..v })
    }

    fn cast(&mut self, e: &Expr, x: &Expr, to: &DataType) -> Result<Value> {
        let v = self.value(x)?;
        let mut v = self.bare(v);
        let given = match to {
            DataType::Numeric(i) | DataType::Decimal(i) | DataType::Dec(i) => *i,
            _ => ExactNumberInfo::None,
        };
        // How many characters it keeps. SQLite takes the length for a remark.
        let length = match to {
            _ if self.flavour == Flavour::Sqlite => None,
            DataType::Varchar(Some(CharacterLength::IntegerLength { length, .. }))
            | DataType::CharacterVarying(Some(CharacterLength::IntegerLength { length, .. }))
            | DataType::Char(Some(CharacterLength::IntegerLength { length, .. }))
            | DataType::Character(Some(CharacterLength::IntegerLength { length, .. })) => Some(*length),
            DataType::Char(None) | DataType::Character(None) if self.flavour == Flavour::Postgres => Some(1),
            _ => None,
        };
        if self.flavour == Flavour::Postgres
            && length > Some(1)
            && matches!(to, DataType::Char(_) | DataType::Character(_))
        {
            self.note("Postgres fills a CHAR up with spaces, and a query here doesn't.");
        }
        let to = to.to_string().to_ascii_lowercase();
        let to = to.split('(').next().unwrap().trim();
        if v.text == "none" {
            return Ok(v);
        }
        if let Open::Text(s) = &v.open {
            match to {
                "date" => return self.moment(&s.clone(), &Ty::Date),
                "timestamp" | "timestamptz" | "datetime" | "timestamp with time zone" => {
                    return self.moment(&s.clone(), &Ty::Instant);
                }
                _ => {}
            }
        }
        if let Open::Param(p) = &v.open {
            let ty = match to {
                "date" => Ty::Date,
                "timestamp" | "timestamptz" | "datetime" => Ty::Instant,
                "int" | "integer" | "bigint" => Ty::Int,
                "numeric" | "decimal" => Ty::Decimal,
                "text" | "varchar" | "char" | "character" | "character varying" => Ty::Text,
                _ => return cant(e, "Rustle has no such type"),
            };
            v = self.param(&p.clone(), &ty, "value")?;
            if !matches!(ty, Ty::Text | Ty::Decimal) {
                return Ok(v);
            }
        }
        let whole = ["int", "integer", "bigint", "smallint", "signed", "signed integer", "int4", "int8"].contains(&to);
        let text = ["text", "varchar", "char", "character", "character varying"].contains(&to);
        if matches!(v.open, Open::Year | Open::YearText) && (whole || text) {
            return Ok(Value { open: if whole { Open::Year } else { v.open }, ..v });
        }
        let number = ["numeric", "decimal", "real", "float", "double", "double precision"].contains(&to);
        match v.plain() {
            Ty::Int if whole => Ok(v),
            Ty::Decimal if number => {
                let digits = match given {
                    _ if self.flavour == Flavour::Sqlite => None,
                    ExactNumberInfo::PrecisionAndScale(_, s) if (0..=30).contains(&s) => Some(s),
                    ExactNumberInfo::PrecisionAndScale(..) => {
                        return cant(e, "it has at most 30 digits after the point");
                    }
                    ExactNumberInfo::Precision(_) => Some(0),
                    ExactNumberInfo::None
                        if self.flavour == Flavour::MySql && ["decimal", "dec", "numeric"].contains(&to) =>
                    {
                        Some(0)
                    }
                    ExactNumberInfo::None => None,
                };
                match digits {
                    Some(n) => self.rounded(v, &n.to_string()),
                    None => Ok(v),
                }
            }
            // The same number; the type tells a division after it to keep the fraction.
            Ty::Int if number => {
                let ty = if v.optional() { Ty::Decimal.opt() } else { Ty::Decimal };
                Ok(Value { ty, ..v })
            }
            Ty::Text if text => self.cut(v, length),
            Ty::Date if to == "date" => Ok(v),
            Ty::Instant if to == "date" => self.day_of(v),
            Ty::Int | Ty::Date if text => {
                let v =
                    self.lift(&[v], Value::none(), |v| Ok(Value::atom(format!("text({})", v[0].text), Ty::Text)))?;
                self.cut(v, length)
            }
            Ty::Text if whole || number => {
                self.note(match self.flavour {
                    Flavour::Postgres => "A text that isn't a number is `none` here. Postgres stops there.",
                    Flavour::MySql | Flavour::Sqlite => {
                        "A text that isn't a number is `none` here. SQL takes the digits it starts with, or 0."
                    }
                    Flavour::Any => {
                        "A text that isn't a number is `none` here. Postgres stops there, and MySQL and SQLite take the \
                         digits it starts with, or 0."
                    }
                });
                let digits = match given {
                    ExactNumberInfo::PrecisionAndScale(_, s) if (0..=20).contains(&s) => s,
                    ExactNumberInfo::Precision(_) => 0,
                    // MySQL's `DECIMAL` has no fraction.
                    ExactNumberInfo::None if self.flavour == Flavour::MySql && to == "decimal" => 0,
                    _ => 12,
                };
                self.lift(&[v], Value::none(), |v| {
                    let x = &v[0].text;
                    Ok(if whole {
                        Value::atom(format!("int({x})"), Ty::Int.opt())
                    } else {
                        Value::atom(format!("decimal({x}, {digits})"), Ty::Decimal.opt())
                    })
                })
            }
            t => cant(e, format!("Rustle doesn't turn a `{t}` into another type")),
        }
    }

    /// The first characters of a text, for a type that holds no more.
    fn cut(&mut self, v: Value, length: Option<u64>) -> Result<Value> {
        let Some(n) = length else { return Ok(v) };
        self.lift(&[v], Value::none(), |v| Ok(Value::atom(format!("substring({}, 1, {n})", v[0].text), Ty::Text)))
    }

    /// A number with this many digits after the point.
    fn rounded(&mut self, v: Value, digits: &str) -> Result<Value> {
        self.note(ROUND);
        let optional = v.optional();
        self.lift(&[v], Value::none(), |v| {
            let r = Value::atom(format!("divide({}, 1, {digits})", v[0].text), Ty::Decimal.opt());
            Ok(if optional { r } else { Value::new(format!("{} ?? 0", r.text), Ty::Decimal, tight::DEFAULT) })
        })
    }

    fn case(&mut self, of: Option<&Expr>, whens: &[CaseWhen], other: Option<&Expr>) -> Result<Value> {
        let mut tests = vec![];
        let mut values = vec![];
        for w in whens {
            let test = match of {
                Some(x) => {
                    let (a, b) = (self.value(x)?, self.value(&w.condition)?);
                    self.compare(&BinaryOperator::Eq, a, b)?
                }
                None => self.holds(&w.condition, true)?,
            };
            // It never gets here, or never further.
            if test.text == "false" {
                continue;
            }
            values.push(self.value(&w.result)?);
            if test.text == "true" {
                break;
            }
            tests.push(test);
        }
        if values.len() == tests.len() {
            values.push(match other {
                Some(e) => self.value(e)?,
                None => Value::none(),
            });
        }
        if tests.is_empty() {
            return Ok(values.remove(0));
        }
        let values = self.alike(values)?;
        let ty = values[0].ty.clone();
        let mut text = String::new();
        for (t, v) in tests.iter().zip(&values) {
            text += &format!("if {} then {} else ", t.at(tight::OR), v.at(tight::OR));
        }
        text += &values.last().unwrap().at(tight::OR);
        Ok(Value::new(text, ty, tight::LOOSE))
    }

    /// Gives a type to those of these values that have none by themselves.
    fn settle(&mut self, vs: &mut [Value]) -> Result<()> {
        let Some(sure) = vs.iter().find(|v| v.open == Open::No && *v.plain() != Ty::Never).cloned() else {
            return Ok(());
        };
        for v in vs {
            if let (Open::Text(_) | Open::Number, Ty::Id(_) | Ty::Loose(_)) = (&v.open, sure.plain()) {
                return cant(&v.text, format!("it stands in for `{}`, and an id can't be written out", sure.text));
            }
            *v = self.beside(v.clone(), &sure)?;
        }
        Ok(())
    }

    /// Gives values one type: all options if one is.
    pub fn alike(&mut self, mut vs: Vec<Value>) -> Result<Vec<Value>> {
        self.settle(&mut vs)?;
        if vs.iter().any(|v| v.rows.is_some()) {
            self.note(NOTHING);
        }
        let known = vs.iter().map(|v| v.plain().clone()).filter(|t| *t != Ty::Never);
        let ty = known.reduce(|a, b| if a == Ty::Int && b == Ty::Decimal { b } else { a }).unwrap_or(Ty::Never);
        let optional = vs.iter().any(|v| v.optional());
        let ty = if optional { ty.opt() } else { ty };
        Ok(vs
            .iter()
            .map(|v| Value { ty: ty.clone(), rows: None, ..if optional { some(v) } else { v.clone() } })
            .collect())
    }

    /// A number as a Decimal.
    pub fn decimal(&mut self, v: Value) -> Result<Value> {
        if *v.plain() != Ty::Int {
            return Ok(v);
        }
        self.lift(&[v], Value::none(), |v| {
            let whole = v[0].text.chars().all(|c| c.is_ascii_digit());
            Ok(if whole {
                Value::atom(format!("{}.0", v[0].text), Ty::Decimal)
            } else {
                Value::new(format!("{} * 1.0", v[0].at(tight::MULTIPLY)), Ty::Decimal, tight::MULTIPLY)
            })
        })
    }

    fn call(&mut self, name: &str, e: &Expr) -> Result<Value> {
        let v = self.value(e)?;
        let v = self.bare(v);
        if v.text != "none" && *v.plain() != Ty::Text {
            return cant(e, format!("`{name}` needs a text"));
        }
        if self.flavour == Flavour::Sqlite && name != "trim" {
            self.note(format!("`{name}` changes all letters here. In SQLite it changes only those from A to Z."));
        }
        self.lift(&[v], Value::none(), |v| Ok(Value::atom(format!("{name}({})", v[0].text), Ty::Text)))
    }

    /// The first day of the month or year of a date.
    fn start(&mut self, unit: &str, e: &Expr) -> Result<Value> {
        let v = self.value(e)?;
        match v.plain() {
            Ty::Date => {}
            Ty::Instant => self.note(ZONE),
            t => return cant(e, format!("`{unit}` needs a Date or an Instant, and this is `{t}`")),
        }
        self.lift(&[v], Value::none(), |v| Ok(Value::atom(format!("{unit}({})", v[0].text), Ty::Date)))
    }

    fn day(&mut self, f: &Function, x: &Expr) -> Result<Value> {
        let v = self.value(x)?;
        match v.plain() {
            Ty::Date | Ty::Instant => self.day_of(v),
            _ => cant(f, "it needs a Date or an Instant"),
        }
    }

    /// The day of a time, or the day itself.
    fn day_of(&mut self, v: Value) -> Result<Value> {
        if *v.plain() != Ty::Instant {
            return Ok(v);
        }
        self.note(ZONE);
        self.lift(&[v], Value::none(), |v| Ok(Value::atom(format!("date({})", v[0].text), Ty::Date)))
    }

    /// A value the way SQL writes it as a text.
    fn written(&mut self, e: &Expr, v: Value) -> Result<Value> {
        let v = self.day_of(v)?;
        match v.plain() {
            Ty::Text | Ty::Never => Ok(v),
            Ty::Int | Ty::Date => {
                self.lift(&[v], Value::none(), |v| Ok(Value::atom(format!("text({})", v[0].text), Ty::Text)))
            }
            t => cant(e, format!("it needs a text, and this is `{t}`")),
        }
    }

    /// Characters `from` to `to` of a date the way it is written, `2024-05-31`.
    fn digits(&mut self, x: &Expr, from: usize, count: usize) -> Result<Value> {
        let v = self.value(x)?;
        if !matches!(v.plain(), Ty::Date | Ty::Instant | Ty::Never) {
            return cant(x, format!("it needs a Date or an Instant, and this is `{}`", v.plain()));
        }
        let v = self.written(x, v)?;
        self.lift(&[v], Value::none(), |v| {
            Ok(Value::atom(format!("substring({}, {from}, {count})", v[0].text), Ty::Text))
        })
    }

    /// The number of a month in its year, or of a day in its month.
    fn part_of(&mut self, x: &Expr, from: usize) -> Result<Value> {
        let v = self.digits(x, from, 2)?;
        self.lift(&[v], Value::none(), |v| Ok(Value::atom(format!("int({})", v[0].text), Ty::Int.opt())))
    }

    fn substring(&mut self, e: &Expr, x: &Expr, from: Option<&Expr>, length: Option<&Expr>) -> Result<Value> {
        let written = |x: Option<&Expr>| match x.and_then(literal) {
            Some(Lit::Number(n, _)) => n.parse::<u32>().ok(),
            _ => None,
        };
        let from = match (from, written(from)) {
            (None, _) => 1,
            (_, Some(n)) if n > 0 => n,
            _ => return cant(e, "where a part starts has to be written out, as a number from 1"),
        };
        let count = match (length, written(length)) {
            (None, _) => String::new(),
            (_, Some(n)) => format!(", {n}"),
            _ => return cant(e, "how long a part is has to be written out"),
        };
        let v = self.value(x)?;
        let v = self.bare(v);
        // Only the day of a time is written out here.
        if *v.plain() == Ty::Instant && written(length).is_none_or(|n| from + n > 11) {
            return cant(e, "Rustle writes only the day of a time as a text, and this is about more than that");
        }
        let v = if self.flavour == Flavour::Postgres && *v.plain() != Ty::Text {
            return cant(x, "`substring` needs a text");
        } else {
            self.written(x, v)?
        };
        self.lift(&[v], Value::none(), |v| {
            Ok(Value::atom(format!("substring({}, {from}{count})", v[0].text), Ty::Text))
        })
    }

    fn year(&mut self, e: &Expr) -> Result<Value> {
        let v = self.start("year", e)?;
        self.note("`year(x)` is the first day of the year, and not its number.");
        Ok(Value { open: Open::Year, ..v })
    }

    fn function(&mut self, f: &Function) -> Result<Value> {
        let name = f.name.to_string().to_ascii_lowercase();
        if f.over.is_some() {
            let sql = f.to_string();
            return match self.scope().windows.iter().find(|w| w.0 == sql) {
                Some((_, v)) => Ok(v.clone()),
                None => cant(f, "a function with OVER can only stand in SELECT and ORDER BY"),
            };
        }
        if is_total(f) {
            return self.total(f, &name);
        }
        if name == "current_date" {
            return Ok(self.clock(TODAY, Ty::Date));
        }
        if name == "now" || name == "current_timestamp" {
            return Ok(self.clock(NOW, Ty::Instant));
        }
        let args = arguments(f)?;
        match (name.as_str(), &args[..]) {
            ("coalesce" | "ifnull" | "nvl", [first, rest @ ..]) => {
                // A total of nothing is 0 by itself.
                if let [zero] = rest
                    && matches!(literal(zero), Some(Lit::Number(n, _)) if n.trim_matches(['0', '.']).is_empty())
                {
                    let notes = self.notes.len();
                    let v = self.value(first)?;
                    if !v.optional() && v.rows.as_ref().is_none_or(|r| r.zero) {
                        self.notes.truncate(notes);
                        return Ok(Value { rows: None, ..v });
                    }
                    self.notes.truncate(notes);
                }
                let mut vs = vec![];
                for a in &args {
                    vs.push(self.value(a)?);
                }
                self.settle(&mut vs)?;
                vs.retain(|v| v.text != "none");
                if let Some(i) = vs.iter().position(|v| !v.optional() && v.rows.is_none()) {
                    vs.truncate(i + 1);
                }
                let Some(mut r) = vs.pop() else { return Ok(Value::none()) };
                while let Some(v) = vs.pop() {
                    r = if let Some(rows) = &v.rows {
                        // A sum of nothing isn't a missing value here, so its rows decide.
                        let (x, y) =
                            if v.optional() || r.optional() { (some(&v), some(&r)) } else { (v.clone(), r.clone()) };
                        let there = and(vec![not(&rows.empty())]
                            .into_iter()
                            .chain(v.optional().then(|| {
                                Value::new(format!("{} is some", v.at(tight::DEFAULT)), Ty::Bool, tight::COMPARE)
                            }))
                            .collect());
                        Value::new(
                            format!("if {} then {} else {}", there.text, x.at(tight::OR), y.at(tight::OR)),
                            y.ty.clone(),
                            tight::LOOSE,
                        )
                    } else if r.optional() {
                        let v = v.at(tight::DEFAULT);
                        Value::new(
                            format!("if {v} is some then {v} else {}", r.at(tight::OR)),
                            r.ty.clone(),
                            tight::LOOSE,
                        )
                    } else {
                        Value::new(
                            format!("{} ?? {}", v.at(tight::ADD), r.at(tight::ADD)),
                            r.ty.clone(),
                            tight::DEFAULT,
                        )
                    };
                }
                Ok(r)
            }
            ("nullif", [a, b]) => {
                let (x, y) = (self.value(a)?, self.value(b)?);
                let (x, y) = self.fit(x, y)?;
                if x.text == "none" || y.text == "none" {
                    return Ok(x);
                }
                let same = self.compare(&BinaryOperator::Eq, x.clone(), y)?;
                let text = format!("if {} then none else {}", same.at(tight::OR), some(&x).at(tight::OR));
                Ok(Value::new(text, some(&x).ty, tight::LOOSE))
            }
            ("lower" | "upper" | "trim", [x]) => self.call(&name, x),
            ("concat", [_, ..]) => {
                let mut all = vec![];
                for a in &args {
                    let v = self.value(a)?;
                    if v.text != "none" && *v.plain() != Ty::Text {
                        return cant(a, "only texts can be joined");
                    }
                    match (v.text.as_str(), v.optional(), self.flavour) {
                        ("none", ..) if self.flavour != Flavour::MySql => {}
                        // Postgres leaves out what is missing, and MySQL then gives NULL.
                        (_, true, Flavour::Postgres | Flavour::Any | Flavour::Sqlite) => {
                            all.push(Value::new(format!("{} ?? \"\"", v.at(tight::ADD)), Ty::Text, tight::DEFAULT));
                        }
                        _ => all.push(v),
                    }
                }
                self.lift(&all, Value::none(), |v| {
                    let parts: Vec<_> = v.iter().map(|v| v.at(tight::ADD)).collect();
                    Ok(Value::new(parts.join(" + "), Ty::Text, if parts.len() > 1 { tight::ADD } else { v[0].tight }))
                })
            }
            ("abs", [x]) => {
                let v = self.value(x)?;
                self.lift(&[v], Value::none(), |v| {
                    let (x, open) = (v[0].at(tight::ATOM), v[0].at(tight::DEFAULT));
                    Ok(Value::new(format!("if {open} < 0 then -{x} else {x}"), v[0].ty.clone(), tight::LOOSE))
                })
            }
            ("round", [x, rest @ ..]) if rest.len() < 2 => {
                let digits = match rest {
                    [] => "0".to_string(),
                    [n] => match literal(n) {
                        Some(Lit::Number(n, _)) if n.parse::<u8>().is_ok_and(|n| n <= 30) => n.clone(),
                        _ => return cant(f, "the number of digits has to be written out, and at most 30"),
                    },
                    _ => unreachable!("tested above"),
                };
                self.note(ROUND);
                // A quotient is rounded only once.
                let mut inner = *x;
                while let Expr::Nested(e) = inner {
                    inner = e;
                }
                if let Expr::BinaryOp { left, op: BinaryOperator::Divide, right } = inner {
                    let (a, b) = (self.value(left)?, self.value(right)?);
                    if a.plain().is_num()
                        && b.plain().is_num()
                        && (*a.plain() == Ty::Decimal || *b.plain() == Ty::Decimal)
                    {
                        return self.lift(&[a, b], Value::none(), |v| {
                            Ok(Value::atom(
                                format!("divide({}, {}, {digits})", v[0].text, v[1].text),
                                Ty::Decimal.opt(),
                            ))
                        });
                    }
                }
                let v = self.value(x)?;
                if !v.plain().is_num() {
                    return cant(f, "it needs a number");
                }
                self.rounded(v, &digits)
            }
            ("date_trunc", [unit, x]) => match text_of(unit).map(|u| u.to_ascii_lowercase()).as_deref() {
                Some(u @ ("month" | "year")) => self.start(u, x),
                Some("day") => self.day(f, x),
                _ => cant(f, "Rustle has the first day of a month or a year"),
            },
            ("date", [x]) if text_of(x).is_some() => self.moment(&text_of(x).unwrap(), &Ty::Date),
            ("date", [x]) => self.day(f, x),
            ("date", [x, how]) => match text_of(how).as_deref() {
                Some("start of month") => self.start("month", x),
                Some("start of year") => self.start("year", x),
                _ => cant(f, "Rustle has the first day of a month or a year"),
            },
            ("strftime", [how, x]) | ("date_format" | "to_char", [x, how]) => {
                let how = text_of(how).unwrap_or_default();
                match (name.as_str(), how.as_str()) {
                    (_, "%Y-%m" | "YYYY-MM") => {
                        self.note("`month(x)` is the first day of the month, and not a text.");
                        self.start("month", x)
                    }
                    ("strftime", "%Y") if self.flavour == Flavour::Sqlite => {
                        Ok(Value { open: Open::YearText, ..self.year(x)? })
                    }
                    (_, "%Y" | "YYYY") => self.year(x),
                    (_, "%Y-%m-%d" | "YYYY-MM-DD") => self.digits(x, 1, 10),
                    (_, "%m" | "MM") => self.digits(x, 6, 2),
                    (_, "%d" | "DD") => self.digits(x, 9, 2),
                    _ => cant(f, "only the year, the month and the day can be written out"),
                }
            }
            ("month", [x]) => self.part_of(x, 6),
            ("day" | "dayofmonth", [x]) => self.part_of(x, 9),
            ("substring" | "substr", [x, from]) => self.substring(&Expr::Function(f.clone()), x, Some(from), None),
            ("substring" | "substr", [x, from, n]) => {
                self.substring(&Expr::Function(f.clone()), x, Some(from), Some(n))
            }
            ("left", [x, n]) => self.substring(&Expr::Function(f.clone()), x, None, Some(n)),
            ("length" | "len" | "char_length" | "character_length", [x]) => {
                if name == "length" && matches!(self.flavour, Flavour::MySql | Flavour::Any) {
                    self.note("`length` counts characters. MySQL's `LENGTH` counts bytes.");
                }
                let v = self.value(x)?;
                let v = self.bare(v);
                let v = if *v.plain() == Ty::Instant
                    || self.flavour == Flavour::Postgres && !matches!(v.plain(), Ty::Text | Ty::Never)
                {
                    return cant(*x, "`length` needs a text");
                } else {
                    self.written(x, v)?
                };
                self.lift(&[v], Value::none(), |v| Ok(Value::atom(format!("length({})", v[0].text), Ty::Int)))
            }
            ("year", [x]) => self.year(x),
            _ => cant(f, "Rustle has no such function"),
        }
    }

    pub fn has_total(&self, e: &Expr) -> bool {
        // Not one that belongs to a query inside.
        struct Find(usize, bool);
        impl sqlparser::ast::Visitor for Find {
            type Break = ();
            fn pre_visit_query(&mut self, _: &Query) -> std::ops::ControlFlow<()> {
                self.0 += 1;
                std::ops::ControlFlow::Continue(())
            }
            fn post_visit_query(&mut self, _: &Query) -> std::ops::ControlFlow<()> {
                self.0 -= 1;
                std::ops::ControlFlow::Continue(())
            }
            fn pre_visit_expr(&mut self, e: &Expr) -> std::ops::ControlFlow<()> {
                self.1 |= self.0 == 0 && matches!(e, Expr::Function(f) if is_total(f));
                std::ops::ControlFlow::Continue(())
            }
        }
        let mut f = Find(0, false);
        let _ = sqlparser::ast::Visit::visit(e, &mut f);
        f.1
    }

    /// What a sum adds up, marked if it counts a value more than once.
    pub fn once(&mut self, set: &str, stages: &[String], x: String) -> String {
        let name = format!("{set} | {} | {x}", stages.join(" | "));
        let twice = self.repeated.contains(&name);
        if !self.sums.contains(&name) {
            self.sums.push(name);
        }
        if twice { format!("repeated({x})") } else { x }
    }

    /// Whether a total ignores the rows that a LEFT JOIN gives where there is no match: its value is missing there, or it
    /// is a 0 to add. Gives whether it is that 0.
    fn ignores_missing(
        &mut self,
        name: &str,
        arg: Option<&Expr>,
        filter: Option<&Expr>,
        way: &[usize],
    ) -> Result<Option<bool>> {
        let before = (self.scope().sources.clone(), self.scope().groups.take(), self.notes.len());
        let (mut fine, mut zero) = (true, false);
        for k in 0..way.len() {
            for (i, s) in way.iter().enumerate() {
                self.scope().sources[*s].reach = if i < k { Reach::Field("x".into()) } else { Reach::Missing };
            }
            let mut known = |w: &mut Self| -> Result<bool> {
                if let Some(f) = filter
                    && w.holds(f, true)?.text == "false"
                {
                    return Ok(true);
                }
                let Some(e) = arg else { return Ok(false) };
                let v = w.value(e)?;
                let adds = name == "sum" && ["0", "false"].contains(&v.text.as_str());
                zero |= adds;
                Ok(v.text == "none" || adds)
            };
            fine &= known(self)?;
        }
        let s = self.scope();
        (s.sources, s.groups) = (before.0, before.1);
        self.notes.truncate(before.2);
        Ok(fine.then_some(zero))
    }

    /// `count(…)`, `sum(…)` and so on.
    pub fn total(&mut self, f: &Function, name: &str) -> Result<Value> {
        let Some(totals) = self.scopes.last().and_then(|s| s.totals.clone()) else {
            return cant(f, "a total can't stand here");
        };
        let FunctionArguments::List(l) = &f.args else { return cant(f, "it needs an argument") };
        let distinct = l.duplicate_treatment == Some(DuplicateTreatment::Distinct);
        let star = matches!(&l.args[..], [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)])
            || (l.args.is_empty() && name == "count");
        let args = if star { vec![] } else { arguments(f)? };
        if args.len() > 1 || (!star && args.is_empty()) || !f.within_group.is_empty() {
            return cant(f, "it needs one argument");
        }
        // `count(1)` counts rows too.
        let arg = args
            .first()
            .copied()
            .filter(|a| distinct || name != "count" || !matches!(literal(a), Some(l) if *l != Lit::Null));
        let many: Vec<usize> = (0..self.scope().sources.len()).filter(|s| self.late(*s)).collect();
        let mut used: Vec<usize> = vec![];
        if !many.is_empty() {
            for e in arg.into_iter().chain(f.filter.as_deref()) {
                let Some(n) = self.needs(e) else {
                    return cant(f, "a query inside a total, together with a LEFT JOIN");
                };
                used.extend(n.into_iter().filter(|s| many.contains(s)));
            }
        }
        // From the first set to the one within it, and so on.
        let mut way = vec![];
        for mut s in used {
            let mut one = vec![s];
            while let Reach::Late(Late { parent: Some(p), .. }) = &self.scope().sources[s].reach {
                s = *p;
                one.insert(0, s);
            }
            if one.starts_with(&way) {
                way = one;
            } else if !way.starts_with(&one) {
                return cant(
                    f,
                    "it uses two tables that are joined side by side, so it pairs up rows that have nothing to do with each other",
                );
            }
        }
        let rest: Vec<_> = many.iter().filter(|s| !way.contains(s)).copied().collect();
        let steady = distinct || ["min", "max"].contains(&name);
        if !steady && !rest.is_empty() {
            let other = self.scope().sources[rest[0]].alias.clone();
            if arg.is_some() || f.filter.is_some() || many.len() > 1 {
                return cant(
                    f,
                    format!(
                        "the join with `{other}` makes SQL count its values more than once, which is often a mistake. Write each \
                     total as a query of its own, in brackets after SELECT"
                    ),
                );
            }
        }
        let mut adds = false;
        if !way.is_empty() {
            let Some(zero) = self.ignores_missing(name, arg, f.filter.as_deref(), &way)? else {
                return cant(
                    f,
                    "with a LEFT JOIN it also counts the rows without a match, because its value isn't NULL there",
                );
            };
            adds = zero;
        }
        if arg.is_none() && !many.is_empty() {
            // A row without any on the other side is there once.
            let s = many[0];
            let groups = self.scope().groups.take();
            // The rows of a group go by a name of their own.
            let own = matches!(&totals, Totals::Of(r) if r == "rows").then(|| {
                let own = self.fresh("row");
                let scope = self.scope();
                (std::mem::replace(&mut scope.name, own), std::mem::take(&mut scope.named))
            });
            let set = self.late_rows(s);
            let scope = self.scope();
            scope.groups = groups;
            let mut totals = totals;
            if let Some((name, named)) = own {
                let own = std::mem::replace(&mut scope.name, name);
                if std::mem::replace(&mut scope.named, named) {
                    totals = Totals::Of(format!("rows as {own}"));
                }
                self.taken.retain(|t| *t != own);
            }
            let set = set?;
            return Ok(match &totals {
                Totals::Joined => {
                    Value::new(format!("if ({set} | empty) then 1 else ({set} | count)"), Ty::Int, tight::LOOSE)
                }
                Totals::Of(rows) => {
                    let alias = self.fresh("x");
                    self.taken.retain(|t| *t != alias);
                    let text = format!(
                        "({rows} | flatten {set} as {alias} | count) + ({rows} | where ({set} | empty) | count)"
                    );
                    Value::new(text, Ty::Int, tight::ADD)
                }
            });
        }
        if way.is_empty() && matches!(totals, Totals::Joined) {
            // There is one row, so this is about one value.
            if f.filter.is_some() {
                return cant(f, "a FILTER where each group has one row");
            }
            if let (Some(Expr::Case { operand: None, conditions, else_result: None, .. }), "count") = (arg, name)
                && let [CaseWhen { condition, result }] = &conditions[..]
                && matches!(literal(result), Some(l) if *l != Lit::Null)
            {
                let c = self.holds(condition, true)?;
                return Ok(Value::new(format!("if {} then 1 else 0", c.at(tight::OR)), Ty::Int, tight::LOOSE));
            }
            let Some(e) = arg else { return Ok(Value { open: Open::Number, ..Value::atom("1", Ty::Int) }) };
            let v = self.value(e)?;
            return Ok(match name {
                "count" if v.optional() => {
                    Value::new(format!("if {} is some then 1 else 0", v.at(tight::DEFAULT)), Ty::Int, tight::LOOSE)
                }
                "count" => Value::atom("1", Ty::Int),
                _ => v,
            });
        }
        // A group has a row, so its sum is of something.
        let grouped = matches!(&totals, Totals::Of(r) if r == "rows");
        let joined = !way.is_empty();
        let mut stages = vec![];
        let mut sources = self.scope().sources.clone();
        let mut names = vec![];
        let mut set = match &totals {
            Totals::Of(rows) => rows.clone(),
            Totals::Joined => {
                let first = way.remove(0);
                let set = self.late_rows(first)?;
                for (i, s) in sources.iter_mut().enumerate() {
                    s.reach = match &s.reach {
                        _ if i == first => Reach::Row,
                        Reach::Late(_) => s.reach.clone(),
                        _ => Reach::Outside,
                    };
                }
                set
            }
        };
        let hide = matches!(totals, Totals::Of(_));
        let like = if hide {
            "row".to_string()
        } else {
            sources.iter().find(|s| s.reach == Reach::Row).unwrap().alias.clone()
        };
        let own = self.fresh(&like);
        names.push(own.clone());
        self.scope().hidden |= hide;
        self.scopes.push(Scope { sources, name: own.clone(), ..Default::default() });
        let (mut rows, mut any): (Option<Vec<String>>, Option<Vec<String>>) = (None, None);
        let done = (|| -> Result<Value> {
            for s in way {
                let set = self.late_rows(s)?;
                let like = self.scope().sources[s].alias.clone();
                let alias = self.fresh(&like);
                names.push(alias.clone());
                stages.push(format!("flatten {set} as {alias}"));
                self.scope().sources[s].reach = Reach::Field(alias);
            }
            let mut tests = vec![];
            if let Some(e) = &f.filter {
                tests.push(self.holds(e, true)?);
            }
            let keep = |tests: Vec<Value>, stages: &mut Vec<String>| {
                let t = and(tests);
                if t.text != "true" {
                    stages.push(format!("where {}", t.at(tight::OR)));
                }
            };
            let Some(mut e) = arg else {
                keep(tests, &mut stages);
                stages.push("count".into());
                return Ok(Value::new("", Ty::Int, tight::LOOSE));
            };
            while let Expr::Nested(x) = e {
                e = x;
            }
            // `sum(case when … then x end)` and `count(case when … then 1 end)` are about the rows where it holds.
            if let Expr::Case { operand: None, conditions, else_result, .. } = e
                && let [CaseWhen { condition, result }] = &conditions[..]
                && match else_result.as_deref().map(literal) {
                    None | Some(Some(Lit::Null)) => true,
                    Some(Some(Lit::Number(n, _))) => {
                        name == "sum" && !distinct && n.trim_matches(['0', '.']).is_empty()
                    }
                    _ => false,
                }
            {
                // With `else 0` it is a sum of something as soon as there is a row.
                if matches!(else_result.as_deref().map(literal), Some(Some(Lit::Number(..)))) {
                    // The rows without a match give a 0 too.
                    let mut own = if joined && f.filter.is_none() { vec![] } else { stages.clone() };
                    keep(tests.clone(), &mut own);
                    any = Some(own);
                }
                tests.push(self.holds(condition, true)?);
                e = result;
            }
            let one = matches!(literal(e), Some(Lit::Number(n, _)) if n == "1");
            if one && !distinct && ["count", "sum"].contains(&name) {
                keep(tests, &mut stages);
                if name == "sum" && !(grouped && stages.is_empty()) {
                    rows = Some(stages.clone());
                }
                stages.push("count".into());
                return Ok(Value::new("", Ty::Int, tight::LOOSE));
            }
            let v = self.value(e)?;
            if v.text == "none" {
                if name == "sum" {
                    self.note(NOTHING);
                }
                let zero = ["count", "sum", "total"].contains(&name);
                return Ok(if zero { Value::atom("0", Ty::Int) } else { v });
            }
            if *v.plain() == Ty::Bool && ["sum", "total"].contains(&name) {
                tests.push(self.holds(e, true)?);
                keep(tests, &mut stages);
                if name == "sum" {
                    rows = Some(stages.clone());
                }
                stages.push("count".into());
                return Ok(Value::new("", Ty::Int, tight::LOOSE));
            }
            let mut x = v.clone();
            if matches!(v.open, Open::Param(_)) {
                return cant(e, "a total of a parameter");
            }
            if v.optional() && name == "count" && !distinct {
                tests.push(Value::new(format!("{} is some", v.at(tight::DEFAULT)), Ty::Bool, tight::COMPARE));
                keep(tests, &mut stages);
                stages.push("count".into());
                return Ok(Value::new("", Ty::Int, tight::LOOSE));
            }
            if v.optional() && (name == "sum" || name == "total") && !distinct {
                x = Value::new(format!("{} ?? 0", v.at(tight::ADD)), v.plain().clone(), tight::DEFAULT);
                keep(tests, &mut stages);
            } else {
                keep(tests, &mut stages);
                if v.optional() {
                    let n = self.fresh("v");
                    names.push(n.clone());
                    stages.push(format!("flatten {} as {n}", v.at(tight::ATOM)));
                    x = Value::atom(n, v.plain().clone());
                }
            }
            if distinct {
                self.told_apart(&x.ty);
            }
            if distinct && !["min", "max"].contains(&name) {
                let v = if x.text == "v" { "v".to_string() } else { format!("v: {}", x.text) };
                stages.push(format!("select {{ {v} }}"));
                stages.push("distinct".into());
                x = Value::atom("v", x.ty);
            }
            let ty = x.ty.clone();
            match name {
                "count" => {
                    stages.push("count".into());
                    Ok(Value::new("", Ty::Int, tight::LOOSE))
                }
                "sum" | "total" => {
                    if !ty.is_num() {
                        return cant(f, format!("a sum needs numbers, and this is `{ty}`"));
                    }
                    let x = self.once(&set, &stages, x.text);
                    if adds && any.is_none() && !v.optional() && f.filter.is_none() {
                        // The rows without a match give a 0, so it is a sum of something.
                        any = Some(vec![]);
                    }
                    if name == "sum" && !(grouped && stages.is_empty() && !v.optional()) {
                        let mut own = stages.clone();
                        if v.optional() && !distinct {
                            own.push(format!("where {} is some", v.at(tight::DEFAULT)));
                        }
                        rows = Some(own);
                    }
                    stages.push(format!("sum({x})"));
                    Ok(Value::new("", ty, tight::LOOSE))
                }
                "avg" => {
                    if !ty.is_num() {
                        return cant(f, format!("an average needs numbers, and this is `{ty}`"));
                    }
                    let x = self.once(&set, &stages, x.text);
                    stages.push(format!("avg({x})"));
                    Ok(Value::new("", Ty::Decimal.opt(), tight::LOOSE))
                }
                _ => {
                    if matches!(ty, Ty::Id(_) | Ty::Loose(_) | Ty::Bool | Ty::Enum(_)) {
                        return cant(f, format!("a `{ty}` has no order in Rustle"));
                    }
                    if ty == Ty::Text && matches!(self.flavour, Flavour::Postgres | Flavour::MySql) {
                        self.note(ALPHABET);
                    }
                    stages.push(format!("{name}({})", x.text));
                    Ok(Value::new("", ty.opt(), tight::LOOSE))
                }
            }
        })();
        let s = self.scopes.pop().unwrap();
        if hide {
            self.scope().hidden = false;
        }
        self.taken.retain(|t| !names.contains(t));
        let v = done?;
        if !v.text.is_empty() {
            return Ok(v);
        }
        if s.named {
            set = if set.contains(' ') { format!("({set}) as {own}") } else { format!("{set} as {own}") };
        }
        // In a group there is always one.
        let some = any.as_ref().is_some_and(|a| (grouped || joined && !hide) && a.is_empty());
        let rows = rows.filter(|_| !some).map(|r| any.unwrap_or(r));
        let rows = rows.map(|r| std::iter::once(set.clone()).chain(r).collect::<Vec<_>>().join(" | "));
        Ok(Value {
            text: format!("{set} | {}", stages.join(" | ")),
            rows: rows.map(|r| Rows { of: vec![r], zero: true }),
            ..v
        })
    }
}
