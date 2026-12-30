//! Tests that stand beside a query: `test "guests count too" { given orders = [ … ]  expect [ … ] }`.
//!
//! A test gives the tables a few rows and says what the query makes of them. It is checked together with the query, so
//! one that no longer fits says where. `rustle test` runs it on those rows alone, through the same engine as real data.
use crate::check::{Checked, Record, Schema, Table, Ty};
use crate::error::{Error, Pos, Result};
use crate::exec::{Options, json, vector};
use crate::store::Sample;
use crate::syntax::ast::{Given, Lit, Program, Value, ValueKind};
use crate::syntax::literal::{civil, parse_date, parse_decimal, parse_instant};
use crate::{Database, write_json};
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::{DataType, Field, Schema as Columns};
use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use std::sync::Arc;

/// A row by its fields, each as JSON text.
type Row = HashMap<String, String>;

/// A test that fits its query.
#[derive(Clone, Debug)]
pub struct Test {
    pub name: String,
    rows: HashMap<String, Vec<Row>>,
    /// Tables whose ids are texts here.
    texts: HashSet<String>,
    params: HashMap<String, String>,
    asking: HashMap<String, String>,
    /// The whole answer, as JSON text.
    expect: String,
}

fn err<T>(pos: Pos, m: impl Into<String>) -> Result<T> {
    Err(Error::Type(pos, m.into()))
}

/// What a table's ids are made of: a table whose key refers to another one shares its ids.
fn root<'a>(schema: &'a Schema, table: &'a str) -> &'a Table {
    let t = schema.table(table).unwrap();
    match &t.fields.iter().find(|f| f.0 == t.key[0]).unwrap().1 {
        Ty::Id(next) | Ty::Loose(next) if next != table => root(schema, next),
        _ => t,
    }
}

fn describe(v: &Value) -> String {
    match &v.kind {
        ValueKind::None => "`none`".into(),
        ValueKind::Lit(Lit::Bool(b)) => format!("`{b}`"),
        ValueKind::Lit(Lit::Int(n)) => format!("the number {n}"),
        ValueKind::Lit(Lit::Decimal(n, s)) => format!("the number {}", decimal(*n, *s)),
        ValueKind::Lit(Lit::Text(t)) => format!("the text \"{t}\""),
        ValueKind::Lit(Lit::Date(_)) => "a date".into(),
        ValueKind::Lit(Lit::Instant(_)) => "an instant".into(),
        ValueKind::Lit(Lit::Vector(_)) | ValueKind::List(_) => "a list".into(),
        ValueKind::Word(w) => format!("`{w}`"),
        ValueKind::Record(_) => "a record".into(),
    }
}

fn decimal(n: i128, scale: u8) -> String {
    let digits = format!("{:0>1$}", n.unsigned_abs(), scale as usize + 1);
    let (a, b) = digits.split_at(digits.len() - scale as usize);
    format!("{}{a}{}{b}", if n < 0 { "-" } else { "" }, if scale > 0 { "." } else { "" })
}

fn date(days: i64) -> String {
    let (y, m, d) = civil(days);
    format!("{y:04}-{m:02}-{d:02}")
}

fn instant(us: i64) -> String {
    const DAY: i64 = 86_400_000_000;
    let (day, rest) = (us.div_euclid(DAY), us.rem_euclid(DAY));
    let (s, us) = (rest / 1_000_000, rest % 1_000_000);
    let part = if us == 0 { String::new() } else { format!(".{us:06}").trim_end_matches('0').into() };
    format!("{}T{:02}:{:02}:{:02}{part}Z", date(day), s / 3600, s / 60 % 60, s % 60)
}

fn quoted(s: &str) -> String {
    serde_json::Value::from(s).to_string()
}

/// The fields that a row is printed with.
fn printed(r: Record) -> Vec<(String, Ty)> {
    r.fields.into_iter().filter(|f| !r.virt.contains(&f.0)).collect()
}

fn list(names: impl IntoIterator<Item = String>) -> String {
    names.into_iter().map(|n| format!("`{n}`")).collect::<Vec<_>>().join(", ")
}

/// Any value as JSON, for a field whose shape isn't known.
fn loose(v: &Value) -> Result<String> {
    Ok(match &v.kind {
        ValueKind::None => "null".into(),
        ValueKind::Lit(Lit::Bool(b)) => b.to_string(),
        ValueKind::Lit(Lit::Int(n)) => n.to_string(),
        ValueKind::Lit(Lit::Decimal(n, s)) => decimal(*n, *s),
        ValueKind::Lit(Lit::Text(t)) => quoted(t),
        ValueKind::List(l) => format!("[{}]", l.iter().map(loose).collect::<Result<Vec<_>>>()?.join(",")),
        ValueKind::Record(fs) => {
            let fs: Result<Vec<_>> = fs.iter().map(|(_, n, v)| Ok(format!("{}:{}", quoted(n), loose(v)?))).collect();
            format!("{{{}}}", fs?.join(","))
        }
        ValueKind::Lit(_) | ValueKind::Word(_) => {
            return err(
                v.pos,
                format!("JSON has no {}; write a text", describe(v).trim_start_matches("a ").trim_start_matches("an ")),
            );
        }
    })
}

/// A value of this type as `rustle run` would print it, if it is one. `what` names the place it is for.
fn fit(schema: &Schema, ty: &Ty, v: &Value, what: &str) -> Result<String> {
    let wrong = |hint: &str| err(v.pos, format!("{what} is a `{ty}`, not {}{hint}", describe(v)));
    Ok(match (ty, &v.kind) {
        (Ty::Json, _) => loose(v)?,
        (Ty::Option(_) | Ty::Never, ValueKind::None) => "null".into(),
        (Ty::Option(t), _) => fit(schema, t, v, what)?,
        (Ty::Bool, ValueKind::Lit(Lit::Bool(b))) => b.to_string(),
        (Ty::Int | Ty::Auto, ValueKind::Lit(Lit::Int(n))) => n.to_string(),
        (Ty::Decimal, ValueKind::Lit(Lit::Int(n))) => n.to_string(),
        (Ty::Decimal, ValueKind::Lit(Lit::Decimal(n, s))) => decimal(*n, *s),
        (Ty::Text, ValueKind::Lit(Lit::Text(t))) => quoted(t),
        (Ty::Date, ValueKind::Lit(Lit::Date(d))) => quoted(&date(*d as i64)),
        (Ty::Instant, ValueKind::Lit(Lit::Instant(t))) => quoted(&instant(*t)),
        (Ty::Enum(e), ValueKind::Word(w)) if schema.cases(e).contains(w) => quoted(w),
        (Ty::Enum(e), _) => return wrong(&format!("; its cases are {}", list(schema.cases(e).to_vec()))),
        (Ty::Id(t) | Ty::Loose(t), _) => {
            let t = root(schema, t);
            match (&t.fields.iter().find(|f| f.0 == t.key[0]).unwrap().1, &v.kind) {
                (Ty::Id(_), ValueKind::Lit(Lit::Int(n))) => n.to_string(),
                (Ty::Id(_), ValueKind::Lit(Lit::Text(s))) => quoted(s),
                (Ty::Id(_), _) => return wrong("; write a number or a text"),
                (key, _) => fit(schema, key, v, what)?,
            }
        }
        (Ty::Vector, ValueKind::List(l)) => {
            let number = |v: &Value| match &v.kind {
                ValueKind::Lit(Lit::Int(_) | Lit::Decimal(..)) => loose(v),
                _ => err(v.pos, format!("{what} is a list of numbers, not of {}", describe(v))),
            };
            format!("[{}]", l.iter().map(number).collect::<Result<Vec<_>>>()?.join(","))
        }
        (Ty::Coll(c), ValueKind::List(l)) => {
            let row = if matches!(c.elem, Ty::Record(_) | Ty::Row(_)) { "a row of " } else { "a value of " };
            let inner = format!("{row}{what}");
            let all: Result<Vec<_>> = l.iter().map(|v| fit(schema, &c.elem, v, &inner)).collect();
            format!("[{}]", all?.join(","))
        }
        (Ty::Coll(_), _) => return wrong("; write its rows in `[ … ]`"),
        (Ty::Row(_) | Ty::Record(_), ValueKind::Record(fs)) => {
            let fields = printed(schema.record(ty).unwrap());
            let mut out = vec![];
            for (pos, n, v) in fs {
                let Some((_, t)) = fields.iter().find(|f| f.0 == *n) else {
                    let have = list(fields.iter().map(|f| f.0.clone()));
                    return err(*pos, format!("{what} has no field `{n}`; it has {have}"));
                };
                out.push(format!("{}:{}", quoted(n), fit(schema, t, v, &format!("`{n}`"))?));
            }
            let left: Vec<_> = fields.into_iter().map(|f| f.0).filter(|n| !fs.iter().any(|f| f.1 == *n)).collect();
            if !left.is_empty() {
                return err(v.pos, format!("{what} also has {}; say what to expect there", list(left)));
            }
            format!("{{{}}}", out.join(","))
        }
        (Ty::Duration, _) => return Err(Error::Unsupported("a `Duration` in a test".into())),
        _ => return wrong(""),
    })
}

/// The rows given for a table. Fields can be left out, as long as the query doesn't turn out to use them.
fn rows(schema: &Schema, t: &Table, v: &Value) -> Result<Vec<Row>> {
    let ValueKind::List(all) = &v.kind else {
        return err(v.pos, format!("`{}` is a table; give it rows, as in `[ {{ … }}, {{ … }} ]`", t.name));
    };
    let mut out = vec![];
    for v in all {
        let ValueKind::Record(fs) = &v.kind else {
            return err(
                v.pos,
                format!("a row of `{}` looks like `{{ {}: … }}`, not {}", t.name, t.key[0], describe(v)),
            );
        };
        let mut row = Row::new();
        for (pos, n, v) in fs {
            if let Some((_, of, via)) = t.many.iter().find(|m| m.0 == *n) {
                return err(*pos, format!("`{n}` follows from the rows of `{of}`; give those, with their `{via}`"));
            }
            match t.fields.iter().find(|f| f.0 == *n) {
                Some((_, Ty::Auto)) => return err(*pos, format!("`{n}` numbers the rows by itself; leave it out")),
                Some((_, ty)) => _ = row.insert(n.clone(), fit(schema, ty, v, &format!("`{}.{n}`", t.name))?),
                None => {
                    let have = list(t.fields.iter().filter(|f| f.1 != Ty::Auto).map(|f| f.0.clone()));
                    return err(*pos, format!("`{}` has no field `{n}`; it has {have}", t.name));
                }
            }
        }
        for (n, ty) in &t.fields {
            if *ty == Ty::Auto || row.contains_key(n) {
                continue;
            }
            if t.key.contains(n) {
                return err(v.pos, format!("each row of `{}` needs its key, `{n}`", t.name));
            }
            if matches!(ty, Ty::Option(_)) {
                row.insert(n.clone(), "null".into());
            }
        }
        out.push(row);
    }
    Ok(out)
}

/// Checks the tests of a program against its query, which has this type.
pub fn check(
    d: &Program,
    schema: &Schema,
    params: &[(String, Ty)],
    asking: &[(String, Ty)],
    ty: &Ty,
) -> Result<Vec<Test>> {
    let mut out: Vec<Test> = vec![];
    for t in &d.tests {
        if out.iter().any(|o| o.name == t.name) {
            return err(t.pos, format!("there are two tests called \"{}\"", t.name));
        }
        let mut test = Test {
            name: t.name.clone(),
            rows: HashMap::new(),
            texts: HashSet::new(),
            params: HashMap::new(),
            asking: HashMap::new(),
            expect: fit(schema, ty, &t.expect, "the result")?,
        };
        // What a test gives itself comes before what is given for all.
        let own = |g: &&Given| !t.given.iter().any(|x| x.name == g.name);
        for g in t.given.iter().chain(d.given.iter().filter(own)) {
            let value = |ty: &Ty| -> Result<Option<String>> {
                let v = fit(schema, ty, &g.value, &format!("`{}`", g.name))?;
                Ok(match &v[..] {
                    "null" => None,
                    s if s.starts_with('"') => Some(serde_json::from_str(s).unwrap()),
                    s => Some(s.into()),
                })
            };
            if let Some(table) = schema.table(&g.name) {
                test.rows.insert(g.name.clone(), rows(schema, table, &g.value)?);
            } else if let Some((_, ty)) = params.iter().find(|p| p.0 == g.name) {
                match value(ty)? {
                    Some(v) => _ = test.params.insert(g.name.clone(), v),
                    None if d.params.iter().any(|p| p.name == g.name && p.default.is_some()) => {
                        return Err(Error::Unsupported(format!("`none` for `{}`, which has a default", g.name)));
                    }
                    None => {}
                }
            } else if let Some((_, ty)) = asking.iter().find(|p| p.0 == g.name) {
                test.asking.extend(value(ty)?.map(|v| (g.name.clone(), v)));
            } else {
                return err(g.pos, format!("there is no table and no parameter `{}` to give something", g.name));
            }
        }
        if let Some((n, _)) = asking.iter().find(|a| !test.asking.contains_key(&a.0) && !matches!(a.1, Ty::Option(_))) {
            return err(t.pos, format!("the schema has to know who is asking; add `given {n} = …`"));
        }
        for (n, _) in params.iter().filter(|p| !test.params.contains_key(&p.0) && !matches!(p.1, Ty::Option(_))) {
            if d.params.iter().any(|p| p.name == *n && p.default.is_none()) {
                return err(t.pos, format!("the query needs the parameter `{n}`; add `given {n} = …`"));
            }
        }
        // An id is a number or a text, and one table can't have both.
        let mut numbers = HashSet::new();
        for (table, rows) in &test.rows {
            for (n, ty) in &schema.table(table).unwrap().fields {
                let (Ty::Id(to) | Ty::Loose(to)) = (if let Ty::Option(t) = ty { &**t } else { ty }) else { continue };
                for v in rows.iter().filter_map(|r| r.get(n)).filter(|v| *v != "null") {
                    let set = if v.starts_with('"') { &mut test.texts } else { &mut numbers };
                    set.insert(root(schema, to).name.clone());
                }
            }
        }
        if let Some(t2) = test.texts.iter().filter(|t| numbers.contains(*t)).min() {
            return err(t.pos, format!("the ids of `{t2}` are numbers in one place of this test and texts in another"));
        }
        out.push(test);
    }
    Ok(out)
}

impl Test {
    /// The rows given for a table, as it would be stored.
    fn sample(&self, schema: &Schema, t: &Table) -> Result<Sample> {
        let none = vec![];
        let rows = self.rows.get(&t.name).unwrap_or(&none);
        let (mut fields, mut columns, mut absent) = (vec![], vec![], vec![]);
        for (n, ty) in t.fields.iter().filter(|f| f.1 != Ty::Auto) {
            if rows.iter().any(|r| !r.contains_key(n)) {
                absent.push(n.clone());
            }
            let (ty, opt) = if let Ty::Option(t) = ty { (&**t, true) } else { (ty, false) };
            let ty = match ty {
                Ty::Id(to) | Ty::Loose(to) => {
                    let to = root(schema, to);
                    match &to.fields.iter().find(|f| f.0 == to.key[0]).unwrap().1 {
                        Ty::Id(_) if self.texts.contains(&to.name) => &Ty::Text,
                        Ty::Id(_) => &Ty::Int,
                        key => key,
                    }
                }
                ty => ty,
            };
            let cells: Vec<Option<&str>> = rows
                .iter()
                .map(|r| r.get(n).map(|v| &v[..]).filter(|v| *v != "null" || *ty == Ty::Json && !opt))
                .collect();
            let texts = || cells.iter().map(|c| c.map(|c| serde_json::from_str::<String>(c).unwrap()));
            let a: ArrayRef = match ty {
                Ty::Bool => Arc::new(cells.iter().map(|c| c.map(|c| c == "true")).collect::<BooleanArray>()),
                Ty::Int | Ty::Auto => {
                    Arc::new(cells.iter().map(|c| c.map(|c| c.parse().unwrap())).collect::<Int64Array>())
                }
                Ty::Decimal => {
                    let all: Vec<_> = cells.iter().map(|c| c.map(|c| parse_decimal(c).unwrap())).collect();
                    let scale = all.iter().flatten().map(|d| d.1).max().unwrap_or(0);
                    let digits = |d: &(i128, u8)| d.0.unsigned_abs().to_string().len() as u8 + scale - d.1;
                    let most = all.iter().flatten().map(digits).max().unwrap_or(1).max(scale).max(1);
                    if most > 38 {
                        return Err(Error::Data(format!("`{}.{n}` needs more than 38 digits", t.name)));
                    }
                    let all = all.iter().map(|d| d.map(|(n, s)| n * 10i128.pow((scale - s) as u32)));
                    Arc::new(all.collect::<Decimal128Array>().with_precision_and_scale(most, scale as i8).unwrap())
                }
                Ty::Date => Arc::new(texts().map(|t| t.and_then(|t| parse_date(&t))).collect::<Date32Array>()),
                Ty::Instant => {
                    let all = texts().map(|t| t.and_then(|t| parse_instant(&t)));
                    Arc::new(all.collect::<TimestampMicrosecondArray>().with_timezone("UTC"))
                }
                // Those two are stored as text.
                Ty::Json | Ty::Vector => Arc::new(cells.iter().copied().collect::<StringArray>()),
                _ => Arc::new(texts().collect::<StringArray>()),
            };
            fields.push(Field::new(n, a.data_type().clone(), true));
            columns.push(a);
        }
        // A table can have no other column than the number of its rows.
        if columns.is_empty() {
            fields.push(Field::new("#none", DataType::Boolean, true));
            columns.push(Arc::new(BooleanArray::new_null(rows.len())));
        }
        let rows = RecordBatch::try_new(Arc::new(Columns::new(fields)), columns);
        Ok(Sample { rows: rows.map_err(|e| Error::Engine(e.to_string()))?, absent })
    }

    /// Runs the query on what the test gives. Says what is different, if something is.
    pub async fn run(&self, q: &Checked, options: Options) -> Result<Option<String>> {
        let mut samples = HashMap::new();
        for t in &q.schema.tables {
            samples.insert(t.name.clone(), self.sample(&q.schema, t)?);
        }
        let mut db = Database::open("", options)?;
        db.samples = Some(Arc::new(samples));
        db.asking = self.asking.clone();
        // The advice for real data is to allow missing rows.
        let plan = db.plan(q, &self.params).await.map_err(|e| match e {
            Error::Data(m) => match m.split_once("; declare it `loose") {
                Some((m, _)) => Error::Data(format!("{m}; give that row too")),
                None => Error::Data(m),
            },
            e => e,
        })?;
        for (table, field) in db.engine.reads(&plan)? {
            if db.samples.as_ref().unwrap().get(&table).is_some_and(|s| s.absent.contains(&field)) {
                return Err(Error::Data(format!(
                    "the query uses `{table}.{field}`, so every row given has to have it"
                )));
            }
        }
        let mut out = vec![];
        db.run(plan, |b| write_json(&b, &mut out)).await?;
        let out = String::from_utf8(out).expect("JSON is valid text");
        let (rows, elem) = if let Ty::Coll(c) = &q.ty { (Some(c.list), &c.elem) } else { (None, &q.ty) };
        let named = q.schema.record(elem).is_some();
        let row = |line: &str| {
            if named { show(&q.schema, elem, line) } else { show(&q.schema, elem, &json::items(line)[0].1) }
        };
        let got: Vec<String> = out.lines().map(row).collect();
        let want: Vec<String> = match rows {
            Some(_) => json::items(&self.expect).iter().map(|x| show(&q.schema, elem, &x.1)).collect(),
            None => vec![show(&q.schema, elem, &self.expect)],
        };
        Ok(difference(want, got, rows))
    }
}

/// A printed value as a test would write it, with one way to write each value. The rows of a set are sorted.
fn show(schema: &Schema, ty: &Ty, text: &str) -> String {
    let word = || serde_json::from_str::<String>(text).unwrap_or(text.into());
    match ty {
        Ty::Json => json::tidy(text),
        _ if text == "null" => "none".into(),
        Ty::Option(t) => show(schema, t, text),
        Ty::Decimal => json::tidy(text),
        Ty::Date => format!("@{}", word()),
        Ty::Instant => format!("@{}", parse_instant(&word()).map_or(word(), instant)),
        Ty::Enum(_) => word(),
        Ty::Vector => match vector::parse(text) {
            Some(v) => format!("[{}]", v.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(", ")),
            None => text.into(),
        },
        Ty::Coll(c) => {
            let mut all: Vec<_> = json::items(text).iter().map(|x| show(schema, &c.elem, &x.1)).collect();
            if !c.list {
                all.sort();
            }
            format!("[{}]", all.join(", "))
        }
        Ty::Row(_) | Ty::Record(_) => {
            let have: HashMap<String, String> = json::items(text).into_iter().collect();
            let fields = printed(schema.record(ty).unwrap());
            let fields =
                fields.iter().map(|(n, t)| format!("{n}: {}", have.get(n).map_or("?".into(), |v| show(schema, t, v))));
            format!("{{ {} }}", fields.collect::<Vec<_>>().join(", "))
        }
        _ => text.into(),
    }
}

/// More rows than this only bury what is wrong.
const SHOWN: usize = 10;

/// What is different, where `rows` says whether these are rows and in order.
fn difference(want: Vec<String>, got: Vec<String>, rows: Option<bool>) -> Option<String> {
    let mut out = String::new();
    let mut say = |title: &str, all: &[String]| {
        if !all.is_empty() {
            writeln!(out, "{title}").unwrap();
            all.iter().take(SHOWN).for_each(|x| writeln!(out, "  {x}").unwrap());
            if all.len() > SHOWN {
                writeln!(out, "  and {} more", all.len() - SHOWN).unwrap();
            }
        }
    };
    let Some(ordered) = rows else {
        if want == got {
            return None;
        }
        say("expected", &want);
        say("but got", &got);
        return Some(out);
    };
    // What one has more often than the other.
    let without = |a: &[String], b: &[String]| {
        let mut left: HashMap<&String, usize> = HashMap::new();
        b.iter().for_each(|x| *left.entry(x).or_default() += 1);
        let mut out = vec![];
        for x in a {
            match left.get_mut(x).filter(|n| **n > 0) {
                Some(n) => *n -= 1,
                None => out.push(x.clone()),
            }
        }
        out
    };
    let (missing, extra) = (without(&want, &got), without(&got, &want));
    if missing.is_empty() && extra.is_empty() {
        if !ordered || want == got {
            return None;
        }
        say("the rows are right, but they should come in this order", &want);
        say("and come in this one", &got);
        return Some(out);
    }
    say("expected, but not in the result", &missing);
    say("in the result, but not expected", &extra);
    Some(out)
}
