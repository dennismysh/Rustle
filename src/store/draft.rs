//! Drafting a schema from what is stored: `rustle init`.
//!
//! What a database declares is taken as it is. The rest is guessed from names and then tested on the data, so a draft
//! never claims a key that repeats or a reference that finds nothing.
use super::json_file::{self, moment};
use super::remote::{Cell, Found, Product, Promises, Remote, Stored, decimal, instant};
use super::{Place, Store, col, count_if, number};
use crate::check::{Schema, Table, Ty};
use crate::error::{Error, Result};
use crate::exec::Engine;
use crate::exec::json::{is_nested, items, tidy, unquote};
use crate::exec::vector;
use crate::syntax::literal::*;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::DataType;
use datafusion::functions_aggregate::expr_fn as af;
use datafusion::logical_expr::*;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A column with at most this many different texts could be an enum.
const FEW: usize = 8;
/// With more names than this, a file of JSON is hardly a table.
const NAMES: usize = 1000;
/// How many documents of a MongoDB collection to look at.
const SAMPLE: usize = 10_000;
const PATHS: &str = "A path makes a column of what is inside an object, as in `city: Text? from \"address.city\"`.";

struct Field {
    stored: String,
    /// Where it is, if its name isn't all of that: `_id.$oid` for `_id`.
    path: Option<String>,
    name: String,
    ty: Ty,
    optional: bool,
    note: String,
    link: Option<Link>,
}

impl Field {
    fn at(&self) -> &String {
        self.path.as_ref().unwrap_or(&self.stored)
    }
}

#[derive(Clone)]
struct Link {
    to: usize,
    loose: bool,
}

struct Draft {
    name: String,
    /// The name it's stored under, if that's different.
    from: Option<String>,
    fields: Vec<Field>,
    /// Places in `fields`. Nothing means that no key was found.
    key: Vec<usize>,
    key_note: String,
    /// Columns that can't be read, and why.
    dropped: Vec<String>,
    /// What the database declares, with its columns by their stored names.
    promises: Promises,
    remote: Option<Arc<Remote>>,
}

/// What the values of a column have in common.
struct Seen {
    values: usize,
    missing: usize,
    int: bool,
    zero_one: bool,
    bool: bool,
    date: bool,
    instant: bool,
    /// Whether each is a duration, and whether one has a time in it. `P1D` alone could be a code.
    duration: bool,
    timed: bool,
    decimal: bool,
    /// Whether each is a JSON object or list.
    json: bool,
    /// How many numbers each has, if each is a list of as many.
    vector: Option<usize>,
    /// Digits before and after the point.
    digits: (usize, usize),
    few: Option<BTreeSet<String>>,
    /// For SQLite, how many values are stored as text, and how many as binary fractions.
    texts: usize,
    reals: usize,
    /// Whether some text isn't UTF-8.
    broken: bool,
}

impl Seen {
    fn new() -> Seen {
        Seen {
            values: 0,
            missing: 0,
            int: true,
            zero_one: true,
            bool: true,
            date: true,
            instant: true,
            duration: true,
            timed: false,
            decimal: true,
            json: true,
            vector: Some(0),
            digits: (1, 0),
            few: Some(BTreeSet::new()),
            texts: 0,
            reals: 0,
            broken: false,
        }
    }

    fn text(&mut self, s: &str) {
        self.values += 1;
        self.int = self.int && s.parse::<i64>().is_ok_and(|i| i.to_string() == s);
        self.zero_one = self.zero_one && matches!(s, "0" | "1");
        self.bool = self.bool && (s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("false"));
        self.date = self.date && parse_date(s).is_some();
        self.instant = self.instant && instant(&coarse(s)).is_some();
        self.duration = self.duration && parse_duration(s).is_some();
        self.timed |= s.contains("PT");
        self.json = self.json && is_nested(s);
        self.vector = self.vector.and_then(|n| Some(vector::parse(s)?.len()).filter(|m| n == 0 || n == *m));
        if self.decimal {
            let digits = s.strip_prefix('-').unwrap_or(s);
            let (whole, frac) = digits.split_once('.').unwrap_or((digits, ""));
            // 007 is a code, not a number.
            self.decimal = parse_decimal(s).is_some() && (whole == "0" || !whole.starts_with('0'));
            self.digits = (self.digits.0.max(whole.len()), self.digits.1.max(frac.len()));
        }
        if let Some(few) = &mut self.few
            && !few.contains(s)
        {
            if few.len() < FEW && is_name(s) {
                few.insert(s.into());
            } else {
                self.few = None;
            }
        }
    }

    fn cell(&mut self, c: &Cell) {
        match c {
            Cell::Null => self.missing += 1,
            Cell::Broken(_) => self.broken = true,
            Cell::Int(i) => self.text(&i.to_string()),
            Cell::Text(s) => {
                self.texts += 1;
                self.text(s);
                // SQLite compares these as texts, so they can't be cut.
                self.instant = self.instant && instant(s).is_some();
            }
            Cell::Real(_) => {
                self.reals += 1;
                self.values += 1;
                (self.int, self.bool, self.json, self.few) = (false, false, false, None);
                self.vector = None;
                match decimal(c) {
                    Ok(Some((n, s))) => {
                        let digits = n.unsigned_abs().checked_ilog10().map_or(1, |d| d as usize + 1);
                        self.digits.0 = self.digits.0.max(digits.saturating_sub(s as usize));
                        self.digits.1 = self.digits.1.max(s as usize);
                    }
                    _ => self.decimal = false,
                }
            }
        }
    }

    fn decimal(&self) -> bool {
        self.decimal && self.digits.0 + self.digits.1 <= 38
    }

    /// A shorter list is more likely something else, such as a place on a map.
    fn is_vector(&self) -> bool {
        self.vector.is_some_and(|n| n >= 16)
    }

    /// The type of a column that arrives as text.
    fn ty(&self) -> Ty {
        match self {
            _ if self.values == 0 => Ty::Text,
            _ if self.int => Ty::Int,
            _ if self.bool => Ty::Bool,
            _ if self.date => Ty::Date,
            _ if self.instant => Ty::Instant,
            _ if self.duration && self.timed => Ty::Duration,
            _ if self.decimal() => Ty::Decimal,
            _ if self.is_vector() => Ty::Vector,
            _ if self.json => Ty::Json,
            _ => Ty::Text,
        }
    }

    /// The type of a SQLite column. Each of its values has a type of its own, and `declared` is only a hint.
    /// An `id` is a key, a reference or named like one. Those are whole numbers even in a column of type `real`.
    fn sqlite(&self, declared: &str, id: bool) -> std::result::Result<Ty, &'static str> {
        let has = |xs: &[&str]| xs.iter().any(|x| declared.contains(x));
        let whole = has(&["int"]);
        let text = !whole && has(&["char", "clob", "text"]);
        Ok(match self {
            _ if self.broken => return Err("holds text that isn't stored as UTF-8"),
            _ if self.values == 0 => match () {
                _ if has(&["bool"]) => Ty::Bool,
                _ if has(&["datetime", "timestamp"]) => Ty::Instant,
                _ if has(&["date"]) => Ty::Date,
                _ if whole => Ty::Int,
                _ if has(&["json"]) => Ty::Json,
                _ if text || declared.is_empty() || has(&["blob", "uuid"]) => Ty::Text,
                _ => Ty::Decimal,
            },
            _ if self.texts == self.values && self.date => Ty::Date,
            _ if self.texts == self.values && self.instant => Ty::Instant,
            _ if self.texts == self.values && self.is_vector() => Ty::Vector,
            _ if self.texts == self.values && self.json => Ty::Json,
            _ if self.texts == self.values => Ty::Text,
            _ if self.texts > 0 => return Err("mixes numbers and text"),
            _ if self.int && has(&["bool"]) && self.zero_one => Ty::Bool,
            _ if self.int && !has(&["dec", "num"]) => Ty::Int,
            _ if id && self.decimal() && self.digits.1 == 0 && self.digits.0 <= 15 => Ty::Int,
            _ if self.decimal() => Ty::Decimal,
            _ => return Err("holds rounded numbers"),
        })
    }

    fn note(&self, ty: &Ty) -> String {
        match &self.few {
            _ if self.values == 0 => "no values yet".into(),
            Some(few) if *ty == Ty::Text && few.len() > 1 && self.values >= few.len() * 4 => {
                format!("only {} so far; could be an enum", few.iter().cloned().collect::<Vec<_>>().join(", "))
            }
            _ => String::new(),
        }
    }
}

/// Whether Rustle can write this as a name.
fn is_name(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Words that mean something else where a name could stand.
const WORDS: [&str; 24] = [
    "enum", "table", "param", "fn", "let", "match", "if", "then", "else", "true", "false", "none", "some", "this",
    "db", "end", "in", "with", "rows", "loose", "many", "key", "unique", "check",
];
const TYPES: [&str; 11] =
    ["Vector", "Json", "Bool", "Int", "Decimal", "Text", "Date", "Instant", "Duration", "Auto", "Id"];

/// The words of a name: `customerId`, `Customer ID` and `customer_id` are all `customer` and `id`.
fn words(s: &str) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    let (mut last, mut open) = (' ', false);
    for c in s.chars() {
        if !c.is_alphanumeric() {
            open = false;
        } else {
            if !open || c.is_uppercase() && last.is_lowercase() {
                out.push(String::new());
            }
            out.last_mut().unwrap().extend(c.to_lowercase());
            open = true;
        }
        last = c;
    }
    out
}

/// A name that Rustle can write and that `used` doesn't have yet.
fn name(s: &str, used: &[String]) -> String {
    let mut n = s.to_string();
    if !is_name(s) {
        n = words(s).join("_").chars().map(|c| if c.is_ascii() { c } else { '_' }).collect();
        if !is_name(&n) {
            n = format!("n{n}");
        }
    }
    if WORDS.contains(&n.as_str()) || TYPES.contains(&n.as_str()) {
        n.push('_');
    }
    let free = |n: &String| !used.contains(n);
    if free(&n) { n } else { (2..).map(|i| format!("{n}_{i}")).find(free).unwrap() }
}

fn camel(s: &str) -> String {
    let big = |w: String| w[..1].to_ascii_uppercase() + &w[1..];
    words(s).into_iter().filter(|w| w.is_ascii()).map(big).collect()
}

/// One of the things a table or a reference is named after.
fn one(s: &str) -> String {
    for (end, with) in [("people", "person"), ("children", "child"), ("ies", "y")] {
        if let Some(x) = s.strip_suffix(end) {
            return format!("{x}{with}");
        }
    }
    let es = ["ses", "xes", "ches", "shes", "zes"].iter().any(|e| s.ends_with(e));
    match s {
        _ if es && !s.ends_with("uses") || s.ends_with("statuses") => s[..s.len() - 2].into(),
        _ if s.ends_with('s') && !s.ends_with("ss") => s[..s.len() - 1].into(),
        _ => s.into(),
    }
}
fn same(a: &str, b: &str) -> bool {
    a == b || one(a) == b || a == one(b) || one(a) == one(b)
}

/// The words before `id`, if a name ends with that.
fn stem(s: &str) -> Option<Vec<String>> {
    let mut w = words(s);
    let last = w.pop()?;
    ["id", "uuid", "guid"].contains(&last.as_str()).then_some(w)
}

/// How well a column's name fits a table's. Zero means not at all.
fn fits(from: &Draft, f: &Field, to: &Draft) -> u8 {
    let key = &to.fields[to.key[0]];
    let table = words(&to.name).concat();
    let all = words(&f.stored);
    let own = std::ptr::eq(from, to);
    let id = stem(&f.stored);
    let base = id.clone().unwrap_or(all.clone());
    if !own && !base.is_empty() && same(&base.concat(), &table) {
        return 3;
    }
    let up = ["parent", "manager", "supervisor", "boss", "reportsto", "replyto", "mentor"];
    if own && (up.contains(&base.concat().as_str()) || base.len() > 1 && base[0] == "parent") {
        return 2;
    }
    // `billing_customer_id`, but not `product_category`.
    if id.is_some() && (1..base.len()).any(|i| same(&base[i..].concat(), &table)) {
        return 2;
    }
    let common = ["id", "uuid", "guid", "key", "code", "name", "no", "number", "date", "type"];
    let shared = !own && all == words(&key.stored) && !common.contains(&all.concat().as_str());
    if shared { 1 } else { 0 }
}

fn plain(ty: &Ty) -> bool {
    matches!(ty, Ty::Int | Ty::Text)
}

/// The files in a folder that can be tables.
fn files(dir: &Path) -> Result<Vec<PathBuf>> {
    let fail = |e: std::io::Error| Error::Data(format!("can't read {}: {e}", dir.display()));
    let is = |p: &Path, all: &[&str]| p.extension().and_then(|e| e.to_str()).is_some_and(|e| all.contains(&e));
    let mut out = vec![];
    for f in std::fs::read_dir(dir).map_err(fail)? {
        let p = f.map_err(fail)?.path();
        let hidden = p.file_name().is_none_or(|n| n.to_string_lossy().starts_with('.'));
        // A folder of Parquet files is one table, and so is a folder of CSV files called `orders.csv`.
        let parts = || super::folder::holds(&p).is_some_and(|x| super::folder::is(&p, x));
        // What `rustle ask` remembers.
        let log = p.to_string_lossy().ends_with(".asked.jsonl");
        if !hidden && !log && (p.is_file() && is(&p, super::ENDINGS) || p.is_dir() && parts()) {
            out.push(p);
        }
    }
    out.sort();
    Ok(out)
}

fn stored(name: &str, from: Option<String>, d: &[Field]) -> Table {
    Table {
        name: name.into(),
        fields: d
            .iter()
            .map(|f| (f.name.clone(), if f.optional { f.ty.clone().opt() } else { f.ty.clone() }))
            .collect(),
        key: d.first().map(|f| f.name.clone()).into_iter().collect(),
        many: vec![],
        from,
        columns: d.iter().map(|f| (f.name.clone(), f.at().clone())).collect(),
        asked: false,
    }
}

/// The fields that can be read, and a line about each column that can't.
#[derive(Default)]
struct Columns {
    fields: Vec<Field>,
    dropped: Vec<String>,
    /// What to say at the top.
    notes: Vec<String>,
}

impl Columns {
    fn add(&mut self, stored: &str, ty: std::result::Result<Ty, String>, optional: bool, note: String) {
        self.add_at(stored, None, ty, optional, note);
    }

    fn add_at(
        &mut self,
        stored: &str,
        path: Option<String>,
        ty: std::result::Result<Ty, String>,
        optional: bool,
        note: String,
    ) {
        match ty {
            _ if stored.contains(['"', '\n']) => self.dropped.push(format!("{stored:?}: Rustle can't write this name")),
            Err(why) => self.dropped.push(format!("{stored}: {why}")),
            Ok(ty) => {
                let used: Vec<String> = self.fields.iter().map(|f| f.name.clone()).collect();
                let name = name(stored, &used);
                self.fields.push(Field { stored: stored.into(), path, name, ty, optional, note, link: None });
            }
        }
    }
}

/// What the values of one name have in common, over many JSON objects.
struct Shape {
    /// The rest of the path, if each value stands in an object of its own, such as `{"$oid": "…"}`.
    inside: Option<String>,
    /// Whether that differs from one value to the next.
    mixed: bool,
    values: usize,
    texts: Seen,
    numbers: Seen,
    bools: usize,
    lists: usize,
    objects: usize,
    /// The names in those objects, up to a few.
    names: Vec<String>,
    days: bool,
    moments: bool,
    /// Whether each of those moments is the start of a day.
    midnights: bool,
}

impl Shape {
    fn new() -> Shape {
        Shape {
            inside: None,
            mixed: false,
            values: 0,
            texts: Seen::new(),
            numbers: Seen::new(),
            bools: 0,
            lists: 0,
            objects: 0,
            names: vec![],
            days: true,
            moments: true,
            midnights: true,
        }
    }

    fn add(&mut self, raw: &str) {
        let (mut inside, mut now) = (String::new(), Cow::Borrowed(raw));
        // MongoDB's own tools write some types this way.
        while now.starts_with('{')
            && let [(n, v)] = &items(&now)[..]
            && n.starts_with('$')
        {
            inside += &format!(".{n}");
            now = v.clone().into();
        }
        self.mixed |= *self.inside.get_or_insert(inside.clone()) != inside;
        self.values += 1;
        match now.as_bytes().first() {
            Some(b'"') => {
                let s = unquote(&now).unwrap_or_default();
                self.days = self.days && parse_date(&s).is_some();
                let at = moment(&s);
                self.moments = self.moments && at.is_some();
                self.midnights = self.midnights && at.is_some_and(|t| t % 86_400_000_000 == 0);
                self.texts.text(&s);
            }
            Some(b'{') => {
                self.objects += 1;
                for (n, _) in items(&now) {
                    if self.names.len() < FEW && !self.names.contains(&n) {
                        self.names.push(n);
                    }
                }
            }
            Some(b'[') => {
                self.lists += 1;
                let v = self.texts.vector;
                self.texts.vector = v.and_then(|n| Some(vector::parse(&now)?.len()).filter(|m| n == 0 || n == *m));
            }
            Some(b't' | b'f') => self.bools += 1,
            _ => self.numbers.text(&tidy(&now)),
        }
    }

    /// The type, and what to say about it.
    fn ty(&self) -> (Ty, String) {
        let all = |n: usize| n == self.values;
        // A number that MongoDB's tools wrote as a text.
        let number = self.inside.as_ref().is_some_and(|i| i.contains(".$number"));
        let numbers = if number { &self.texts } else { &self.numbers };
        match self {
            _ if self.values == 0 => (Ty::Text, "no values yet".into()),
            _ if self.mixed => (Ty::Json, "not always stored the same way".into()),
            _ if all(self.bools) => (Ty::Bool, String::new()),
            _ if all(numbers.values) && numbers.int => (Ty::Int, String::new()),
            _ if all(numbers.values) && numbers.decimal() => (Ty::Decimal, String::new()),
            _ if all(self.texts.values) && self.days => (Ty::Date, String::new()),
            _ if all(self.texts.values) && self.moments => (Ty::Instant, String::new()),
            _ if all(self.texts.values) => (Ty::Text, self.texts.note(&Ty::Text)),
            _ if all(self.lists) && self.texts.is_vector() => (Ty::Vector, String::new()),
            _ if all(self.lists) => (Ty::Json, "lists; `.items()` makes rows of them".into()),
            _ if all(self.objects) => {
                let more = if self.names.len() == FEW { ", …" } else { "" };
                (Ty::Json, format!("with {}{more}", self.names.join(", ").replace('\n', " ")))
            }
            _ if all(self.texts.values + self.numbers.values) => {
                (Ty::Text, "some are numbers, and some are text".into())
            }
            _ => (Ty::Json, "values of several types".into()),
        }
    }
}

/// The fields of a file of JSON objects.
async fn objects(e: &Engine, p: &Path) -> Result<Columns> {
    let (mut rows, mut all, mut places) = (0, Vec::<(String, Shape)>::new(), HashMap::<String, usize>::new());
    json_file::each(e, p, |row| {
        rows += 1;
        for (n, v) in row {
            let i = *places.entry(n.to_string()).or_insert_with(|| {
                all.push((n.to_string(), Shape::new()));
                all.len() - 1
            });
            if *v != "null" {
                all[i].1.add(v);
            }
        }
        if all.len() > NAMES {
            return Err(Error::Data(format!("its objects have more than {NAMES} different names")));
        }
        Ok(())
    })
    .await?;
    let mut out = Columns::default();
    for (n, s) in all {
        let (mut ty, mut note) = s.ty();
        if ty == Ty::Text && s.values > 0 && s.texts.values == s.values && s.texts.duration && s.texts.timed {
            (ty, note) = (Ty::Duration, String::new());
        }
        let path = s.inside.as_ref().filter(|i| !i.is_empty() && !s.mixed).map(|i| format!("{n}{i}"));
        out.add_at(&n, path, Ok(ty), s.values < rows, note);
    }
    if out.fields.iter().any(|f| f.note.starts_with("with ")) {
        out.notes.push(PATHS.into());
    }
    Ok(out)
}

async fn file(e: &Engine, p: &Path) -> Result<Columns> {
    if json_file::is(p) {
        return objects(e, p).await;
    }
    let raw = Store::file(e, &stored("", None, &[]), p, None).await?;
    let schema = raw.plan.schema().clone();
    let mut out = Columns::default();
    if raw.text {
        let mut seen: Vec<Seen> = schema.fields().iter().map(|_| Seen::new()).collect();
        e.run(raw.plan, |b| {
            for (c, s) in b.columns().iter().zip(&mut seen) {
                let c =
                    datafusion::arrow::compute::cast(c, &DataType::Utf8).map_err(|e| Error::Engine(e.to_string()))?;
                for v in c.as_string::<i32>() {
                    match v {
                        None | Some("") => s.missing += 1,
                        Some(v) => s.text(v),
                    }
                }
            }
            Ok(())
        })
        .await?;
        for (f, s) in schema.fields().iter().zip(&seen) {
            out.add(f.name(), Ok(s.ty()), s.missing > 0 || s.values == 0, s.note(&s.ty()));
        }
        return Ok(out);
    }
    let missing = schema.fields().iter().map(|f| count_if(col(f.name()).is_null())).collect::<Result<Vec<_>>>()?;
    let missing = missing.into_iter().enumerate().map(|(i, e)| e.alias(format!("m{i}")));
    let count =
        LogicalPlanBuilder::from(raw.plan).aggregate(Vec::<Expr>::new(), missing.collect::<Vec<_>>())?.build()?;
    let b = e.collect(count).await?;
    for (i, f) in schema.fields().iter().enumerate() {
        let ty = match f.data_type() {
            DataType::Boolean => Ok(Ty::Bool),
            t if t.is_integer() => Ok(Ty::Int),
            DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) => Ok(Ty::Decimal),
            t if t.is_string() => Ok(Ty::Text),
            DataType::Dictionary(_, t) if t.is_string() => Ok(Ty::Text),
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _)
                if f.data_type().is_floating() =>
            {
                Ok(Ty::Vector)
            }
            DataType::Date32 => Ok(Ty::Date),
            DataType::Timestamp(..) => Ok(Ty::Instant),
            DataType::Duration(_) => Ok(Ty::Duration),
            DataType::Null => Ok(Ty::Text),
            t if t.is_floating() => Err(format!("stored as {t}, which holds rounded numbers")),
            t => Err(format!("stored as {t}, which Rustle can't read yet")),
        };
        let note = if f.data_type().is_null() { "no values yet".into() } else { String::new() };
        out.add(f.name(), ty, number(&b, i) > 0 || f.data_type().is_null(), note);
    }
    Ok(out)
}

/// The fields of a MongoDB collection. They come from some of its documents, and the server checks the others.
async fn collection(r: &Remote, from: &str) -> Result<Columns> {
    let (mut rows, mut all) = (0i64, Vec::<(String, Shape, bool)>::new());
    let mut places = HashMap::<String, usize>::new();
    let part = r
        .mongo_sample(from, SAMPLE, |doc| {
            rows += 1;
            for (n, v, rounded) in doc {
                let i = *places.entry(n).or_insert_with_key(|n| {
                    all.push((n.clone(), Shape::new(), false));
                    all.len() - 1
                });
                if v != "null" {
                    all[i].1.add(&v);
                    all[i].2 |= rounded;
                }
            }
        })
        .await?;
    if all.len() > NAMES {
        return Err(Error::Data(format!("its documents have more than {NAMES} different names")));
    }
    let mut out = Columns::default();
    let mut found = vec![];
    for (n, s, rounded) in all {
        let inside = s.inside.as_deref().unwrap_or("");
        let (mut ty, mut note) = s.ty();
        if rounded {
            (ty, note) = (Ty::Json, "some numbers are rounded; `.decimal(2)` reads them".into());
        } else if ty == Ty::Text && s.values > 0 && s.texts.values < s.values {
            (ty, note) = (Ty::Json, "some are numbers, and some are text".into());
        } else if [".$timestamp", ".$other"].contains(&inside) {
            (ty, note) = (Ty::Json, "a type of MongoDB's own".into());
        } else if ty == Ty::Instant && s.midnights {
            note = "always the start of a day; could be a Date".into();
        } else if !inside.is_empty() && ty == Ty::Text {
            note.clear();
        }
        let stored = match (&ty, inside) {
            (Ty::Json | Ty::Vector, _) => Stored::Any,
            (Ty::Int | Ty::Decimal, _) => Stored::Number,
            (Ty::Bool, _) => Stored::Bool,
            (_, ".$oid") => Stored::ObjectId,
            (_, ".$uuid") => Stored::Uuid,
            (_, ".$date") => Stored::Moment,
            _ => Stored::Text,
        };
        let raw = inside == ".$binary" && !s.mixed;
        // MongoDB takes a dot for a path and a dollar for something of its own.
        let ty = match () {
            _ if raw => Err("holds raw bytes, which Rustle can't read".to_string()),
            _ if n.contains('.') || n.starts_with('$') => Err("MongoDB can't be asked for this name".into()),
            _ => Ok(ty),
        };
        found.push((n, ty, stored, s.values as i64, note));
    }
    let mut strays = vec![(0, 0); found.len()];
    if let Some(n) = part {
        let some: Vec<usize> = (0..found.len()).filter(|i| found[*i].1.is_ok()).collect();
        let ask: Vec<_> =
            some.iter().map(|i| (found[*i].0.clone(), found[*i].1.clone().unwrap(), found[*i].2)).collect();
        for (i, x) in some.iter().zip(r.mongo_strays(from, &ask).await?) {
            strays[*i] = x;
        }
        out.notes.push(format!(
            "{from}: drafted from {SAMPLE} of about {n} documents. The rest fit, but may have names that aren't here."
        ));
    }
    for ((n, ty, _, values, note), (missing, odd)) in found.into_iter().zip(strays) {
        let optional = values < rows || missing > 0;
        if odd > 0 {
            let some = if odd == 1 { "1 document has".into() } else { format!("{odd} documents have") };
            out.add(&n, Ok(Ty::Json), optional, format!("{some} something else than the others"));
        } else {
            out.add(&n, ty, optional, note);
        }
    }
    if out.fields.iter().any(|f| f.note.starts_with("with ")) {
        out.notes.push(PATHS.into());
    }
    Ok(out)
}

/// The columns of a database table. New enums go in `enums`.
async fn columns(
    r: &Remote,
    stored: &str,
    found: &[Found],
    p: &Promises,
    enums: &mut Vec<(String, Vec<String>)>,
) -> Result<Columns> {
    if r.product == Product::Mongo {
        return collection(r, stored).await;
    }
    let mut out = Columns::default();
    if r.product == Product::Sqlite {
        let blobs = r.blobs(stored, found).await?;
        let read: Vec<&Found> = found.iter().zip(&blobs).filter(|x| !x.1).map(|x| x.0).collect();
        let mut seen: Vec<Seen> = read.iter().map(|_| Seen::new()).collect();
        r.each(stored, &read, |cells| cells.iter().zip(&mut seen).for_each(|(c, s)| s.cell(c))).await?;
        let mut seen = seen.into_iter();
        for (f, blob) in found.iter().zip(blobs) {
            if blob {
                out.add(&f.name, Err("holds raw bytes, which Rustle can't read".into()), false, String::new());
                continue;
            }
            let s = seen.next().unwrap();
            let id = stem(&f.name).is_some()
                || p.refers.iter().any(|r| r.0 == f.name)
                || p.unique.iter().any(|u| u.contains(&f.name));
            let ty = s.sqlite(&f.ty, id).map_err(String::from);
            let note = ty.as_ref().map_or(String::new(), |ty| s.note(ty));
            let optional = !p.present.contains(&f.name) && (s.missing > 0 || s.values == 0);
            out.add(&f.name, ty, optional, note);
        }
        return Ok(out);
    }
    for f in found {
        let optional = !p.present.contains(&f.name);
        let mut note = String::new();
        let ty = match r.labels(f).await? {
            labels if labels.is_empty() => r.usual(f).ok_or_else(|| {
                let float = ["float4", "float8", "float", "double"].contains(&f.ty.as_str());
                let why =
                    if float { "which holds rounded numbers; cast it in a view" } else { "which Rustle can't read" };
                format!("stored as {}, {why}", f.full)
            }),
            labels if labels.iter().all(|l| is_name(l) && !WORDS.contains(&l.as_str())) => {
                let own = if r.product == Product::Postgres { &f.full } else { &f.name };
                let own = Some(camel(own)).filter(|n| is_name(n)).unwrap_or("Kind".into());
                let known = enums.iter().find(|e| e.1 == labels && e.0.starts_with(&own)).map(|e| e.0.clone());
                Ok(Ty::Enum(known.unwrap_or_else(|| {
                    let used: Vec<String> = enums.iter().map(|e| e.0.clone()).collect();
                    let n = name(&own, &used);
                    enums.push((n.clone(), labels));
                    n
                })))
            }
            labels => {
                note = format!("one of {}", labels.join(", ").replace('\n', " "));
                Ok(Ty::Text)
            }
        };
        out.add(&f.name, ty, optional, note);
    }
    Ok(out)
}

struct Drafter<'a> {
    e: &'a Engine,
    store: Store,
    schema: Schema,
    tables: Vec<Draft>,
    notes: Vec<String>,
}

impl Drafter<'_> {
    /// Whether only what the database declares counts. Inside it, a draft is made for a query, which can't wait until
    /// all tables were read, and what only holds for now is no help there.
    fn declared(&self) -> bool {
        self.store.inside.is_some()
    }

    async fn plan(&mut self, t: usize) -> Result<LogicalPlan> {
        let name = self.tables[t].name.clone();
        Ok(self.store.open(self.e, &self.schema, &name, false).await?.plan)
    }

    /// The SQLite database that holds a table, if one does.
    fn lite(&self, t: usize) -> Option<(Arc<Remote>, String)> {
        let d = &self.tables[t];
        Some((d.remote.clone().filter(|r| r.product == Product::Sqlite)?, d.from.clone().unwrap_or(d.name.clone())))
    }

    /// Whether every row has these, and no two rows have the same.
    async fn unique(&mut self, t: usize, key: &[usize]) -> Result<bool> {
        if let Some((r, name)) = self.lite(t) {
            let cols: Vec<&str> = key.iter().map(|i| self.tables[t].fields[*i].stored.as_str()).collect();
            return r.unique(&name, &cols).await;
        }
        let cols: Vec<Expr> = key.iter().map(|i| col(&self.tables[t].fields[*i].name)).collect();
        let missing: Vec<Expr> = cols.iter().map(|c| c.clone().is_null()).collect();
        let twice = LogicalPlanBuilder::from(self.plan(t).await?)
            .aggregate(cols, vec![af::count(lit(1i64)).alias("#n")])?
            .filter(missing.into_iter().fold(col("#n").gt(lit(1i64)), Expr::or))?
            .limit(0, Some(1))?
            .build()?;
        Ok(self.e.collect(twice).await?.iter().all(|b| b.num_rows() == 0))
    }

    /// How many rows refer to something, and how many of those don't find it.
    async fn lost(&mut self, t: usize, f: usize, to: usize) -> Result<(i64, i64)> {
        if let (Some((r, a)), Some((s, b))) = (self.lite(t), self.lite(to))
            && Arc::ptr_eq(&r, &s)
        {
            let (d, key) = (&self.tables[t], &self.tables[to]);
            return r.lost((&a, &d.fields[f].stored), (&b, &key.fields[key.key[0]].stored)).await;
        }
        let (from, key) = (&self.tables[t].fields[f].name, &self.tables[to].fields[self.tables[to].key[0]].name);
        let (from, key) = (col(from), col(key));
        let from = LogicalPlanBuilder::from(self.plan(t).await?)
            .project(vec![from.alias("#from")])?
            .filter(col("#from").is_not_null())?
            .build()?;
        let to = LogicalPlanBuilder::from(self.plan(to).await?).project(vec![key.alias("#to")])?.build()?;
        let lost = LogicalPlanBuilder::from(from.clone())
            .join(to, JoinType::LeftAnti, (vec!["#from"], vec!["#to"]), None)?
            .build()?;
        let mut n = [0; 2];
        for (n, p) in n.iter_mut().zip([from, lost]) {
            let count = LogicalPlanBuilder::from(p).aggregate(Vec::<Expr>::new(), vec![af::count(lit(1i64))])?;
            *n = number(&self.e.collect(count.build()?).await?, 0);
        }
        Ok((n[0], n[1]))
    }

    /// Leaves out what the database describes but can't give, such as a materialized view that was never filled.
    async fn readable(&mut self) -> Result<()> {
        if self.declared() {
            return Ok(());
        }
        for t in (0..self.tables.len()).rev() {
            let d = &self.tables[t];
            let Some(r) = d.remote.clone().filter(|_| d.promises.unique.is_empty()) else { continue };
            if r.product == Product::Sqlite {
                continue;
            }
            r.postgres("SAVEPOINT readable").await?;
            let first = LogicalPlanBuilder::from(self.plan(t).await?).limit(0, Some(1))?.build()?;
            match self.e.collect(first).await {
                Err(Error::Data(m)) => {
                    r.postgres("ROLLBACK TO SAVEPOINT readable").await?;
                    let d = self.tables.remove(t);
                    let why = m.lines().next().unwrap_or("");
                    self.notes.push(format!("Left out {}: {why}", d.from.unwrap_or(d.name)));
                }
                r => drop(r?),
            }
        }
        Ok(())
    }

    /// Keys of one column, declared or found.
    async fn keys(&mut self) -> Result<()> {
        for t in (0..self.tables.len()).rev() {
            let d = &self.tables[t];
            let usable = |i: &usize| !d.fields[*i].optional;
            let at = |c: &String| d.fields.iter().position(|f| f.stored == *c).filter(usable);
            let mut declared = d.promises.unique.iter().filter_map(|u| u.iter().map(at).collect::<Option<Vec<_>>>());
            if let Some(mut key) = declared.next() {
                key.sort();
                self.tables[t].key = key;
                continue;
            }
            if self.declared() {
                let d = self.tables.remove(t);
                self.notes.push(format!("Left out {}: it has no primary key.", d.from.unwrap_or(d.name)));
                continue;
            }
            let own = |f: &Field| {
                let table = words(&d.name).concat();
                stem(&f.stored).is_some_and(|s| s.is_empty() || same(&s.concat(), &table))
            };
            // A database may allow missing values where there are none.
            let may = |i: &usize| plain(&d.fields[*i].ty);
            let mut tries: Vec<(usize, bool)> =
                (0..d.fields.len()).filter(may).filter(|i| own(&d.fields[*i])).map(|i| (i, true)).collect();
            tries.extend([0].into_iter().filter(|_| !d.fields.is_empty()).filter(may).map(|i| (i, false)));
            for (i, sure) in tries {
                if self.unique(t, &[i]).await? {
                    self.tables[t].key = vec![i];
                    self.tables[t].fields[i].optional = false;
                    self.tables[t].key_note = if sure { String::new() } else { "no two rows share one so far".into() };
                    break;
                }
            }
        }
        Ok(())
    }

    async fn links(&mut self) -> Result<()> {
        for t in 0..self.tables.len() {
            for f in 0..self.tables[t].fields.len() {
                let d = &self.tables[t];
                let field = &d.fields[f];
                let single = |to: &usize| self.tables[*to].key.len() == 1 && (*to != t || d.key != [f]);
                let key = |to: usize| &self.tables[to].fields[self.tables[to].key[0]];
                let to_table = |id: &String| self.tables.iter().position(|x| x.promises.id == *id && !id.is_empty());
                let refers = d.promises.refers.iter().filter(|r| r.0 == field.stored);
                let declared: Vec<usize> = refers
                    .filter_map(|r| to_table(&r.1).filter(single).filter(|to| r.2.is_empty() || key(*to).stored == r.2))
                    .collect();
                let mut to = declared.first().copied();
                // SQLite declares references without making sure of them.
                let mut sure = to.is_some() && d.promises.enforced;
                // `film_id` in `film` is what others refer to, unless the database says otherwise.
                let own = d.key == [f]
                    && stem(&field.stored).is_some_and(|s| s.is_empty() || same(&s.concat(), &words(&d.name).concat()));
                if self.declared() {
                    let mut maybe = d.promises.maybe.iter().filter(|r| r.0 == field.stored);
                    let found = maybe.find_map(|r| to_table(&r.1).filter(single).filter(|to| key(*to).stored == r.2));
                    if let (None, Some(to)) = (to, found) {
                        self.tables[t].fields[f].link = Some(Link { to, loose: true });
                        continue;
                    }
                }
                if to.is_none() && plain(&field.ty) && !own && !self.declared() {
                    let score = |to: usize| match fits(d, field, &self.tables[to]) {
                        1 if d.key == [f] => 0,
                        n => n,
                    };
                    let all = (0..self.tables.len()).filter(single).filter(|to| key(*to).ty == field.ty);
                    let best = all.map(|to| (score(to), std::cmp::Reverse(to))).filter(|x| x.0 > 0).max();
                    to = best.map(|x| x.1.0);
                    sure = false;
                }
                let Some(to) = to else { continue };
                // A key that refers to a key that refers back would have no type.
                if d.key == [f] {
                    let mut next = Some(to);
                    while let Some(n) = next.filter(|n| *n != t) {
                        next = self.tables[n].fields[self.tables[n].key[0]].link.as_ref().map(|l| l.to);
                    }
                    if next.is_some() {
                        continue;
                    }
                }
                let (n, lost) = if sure { (0, 0) } else { self.lost(t, f, to).await? };
                let target = self.tables[to].name.clone();
                let field = &mut self.tables[t].fields[f];
                if lost * 5 > n {
                    field.note = format!("looks like a reference to {target}, but {lost} of {n} aren't there");
                    continue;
                }
                if lost > 0 {
                    field.note = format!("{lost} of {n} aren't in {target}");
                }
                field.link = Some(Link { to, loose: lost > 0 });
            }
        }
        Ok(())
    }

    /// Keys of two columns, for tables that tie others together.
    async fn pairs(&mut self) -> Result<()> {
        if self.declared() {
            return Ok(());
        }
        for t in 0..self.tables.len() {
            let d = &self.tables[t];
            if !d.key.is_empty() {
                continue;
            }
            let may = |i: &usize| {
                let f = &d.fields[*i];
                plain(&f.ty) || matches!(f.ty, Ty::Date | Ty::Instant)
            };
            let all: Vec<usize> = (0..d.fields.len()).filter(may).collect();
            let link = |i: usize| d.fields[i].link.is_some();
            let two = all.iter().flat_map(|a| all.iter().filter(move |b| a < b).map(move |b| [*a, *b]));
            let mut tries: Vec<[usize; 2]> = two.filter(|p| link(p[0]) || link(p[1])).collect();
            tries.sort_by_key(|p| !(link(p[0]) && link(p[1])));
            for p in tries.into_iter().take(10) {
                if self.unique(t, &p).await? {
                    self.tables[t].key = p.into();
                    p.iter().for_each(|i| self.tables[t].fields[*i].optional = false);
                    self.tables[t].key_note = "no two rows share both so far".into();
                    break;
                }
            }
        }
        Ok(())
    }

    /// `customer_id: Int` reads better as `customer: customers`.
    fn rename(&mut self) {
        for d in &mut self.tables {
            for i in 0..d.fields.len() {
                let long = &d.fields[i].stored;
                let short = stem(long).filter(|s| !s.is_empty()).map(|s| {
                    let last = words(long).last().map_or(0, |w| w.chars().count());
                    let cut: String = long.chars().take(long.chars().count() - last).collect();
                    let cut = cut.trim_end_matches('_');
                    if is_name(cut) { cut.to_string() } else { s.join("_") }
                });
                let Some(short) = short.filter(|_| d.fields[i].link.is_some() && d.key != [i]) else { continue };
                let used: Vec<String> = d.fields.iter().map(|f| f.name.clone()).collect();
                if name(&short, &used) == short {
                    d.fields[i].name = short;
                }
            }
        }
    }

    fn write(&self, places: &[String], enums: &[(String, Vec<String>)]) -> String {
        let places = if places.is_empty() { "this database".into() } else { places.join(" and ") };
        let mut out = format!("// Drafted by `rustle init` from {places}.\n");
        for n in &self.notes {
            out += &format!("// {n}\n");
        }
        for (n, cases) in enums {
            out += &format!("\nenum {n} {{ {} }}\n", cases.join(", "));
        }
        for (t, d) in self.tables.iter().enumerate() {
            out += &format!("\ntable {} {{\n", d.name);
            let mut lines: Vec<(String, &str)> = vec![];
            match d.key.len() {
                0 => {
                    let used: Vec<String> = d.fields.iter().map(|f| f.name.clone()).collect();
                    lines.push((format!("key {}: Auto", name("row", &used)), "no key found, so rows are numbered"));
                }
                1 => {}
                _ => {
                    let key: Vec<&str> = d.key.iter().map(|i| d.fields[*i].name.as_str()).collect();
                    lines.push((format!("key ({})", key.join(", ")), &d.key_note));
                }
            }
            for (i, f) in d.fields.iter().enumerate() {
                let key = d.key == [i];
                let mut line = format!("{}{}: ", if key { "key " } else { "" }, f.name);
                line += &match &f.link {
                    Some(l) => format!("{}{}", if l.loose { "loose " } else { "" }, self.tables[l.to].name),
                    None if key && stem(&f.stored).is_some() => "Id".into(),
                    None => f.ty.to_string(),
                };
                if f.optional {
                    line.push('?');
                }
                if f.name != *f.at() {
                    line += &format!(" from \"{}\"", f.at());
                }
                lines.push((line, if key && f.note.is_empty() { &d.key_note } else { &f.note }));
            }
            let mut used: Vec<String> = d.fields.iter().map(|f| f.name.clone()).collect();
            for c in &self.tables {
                let to_this = |f: &&Field| f.link.as_ref().is_some_and(|l| l.to == t);
                let several = c.fields.iter().filter(to_this).count() > 1;
                for f in c.fields.iter().filter(to_this) {
                    let n = if several || used.contains(&c.name) {
                        format!("{}_by_{}", c.name, f.name)
                    } else {
                        c.name.clone()
                    };
                    let n = name(&n, &used);
                    lines.push((format!("{n}: many {} via {}", c.name, f.name), ""));
                    used.push(n);
                }
            }
            for (line, note) in lines {
                out += &format!("  {line}{}{note}\n", if note.is_empty() { "" } else { "  // " });
            }
            for x in &d.dropped {
                out += &format!("  // left out {}\n", x.replace('\n', " "));
            }
            out += "}";
            if let Some(f) = &d.from {
                out += &format!(" from \"{f}\"");
            }
            out.push('\n');
        }
        out
    }
}

/// A schema for everything in these places, as text.
pub async fn draft(e: &Engine, places: Vec<PathBuf>, inside: Option<Arc<Remote>>) -> Result<String> {
    let mut store = Store::new(places, e.budget.clone());
    store.inside = inside;
    store.connect(e).await?;
    let (mut tables, mut notes) = (Vec::<Draft>::new(), Vec::<String>::new());
    let mut enums: Vec<(String, Vec<String>)> = vec![];
    let mut names = vec![];
    let ready = std::mem::take(&mut store.ready);
    for p in &ready {
        // What the place calls each table, and what to call it.
        let mut all: Vec<(String, String, Option<Arc<Remote>>)> = vec![];
        match p {
            Place::Given => {
                for f in e.given().unwrap().names() {
                    let (name, ending) = f.rsplit_once('.').unwrap_or((f, ""));
                    if super::ENDINGS.contains(&ending) {
                        all.push((f.clone(), name.into(), None));
                    }
                }
            }
            Place::Folder(dir) => {
                for f in files(dir)? {
                    let part = |x: Option<&std::ffi::OsStr>| x.map_or(String::new(), |x| x.to_string_lossy().into());
                    all.push((part(f.file_name()), part(f.file_stem()), None));
                }
            }
            Place::Database(r) => {
                let (found, note) = r.tables().await?;
                notes.extend(note);
                all.extend(found.into_iter().map(|t| (t.clone(), t, Some(r.clone()))));
            }
        }
        for (stored_as, short, r) in all {
            let what = |e: Error| match e {
                Error::Data(m) | Error::Engine(m) | Error::Unsupported(m) => {
                    format!("Left out {stored_as}: {}", m.lines().next().unwrap_or(""))
                }
                e => format!("Left out {stored_as}: {e}"),
            };
            if names.contains(&short) {
                notes.push(format!("Left out {stored_as}: there's another table with this name."));
                continue;
            }
            let split = r.as_ref().is_some_and(|r| !matches!(r.product, Product::Sqlite | Product::Mongo))
                && stored_as.contains('.');
            if stored_as.contains(['"', '\n']) || split {
                notes.push(format!("Left out {:?}: Rustle can't write this name.", stored_as));
                continue;
            }
            let mut promises = Promises::default();
            let read = match (&r, p) {
                (Some(r), _) => match r.describe(&stored_as).await {
                    Ok(Some((found, p))) => {
                        promises = p;
                        columns(r, &stored_as, &found, &promises, &mut enums).await
                    }
                    Ok(None) => continue,
                    Err(e) => Err(e),
                },
                (None, Place::Folder(dir)) => file(e, &dir.join(&stored_as)).await,
                (None, Place::Given) => file(e, &e.given().unwrap().find(&stored_as).unwrap()).await,
                _ => unreachable!(),
            };
            let cols = match read {
                Ok(c) if c.fields.is_empty() => {
                    notes.push(format!("Left out {stored_as}: it has no columns that Rustle can read."));
                    continue;
                }
                Ok(c) => c,
                Err(e) => {
                    notes.push(what(e));
                    continue;
                }
            };
            for n in cols.notes.clone() {
                if !notes.contains(&n) {
                    notes.push(n);
                }
            }
            let used: Vec<String> =
                tables.iter().map(|t: &Draft| t.name.clone()).chain(enums.iter().map(|e| e.0.clone())).collect();
            // After `table`, this word would start the name of a file.
            let name = name(if short == "from" { "from_" } else { &short }, &used);
            let from = if name == short { None } else { Some(stored_as) };
            names.push(short);
            tables.push(Draft {
                name,
                from,
                fields: cols.fields,
                key: vec![],
                key_note: String::new(),
                dropped: cols.dropped,
                promises,
                remote: r.clone(),
            });
        }
    }
    let shown: Vec<String> = store.shown(e);
    if tables.is_empty() {
        let why = if notes.is_empty() { String::new() } else { format!(". {}", notes.join(" ")) };
        return Err(Error::Data(format!("found no tables in {}{why}", shown.join(" or "))));
    }
    store.ready = ready;
    let schema = Schema {
        enums: enums.clone(),
        types: vec![],
        tables: tables.iter().map(|d| stored(&d.name, d.from.clone(), &d.fields)).collect(),
    };
    let mut d = Drafter { e, store, schema, tables, notes };
    d.readable().await?;
    d.keys().await?;
    if d.tables.is_empty() {
        return Err(Error::Data(format!("found no tables that Rustle can read. {}", d.notes.join(" "))));
    }
    d.links().await?;
    d.pairs().await?;
    d.rename();
    let out = d.write(&shown, &enums);
    // The draft has to be a schema that Rustle accepts.
    let test = format!("{out}\n{} | count", d.tables[0].name);
    crate::compile(&test).map_err(|e| Error::Engine(format!("the draft has a mistake: {e}\n{out}")))?;
    Ok(out)
}
