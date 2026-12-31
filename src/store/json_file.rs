//! Files of JSON objects as tables: one object per line, or a list of them.
//!
//! A file is read piece by piece, and only the fields that a query needs are taken out of it. The whole text still has
//! to be JSON, so a damaged file is an error and never a shorter table.
use super::remote::{Builder, Kind};
use crate::check::{Table, Ty};
use crate::core::Step;
use crate::error::{Error, Result};
use crate::exec::json::{find, instant, number, scaled, unquote};
use crate::exec::{Budget, Engine};
use crate::syntax::literal::{parse_date, parse_duration};
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result as Done, Statistics};
use datafusion::datasource::{TableType, provider_as_source};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coop::cooperative;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::fmt;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

/// What the names of these files end in.
pub const ENDINGS: [&str; 3] = ["json", "jsonl", "ndjson"];
/// How much of a file to read at once, and the least that is worth a thread of its own.
const PIECE: usize = 1 << 20;
const SHARE: u64 = 4 << 20;

pub fn is(p: &Path) -> bool {
    p.extension().and_then(|e| e.to_str()).is_some_and(|e| ENDINGS.contains(&e))
}

#[derive(Clone, Debug)]
enum Bytes {
    File(std::path::PathBuf),
    Given(bytes::Bytes),
}

/// One object: the names and the text of its fields.
struct Row<'a>(Vec<(Cow<'a, str>, &'a str)>);

/// A name, borrowed where it stands in the file without escapes.
struct Name<'a>(Cow<'a, str>);

impl<'de> serde::Deserialize<'de> for Name<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Name<'de>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a name")
            }
            fn visit_borrowed_str<E>(self, s: &'de str) -> std::result::Result<Name<'de>, E> {
                Ok(Name(s.into()))
            }
            fn visit_str<E>(self, s: &str) -> std::result::Result<Name<'de>, E> {
                Ok(Name(s.to_string().into()))
            }
        }
        d.deserialize_str(V)
    }
}

impl<'de> serde::Deserialize<'de> for Row<'de> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Row<'de>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an object like {\"id\": 1}")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> std::result::Result<Row<'de>, A::Error> {
                let mut all = Vec::with_capacity(16);
                while let Some((n, v)) = m.next_entry::<Name, &RawValue>()? {
                    all.push((n.0, v.get()));
                }
                Ok(Row(all))
            }
        }
        d.deserialize_map(V)
    }
}

impl<'a> Row<'a> {
    /// The value at a path such as `address.city`. A field with that whole name goes first. Of two fields with one
    /// name the last counts, as in most readers of JSON. A list on the way has many values, so that is an error.
    fn at(&self, path: &str) -> std::result::Result<Option<&'a str>, &'a str> {
        let field = |n: &str| self.0.iter().rev().find(|f| f.0 == n).map(|f| f.1);
        if let Some(v) = field(path) {
            return Ok(Some(v));
        }
        let mut parts = path.split('.');
        let mut now = match field(parts.next().unwrap_or("")) {
            Some(v) if path.contains('.') => v,
            _ => return Ok(None),
        };
        for p in parts {
            if now.starts_with('[') {
                return Err(now);
            }
            match find(now, &[Step::Field(p.into())]) {
                Some(v) => now = v,
                None => return Ok(None),
            }
        }
        Ok(Some(now))
    }
}

/// How the objects of a file follow each other.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Form {
    /// Not known before the file is opened: a list, or one after the other.
    Any,
    List,
    Stream,
    /// One on each line.
    Lines,
}

/// Goes through the objects of a file, or of a part of it.
struct Reader {
    input: Box<dyn Read + Send>,
    budget: Arc<Budget>,
    form: Form,
    buf: Vec<u8>,
    /// Where the next object is looked for in `buf`, and where `buf` starts in the file.
    at: usize,
    base: u64,
    /// Nothing that starts here or later is read.
    end: u64,
    whole: bool,
    done: bool,
    first: bool,
    /// Whether each object so far had its lines to itself, and no more than one.
    lined: bool,
    /// Whether a line ended among the spaces that were just skipped.
    skipped_line: bool,
}

/// What is wrong with a file, and where.
struct Broken(u64, String);

enum Trouble {
    File(std::io::Error),
    Json(Broken),
    Ours(Error),
}
impl From<std::io::Error> for Trouble {
    fn from(e: std::io::Error) -> Self {
        Trouble::File(e)
    }
}
impl From<Error> for Trouble {
    fn from(e: Error) -> Self {
        Trouble::Ours(e)
    }
}
type Got<T> = std::result::Result<T, Trouble>;

fn blank(c: &u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r')
}

impl Reader {
    /// Reads more. False if there is no more.
    fn more(&mut self) -> Got<bool> {
        if self.whole {
            return Ok(false);
        }
        self.buf.drain(..self.at);
        self.base += self.at as u64;
        self.at = 0;
        // An object that doesn't fit is tried again each time, so the pieces have to grow with it.
        let want = self.buf.len().max(PIECE);
        let n = (&mut self.input).take(want as u64).read_to_end(&mut self.buf)?;
        self.whole = n < want;
        if !self.budget.read(n as u64) {
            return Err(self.budget.too_much().into());
        }
        if let Some(e) = self.budget.passed() {
            return Err(e.into());
        }
        Ok(true)
    }

    fn here(&self) -> u64 {
        self.base + self.at as u64
    }

    fn broken<T>(&self, m: &str) -> Got<T> {
        Err(Trouble::Json(Broken(self.here(), m.into())))
    }

    /// The next byte that isn't a space, without taking it.
    fn peek(&mut self) -> Got<Option<u8>> {
        self.skipped_line = false;
        loop {
            let rest = &self.buf[self.at..];
            let n = rest.iter().position(|c| !blank(c));
            self.skipped_line |= rest[..n.unwrap_or(rest.len())].contains(&b'\n');
            if let Some(n) = n {
                let c = rest[n];
                self.at += n;
                return Ok(Some(c));
            }
            self.at = self.buf.len();
            if !self.more()? {
                return Ok(None);
            }
        }
    }

    fn start(&mut self) -> Got<()> {
        self.more()?;
        if self.base == 0 && self.buf.starts_with(b"\xef\xbb\xbf") {
            self.at = 3;
        }
        if self.form == Form::Any {
            self.form = match self.peek()? {
                Some(b'[') => {
                    self.at += 1;
                    Form::List
                }
                _ => Form::Stream,
            };
        }
        Ok(())
    }

    /// Hands the next object to `f`, along with its place. False if there is none.
    fn next(&mut self, f: impl FnMut(u64, &Row) -> Result<()>) -> Got<bool> {
        if self.buf.is_empty() && !self.whole {
            self.start()?;
        }
        // Asked again after the end, it's still the end.
        let more = !self.done && if self.form == Form::Lines { self.line(f)? } else { self.value(f)? };
        self.done = !more;
        Ok(more)
    }

    fn line(&mut self, mut f: impl FnMut(u64, &Row) -> Result<()>) -> Got<bool> {
        loop {
            if self.here() >= self.end {
                return Ok(false);
            }
            let n = loop {
                match memchr::memchr(b'\n', &self.buf[self.at..]) {
                    Some(n) => break n,
                    None if !self.more()? => break self.buf.len() - self.at,
                    None => {}
                }
            };
            let line = &self.buf[self.at..self.at + n];
            let place = self.here();
            if line.iter().all(blank) {
                if self.at + n >= self.buf.len() && self.whole {
                    return Ok(false);
                }
                self.at += n + 1;
                continue;
            }
            match serde_json::from_slice::<Row>(line) {
                Ok(row) => f(place, &row)?,
                Err(e) => return Err(Trouble::Json(wrong(place, line, &e))),
            }
            self.at = (self.at + n + 1).min(self.buf.len());
            return Ok(true);
        }
    }

    fn value(&mut self, mut f: impl FnMut(u64, &Row) -> Result<()>) -> Got<bool> {
        let next = self.peek()?;
        if self.form == Form::List {
            match next {
                None => return self.broken("the list that starts this file has no `]` at its end"),
                Some(b']') => {
                    self.at += 1;
                    return match self.peek()? {
                        None => Ok(false),
                        Some(_) => self.broken("there is more after the end of the list"),
                    };
                }
                Some(b',') if !self.first => {
                    self.at += 1;
                    self.peek()?;
                }
                _ if !self.first => return self.broken("a `,` or the `]` that ends the list should be here"),
                _ => {}
            }
        } else if next.is_none() {
            return Ok(false);
        } else if !self.first {
            self.lined &= self.skipped_line;
        }
        loop {
            let rest = &self.buf[self.at..];
            let mut it = serde_json::Deserializer::from_slice(rest).into_iter::<Row>();
            match it.next() {
                Some(Ok(row)) => {
                    let n = it.byte_offset();
                    self.lined &= !rest[..n].contains(&b'\n');
                    f(self.base + self.at as u64, &row)?;
                    self.at += n;
                    self.first = false;
                    return Ok(true);
                }
                Some(Err(e)) if !e.is_eof() || self.whole => {
                    return Err(Trouble::Json(wrong(self.here(), rest, &e)));
                }
                None if self.whole => return self.broken("an object is missing here"),
                _ => _ = self.more()?,
            }
        }
    }
}

/// What the reader of JSON says about a text that starts at `place`.
fn wrong(place: u64, s: &[u8], e: &serde_json::Error) -> Broken {
    let before: usize = s.split_inclusive(|c| *c == b'\n').take(e.line().saturating_sub(1)).map(<[u8]>::len).sum();
    let said = e.to_string();
    let said = said.rsplit_once(" at line ").map_or(said.as_str(), |x| x.0);
    let said = match said {
        s if s.starts_with("EOF") => "the file ends in the middle of an object".into(),
        s => s.replace("invalid type: ", "").replace(", expected an object", " stands where there should be an object"),
    };
    Broken(place + (before + e.column().saturating_sub(1)).min(s.len()) as u64, said)
}

/// A field to read, and how.
#[derive(Clone, Debug)]
struct Column {
    field: String,
    path: String,
    kind: Kind,
    /// Whether a `null` counts as nothing, rather than as JSON.
    optional: bool,
    /// Whether it's a list of numbers, which a text can hold too.
    vector: bool,
    /// Whether it's a duration, which a text can hold too.
    duration: bool,
}

#[derive(Debug)]
struct Shared {
    table: String,
    bytes: Bytes,
    /// The file's name, for messages.
    shown: String,
    form: Form,
    size: u64,
    columns: Vec<Column>,
    rows: usize,
    /// Whether rows have to come in the order they stand in the file.
    ordered: bool,
    budget: Arc<Budget>,
}

fn text(raw: &str) -> Option<Cow<'_, str>> {
    if raw.starts_with('"') { unquote(raw) } else { None }
}

/// A moment, with a distance from UTC or without one.
pub fn moment(s: &str) -> Option<i64> {
    let s = s.replacen(' ', "T", 1);
    let day = |s| parse_date(s).map(|d| d as i64 * 86_400_000_000);
    instant(&s).or_else(|| instant(&format!("{s}Z"))).or_else(|| day(&s))
}

pub fn day(s: &str) -> Option<i32> {
    const DAY: i64 = 86_400_000_000;
    parse_date(s).or_else(|| moment(s).filter(|t| t.rem_euclid(DAY) == 0).map(|t| t.div_euclid(DAY) as i32))
}

/// Whether a text is a whole number written the usual way, so `7` but not `007`.
fn int(raw: &str) -> Option<i64> {
    match text(raw) {
        Some(s) => s.parse().ok().filter(|i: &i64| i.to_string() == *s),
        None => raw.parse().ok().or_else(|| i64::try_from(scaled(raw, 0, false)?).ok()),
    }
}

/// Adds a value to a column. If it doesn't fit, the answer says what it isn't.
fn push(
    b: &mut Builder,
    c: &Column,
    raw: std::result::Result<Option<&str>, &str>,
) -> std::result::Result<(), &'static str> {
    let raw = match raw {
        Ok(None) => None,
        Ok(Some("null")) if c.optional || c.kind != Kind::Printed => None,
        Ok(raw) => raw,
        Err(_) => return Err("a list on the way to it"),
    };
    let word = || raw.and_then(text);
    macro_rules! add {
        ($b:expr, $value:expr, $what:expr) => {{
            let v = if raw.is_none() { None } else { Some($value.ok_or($what)?) };
            $b.append_option(v)
        }};
    }
    match b {
        Builder::Int(b) if c.duration => {
            let us = raw.and_then(|r| text(r).and_then(|s| parse_duration(&s)).or_else(|| int(r)));
            add!(b, us, super::ODD_DURATION)
        }
        Builder::Int(b) => add!(b, raw.and_then(int), "a value that isn't a whole number that fits in 64 bits"),
        Builder::Bool(b) => {
            let bool = raw.filter(|r| matches!(*r, "true" | "false")).map(|r| r == "true");
            add!(b, bool, "a value that isn't true or false")
        }
        Builder::Decimal(b, p, s) => {
            let n = word().map_or(raw.map(Cow::Borrowed), Some).and_then(|r| scaled(&r, *s as u8, false));
            add!(b, n.filter(|n| n.unsigned_abs() < 10u128.pow(*p as u32)), "a value that isn't a decimal like 12.50")
        }
        Builder::Text(b) if c.vector => b.append_option(word().or(raw.map(Cow::Borrowed))),
        Builder::Text(b) if c.kind == Kind::Printed => b.append_option(raw),
        Builder::Text(b) => {
            let number = raw.filter(|r| r.starts_with(|c: char| c == '-' || c.is_ascii_digit()));
            add!(b, word().or(number.map(Cow::Borrowed)), "a value that isn't text")
        }
        Builder::Date(b) => add!(
            b,
            word().and_then(|s| day(&s)),
            "a value that isn't a day like 2026-01-31, or that has a time of day too"
        ),
        Builder::Instant(b) => {
            add!(b, word().and_then(|s| moment(&s)), "a value that isn't a moment like 2026-01-31T09:30:00Z")
        }
    }
    Ok(())
}

/// The start of a value, for a message.
fn some(raw: &str) -> String {
    match raw.char_indices().nth(60) {
        Some((i, _)) => format!("{}…", &raw[..i]),
        None => raw.into(),
    }
}

/// Text that stands for an exact decimal, as its digits before and after the point.
fn digits(raw: &str) -> Option<(usize, usize)> {
    let (_, digits, power) = number(&text(raw).unwrap_or(raw.into()))?;
    let n = digits.len() as i64;
    Some(((n + power).max(1) as usize, (-power).max(0) as usize))
}

/// What a column turned out to hold.
#[derive(Clone, Default)]
struct Found {
    /// How many values don't fit, what the first one isn't, and where it is.
    odd: usize,
    first: Option<(u64, &'static str, String)>,
    digits: (usize, usize),
    text: bool,
}

impl Shared {
    fn input(&self, from: u64) -> std::io::Result<Box<dyn Read + Send>> {
        Ok(match &self.bytes {
            Bytes::Given(b) => {
                let b = b.slice(from as usize..);
                Box::new(std::io::Cursor::new(b))
            }
            Bytes::File(p) => {
                let mut f = std::fs::File::open(p)?;
                f.seek(SeekFrom::Start(from))?;
                Box::new(f)
            }
        })
    }

    /// Where to cut the file into `n` parts that start with a line.
    fn parts(&self, n: usize) -> std::io::Result<Vec<(u64, u64)>> {
        let n = if self.form == Form::Lines && !self.ordered { (self.size / SHARE).clamp(1, n as u64) } else { 1 };
        let mut cuts = vec![0];
        for i in 1..n {
            // A line belongs to the part it starts in.
            let mut at = self.size / n * i;
            let mut input = self.input(at)?;
            let mut buf = vec![0; 64 << 10];
            loop {
                let k = input.read(&mut buf)?;
                match memchr::memchr(b'\n', &buf[..k]) {
                    Some(j) => {
                        at += j as u64 + 1;
                        break;
                    }
                    None if k == 0 => break,
                    None => at += k as u64,
                }
            }
            if at > cuts[cuts.len() - 1] && at < self.size {
                cuts.push(at);
            }
        }
        let ends = cuts[1..].iter().copied().chain([u64::MAX]).collect::<Vec<_>>();
        Ok(cuts.into_iter().zip(ends).collect())
    }

    fn reader(&self, (from, end): (u64, u64)) -> std::io::Result<Reader> {
        Ok(Reader {
            input: self.input(from)?,
            budget: self.budget.clone(),
            form: self.form,
            buf: vec![],
            at: 0,
            base: from,
            end,
            whole: false,
            done: false,
            first: true,
            lined: true,
            skipped_line: false,
        })
    }

    /// The number of the line that has this place.
    fn line(&self, place: u64) -> u64 {
        let count = || -> std::io::Result<u64> {
            let mut input = self.input(0)?.take(place);
            let (mut buf, mut n) = (vec![0; PIECE], 1);
            loop {
                match input.read(&mut buf)? {
                    0 => return Ok(n),
                    k => n += memchr::memchr_iter(b'\n', &buf[..k]).count() as u64,
                }
            }
        };
        count().unwrap_or(0)
    }

    fn explain(&self, t: Trouble) -> Error {
        match t {
            Trouble::Ours(e) => e,
            Trouble::File(e) => Error::Data(format!("can't read {}: {e}", self.shown)),
            Trouble::Json(Broken(at, m)) => Error::Data(format!("{}, line {}: {m}", self.shown, self.line(at))),
        }
    }

    /// Goes through all rows, in several threads if the file can be cut. Each part has a state of its own.
    fn all<T: Send>(
        &self,
        threads: usize,
        new: impl Fn() -> T + Sync,
        each: impl Fn(&mut T, u64, &Row) -> Result<()> + Sync,
    ) -> Result<(Vec<T>, bool)> {
        let parts = self.parts(threads).map_err(|e| self.explain(e.into()))?;
        let one = |part| -> Got<(T, bool)> {
            let (mut state, mut r) = (new(), self.reader(part)?);
            while r.next(|at, row| each(&mut state, at, row))? {}
            Ok((state, r.lined && r.form == Form::Stream))
        };
        let done: Vec<Got<(T, bool)>> = match &parts[..] {
            [part] => vec![one(*part)],
            _ => std::thread::scope(|s| {
                let all: Vec<_> = parts.iter().map(|p| s.spawn(|| one(*p))).collect();
                all.into_iter().map(|t| t.join().expect("a thread that reads JSON")).collect()
            }),
        };
        let mut lined = true;
        let mut out = vec![];
        for d in done {
            let (state, l) = d.map_err(|t| self.explain(t))?;
            lined &= l;
            out.push(state);
        }
        Ok((out, lined))
    }

    /// Reads everything once, to find what each column holds and which values don't fit.
    fn survey(&mut self, threads: usize) -> Result<Vec<Found>> {
        let new = || (0, self.columns.iter().map(|c| (Found::default(), Builder::new(&c.kind))).collect::<Vec<_>>());
        let each = |state: &mut (usize, Vec<(Found, Builder)>), at: u64, row: &Row| {
            state.0 += 1;
            for ((f, b), c) in state.1.iter_mut().zip(&self.columns) {
                let v = row.at(&c.path);
                let odd = match (&c.kind, v) {
                    // Any number of digits will do until it's known how many there are.
                    (Kind::Decimal(..), Ok(Some(raw))) if raw != "null" => match digits(raw) {
                        Some(d) => {
                            f.digits = (f.digits.0.max(d.0), f.digits.1.max(d.1));
                            None
                        }
                        None => Some("a value that isn't a decimal like 12.50"),
                    },
                    // The same for a key, which may be a number or a text.
                    (Kind::Uuid, Ok(Some(raw))) if raw != "null" => {
                        f.text |= int(raw).is_none();
                        push(b, c, v).err()
                    }
                    _ => push(b, c, v).err(),
                };
                if let Some(what) = odd {
                    f.odd += 1;
                    f.first.get_or_insert_with(|| (at, what, some(v.unwrap_or_else(Some).unwrap_or("null"))));
                }
                // The values themselves aren't needed.
                if state.0.is_multiple_of(4096) {
                    b.finish();
                }
            }
            Ok(())
        };
        let (parts, lined) = self.all(threads, new, each)?;
        let mut out = vec![Found::default(); self.columns.len()];
        self.rows = 0;
        for (rows, columns) in parts {
            self.rows += rows;
            for (a, (b, _)) in out.iter_mut().zip(columns) {
                a.odd += b.odd;
                a.first = a.first.take().or(b.first);
                a.digits = (a.digits.0.max(b.digits.0), a.digits.1.max(b.digits.1));
                a.text |= b.text;
            }
        }
        if lined && self.rows > 0 {
            self.form = Form::Lines;
        }
        Ok(out)
    }
}

async fn open(e: &Engine, p: &Path, table: &str) -> Result<Shared> {
    let shown = p.display().to_string();
    let fail = |m: String| Error::Data(format!("can't read {shown}: {m}"));
    let given = match e.given() {
        Some(files) => files.read(p).await?,
        None => None,
    };
    let (bytes, size) = match given {
        Some(b) => (Bytes::Given(b.clone()), b.len() as u64),
        None => {
            let size = std::fs::metadata(p).map_err(|e| fail(e.to_string()))?.len();
            (Bytes::File(p.into()), size)
        }
    };
    let form = if p.extension().is_some_and(|x| x == "json") { Form::Any } else { Form::Lines };
    let budget = e.budget.clone();
    let shown = p.file_name().map_or(shown, |n| n.to_string_lossy().into());
    Ok(Shared { table: table.into(), bytes, shown, form, size, columns: vec![], rows: 0, ordered: false, budget })
}

/// A plan that reads the stored fields of a table, each with its type.
pub async fn table(e: &Engine, t: &Table, p: &Path) -> Result<LogicalPlan> {
    let mut file = open(e, p, &t.name).await?;
    file.ordered = t.fields.iter().any(|f| f.1 == Ty::Auto);
    for (n, ty) in &t.fields {
        let (ty, optional) = super::plain(ty);
        let kind = match ty {
            Ty::Auto => continue,
            Ty::Int | Ty::Duration => Kind::Int,
            Ty::Bool => Kind::Bool,
            Ty::Decimal => Kind::Decimal(38, 0),
            Ty::Date => Kind::Date,
            Ty::Instant => Kind::Instant,
            Ty::Text | Ty::Enum(_) => Kind::Text,
            Ty::Id(_) | Ty::Loose(_) => Kind::Uuid,
            Ty::Json | Ty::Vector => Kind::Printed,
            _ => return Err(Error::Unsupported(format!("a stored `{ty}`"))),
        };
        file.columns.push(Column {
            field: n.clone(),
            path: t.column(n).into(),
            kind,
            optional,
            vector: *ty == Ty::Vector,
            duration: *ty == Ty::Duration,
        });
    }
    let found = file.survey(e.threads())?;
    for (c, f) in file.columns.iter().zip(&found) {
        if let Some((at, what, v)) = &f.first {
            let rows = if f.odd == 1 { "1 row has".into() } else { format!("{} rows have", f.odd) };
            let line = file.line(*at);
            return Err(Error::Data(format!(
                "`{}.{}`: {rows} {what}, such as {v} on line {line} of {}",
                t.name, c.field, file.shown
            )));
        }
    }
    for (c, f) in file.columns.iter_mut().zip(&found) {
        match c.kind {
            Kind::Decimal(..) => {
                let (whole, frac) = (f.digits.0.max(1), f.digits.1);
                if whole + frac > 38 {
                    return Err(Error::Data(format!("`{}.{}` needs more than 38 digits", t.name, c.field)));
                }
                c.kind = Kind::Decimal((whole + frac) as u8, frac as i8);
            }
            Kind::Uuid => c.kind = if f.text { Kind::Text } else { Kind::Int },
            _ => {}
        }
    }
    let schema =
        Schema::new(file.columns.iter().map(|c| Field::new(&c.field, c.kind.arrow(), true)).collect::<Vec<_>>());
    let source = provider_as_source(Arc::new(JsonTable { file: file.into(), schema: schema.into() }));
    Ok(LogicalPlanBuilder::scan(&t.name, source, None)?.build()?)
}

#[derive(Debug)]
struct JsonTable {
    file: Arc<Shared>,
    schema: SchemaRef,
}

#[async_trait::async_trait]
impl TableProvider for JsonTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        session: &dyn Session,
        read: Option<&[usize]>,
        _: &[Expr],
        limit: Option<usize>,
    ) -> Done<Arc<dyn ExecutionPlan>> {
        let read = read.map_or((0..self.file.columns.len()).collect(), <[usize]>::to_vec);
        let parts =
            self.file.parts(session.config().target_partitions()).map_err(|e| ours(self.file.explain(e.into())))?;
        let props = PlanProperties::new(
            EquivalenceProperties::new(self.schema.project(&read)?.into()),
            Partitioning::UnknownPartitioning(parts.len()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(Arc::new(JsonExec { file: self.file.clone(), read, parts, limit, props: props.into() }))
    }
}

fn ours(e: Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

#[derive(Debug)]
struct JsonExec {
    file: Arc<Shared>,
    read: Vec<usize>,
    parts: Vec<(u64, u64)>,
    limit: Option<usize>,
    props: Arc<PlanProperties>,
}

impl DisplayAs for JsonExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let fields: Vec<_> = self.read.iter().map(|i| self.file.columns[*i].path.as_str()).collect();
        write!(f, "JsonExec: {}: [{}]", self.file.shown, fields.join(", "))?;
        if let Some(n) = self.limit {
            write!(f, ", limit={n}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for JsonExec {
    fn name(&self) -> &str {
        "JsonExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Done<TreeNodeRecursion>,
    ) -> Done<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> Done<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }
    fn statistics_from_inputs(&self, _: &[Arc<Statistics>], _: &StatisticsArgs) -> Done<Arc<Statistics>> {
        let mut s = Statistics::new_unknown(&self.schema());
        // The file could have grown since.
        s.num_rows = Precision::Inexact(self.limit.map_or(self.file.rows, |n| n.min(self.file.rows)));
        Ok(Arc::new(s))
    }
    fn execute(&self, part: usize, ctx: Arc<TaskContext>) -> Done<SendableRecordBatchStream> {
        let (file, read, schema) = (self.file.clone(), self.read.clone(), self.schema());
        let mut reader = file.reader(self.parts[part]).map_err(|e| ours(file.explain(e.into())))?;
        let (size, mut left) = (ctx.session_config().batch_size(), self.limit.unwrap_or(usize::MAX));
        let batches = std::iter::from_fn(move || {
            let columns: Vec<&Column> = read.iter().map(|i| &file.columns[*i]).collect();
            let mut open: Vec<Builder> = columns.iter().map(|c| Builder::new(&c.kind)).collect();
            let mut n = 0;
            while n < size.min(left) {
                let more = reader.next(|at, row| {
                    for (b, c) in open.iter_mut().zip(&columns) {
                        push(b, c, row.at(&c.path)).map_err(|what| {
                            let line = file.line(at);
                            Error::Data(format!(
                                "`{}.{}`: line {line} of {} has {what}",
                                file.table, c.field, file.shown
                            ))
                        })?;
                    }
                    Ok(())
                });
                match more {
                    Ok(true) => n += 1,
                    Ok(false) => break,
                    Err(e) => {
                        left = 0;
                        return Some(Err(ours(file.explain(e))));
                    }
                }
            }
            left -= n;
            let rows = RecordBatchOptions::new().with_row_count(Some(n));
            let columns = open.iter_mut().map(Builder::finish).collect();
            (n > 0).then(|| Ok(RecordBatch::try_new_with_options(schema.clone(), columns, &rows)?))
        });
        // Whoever waits for all of this gets a turn now and then, such as to stop it.
        let rows = futures::stream::iter(batches);
        Ok(Box::pin(cooperative(RecordBatchStreamAdapter::new(self.schema(), rows))))
    }
}

/// Hands over the names and values of each object in a file. A name that comes twice is there twice.
pub async fn each(e: &Engine, p: &Path, mut f: impl FnMut(&[(Cow<str>, &str)]) -> Result<()>) -> Result<()> {
    let file = open(e, p, "").await?;
    let mut read = || -> Got<()> {
        let mut r = file.reader((0, u64::MAX))?;
        while r.next(|_, row| f(&row.0))? {}
        Ok(())
    };
    read().map_err(|t| file.explain(t))
}
