//! Reading collections of MongoDB as tables.
//!
//! A document can hold anything, so nothing about it is known beforehand. What a field is stored as is decided by the
//! first documents that have it, and MongoDB counts the ones where it's something else.
use super::json_file::{day, moment};
use super::remote::{Cell, Column, Find, Kind, Promises, Remote, Stored, Trouble};
use super::scan;
use crate::check::{Table, Ty};
use crate::error::{Error, Result};
use crate::exec::Budget;
use crate::exec::json::tidy;
use bson::raw::{RawBsonRef, RawDocument};
use bson::spec::BinarySubtype;
use bson::{Bson, Document, doc};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use mongodb::options::ClientOptions;
use mongodb::results::CollectionType;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::fmt::Write;
use std::sync::Arc;
use std::time::Duration;

type Fault = mongodb::error::Error;
type Got<T> = std::result::Result<T, Trouble>;

impl From<Fault> for Trouble {
    fn from(e: Fault) -> Self {
        Trouble::Database(fault(e))
    }
}
fn fault(e: Fault) -> sqlx::Error {
    let said = match &*e.kind {
        mongodb::error::ErrorKind::Command(c) => c.message.clone(),
        // After that comes the state of each server.
        k => k.to_string().split(" Topology:").next().unwrap_or_default().into(),
    };
    sqlx::Error::AnyDriverError(said.into())
}
impl From<bson::error::Error> for Trouble {
    fn from(e: bson::error::Error) -> Self {
        ours(format!("a damaged document: {e}"))
    }
}
fn ours(m: String) -> Trouble {
    Trouble::Ours(DataFusionError::External(Box::new(Error::Data(m))))
}

pub struct Link {
    db: mongodb::Database,
    /// Everything read with it is from one moment. A server on its own can't do that.
    session: Option<mongodb::ClientSession>,
    budget: Arc<Budget>,
}

enum Ask {
    Find { filter: Document, projection: Document, limit: Option<usize> },
    Aggregate(Vec<Document>),
}

macro_rules! read {
    ($self:expr, $ask:expr, $each:expr) => {{
        let mut ask = $ask;
        if let Some(t) = $self.budget.left() {
            ask = ask.max_time(t.max(Duration::from_millis(1)));
        }
        match &mut $self.session {
            Some(s) => {
                let mut rows = ask.session(&mut *s).await?;
                while rows.advance(s).await? {
                    $each(rows.current())?;
                }
            }
            None => {
                let mut rows = ask.await?;
                while rows.advance().await? {
                    $each(rows.current())?;
                }
            }
        }
    }};
}

impl Link {
    pub async fn open(
        place: &str,
        budget: &Arc<Budget>,
        fail: impl Fn(sqlx::Error) -> Error,
        odd: impl Fn(sqlx::Error) -> Error,
    ) -> Result<Link> {
        let mut o = ClientOptions::parse(place).await.map_err(|e| odd(fault(e)))?;
        let Some(name) = o.default_database.clone() else {
            return Err(Error::Data(
                "which database? Write its name at the end, as in mongodb://localhost/shop".into(),
            ));
        };
        let wait = o.server_selection_timeout.unwrap_or(Duration::from_secs(10));
        o.server_selection_timeout = Some(budget.left().map_or(wait, |t| t.min(wait)));
        let client = mongodb::Client::with_options(o).map_err(|e| fail(fault(e)))?;
        let db = client.database(&name);
        db.run_command(doc! { "ping": 1 }).await.map_err(|e| fail(fault(e)))?;
        let mut link = Link { db, session: None, budget: budget.clone() };
        // Whether the server can show one moment turns out when it's asked to.
        if let Ok(s) = client.start_session().snapshot(true).await {
            link.session = Some(s);
            let one = Ask::Find { filter: Document::new(), projection: doc! { "_id": 1 }, limit: Some(1) };
            if link.read("rustle", one, |_| Ok(())).await.is_err() {
                link.session = None;
            }
        }
        Ok(link)
    }

    async fn read(&mut self, from: &str, ask: Ask, mut each: impl FnMut(&RawDocument) -> Got<()> + Send) -> Got<()> {
        let budget = self.budget.clone();
        let mut each = |d: &RawDocument| {
            if !budget.read(d.as_bytes().len() as u64) {
                return Err(Trouble::Ours(DataFusionError::External(Box::new(budget.too_much()))));
            }
            each(d)
        };
        let c = self.db.collection::<Document>(from);
        match ask {
            Ask::Find { filter, projection, limit } => {
                let mut ask = c.find(filter).projection(projection);
                if let Some(n) = limit {
                    ask = ask.limit(n as i64);
                }
                read!(self, ask, each)
            }
            Ask::Aggregate(steps) => read!(self, c.aggregate(steps).allow_disk_use(true), each),
        }
        Ok(())
    }

    /// Hands over the rows that a scan wants.
    pub async fn rows(
        &mut self,
        f: &Find,
        mut each: impl FnMut(Vec<Cell>) -> std::result::Result<(), DataFusionError> + Send,
    ) -> Got<()> {
        let filter = Document::try_from(as_object(f.filter.clone())).map_err(|e| ours(e.to_string()))?;
        let projection = project(f.columns.iter().map(|c| c.sql.as_str()));
        self.read(&f.from, Ask::Find { filter, projection, limit: f.limit }, |d| {
            let cells = f.columns.iter().map(|c| {
                let v = at(d, &c.sql)?;
                cell(c, v).map_err(|m| ours(format!("`{}.{}`: {m}, in the document {}", f.table, c.field, id(d))))
            });
            Ok(each(cells.collect::<Got<_>>()?)?)
        })
        .await
    }
}

fn as_object(v: Value) -> serde_json::Map<String, Value> {
    if let Value::Object(m) = v { m } else { Default::default() }
}

fn document(v: Value) -> Document {
    Document::try_from(as_object(v)).expect("a question in MongoDB's own JSON")
}

/// Which fields to send. MongoDB refuses a path along with one that leads through it. The key always comes along, to
/// name the document in a message.
fn project<'a>(paths: impl Iterator<Item = &'a str>) -> Document {
    let all: HashSet<&str> = paths.collect();
    let within = |p: &str| p.match_indices('.').any(|(i, _)| all.contains(&p[..i]));
    let mut out: Document = all.iter().filter(|p| !within(p)).map(|p| (p.to_string(), Bson::Int32(1))).collect();
    if !out.keys().any(|k| k.starts_with("_id.")) {
        out.insert("_id", 1);
    }
    out
}

/// The value at the end of a path, if there is one.
fn at<'a>(d: &'a RawDocument, path: &str) -> Got<Option<RawBsonRef<'a>>> {
    let mut now = d;
    let mut parts = path.split('.').peekable();
    while let Some(p) = parts.next() {
        match now.get(p)? {
            None | Some(RawBsonRef::Null | RawBsonRef::Undefined) => return Ok(None),
            v if parts.peek().is_none() => return Ok(v),
            Some(RawBsonRef::Document(d)) => now = d,
            v @ Some(RawBsonRef::Array(_)) => return Ok(v),
            _ => return Ok(None),
        }
    }
    Ok(None)
}

fn uuid(b: &[u8]) -> String {
    let hex: String = b.iter().map(|b| format!("{b:02x}")).collect();
    [&hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..]].join("-")
}

/// A value as JSON. Types that JSON lacks become texts, or say what they are if `tagged`.
fn plain(v: RawBsonRef, tagged: bool, out: &mut String) -> Got<()> {
    let text = |s: &str| Value::from(s).to_string();
    let tag = |name: &str, s: String| if tagged { format!("{{\"${name}\":{}}}", text(&s)) } else { text(&s) };
    let end = match v {
        RawBsonRef::Null | RawBsonRef::Undefined => "null".into(),
        RawBsonRef::Boolean(b) => b.to_string(),
        RawBsonRef::Int32(i) => i.to_string(),
        RawBsonRef::Int64(i) => i.to_string(),
        RawBsonRef::Double(x) if x.is_finite() => format!("{x:?}"),
        RawBsonRef::Double(x) => text(&x.to_string()),
        RawBsonRef::Decimal128(d) => {
            let s = d.to_string();
            if s.ends_with(|c: char| c.is_ascii_digit()) { s } else { text(&s) }
        }
        RawBsonRef::String(s) | RawBsonRef::Symbol(s) | RawBsonRef::JavaScriptCode(s) => text(s),
        RawBsonRef::ObjectId(o) => tag("oid", o.to_hex()),
        RawBsonRef::DateTime(t) => tag("date", t.try_to_rfc3339_string().unwrap_or(t.timestamp_millis().to_string())),
        RawBsonRef::Binary(b) if b.subtype == BinarySubtype::Uuid && b.bytes.len() == 16 => tag("uuid", uuid(b.bytes)),
        RawBsonRef::Binary(b) => tag("binary", b.bytes.iter().map(|b| format!("{b:02x}")).collect()),
        RawBsonRef::Document(d) => {
            out.push('{');
            for (i, x) in d.iter().enumerate() {
                let (n, v) = x?;
                let _ = write!(out, "{}{}:", if i > 0 { "," } else { "" }, text(n.as_ref()));
                plain(v, false, out)?;
            }
            "}".into()
        }
        RawBsonRef::Array(a) => {
            out.push('[');
            for (i, v) in a.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                plain(v?, false, out)?;
            }
            "]".into()
        }
        // A moment in whole seconds, and a number to tell those of one second apart.
        RawBsonRef::Timestamp(t) => {
            let at = bson::DateTime::from_millis(t.time as i64 * 1000);
            tag("timestamp", at.try_to_rfc3339_string().unwrap_or_default())
        }
        v => tag("other", format!("{v:?}")),
    };
    *out += &end;
    Ok(())
}

fn shown(v: RawBsonRef) -> String {
    let mut s = String::new();
    if plain(v, false, &mut s).is_err() {
        return "a damaged value".into();
    }
    match s.char_indices().nth(60) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s,
    }
}

/// How a message names a document.
fn id(d: &RawDocument) -> String {
    match d.get("_id") {
        Ok(Some(v)) => format!("with _id {}", shown(v)),
        _ => "without an _id".into(),
    }
}

/// What is wrong with a value that a column can't hold.
fn misfit(k: &Kind) -> &'static str {
    match k {
        Kind::Int => "a value that isn't a whole number that fits in 64 bits",
        Kind::Bool => "a value that isn't true or false",
        Kind::Decimal(..) => "a value that isn't a number",
        Kind::Date => "a value that isn't a day, or that has a time of day too",
        Kind::Instant => "a value that isn't a moment",
        _ => "a value that isn't text of the kind that the first documents have",
    }
}

fn cell(c: &Column, v: Option<RawBsonRef>) -> std::result::Result<Cell, String> {
    const DAY: i64 = 86_400_000;
    let Some(v) = v else { return Ok(Cell::Null) };
    let odd = || Err(format!("{} isn't what this column holds: {}", shown(v), misfit(&c.kind)));
    let text = match v {
        RawBsonRef::String(s) | RawBsonRef::Symbol(s) => Some(s),
        _ => None,
    };
    let int = |i: Option<i64>| i.map_or_else(odd, |i| Ok(Cell::Int(i)));
    match (&c.kind, v) {
        (Kind::Printed, _) => {
            let mut s = String::new();
            plain(v, false, &mut s).map_err(|_| "a damaged value".to_string())?;
            Ok(Cell::Text(s))
        }
        (Kind::Int | Kind::Decimal(..), RawBsonRef::Int32(i)) => Ok(Cell::Int(i.into())),
        (Kind::Int | Kind::Decimal(..), RawBsonRef::Int64(i)) => Ok(Cell::Int(i)),
        (Kind::Int, RawBsonRef::Double(x)) if x.fract() == 0.0 && x.abs() < 1e15 => Ok(Cell::Int(x as i64)),
        (Kind::Decimal(..), RawBsonRef::Double(x)) => Ok(Cell::Real(x)),
        (Kind::Int, RawBsonRef::Decimal128(d)) => int(tidy(&d.to_string()).parse().ok()),
        // One way to write each number, so that all of them have the digits that were counted.
        (Kind::Decimal(..), RawBsonRef::Decimal128(d)) => Ok(Cell::Text(tidy(&d.to_string()))),
        (Kind::Bool, RawBsonRef::Boolean(b)) => Ok(Cell::Int(b.into())),
        (Kind::Date, RawBsonRef::DateTime(t)) => {
            let t = t.timestamp_millis();
            int((t.rem_euclid(DAY) == 0).then_some(t.div_euclid(DAY)))
        }
        (Kind::Date, _) => int(text.and_then(day).map(i64::from)),
        (Kind::Instant, RawBsonRef::DateTime(t)) => int(t.timestamp_millis().checked_mul(1000)),
        (Kind::Instant, _) => int(text.and_then(moment)),
        (Kind::Text, RawBsonRef::ObjectId(o)) => Ok(Cell::Text(o.to_hex())),
        (Kind::Text, RawBsonRef::Binary(b)) if b.subtype == BinarySubtype::Uuid && b.bytes.len() == 16 => {
            Ok(Cell::Text(uuid(b.bytes)))
        }
        (Kind::Text, _) => text.map_or_else(odd, |s| Ok(Cell::Text(s.into()))),
        _ => odd(),
    }
}

/// A column of any numbers.
fn number(path: &str) -> Column {
    let (field, kind) = (path.to_string(), Kind::Decimal(38, 0));
    Column { field, sql: path.into(), kind, comparable: false, wide: false, stored: Stored::Number }
}

fn stored(v: RawBsonRef) -> Stored {
    match v {
        RawBsonRef::Int32(_) | RawBsonRef::Int64(_) | RawBsonRef::Double(_) | RawBsonRef::Decimal128(_) => {
            Stored::Number
        }
        RawBsonRef::String(_) | RawBsonRef::Symbol(_) => Stored::Text,
        RawBsonRef::ObjectId(_) => Stored::ObjectId,
        RawBsonRef::Binary(b) if b.subtype == BinarySubtype::Uuid => Stored::Uuid,
        RawBsonRef::Boolean(_) => Stored::Bool,
        RawBsonRef::DateTime(_) => Stored::Moment,
        _ => Stored::Any,
    }
}

fn field(path: &str) -> Value {
    json!(format!("${path}"))
}
/// Whether a document has nothing at a path, for MongoDB to work out.
fn missing(path: &str) -> Value {
    json!({ "$in": [{ "$type": field(path) }, ["missing", "null", "undefined"]] })
}
/// Whether it has something there that a column can't hold.
fn odd(c: &Column) -> Value {
    let p = field(&c.sql);
    let types: &[&str] = match c.stored {
        Stored::Number => &["int", "long", "double", "decimal"],
        Stored::Text => &["string", "symbol"],
        Stored::ObjectId => &["objectId"],
        Stored::Uuid => &["binData"],
        Stored::Bool => &["bool"],
        Stored::Moment => &["date"],
        Stored::Any | Stored::Column => return json!(false),
    };
    // Compared with something that isn't a number, these would be errors.
    let wrong = match (&c.stored, &c.kind) {
        (Stored::Number, Kind::Int) => json!({ "$cond": [
            { "$in": [{ "$type": p }, ["double", "decimal"]] },
            { "$not": [{ "$and": [
                { "$gt": [p, -1e15] }, { "$lt": [p, 1e15] }, { "$eq": [p, { "$trunc": p }] }
            ] }] },
            false
        ] }),
        (Stored::Moment, Kind::Date) => json!({ "$ne": [{ "$mod": [{ "$toLong": p }, 86_400_000] }, 0] }),
        _ => json!(false),
    };
    json!({ "$cond": [
        { "$in": [{ "$type": p }, types] },
        wrong,
        { "$not": [missing(&c.sql)] }
    ] })
}
/// Types that always fit, if there's no more to say about them than their type.
fn usual(c: &Column) -> Vec<&'static str> {
    match (&c.stored, &c.kind) {
        (Stored::Number, Kind::Int) => vec!["int", "long"],
        (Stored::Number, _) => vec!["int", "long", "double", "decimal"],
        (Stored::Text, _) => vec!["string"],
        (Stored::ObjectId, _) => vec!["objectId"],
        (Stored::Uuid, _) => vec!["binData"],
        (Stored::Bool, _) => vec!["bool"],
        (Stored::Moment, Kind::Instant) => vec!["date"],
        _ => vec![],
    }
}
/// Whether a field has one of these texts, exactly. A collection can take `paid` for `Paid` when it compares them, but
/// not when it looks for bytes.
fn one_of(path: &str, cases: &[String], folds: bool) -> Value {
    if !folds {
        return json!({ "$in": [field(path), cases] });
    }
    let x = json!({ "$cond": [{ "$eq": [{ "$type": field(path) }, "string"] }, field(path), ""] });
    let is = |c: &String| {
        json!({ "$and": [
            { "$eq": [{ "$strLenBytes": x }, c.len()] },
            { "$eq": [{ "$indexOfBytes": [x, c] }, 0] }
        ] })
    };
    json!({ "$or": cases.iter().map(is).collect::<Vec<_>>() })
}
fn count(test: Value) -> Value {
    json!({ "$sum": { "$cond": [test, 1, 0] } })
}

impl Remote {
    async fn mongo(&self, from: &str, ask: Ask, each: impl FnMut(&RawDocument) -> Got<()> + Send) -> Result<()> {
        let mut link = self.link.lock().await;
        let super::link::Link::Mongo(m) = &mut *link else { unreachable!("only for MongoDB") };
        m.read(from, ask, each).await.map_err(|e| match e {
            Trouble::Database(e) => Error::Data(self.failed(&e)),
            Trouble::Ours(e) => e.into(),
        })
    }

    async fn collection(&self, name: &str) -> Result<Option<(Option<usize>, Promises)>> {
        use futures::TryStreamExt;
        let link = self.link.lock().await;
        let super::link::Link::Mongo(m) = &*link else { unreachable!("only for MongoDB") };
        let fail = |e: Fault| Error::Data(self.failed(&fault(e)));
        let found: Vec<_> = async { m.db.list_collections().filter(doc! { "name": name }).await?.try_collect().await }
            .await
            .map_err(fail)?;
        let Some(c) = found.first() else { return Ok(None) };
        let mut p = Promises { id: name.into(), enforced: true, ..Promises::default() };
        p.folds = c.options.collation.is_some();
        if matches!(c.collection_type, CollectionType::Collection) {
            let c = m.db.collection::<Document>(name);
            p.rows = c.estimated_document_count().await.ok().map(|n| n as usize);
            p.present.insert("_id".into());
            p.unique.push(["_id".to_string()].into());
        }
        Ok(Some((p.rows, p)))
    }

    pub async fn mongo_tables(&self) -> Result<Vec<String>> {
        use futures::TryStreamExt;
        let link = self.link.lock().await;
        let super::link::Link::Mongo(m) = &*link else { unreachable!("only for MongoDB") };
        let all: std::result::Result<Vec<_>, Fault> =
            async { m.db.list_collections().await?.try_collect().await }.await;
        let all = all.map_err(|e| Error::Data(self.failed(&fault(e))))?;
        let view = |t: &CollectionType| matches!(t, CollectionType::View);
        let mut all: Vec<_> = all.into_iter().map(|c| (view(&c.collection_type), c.name)).collect();
        all.retain(|c| !c.1.starts_with("system."));
        all.sort();
        Ok(all.into_iter().map(|c| c.1).collect())
    }

    /// A plan that reads a table's fields.
    pub async fn mongo_table(self: &Arc<Self>, t: &Table) -> Result<Option<(LogicalPlan, Promises)>> {
        let name = t.from.as_deref().unwrap_or(&t.name);
        let Some((_, mut p)) = self.collection(name).await? else { return Ok(None) };
        let fields: Vec<_> = t.fields.iter().filter(|f| f.1 != Ty::Auto).collect();
        let paths: Vec<&str> = fields.iter().map(|f| t.column(&f.0)).collect();
        let mut first: Vec<Option<(Stored, String)>> = vec![None; fields.len()];
        let mut places = vec![0; fields.len()];
        let mut look = |d: &RawDocument| {
            for ((f, p), n) in first.iter_mut().zip(&paths).zip(&mut places) {
                let v = at(d, p)?;
                if f.is_none() {
                    *f = v.map(|v| (stored(v), shown(v)));
                }
                if let Ok(Some((_, s))) = cell(&number(p), v).and_then(|c| super::remote::decimal(&c)) {
                    *n = s.max(*n);
                }
            }
            Ok(())
        };
        let projection = || project(paths.iter().copied());
        let some = Ask::Find { filter: Document::new(), projection: projection(), limit: Some(100) };
        self.mongo(name, some, &mut look).await?;
        for (i, path) in paths.iter().enumerate() {
            let free = matches!(super::plain(&fields[i].1).0, Ty::Json | Ty::Vector);
            if first[i].is_none() && !free {
                let filter = document(json!({ *path: { "$ne": null } }));
                let one = Ask::Find { filter, projection: projection(), limit: Some(1) };
                let mut look = |d: &RawDocument| {
                    first[i] = at(d, path)?.map(|v| (stored(v), shown(v)));
                    Ok(())
                };
                self.mongo(name, one, &mut look).await?;
            }
        }
        let is = |i: &usize| {
            *super::plain(&fields[*i].1).0 == Ty::Decimal && matches!(&first[*i], Some((Stored::Number, _)))
        };
        let decimals: Vec<usize> = (0..fields.len()).filter(is).collect();
        let mut digits =
            self.digits(name, &decimals.iter().map(|i| (paths[*i], places[*i])).collect::<Vec<_>>()).await?.into_iter();
        for (((n, ty), path), first) in fields.iter().zip(&paths).zip(first) {
            use Stored::{Any, Bool, Moment, Number, ObjectId, Text, Uuid};
            let want = super::plain(ty).0;
            let (stored, one) = first.unwrap_or((Any, String::new()));
            let none = one.is_empty();
            let texts = matches!(stored, Text | ObjectId | Uuid);
            let kind = match (want, stored) {
                (Ty::Json | Ty::Vector, _) => Some(Kind::Printed),
                (Ty::Int | Ty::Duration, Number) => Some(Kind::Int),
                (Ty::Bool, Bool) => Some(Kind::Bool),
                (Ty::Decimal, Number) => Some(Kind::Decimal(0, 0)),
                (Ty::Date, Moment | Text) => Some(Kind::Date),
                (Ty::Instant, Moment | Text) => Some(Kind::Instant),
                (Ty::Id(_) | Ty::Loose(_), Number) => Some(Kind::Int),
                (Ty::Text | Ty::Enum(_) | Ty::Id(_) | Ty::Loose(_), _) if texts || none => Some(Kind::Text),
                (Ty::Int | Ty::Duration, Any) if none => Some(Kind::Int),
                (Ty::Bool, Any) if none => Some(Kind::Bool),
                (Ty::Decimal, Any) if none => Some(Kind::Decimal(1, 0)),
                (Ty::Date, Any) if none => Some(Kind::Date),
                (Ty::Instant, Any) if none => Some(Kind::Instant),
                _ => None,
            };
            let Some(mut kind) = kind else {
                return Err(Error::Data(format!("`{}.{n}` holds {one}, which can't be read as `{want}`", t.name)));
            };
            if kind == Kind::Decimal(0, 0) {
                kind = match digits.next().flatten() {
                    Some(k) => k,
                    None => self.all_digits(&t.name, n, name, path).await?,
                };
            }
            let free = matches!(want, Ty::Json | Ty::Vector);
            let stored = if free { Any } else { stored };
            // Texts that hold dates are written in many ways, so they can't be compared as they are.
            let comparable = !matches!(stored, Any) && !(stored == Text && matches!(kind, Kind::Date | Kind::Instant));
            p.columns.push(Column { field: n.clone(), sql: path.to_string(), kind, comparable, wide: false, stored });
            if *want == Ty::Json {
                p.sure.insert(n.clone());
            }
        }
        // From here on, columns go by the names of their fields.
        let key = p.columns.iter().find(|c| c.sql == "_id").map(|c| c.field.clone()).filter(|_| !p.unique.is_empty());
        p.present = key.clone().into_iter().collect();
        p.unique = key.map(|k| [k].into()).into_iter().collect();
        Ok(Some((scan::table(self.clone(), &t.name, name.into(), p.columns.clone(), &p)?, p)))
    }

    /// The digits that columns of numbers need, if the first documents have the most after the point. MongoDB finds that
    /// out by itself, which is a lot faster than sending the numbers.
    async fn digits(&self, from: &str, columns: &[(&str, u8)]) -> Result<Vec<Option<Kind>>> {
        if columns.is_empty() {
            return Ok(vec![]);
        }
        let mut group = serde_json::Map::from_iter([("_id".to_string(), Value::Null)]);
        for (i, (path, places)) in columns.iter().enumerate() {
            let (p, n) = (field(path), json!({ "$toDecimal": field(path) }));
            let is = |then: Value, otherwise: Value| json!({ "$cond": [{ "$in": [{ "$type": p }, ["int", "long", "double", "decimal"]] }, then, otherwise] });
            let fits = json!({ "$and": [
                { "$gt": [p, -1e30] }, { "$lt": [p, 1e30] }, { "$eq": [n, { "$round": [n, places] }] }
            ] });
            group.insert(format!("n{i}"), count(is(json!({ "$not": [fits] }), json!(false))));
            group.insert(format!("w{i}"), json!({ "$max": is(json!({ "$abs": { "$trunc": n } }), json!(0)) }));
        }
        let mut out = vec![None; columns.len()];
        self.mongo(from, Ask::Aggregate(vec![document(json!({ "$group": group }))]), |d| {
            for (i, (kind, (_, places))) in out.iter_mut().zip(columns).enumerate() {
                let more = !matches!(d.get(format!("n{i}"))?, Some(RawBsonRef::Int32(0)));
                let whole = match d.get(format!("w{i}"))? {
                    Some(RawBsonRef::Decimal128(d)) => tidy(&d.to_string()).len(),
                    _ => 1,
                };
                if !more && whole + *places as usize <= 38 {
                    *kind = Some(Kind::Decimal((whole + *places as usize) as u8, *places as i8));
                }
            }
            Ok(())
        })
        .await?;
        Ok(out)
    }

    /// The digits that a column of numbers needs, from every number in it.
    async fn all_digits(&self, table: &str, field: &str, from: &str, path: &str) -> Result<Kind> {
        let steps = vec![
            document(json!({ "$match": { path: { "$type": "number" } } })),
            document(json!({ "$group": { "_id": format!("${path}") } })),
        ];
        let c = number("_id");
        let (mut whole, mut frac, mut wrong) = (1, 0, None);
        self.mongo(from, Ask::Aggregate(steps), |d| {
            match cell(&c, at(d, "_id")?).and_then(|c| super::remote::decimal(&c)) {
                Ok(Some((n, s))) => {
                    let digits = n.unsigned_abs().checked_ilog10().map_or(1, |d| d as usize + 1);
                    whole = whole.max(digits.saturating_sub(s as usize));
                    frac = frac.max(s as usize);
                }
                Ok(None) => {}
                Err(m) => wrong = Some(m),
            }
            Ok(())
        })
        .await?;
        match wrong {
            Some(m) => Err(Error::Data(format!("`{table}.{field}`: {m}"))),
            None if whole + frac > 38 => Err(Error::Data(format!("`{table}.{field}` needs more than 38 digits"))),
            None => Ok(Kind::Decimal((whole + frac) as u8, frac as i8)),
        }
    }

    /// Whether all documents fit a table. `tests` has the fields that are required, and those with a list of cases.
    pub async fn mongo_fit(&self, t: &Table, p: &Promises, tests: &[(&str, Option<&[String]>)]) -> Result<()> {
        let of = |n: &str| p.columns.iter().find(|c| c.field == n).expect("a stored field");
        let mut all: Vec<(&Column, Value, String)> =
            p.columns.iter().map(|c| (c, odd(c), misfit(&c.kind).into())).filter(|x| x.1 != json!(false)).collect();
        for (n, cases) in tests {
            let c = of(n);
            all.push(match cases {
                None => (c, missing(&c.sql), "nothing in a required field".into()),
                Some(cases) => {
                    let known = one_of(&c.sql, cases, p.folds);
                    let test = json!({ "$and": [{ "$not": [missing(&c.sql)] }, { "$not": [known] }] });
                    (c, test, "a value that isn't one of its enum's cases".into())
                }
            });
        }
        if all.is_empty() {
            return Ok(());
        }
        let from = t.from.as_deref().unwrap_or(&t.name);
        // Mostly all is well, and one look at each type tells. Only if not, each test is counted by itself.
        let fine = p.columns.iter().filter_map(|c| {
            let of: Vec<&Value> = all.iter().filter(|x| x.0.field == c.field).map(|x| &x.1).collect();
            let required = tests.iter().any(|x| x.0 == c.field && x.1.is_none());
            let known = tests.iter().filter(|x| x.0 == c.field).find_map(|x| x.1);
            let mut types = usual(c);
            if !required {
                types.extend(["missing", "null"]);
            }
            let quick = match known {
                Some(cases) => one_of(&c.sql, cases, p.folds),
                None => json!({ "$in": [{ "$type": field(&c.sql) }, types] }),
            };
            (!of.is_empty()).then(|| json!({ "$or": [quick, { "$not": [{ "$or": of }] }] }))
        });
        let some = json!({ "$not": [{ "$and": fine.collect::<Vec<_>>() }] });
        if self.tally(from, [some].into_iter()).await? == [0] {
            return Ok(());
        }
        let counts = self.tally(from, all.iter().map(|x| x.1.clone())).await?;
        let Some((n, (c, test, what))) = counts.iter().zip(&all).find(|x| *x.0 > 0) else { return Ok(()) };
        let mut one = String::new();
        let first = Ask::Find {
            filter: document(json!({ "$expr": test })),
            projection: project([c.sql.as_str()].into_iter()),
            limit: Some(1),
        };
        self.mongo(from, first, |d| {
            let v = at(d, &c.sql)?.map_or(String::new(), |v| format!("{} ", shown(v)));
            one = format!(", such as {v}in the document {}", id(d));
            Ok(())
        })
        .await?;
        let rows = if *n == 1 { "1 row has".into() } else { format!("{n} rows have") };
        Err(Error::Data(format!("`{}.{}`: {rows} {what}{one}", t.name, c.field)))
    }

    /// How many documents pass each test.
    async fn tally(&self, from: &str, tests: impl Iterator<Item = Value>) -> Result<Vec<i64>> {
        let mut group = serde_json::Map::from_iter([("_id".to_string(), Value::Null)]);
        group.extend(tests.enumerate().map(|(i, t)| (format!("n{i}"), count(t))));
        let mut out = vec![0; group.len() - 1];
        let steps = vec![document(json!({ "$group": group }))];
        self.mongo(from, Ask::Aggregate(steps), |d| {
            for (i, n) in out.iter_mut().enumerate() {
                *n = match d.get(format!("n{i}"))? {
                    Some(RawBsonRef::Int32(i)) => i.into(),
                    Some(RawBsonRef::Int64(i)) => i,
                    _ => 0,
                };
            }
            Ok(())
        })
        .await?;
        Ok(out)
    }

    /// Hands over the fields of some documents as JSON, and says how many documents there are if those aren't all.
    pub async fn mongo_sample(
        &self,
        from: &str,
        most: usize,
        mut each: impl FnMut(Vec<(String, String, bool)>) + Send,
    ) -> Result<Option<usize>> {
        let rows = self.collection(from).await?.and_then(|c| c.0);
        let part = rows.filter(|n| *n > most);
        let steps = match part {
            Some(_) => json!({ "$sample": { "size": most } }),
            None => json!({ "$limit": most }),
        };
        self.mongo(from, Ask::Aggregate(vec![document(steps)]), |d| {
            let mut out = vec![];
            for x in d.iter() {
                let (n, v) = x?;
                let mut s = String::new();
                plain(v, true, &mut s)?;
                // Whether it's a fraction whose digits say more than anyone meant.
                let rounded = matches!(v, RawBsonRef::Double(x) if super::remote::decimal(&Cell::Real(x)).is_err());
                out.push((n.to_string(), s, rounded));
            }
            each(out);
            Ok(())
        })
        .await?;
        Ok(part)
    }

    /// How many documents don't have each of these fields, and how many have something else there.
    pub async fn mongo_strays(&self, from: &str, fields: &[(String, Ty, Stored)]) -> Result<Vec<(i64, i64)>> {
        let columns = fields.iter().map(|(path, ty, stored)| Column {
            field: String::new(),
            sql: path.clone(),
            kind: match ty {
                Ty::Int => Kind::Int,
                Ty::Date => Kind::Date,
                _ => Kind::Text,
            },
            comparable: false,
            wide: false,
            stored: *stored,
        });
        let tests: Vec<Value> = columns.flat_map(|c| [missing(&c.sql), odd(&c)]).collect();
        let n = self.tally(from, tests.into_iter()).await?;
        Ok(n.chunks(2).map(|x| (x[0], x[1])).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::RawDocumentBuf;

    #[test]
    fn paths_that_overlap_are_sent_once() {
        let of = |all: &[&str]| {
            let mut keys: Vec<_> = project(all.iter().copied()).keys().cloned().collect();
            keys.sort();
            keys.join(" ")
        };
        assert_eq!(of(&["a.b", "a.b.c", "ab", "a.c"]), "_id a.b a.c ab");
        assert_eq!(of(&["_id.x", "a"]), "_id.x a");
        assert_eq!(of(&["_id.x", "_id"]), "_id");
        assert_eq!(of(&[]), "_id");
    }

    #[test]
    fn values_are_exact_or_refused() {
        let d = doc! { "whole": 5.0, "part": 5.5, "far": 1e300, "tenth": 0.1, "nan": f64::NAN, "list": [1],
        "dec": "1.500".parse::<bson::Decimal128>().unwrap(), "in": { "x": { "y": 7_i64 }, "s": "a\"b" },
        "at": bson::DateTime::from_millis(-1), "day": bson::DateTime::from_millis(86_400_000), "no": null };
        let d = RawDocumentBuf::try_from(&d).unwrap();
        let read = |path: &str, kind: Kind| {
            let c = Column { kind, ..number(path) };
            let v = at(&d, path).ok().unwrap();
            cell(&c, v).map(|c| format!("{c:?}")).map_err(|m| m.split(" isn't").next().unwrap().to_string())
        };
        let (dec, ok, no) = (Kind::Decimal(38, 0), |s: &str| Ok(s.to_string()), |s: &str| Err(s.to_string()));
        assert_eq!(read("whole", Kind::Int), ok("Int(5)"));
        assert_eq!(read("part", Kind::Int), no("5.5"));
        assert_eq!(read("far", Kind::Int), no("1e300"));
        assert_eq!(read("nan", Kind::Int), no("\"NaN\""));
        assert_eq!(read("dec", Kind::Int), no("1.500"));
        assert_eq!(read("dec", dec.clone()), ok("Text(\"1.5\")"));
        assert_eq!(read("tenth", dec), ok("Real(0.1)"));
        assert_eq!(read("in.x.y", Kind::Int), ok("Int(7)"));
        assert_eq!(read("in.x.z", Kind::Int), ok("Null"));
        assert_eq!(read("whole.x", Kind::Int), ok("Null"));
        assert_eq!(read("no", Kind::Text), ok("Null"));
        assert_eq!(read("list.x", Kind::Text), no("[1]"));
        assert_eq!(read("at", Kind::Instant), ok("Int(-1000)"));
        assert_eq!(read("at", Kind::Date), no("\"1969-12-31T23:59:59.999Z\""));
        assert_eq!(read("day", Kind::Date), ok("Int(1)"));
        assert_eq!(read("in", Kind::Printed), ok(r#"Text("{\"x\":{\"y\":7},\"s\":\"a\\\"b\"}")"#));
    }
}
