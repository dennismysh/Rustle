//! Opening files as tables: finding them, giving columns their Rustle types, and checking the data.
mod csv_file;
mod draft;
mod folder;
pub mod passed;
pub use draft::draft;
pub mod json_file;
#[cfg_attr(target_family = "wasm", path = "no_link.rs")]
mod link;
#[cfg_attr(target_family = "wasm", path = "no_mongo.rs")]
mod mongo;
pub mod remote;
pub mod scan;
#[cfg(not(target_family = "wasm"))]
pub use link::{EachPiece, Inside, Piece, Told};

use crate::check::{Schema, Table, Ty};
use crate::error::{Error, Result};
use crate::exec::{Budget, Engine, json, reading, vector};
use crate::plan::Source;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema as ArrowSchema, TimeUnit};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::functions::expr_fn as sf;
use datafusion::functions_aggregate::expr_fn as af;
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::*;
use datafusion::prelude::CsvReadOptions;
#[cfg(not(target_family = "wasm"))]
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use remote::{Product, Promises, Remote};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Where tables can be.
enum Place {
    /// The files that the engine has in memory.
    Given,
    Folder(PathBuf),
    Database(Arc<Remote>),
}

/// A table as it's stored, before its columns get their Rustle types.
#[derive(Clone)]
struct Raw {
    plan: LogicalPlan,
    /// Whether everything is text, as in a CSV.
    text: bool,
    /// Whether it's a file of JSON, which has read its values as their types already.
    json: bool,
    remote: Option<(Arc<Remote>, Arc<Promises>)>,
    /// The file as it was before anything was read of it, if its checks can be remembered.
    file: Option<(PathBuf, String)>,
}

/// Rows given for a table instead of stored ones.
pub struct Sample {
    pub rows: RecordBatch,
    /// Fields that some rows leave out though they need them.
    pub absent: Vec<String>,
}

/// A file that is being opened on another thread, which stops if nobody waits for it any more.
type Opening = SpawnedTask<Result<LogicalPlan>>;

pub struct Store {
    places: Vec<PathBuf>,
    /// The database that Rustle runs in, if it does.
    pub inside: Option<Arc<Remote>>,
    budget: Arc<Budget>,
    /// The same, once they're needed. Databases stay connected until the query is done.
    ready: Vec<Place>,
    raw: HashMap<String, Raw>,
    /// Files that are being opened already.
    ahead: HashMap<PathBuf, Opening>,
    /// Types of ID columns, by table.
    ids: HashMap<String, DataType>,
    /// Every table, if they are given.
    pub samples: Option<Arc<HashMap<String, Sample>>>,
    /// The folder that remembers which files passed their checks, if any does.
    pub remember: Option<PathBuf>,
    /// The files that were opened.
    pub seen: Seen,
}

/// Files as they were before anything was read of them. A query reads a file several times, so one that changes
/// meanwhile could give an answer that is true of neither version.
pub type Seen = Arc<Mutex<HashMap<PathBuf, String>>>;

/// Keeps how a file is now, unless it has been seen before.
fn see(seen: &Seen, p: &Path) {
    let mut seen = seen.lock().unwrap_or_else(|e| e.into_inner());
    if !seen.contains_key(p)
        && let Some(now) = passed::stamp(p)
    {
        seen.insert(p.into(), now);
    }
}

/// A file that isn't any more what it was.
pub fn changed(seen: &Seen) -> Option<PathBuf> {
    let seen = seen.lock().unwrap_or_else(|e| e.into_inner());
    seen.iter().find(|(p, was)| passed::stamp(p).as_ref() != Some(*was)).map(|x| x.0.clone())
}

/// What a table's file can end in.
#[cfg(not(target_family = "wasm"))]
pub const ENDINGS: &[&str] = &["parquet", "csv", "json", "jsonl", "ndjson"];
#[cfg(target_family = "wasm")]
pub const ENDINGS: &[&str] = &["csv", "json", "jsonl", "ndjson"];

fn col(n: &str) -> Expr {
    Expr::Column(datafusion::common::Column::from_name(n))
}
fn plain(t: &Ty) -> (&Ty, bool) {
    if let Ty::Option(t) = t { (t, true) } else { (t, false) }
}
fn number(b: &[RecordBatch], c: usize) -> i64 {
    let a = b[0].column(c).as_primitive::<Int64Type>();
    if a.is_null(0) { 0 } else { a.value(0) }
}
fn count_if(e: Expr) -> Result<Expr> {
    Ok(af::sum(when(e, lit(1i64)).otherwise(lit(0i64))?))
}

/// Text that is a whole number written the usual way, so `7` but not `007`.
fn is_int(e: &Expr) -> Expr {
    let again = cast(try_cast(e.clone(), DataType::Int64), DataType::Utf8);
    binary_expr(again, Operator::IsNotDistinctFrom, e.clone())
}

impl Store {
    pub fn new(places: Vec<PathBuf>, budget: Arc<Budget>) -> Store {
        Store {
            places,
            inside: None,
            budget,
            ready: vec![],
            raw: HashMap::new(),
            ahead: HashMap::new(),
            ids: HashMap::new(),
            samples: None,
            remember: None,
            seen: Seen::default(),
        }
    }

    pub fn find(dir: &Path, t: &Table) -> Option<PathBuf> {
        if let Some(f) = &t.from {
            return Some(dir.join(f)).filter(|p| p.exists());
        }
        ENDINGS.iter().map(|x| dir.join(format!("{}.{x}", t.name))).chain([dir.join(&t.name)]).find(|p| p.exists())
    }

    /// The same table as a CSV and as Parquet can hold different rows, so neither is picked.
    fn twice(dir: &Path, t: &Table) -> Result<()> {
        let files = ENDINGS.iter().map(|x| dir.join(format!("{}.{x}", t.name))).filter(|p| p.exists());
        let folder = Some(dir.join(&t.name)).filter(|p| folder::is(p, "parquet"));
        let all: Vec<_> = files.chain(folder).collect();
        match &all[..] {
            [a, b, ..] if t.from.is_none() => Err(Error::Data(format!(
                "table `{}` is in two places: {} and {}; remove one, or say `table {} from \"FILE\"`",
                t.name,
                a.display(),
                b.display(),
                t.name
            ))),
            _ => Ok(()),
        }
    }

    /// The places, for a message.
    fn shown(&self, e: &Engine) -> Vec<String> {
        let given = e.given().map(|_| "the files given".to_string());
        given.into_iter().chain(self.places.iter().map(|p| remote::place(p))).collect()
    }

    async fn connect(&mut self, e: &Engine) -> Result<()> {
        if e.given().is_some() && self.ready.is_empty() {
            self.ready.push(Place::Given);
        }
        let given = e.given().iter().len() + self.inside.iter().len();
        if self.ready.len() < given {
            self.ready.extend(self.inside.iter().map(|r| Place::Database(r.clone())));
        }
        while let Some(p) = self.places.get(self.ready.len() - given) {
            remote::known(p)?;
            self.ready.push(match p.to_str().filter(|p| remote::is_database(p)) {
                Some(p) => Place::Database(Remote::connect(p, &self.budget).await?.into()),
                None => Place::Folder(p.clone()),
            });
        }
        Ok(())
    }

    /// The table as it is, if there is one.
    async fn raw(&mut self, e: &Engine, t: &Table) -> Result<Option<Raw>> {
        if let Some(r) = self.raw.get(&t.name) {
            return Ok(Some(r.clone()));
        }
        if let Some(s) = self.samples.as_ref().and_then(|s| s.get(&t.name)) {
            let rows = MemTable::try_new(s.rows.schema(), vec![vec![s.rows.clone()]])?;
            let plan = LogicalPlanBuilder::scan(&t.name, provider_as_source(Arc::new(rows)), None)?.build()?;
            let raw = Raw { plan, text: false, json: false, remote: None, file: None };
            self.raw.insert(t.name.clone(), raw.clone());
            return Ok(Some(raw));
        }
        self.connect(e).await?;
        let mut found: Option<(Raw, String)> = None;
        for p in &self.ready {
            let (raw, place) = match p {
                Place::Given => {
                    let files = e.given().unwrap();
                    let names = match &t.from {
                        Some(f) => vec![f.clone()],
                        None => ENDINGS.iter().map(|x| format!("{}.{x}", t.name)).collect(),
                    };
                    match names.iter().find_map(|n| files.find(n)) {
                        Some(p) => (Self::file(e, t, &p, None).await?, "the files given".into()),
                        None => continue,
                    }
                }
                Place::Folder(dir) => match Self::find(dir, t) {
                    Some(p) => {
                        Self::twice(dir, t)?;
                        see(&self.seen, &p);
                        let print = self.remember.as_ref().and_then(|_| passed::print(&p));
                        (
                            Raw {
                                file: print.map(|x| (p.clone(), x)),
                                ..Self::file(e, t, &p, self.ahead.remove(&p)).await?
                            },
                            p.display().to_string(),
                        )
                    }
                    None => continue,
                },
                Place::Database(r) => match r.table(t).await? {
                    Some((plan, p)) => (
                        Raw { plan, text: false, json: false, remote: Some((r.clone(), p.into())), file: None },
                        r.place.clone(),
                    ),
                    None => continue,
                },
            };
            if let Some((_, before)) = found {
                return Err(Error::Data(format!("table `{}` is in two places: {before} and {place}", t.name)));
            }
            found = Some((raw, place));
        }
        let Some((raw, _)) = found else { return Ok(None) };
        self.raw.insert(t.name.clone(), raw.clone());
        Ok(Some(raw))
    }

    /// Starts to open Parquet files that will be needed, on other threads: call it for each table that is found, with
    /// all of them so far. Problems wait until the table is opened.
    #[cfg(not(target_family = "wasm"))]
    pub fn warm(&mut self, e: &Engine, schema: &Schema, tables: &[String]) {
        if self.samples.is_some() || tables.len() < 2 {
            return;
        }
        // It's called again for each table, so only the last one is new, but the first had to wait for a second.
        let new = if tables.len() == 2 { tables } else { &tables[tables.len() - 1..] };
        for t in new.iter().filter_map(|t| schema.table(t)) {
            for dir in self.places.iter().filter(|p| !p.to_str().is_some_and(remote::is_database)) {
                if let Some(p) = Self::find(dir, t)
                    && p.extension().is_some_and(|x| x == "parquet")
                {
                    see(&self.seen, &p);
                    let plan = SpawnedTask::spawn(parquet(e.context().clone(), p.clone()));
                    self.ahead.insert(p, plan);
                }
            }
        }
    }
    #[cfg(target_family = "wasm")]
    pub fn warm(&mut self, _: &Engine, _: &Schema, _: &[String]) {}

    #[cfg_attr(target_family = "wasm", allow(unused_variables))]
    async fn file(e: &Engine, t: &Table, p: &Path, ahead: Option<Opening>) -> Result<Raw> {
        // Files in memory go by the names they were given.
        let path = if e.given().is_some() { p.to_str().map(String::from) } else { folder::exact(p) };
        let path = path.ok_or_else(|| Error::Data("file names must be valid text".into()))?;
        if json_file::is(p) {
            return Ok(Raw {
                plan: json_file::table(e, t, p).await?,
                text: false,
                json: true,
                remote: None,
                file: None,
            });
        }
        let (plan, text) = match p.extension().and_then(|x| x.to_str()) {
            Some("csv") => {
                let breaks = csv_file::check(e, p).await?;
                let paths = if p.is_dir() { csv_file::parts(p)? } else { vec![path] };
                let first = CsvReadOptions::new().schema_infer_max_records(0);
                let found = e.context().read_csv(&paths[0], first).await?;
                let text: Vec<Field> =
                    found.schema().fields().iter().map(|f| Field::new(f.name(), DataType::Utf8, true)).collect();
                let schema = ArrowSchema::new(text);
                // Large files are read in parts that start at a line, which has to be the start of a row.
                let how = CsvReadOptions::new().schema(&schema).newlines_in_values(breaks);
                let df = e.context().read_csv(paths, how).await?;
                (df.into_unoptimized_plan(), true)
            }
            #[cfg(not(target_family = "wasm"))]
            Some("parquet") | None => {
                let plan = match ahead {
                    Some(plan) => plan.join().await.map_err(|e| Error::Engine(e.to_string()))??,
                    None => parquet(e.context().clone(), p.into()).await?,
                };
                (plan, false)
            }
            #[cfg(target_family = "wasm")]
            Some("parquet") => return Err(Error::Unsupported("reading Parquet files in a web page".into())),
            _ => {
                return Err(Error::Unsupported(format!("reading {}; use a .csv, .json or .parquet file", p.display())));
            }
        };
        let has = |n: &str| plan.schema().has_column_with_unqualified_name(n);
        let stored = || t.fields.iter().filter(|f| f.1 != Ty::Auto).map(|f| &f.0);
        if let Some(n) = stored().find(|n| !has(t.column(n))) {
            return Err(Error::Data(format!("table `{}` has no column `{}` in its file", t.name, t.column(n))));
        }
        let mut raw = Raw { plan, text, json: false, remote: None, file: None };
        // Pandas and others store a column without any values as one without a type.
        let bare = |n: &str| raw.plan.schema().field_with_unqualified_name(n).is_ok_and(|f| f.data_type().is_null());
        if !t.columns.is_empty() || stored().any(|n| bare(t.column(n))) {
            let cols = t.fields.iter().filter(|f| f.1 != Ty::Auto).map(|(n, ty)| {
                let c = col(t.column(n));
                let none = if *plain(ty).0 == Ty::Decimal { DataType::Decimal128(1, 0) } else { DataType::Utf8 };
                if bare(t.column(n)) { cast(c, none).alias(n) } else { c.alias(n) }
            });
            let cols: Vec<_> = cols.collect();
            raw.plan = LogicalPlanBuilder::from(raw.plan).project(cols)?.build()?;
        }
        Ok(raw)
    }

    /// The type of a table's key column. A reference has the type of the key it points at.
    async fn id_type(&mut self, e: &Engine, schema: &Schema, table: &str) -> Result<Option<DataType>> {
        let mut name = table.to_string();
        loop {
            if let Some(t) = self.ids.get(&name) {
                return Ok(Some(t.clone()));
            }
            let t = schema.table(&name).unwrap();
            let key = &t.key[0];
            let ty = &t.fields.iter().find(|f| f.0 == *key).unwrap().1;
            if let Ty::Id(next) | Ty::Loose(next) = ty
                && *next != name
            {
                name = next.clone();
                continue;
            }
            let Some(Raw { plan, text, .. }) = self.raw(e, t).await? else { return Ok(None) };
            let dt = match ty {
                Ty::Int | Ty::Auto => DataType::Int64,
                Ty::Text if text || !col(key).get_type(plan.schema())?.is_string() => DataType::Utf8,
                _ if text => {
                    let odd = count_if(not(is_int(&col(key))))?.alias("odd");
                    let b = e
                        .collect(LogicalPlanBuilder::from(plan).aggregate(Vec::<Expr>::new(), vec![odd])?.build()?)
                        .await?;
                    if number(&b, 0) == 0 { DataType::Int64 } else { DataType::Utf8 }
                }
                _ => native(col(key).get_type(plan.schema())?),
            };
            self.ids.insert(name, dt.clone());
            return Ok(Some(dt));
        }
    }

    /// Opens a table. Its plan has one column per stored field, named after it.
    pub async fn open(&mut self, e: &Engine, schema: &Schema, table: &str, check: bool) -> Result<Source> {
        let t = schema.table(table).unwrap();
        let Some(Raw { plan: raw, text, json, remote, file }) = self.raw(e, t).await? else {
            let places = self.shown(e).join(" or ");
            let files = self.ready.iter().any(|p| !matches!(p, Place::Database(_)));
            let name = match &t.from {
                Some(f) => f.clone(),
                None if files => ENDINGS.iter().map(|x| format!("{}.{x}", t.name)).collect::<Vec<_>>().join(" or "),
                None => t.name.clone(),
            };
            let hint = if t.asked { "; `rustle ask` makes it, from a model's answers" } else { "" };
            return Err(Error::Data(format!("no data for table `{}`: looked for {name} in {places}{hint}", t.name)));
        };
        let passed = match file {
            Some((_, print)) if check => {
                // Everything the checks below depend on.
                let mut what = format!("rows of {print} as {t:?}");
                for (_, ty) in &t.fields {
                    match plain(ty).0 {
                        Ty::Enum(n) => what += &format!(" {:?}", schema.cases(n)),
                        Ty::Id(to) | Ty::Loose(to) => what += &format!(" {:?}", self.id_type(e, schema, to).await?),
                        _ => {}
                    }
                }
                self.passed(what)
            }
            _ => None,
        };
        let check = check && !passed.as_ref().is_some_and(|p| p.1);
        let widths = if text { decimal_widths(e, t, &raw).await? } else { HashMap::new() };
        let (mut cols, mut tests, mut broken) = (vec![], vec![], vec![]);
        for (n, ty) in &t.fields {
            let (ty, opt) = plain(ty);
            if *ty == Ty::Auto {
                cols.push(cast(row_number(), DataType::Int64).alias(n));
                continue;
            }
            let mut c = col(n);
            if text {
                let empty = lit("");
                c = if *ty == Ty::Text && !opt { sf::coalesce(vec![c, empty]) } else { sf::nullif(c, empty) };
            }
            let from = col(n).get_type(raw.schema())?;
            if remote.is_none() {
                let to = match ty {
                    Ty::Id(to) | Ty::Loose(to) => self.id_type(e, schema, to).await?,
                    _ => None,
                };
                match misfit(ty, to.as_ref(), &from, &c) {
                    Fit::Sure => {}
                    Fit::Never => {
                        return Err(Error::Data(format!("`{table}.{n}` is stored as {from}, which can't be a `{ty}`")));
                    }
                    Fit::Unless(odd, what) => broken.push((odd, what.into(), n, None)),
                }
            }
            // A database gives an id as it is stored, and the key that it refers to can be in another place.
            if remote.is_some() && from.is_string() && matches!(ty, Ty::Id(_) | Ty::Loose(_)) {
                let (Ty::Id(to) | Ty::Loose(to)) = ty else { unreachable!() };
                if let Fit::Unless(odd, what) = misfit(ty, self.id_type(e, schema, to).await?.as_ref(), &from, &c) {
                    broken.push((odd, format!("{what}, as the key of `{to}` is"), n, None));
                }
            }
            let x = match ty {
                Ty::Enum(name) => {
                    let mut k = case(cast(c.clone(), DataType::Utf8));
                    for (i, x) in schema.cases(name).iter().enumerate() {
                        k.when(lit(x.as_str()), lit(i as i32));
                    }
                    let k = k.end()?;
                    tests.push((
                        c.clone().is_not_null().and(k.clone().is_null()),
                        format!("a value that isn't one of `{name}`'s cases"),
                        n,
                        Some(schema.cases(name)),
                    ));
                    k
                }
                Ty::Decimal => match (&from, widths.get(n)) {
                    (_, Some((p, s))) => {
                        let to = DataType::Decimal128(*p, *s);
                        let odd = c.clone().is_not_null().and(try_cast(c.clone(), to.clone()).is_null());
                        broken.push((odd, "a value that isn't a plain decimal like 12.50".into(), n, None));
                        cast(c.clone(), to)
                    }
                    (DataType::Decimal128(..), _) => c.clone(),
                    (DataType::Decimal32(p, s) | DataType::Decimal64(p, s), _) => {
                        cast(c.clone(), DataType::Decimal128(*p, *s))
                    }
                    (f, _) if f.is_integer() => cast(c.clone(), DataType::Decimal128(20, 0)),
                    (f, _) => {
                        return Err(Error::Data(format!(
                            "`{table}.{n}` is stored as {f}, which can't hold a Decimal exactly"
                        )));
                    }
                },
                Ty::Id(to) | Ty::Loose(to) => match self.id_type(e, schema, to).await? {
                    Some(dt) => cast(c.clone(), dt),
                    None => cast(c.clone(), native(from)),
                },
                Ty::Text => {
                    if from.is_string() {
                        c.clone()
                    } else {
                        cast(c.clone(), DataType::Utf8)
                    }
                }
                Ty::Json => {
                    if !from.is_string() {
                        return Err(Error::Data(format!("`{table}.{n}` is stored as {from}, not as JSON text")));
                    }
                    if !json && !remote.as_ref().is_some_and(|(_, p)| p.sure.contains(n)) {
                        broken.push((not(json::valid(c.clone())), "a value that isn't JSON".to_string(), n, None));
                    }
                    cast(c.clone(), DataType::Utf8)
                }
                Ty::Vector => match &from {
                    t if t.is_string() => {
                        let v = vector::read(c.clone());
                        if !remote.as_ref().is_some_and(|(_, p)| p.sure.contains(n)) {
                            let odd = c.clone().is_not_null().and(v.clone().is_null());
                            broken.push((odd, "a value that isn't a list of numbers like [0.1, 0.2]".into(), n, None));
                        }
                        v
                    }
                    DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _)
                        if f.data_type().is_numeric() =>
                    {
                        let odd = c.clone().is_not_null().and(vector::read(c.clone()).is_null());
                        broken.push((
                            odd,
                            "a list with none in it, or with something that isn't a number".into(),
                            n,
                            None,
                        ));
                        cast(c.clone(), vector::arrow())
                    }
                    t => return Err(Error::Data(format!("`{table}.{n}` is stored as {t}, not as a list of numbers"))),
                },
                Ty::Bool => cast(c.clone(), DataType::Boolean),
                // Other tools count in seconds or nanoseconds.
                Ty::Duration if matches!(from, DataType::Duration(_)) => {
                    cast(cast(c.clone(), DataType::Duration(TimeUnit::Microsecond)), DataType::Int64)
                }
                Ty::Duration if is_text(&from) => reading::duration(c.clone(), true),
                Ty::Int | Ty::Duration => cast(c.clone(), DataType::Int64),
                Ty::Date => cast(c.clone(), DataType::Date32),
                Ty::Instant => cast(c.clone(), DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))),
                _ => return Err(Error::Unsupported(format!("a stored `{ty}`"))),
            };
            let absent = || self.samples.as_ref().is_some_and(|s| s[&t.name].absent.contains(n));
            if !opt && !absent() {
                tests.push((c.is_null(), "nothing in a required field".into(), n, None));
            }
            cols.push(x.alias(n));
        }
        if let Some((_, p)) = &remote {
            tests.retain(|(.., n, cases)| cases.is_some() || !p.present.contains(*n));
        }
        // The database counts what it can. Whether text is JSON is for us to say.
        let counted = match &remote {
            Some((r, p)) if r.product == Product::Mongo => {
                if check {
                    r.mongo_fit(t, p, &tests.iter().map(|(.., n, cases)| (n.as_str(), *cases)).collect::<Vec<_>>())
                        .await?;
                }
                tests.clear();
                vec![]
            }
            Some((r, _)) if check && !tests.is_empty() => {
                r.count(t, &tests.iter().map(|(.., n, cases)| (n.as_str(), *cases)).collect::<Vec<_>>()).await?
            }
            Some(_) => vec![],
            None => {
                tests.append(&mut broken);
                vec![]
            }
        };
        for (tests, counts) in [(tests, counted), (broken, vec![])] {
            if !check || tests.is_empty() {
                continue;
            }
            let counts = if !counts.is_empty() {
                counts
            } else {
                let sums = tests
                    .iter()
                    .enumerate()
                    .map(|(i, x)| Ok(count_if(x.0.clone())?.alias(format!("t{i}"))))
                    .collect::<Result<Vec<_>>>()?;
                let b = e
                    .collect(LogicalPlanBuilder::from(raw.clone()).aggregate(Vec::<Expr>::new(), sums)?.build()?)
                    .await?;
                (0..tests.len()).map(|i| number(&b, i)).collect()
            };
            for (k, (odd, what, n, _)) in counts.into_iter().zip(&tests) {
                if k > 0 {
                    let rows = if k == 1 { "1 row has".into() } else { format!("{k} rows have") };
                    let c = col(n.as_str());
                    let one = if (text || json) && what.starts_with("a value") {
                        let first = LogicalPlanBuilder::from(raw.clone())
                            .filter(odd.clone())?
                            .project(vec![sf::left(cast(c, DataType::Utf8), lit(60i64))])?
                            .limit(0, Some(1))?
                            .build()?;
                        let b = e.collect(first).await?;
                        let v = b.first().map(|b| array_value_to_string(b.column(0), 0).unwrap_or_default());
                        v.map(|v| format!(", such as {v:?}")).unwrap_or_default()
                    } else {
                        String::new()
                    };
                    return Err(Error::Data(format!("`{table}.{n}`: {rows} {what}{one}")));
                }
            }
        }
        let auto = t.fields.iter().any(|f| f.1 == Ty::Auto);
        let mut plan = LogicalPlanBuilder::from(raw);
        if auto {
            let rows = row_number().alias("#row");
            plan = plan.window(vec![rows])?;
            for (c, f) in cols.iter_mut().zip(&t.fields) {
                if f.1 == Ty::Auto {
                    *c = cast(col("#row"), DataType::Int64).alias(&f.0);
                }
            }
        }
        let mut plan = plan.project(cols)?.build()?;
        if auto {
            // Numbers given out twice could differ, so the numbered rows are kept.
            let schema: Arc<ArrowSchema> = plan.schema().as_arrow().clone().into();
            let rows = e.collect(plan).await?;
            let schema = rows.first().map_or(schema, |b| b.schema());
            let mem = MemTable::try_new(schema, vec![rows])?;
            plan = LogicalPlanBuilder::scan(table, provider_as_source(Arc::new(mem)), None)?.build()?;
        } else if check && !remote.is_some_and(|(_, p)| p.unique.iter().any(|u| u.iter().all(|c| t.key.contains(c)))) {
            let keys: Vec<Expr> = t.key.iter().map(|k| col(k)).collect();
            let twice = LogicalPlanBuilder::from(plan.clone())
                .aggregate(keys, vec![af::count(lit(1i64)).alias("#n")])?
                .filter(col("#n").gt(lit(1i64)))?
                .limit(0, Some(1))?
                .build()?;
            if let Some(b) = e.collect(twice).await?.first() {
                let k: Vec<String> =
                    (0..t.key.len()).map(|i| array_value_to_string(b.column(i), 0).unwrap_or_default()).collect();
                return Err(Error::Data(format!("`{table}`: more than one row has the key {}", k.join(", "))));
            }
        }
        if check && let Some((name, _)) = passed {
            self.note(table, &name);
        }
        Ok(Source { plan })
    }

    /// The name to remember a check by, and whether it is known already.
    fn passed(&self, what: String) -> Option<(String, bool)> {
        let place = self.remember.as_ref()?;
        let name = passed::name(&what);
        let known = passed::knows(place, &name);
        Some((name, known))
    }

    /// Remembers a check, unless the file of the table changed while it ran.
    fn note(&self, table: &str, name: &str) {
        if let Some(place) = &self.remember
            && self.same(table)
        {
            passed::remember(place, name);
        }
    }

    /// Whether the file of a table is still the one that was opened.
    fn same(&self, table: &str) -> bool {
        self.raw
            .get(table)
            .is_some_and(|r| r.file.as_ref().is_some_and(|(p, was)| passed::print(p).as_ref() == Some(was)))
    }

    /// Whether a database already makes sure that a reference finds its row.
    fn promised(&self, table: &str, field: &str, to: &str, key: &str) -> bool {
        let of = |t: &str| self.raw.get(t).and_then(|r| r.remote.as_ref());
        let (Some((r, from)), Some((s, to))) = (of(table), of(to)) else { return false };
        Arc::ptr_eq(r, s) && from.refers.iter().any(|x| x.0 == field && x.1 == to.id && x.2 == key)
    }

    /// Every required reference between open tables has to find its row.
    pub async fn check_references(&self, e: &Engine, schema: &Schema, open: &HashMap<String, Source>) -> Result<()> {
        for (name, src) in open {
            for (n, ty) in &schema.table(name).unwrap().fields {
                let Ty::Id(to) = plain(ty).0 else { continue };
                let (Some(target), true) = (open.get(to), to != name || schema.table(to).unwrap().key != [n.clone()])
                else {
                    continue;
                };
                let key = &schema.table(to).unwrap().key[0];
                if self.promised(name, n, to, schema.table(to).unwrap().column(key)) {
                    continue;
                }
                let print = |t: &str| self.raw.get(t).and_then(|r| r.file.as_ref()).map(|f| &f.1);
                let passed = print(name).zip(print(to)).and_then(|(a, b)| {
                    let (t, to) = (schema.table(name).unwrap(), schema.table(to).unwrap());
                    self.passed(format!("{n} of {a} as {t:?} in {key} of {b} as {to:?}"))
                });
                if passed.as_ref().is_some_and(|p| p.1) {
                    continue;
                }
                let left = LogicalPlanBuilder::from(src.plan.clone())
                    .project(vec![col(n).alias("#from")])?
                    .filter(col("#from").is_not_null())?;
                let right =
                    LogicalPlanBuilder::from(target.plan.clone()).project(vec![col(key).alias("#to")])?.build()?;
                let lost = left
                    .join(right, JoinType::LeftAnti, (vec!["#from"], vec!["#to"]), None)?
                    .limit(0, Some(1))?
                    .build()?;
                if let Some(b) = e.collect(lost).await?.first() {
                    let v = array_value_to_string(b.column(0), 0).unwrap_or_default();
                    return Err(Error::Data(format!(
                        "`{name}.{n}` refers to {v}, which isn't in `{to}`; declare it `loose {to}` if rows may be missing"
                    )));
                }
                if let Some((known, _)) = passed
                    && self.same(to)
                {
                    self.note(name, &known);
                }
            }
        }
        Ok(())
    }
}

#[cfg(not(target_family = "wasm"))]
async fn parquet(c: SessionContext, path: PathBuf) -> Result<LogicalPlan> {
    let odd = |p: &Path| Error::Data(format!("file names must be valid text: {}", p.display()));
    let one = folder::exact(&path).ok_or_else(|| odd(&path))?;
    let files = if path.is_dir() { Some(folder::files(&path, "parquet")?) } else { None };
    // An empty file would only be passed over.
    if let Some(f) = files.iter().flat_map(|f| &f.all).find(|f| std::fs::metadata(f).is_ok_and(|m| m.len() == 0)) {
        return Err(Error::Data(format!("{} is empty, which a Parquet file never is", f.display())));
    }
    let frame = match files.filter(|f| !f.usual) {
        None => c.read_parquet(one, ParquetReadOptions::default()).await?,
        Some(files) => {
            // Given several places, DataFusion takes the columns of the first.
            let (mut paths, mut schemas) = (vec![], vec![]);
            for f in &files.all {
                let f = folder::exact(f).ok_or_else(|| odd(f))?;
                let one = c.read_parquet(&f, ParquetReadOptions::default()).await?;
                schemas.push(one.schema().as_arrow().clone());
                paths.push(f);
            }
            let all = ArrowSchema::try_merge(schemas).map_err(|e| Error::Data(format!("{}: {e}", path.display())))?;
            c.read_parquet(paths, ParquetReadOptions::default().schema(&all)).await?
        }
    };
    let plan = frame.into_unoptimized_plan();
    // Planning will ask how many rows there are and how they differ, which can be worked out meanwhile.
    if let LogicalPlan::TableScan(t) = &plan {
        let table = datafusion::datasource::source_as_provider(&t.source)?;
        tokio::spawn(async move { table.scan(&c.state(), Some(&[]), &[], None).await.map(drop) });
    }
    Ok(plan)
}

/// Whether what a file holds can be read as a type without changing it.
enum Fit {
    Sure,
    Never,
    /// The rows where it can't, and what is wrong with them.
    Unless(Expr, &'static str),
}

const ODD_DURATION: &str = "a value that isn't a duration like PT1.5S or P1DT2H";

fn is_text(t: &DataType) -> bool {
    if let DataType::Dictionary(_, t) = t { t.is_string() } else { t.is_string() }
}

fn misfit(ty: &Ty, id: Option<&DataType>, from: &DataType, c: &Expr) -> Fit {
    let from = if let DataType::Dictionary(_, t) = from { t } else { from };
    let odd = |odd: Expr, what| Fit::Unless(c.clone().is_not_null().and(odd), what);
    let unread = |to: DataType, what| odd(try_cast(c.clone(), to).is_null(), what);
    let micros = || DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let whole = "a value that isn't a whole number that fits in 64 bits";
    let int = || match from {
        t if t.is_string() => unread(DataType::Int64, whole),
        t if t.is_integer() => Fit::Sure,
        // Pandas stores a column of whole numbers this way if some are missing.
        t if t.is_floating() || t.is_decimal() => {
            let again = cast(try_cast(c.clone(), DataType::Int64), t.clone());
            odd(binary_expr(again, Operator::IsDistinctFrom, c.clone()), whole)
        }
        _ => Fit::Never,
    };
    match ty {
        Ty::Id(_) | Ty::Loose(_) if id == Some(&DataType::Int64) => int(),
        Ty::Duration if matches!(from, DataType::Duration(_)) => Fit::Sure,
        Ty::Duration if is_text(from) => odd(reading::duration(c.clone(), false).is_null(), ODD_DURATION),
        Ty::Int | Ty::Duration => int(),
        Ty::Bool => match from {
            DataType::Boolean => Fit::Sure,
            t if t.is_string() => unread(DataType::Boolean, "a value that isn't true or false"),
            t if t.is_integer() => {
                odd(c.clone().in_list(vec![lit(0i64), lit(1i64)], true), "a value that isn't true or false")
            }
            _ => Fit::Never,
        },
        Ty::Date => match from {
            DataType::Date32 => Fit::Sure,
            t if t.is_string() || matches!(t, DataType::Timestamp(..) | DataType::Date64) => {
                let at = try_cast(c.clone(), micros());
                let day = cast(cast(at.clone(), DataType::Date32), micros());
                odd(
                    at.clone().is_null().or(at.not_eq(day)),
                    "a value that isn't a day like 2026-01-31, or that has a time of day too",
                )
            }
            _ => Fit::Never,
        },
        Ty::Instant => match from {
            DataType::Timestamp(..) | DataType::Date32 | DataType::Date64 => Fit::Sure,
            t if t.is_string() => unread(micros(), "a value that isn't a moment like 2026-01-31T09:30:00Z"),
            _ => Fit::Never,
        },
        Ty::Text | Ty::Enum(_) if from.is_nested() => Fit::Never,
        _ => Fit::Sure,
    }
}

fn native(t: DataType) -> DataType {
    if t.is_integer() {
        DataType::Int64
    } else if t == DataType::LargeUtf8 {
        DataType::Utf8
    } else {
        t
    }
}

/// The digits each decimal column of a CSV needs, so no value is rounded.
async fn decimal_widths(e: &Engine, t: &Table, raw: &LogicalPlan) -> Result<HashMap<String, (u8, i8)>> {
    let names: Vec<&String> = t.fields.iter().filter(|f| *plain(&f.1).0 == Ty::Decimal).map(|f| &f.0).collect();
    if names.is_empty() {
        return Ok(HashMap::new());
    }
    let mut aggs = vec![];
    for (i, n) in names.iter().enumerate() {
        let len = |k: i64| {
            let digits = sf::split_part(sf::ltrim(vec![col(n), lit("-")]), lit("."), lit(k));
            af::max(cast(sf::character_length(digits), DataType::Int64))
        };
        aggs.push(len(1).alias(format!("a{i}")));
        aggs.push(len(2).alias(format!("b{i}")));
        let odd = sf::translate(col(n), lit("0123456789.-"), lit("")).not_eq(lit(""));
        aggs.push(count_if(odd)?.alias(format!("c{i}")));
    }
    let b = e.collect(LogicalPlanBuilder::from(raw.clone()).aggregate(Vec::<Expr>::new(), aggs)?.build()?).await?;
    let mut out = HashMap::new();
    for (i, n) in names.iter().enumerate() {
        let (whole, frac, odd) = (number(&b, i * 3).max(1), number(&b, i * 3 + 1), number(&b, i * 3 + 2));
        if odd > 0 {
            return Err(Error::Data(format!("`{}.{n}`: {odd} values aren't plain decimals like 12.50", t.name)));
        }
        if whole + frac > 38 {
            return Err(Error::Data(format!("`{}.{n}` needs more than 38 digits", t.name)));
        }
        out.insert(n.to_string(), ((whole + frac) as u8, frac as i8));
    }
    Ok(out)
}
