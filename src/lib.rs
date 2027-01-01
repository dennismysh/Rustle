//! Rustle: a typed relational query language that runs on Apache DataFusion.
//!
//! Text becomes a syntax tree (`syntax`), then a checked core form (`check`, `core`), then a
//! DataFusion plan (`plan`), which `exec` runs over the files that `store` opened.
//! Only `plan`, `exec` and `store` know about DataFusion.
pub mod ask;
pub mod check;
pub mod core;
pub mod editor;
pub mod error;
pub mod exec;
#[cfg(not(target_family = "wasm"))]
pub mod inside;
#[cfg(not(target_family = "wasm"))]
pub mod lsp;
#[cfg(not(target_family = "wasm"))]
pub mod mcp;
#[cfg(not(target_family = "wasm"))]
pub mod output;
mod pieces;
pub mod plan;
pub mod problem;
#[cfg(not(target_family = "wasm"))]
pub mod sql;
pub mod store;
pub mod syntax;
pub mod test;
pub mod types;
pub mod why;

use check::{Checked, Schema, Ty};
use core::Core;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::compute::{max, min};
use datafusion::arrow::datatypes::{DataType, Date32Type, TimeUnit, TimestampMicrosecondType};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use error::{Error, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, mpsc};
use std::time::Duration;
use syntax::ast::Lit;

pub use ask::{Asked, Model};
pub use exec::{Limits, Options, given::Files};
pub use problem::{Problem, Program};
pub use why::Why;

/// A short guide to the language, for people and for AI assistants.
pub const GUIDE: &str = include_str!("../docs/guide.md");

/// Folders of files and databases to query.
pub struct Database {
    engine: exec::Engine,
    places: Vec<PathBuf>,
    /// The database that Rustle runs in, if it does.
    inside: Option<Arc<store::remote::Remote>>,
    /// Look for repeated keys, missing values and broken references before the first query.
    pub check: bool,
    /// A folder to remember in which files passed those checks, so that each is only checked again after a change.
    pub remember: Option<PathBuf>,
    /// Who is asking, for a schema with rules about that: values by names such as `user.region`. They come from
    /// whoever opens the database, never from the query.
    pub asking: HashMap<String, String>,
    /// A command that turns text into a vector, for parameters of that type. It gets the text on standard input and
    /// prints a list of numbers. Like `asking`, it comes from whoever opens the database.
    pub embed: Option<String>,
    /// The rows of every table, for a test.
    samples: Option<Arc<HashMap<String, store::Sample>>>,
    /// The files that the last query opened.
    seen: store::Seen,
}

/// Parses and checks a program without touching any data.
pub fn compile(src: &str) -> Result<Checked> {
    check::check(&syntax::parse(src)?)
}

impl Database {
    /// Opens a folder of files, or a database by its address: `postgres://`, `mysql://`, `sqlite:` or a `.db` file.
    pub fn open(dir: impl Into<PathBuf>, options: Options) -> Result<Database> {
        Ok(Database {
            engine: exec::Engine::new(options)?,
            places: vec![dir.into()],
            inside: None,
            check: true,
            remember: None,
            asking: HashMap::new(),
            embed: None,
            samples: None,
            seen: store::Seen::default(),
        })
    }

    /// Files that are only in memory, by their names. Each one is a table, as it would be in a folder.
    pub fn of(files: Files, options: Options) -> Result<Database> {
        let mut db = Database::open("", Options { files: Some(files), ..options })?;
        db.places.clear();
        Ok(db)
    }

    /// The Postgres database that Rustle runs in.
    #[cfg(not(target_family = "wasm"))]
    pub fn inside(link: Box<dyn store::Inside>, options: Options) -> Result<Database> {
        let mut db = Database::open("", options)?;
        db.places.clear();
        _ = db.engine.budget.stop.set(link.stop());
        db.inside = Some(store::remote::Remote::inside(link, &db.engine.budget).into());
        Ok(db)
    }

    /// A query as SQL, for Postgres to run where Rustle runs in it.
    #[cfg(not(target_family = "wasm"))]
    pub async fn sql(
        &self,
        q: &Checked,
        params: &HashMap<String, String>,
        form: inside::Form,
    ) -> Result<inside::Query> {
        let Some(remote) = &self.inside else {
            return Err(Error::Usage("only Rustle inside Postgres can hand a query over".into()));
        };
        let given = self.given(q, params).await?;
        inside::write(remote, q, &given, form).await
    }

    /// Looks for tables here as well. Each table has to be in one place only.
    pub fn also(&mut self, place: impl Into<PathBuf>) {
        self.places.push(place.into());
    }

    /// The same places, with the limits unused: they count from here on. All of these share one amount of memory.
    pub fn again(&self) -> Result<Database> {
        Ok(Database {
            engine: self.engine.again()?,
            places: self.places.clone(),
            inside: self.inside.clone(),
            check: self.check,
            remember: self.remember.clone(),
            asking: self.asking.clone(),
            embed: self.embed.clone(),
            samples: self.samples.clone(),
            seen: store::Seen::default(),
        })
    }

    pub fn limits(&self) -> Limits {
        self.engine.budget.limits
    }

    /// Drafts a schema for everything stored here, as text to save in a `.rustle` file.
    pub async fn draft(&self) -> Result<String> {
        self.engine.budget.keep(store::draft(&self.engine, self.places.clone(), self.inside.clone())).await
    }

    /// Plans a query, opening the tables it needs. Parameters are given as text.
    pub async fn plan(&self, q: &Checked, params: &HashMap<String, String>) -> Result<LogicalPlan> {
        let given = self.given(q, params).await?;
        self.anew();
        self.steady(self.engine.budget.keep(self.planned(q, &given, (&q.main, &q.ty, &[]), self.check, None)).await)
    }

    /// Forgets the files of an earlier query.
    fn anew(&self) {
        self.seen.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    /// Refuses what came out of files that changed meanwhile. That also explains most other trouble with them.
    fn steady<T>(&self, result: Result<T>) -> Result<T> {
        match store::changed(&self.seen) {
            Some(p) if self.check && matches!(result, Ok(_) | Err(Error::Data(_) | Error::Engine(_))) => {
                Err(Error::Data(format!(
                    "{} changed while this query read it, so the answer could mix the old and the new; run it again",
                    p.display()
                )))
            }
            _ => result,
        }
    }

    /// Values for everything a query leaves open.
    async fn given(&self, q: &Checked, params: &HashMap<String, String>) -> Result<HashMap<String, Core>> {
        let mut given = self.who(q)?;
        for (n, ty, default) in &q.params {
            match (params.get(n), default) {
                (Some(text), _) => {
                    let vector = matches!(ty, Ty::Vector) || *ty == Ty::Vector.opt();
                    let made = match &self.embed {
                        Some(command) if vector && !text.trim_start().starts_with('[') => {
                            Some(self.embedded(command.clone(), text.clone()).await?)
                        }
                        _ => None,
                    };
                    given.insert(n.clone(), parameter(&q.schema, n, ty, made.as_ref().unwrap_or(text))?)
                }
                (None, Some(c)) => given.insert(n.clone(), c.clone()),
                (None, None) if matches!(ty, Ty::Option(_)) => given.insert(n.clone(), Core::None),
                (None, None) => {
                    return Err(Error::Usage(format!("the parameter `{n}` needs a value")));
                }
            };
        }
        if let Some(n) = params.keys().find(|n| !q.params.iter().any(|p| p.0 == **n)) {
            return Err(Error::Usage(format!("this query has no parameter `{n}`")));
        }
        Ok(given)
    }

    /// The vector of a text. The command has as long as the query, and other queries can go on meanwhile.
    async fn embedded(&self, command: String, text: String) -> Result<String> {
        let left = self.engine.budget.left();
        let made = tokio::task::spawn_blocking(move || embed(&command, &text, left)).await;
        let made = made.unwrap_or_else(|e| Err(Error::Engine(e.to_string())));
        made.map_err(|e| self.engine.budget.passed().unwrap_or(e))
    }

    /// The values that say who is asking, as the schema wants them.
    fn who(&self, q: &Checked) -> Result<HashMap<String, Core>> {
        let mut given = HashMap::new();
        for (n, ty) in &q.asking {
            let v = match self.asking.get(n) {
                Some(text) => parameter(&q.schema, n, ty, text)?,
                None if matches!(ty, Ty::Option(_)) => Core::None,
                None => {
                    let m = format!("the schema has to know who is asking: give `{n}` a value, as in `--{n} VALUE`");
                    return Err(Error::Usage(m));
                }
            };
            given.insert(n.clone(), v);
        }
        if let Some(n) = self.asking.keys().find(|n| !given.contains_key(*n)) {
            return Err(Error::Usage(format!("the schema doesn't ask for `{n}`")));
        }
        Ok(given)
    }

    /// Plans `main` with the tables of `q`: a query, its type, and where in its rows the fields to give are.
    /// It fails if it needs the table `never`.
    async fn planned(
        &self,
        q: &Checked,
        given: &HashMap<String, Core>,
        (main, ty, inner): (&Core, &Ty, &[String]),
        check: bool,
        never: Option<&str>,
    ) -> Result<LogicalPlan> {
        let mut store = store::Store::new(self.places.clone(), self.engine.budget.clone());
        store.inside = self.inside.clone();
        store.samples = self.samples.clone();
        store.remember = self.remember.clone();
        store.seen = self.seen.clone();
        // Tables as they are stored, and what the rules leave of them. A query only ever gets the second.
        let (mut open, mut seen) = (HashMap::new(), HashMap::new());
        // Opening them together takes less time, and so does planning once.
        let mut warm = |tables: &[String]| store.warm(&self.engine, &q.schema, tables);
        let mut next = plan::tables(&self.engine.budget, &q.schema, given, main, ty, &mut warm);
        next.reverse();
        loop {
            let t = match next.pop() {
                Some(t) => t,
                None => match plan::plan(&self.engine.budget, &q.schema, &seen, given, main, ty, inner) {
                    Ok((p, given)) => {
                        if check {
                            store.check_references(&self.engine, &q.schema, &open).await?;
                            for g in given {
                                if self.engine.collect(g.found).await?.iter().all(|b| b.num_rows() == 0) {
                                    let key = match &g.key {
                                        Expr::Literal(v, _) => v.to_string(),
                                        e => e.to_string(),
                                    };
                                    let m = format!("a parameter refers to {key}, which isn't in `{}`", g.table);
                                    return Err(Error::Data(m));
                                }
                            }
                        }
                        return Ok(p);
                    }
                    Err(plan::Failure::Error(e)) => return Err(e),
                    Err(plan::Failure::Open(t)) => t,
                },
            };
            if never == Some(&t) {
                let m = format!("what to ask for `{t}` depends on `{t}` itself, so the answers could never settle");
                return Err(Error::Data(m));
            }
            let s = loop {
                match plan::visible(&q.schema, &q.rules, &open, given, &t) {
                    Ok(s) => break s,
                    Err(plan::Failure::Error(e)) => return Err(e),
                    Err(plan::Failure::Open(raw)) => {
                        let s = store.open(&self.engine, &q.schema, &raw, check).await?;
                        open.insert(raw, s);
                    }
                }
            };
            seen.insert(t, s);
        }
    }

    /// Runs a plan, handing over the rows in batches. Hands over no more rows than the limit allows, then fails if
    /// there are others.
    pub async fn run(&self, plan: LogicalPlan, mut each: impl FnMut(RecordBatch) -> Result<()>) -> Result<()> {
        let mut left = self.engine.budget.limits.rows.unwrap_or(usize::MAX);
        let counted = |b: RecordBatch| {
            b.columns().iter().try_for_each(|c| days_fit(c))?;
            let n = b.num_rows().min(left);
            left -= n;
            if n == b.num_rows() {
                return each(b);
            }
            each(b.slice(0, n))?;
            let max = self.engine.budget.limits.rows.unwrap();
            Err(Error::Limit(format!("this query gives more than {max} rows, the most it may; these are the first")))
        };
        self.steady(self.engine.budget.keep(self.engine.run(plan, counted)).await)
    }

    /// Runs a query and writes what it gives.
    #[cfg(not(target_family = "wasm"))]
    pub async fn write<W: std::io::Write + Send>(
        &self,
        q: &Checked,
        params: &HashMap<String, String>,
        format: output::Format,
        out: W,
        room: output::Room,
    ) -> Result<W> {
        format.holds(&q.schema, &q.ty)?;
        let mut plan = self.plan(q, params).await?;
        // One more than fits, to know if there are more.
        if let (output::Format::Table, Some(n)) = (format, room.rows) {
            plan = LogicalPlanBuilder::from(plan).limit(0, Some(n.saturating_add(1)))?.build()?;
        }
        let mut w = output::Writer::new(format, plan.schema().as_arrow(), out, room)?;
        let ran = self.run(plan, |b| w.write(&b)).await;
        // The rows before the limit are worth seeing. A file with only those would look whole.
        if matches!(ran, Ok(()) | Err(Error::Limit(_))) {
            let out = w.finish()?;
            return ran.map(|()| out);
        }
        Err(ran.unwrap_err())
    }

    /// The table that is stored in this file, if it's one of this schema.
    pub fn stored(&self, schema: &Schema, file: &std::path::Path) -> Option<String> {
        let real = |p: &std::path::Path| {
            let folder = p.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(".".as_ref());
            p.canonicalize().ok().or_else(|| Some(folder.canonicalize().ok()?.join(p.file_name()?)))
        };
        let file = real(file)?;
        for p in &self.places {
            if let Some(db) = p.to_str().filter(|p| store::remote::is_database(p)) {
                let db = db.strip_prefix("sqlite:").unwrap_or(db);
                let db = db.strip_prefix("//").unwrap_or(db).split('?').next().unwrap_or(db);
                if real(db.as_ref()).as_ref() == Some(&file) {
                    return Some("the database".into());
                }
                continue;
            }
            for t in &schema.tables {
                let names = match &t.from {
                    Some(f) => vec![f.clone()],
                    None => store::ENDINGS.iter().map(|x| format!("{}.{x}", t.name)).chain([t.name.clone()]).collect(),
                };
                // A table can be a folder, and then a new file in it would be a part of it.
                if names
                    .iter()
                    .filter_map(|n| real(&p.join(n)))
                    .any(|at| file == at || at.is_dir() && file.starts_with(at))
                {
                    return Some(format!("the table `{}`", t.name));
                }
            }
        }
        None
    }

    /// The bytes that a query may use.
    pub fn memory(&self) -> Option<usize> {
        self.engine.memory_limit()
    }

    /// Runs a plan and returns its rows as one JSON object per line.
    pub async fn json(&self, plan: LogicalPlan) -> Result<String> {
        let mut out = vec![];
        self.run(plan, |b| write_json(&b, &mut out)).await?;
        Ok(String::from_utf8(out).expect("JSON is valid text"))
    }

    /// Runs a plan for its first rows, as JSON, stopping at `rows` of them or `bytes` of text.
    /// Also says whether there are more.
    pub async fn first(&self, plan: LogicalPlan, rows: usize, bytes: usize) -> Result<(Vec<String>, bool)> {
        let plan = LogicalPlanBuilder::from(plan).limit(0, Some(rows + 1))?.build()?;
        // One row can be longer than all there is room for, so the text ends once it is too long.
        let mut start = Start { text: vec![], most: bytes + rows + 1 };
        let done = self.run(plan, |b| write_json(&b, &mut start)).await;
        if start.text.len() <= start.most {
            done?;
        }
        let text = String::from_utf8(start.text).expect("JSON is valid text");
        let (mut out, mut size) = (vec![], 0);
        for line in text.lines() {
            size += line.len();
            if out.len() == rows || size > bytes {
                return Ok((out, true));
            }
            out.push(line.to_string());
        }
        Ok((out, false))
    }

    pub async fn explain(&self, plan: LogicalPlan) -> Result<String> {
        Ok(shorten(&self.engine.budget.keep(self.engine.explain(plan)).await?))
    }
}

/// The start of a text. It takes no more once there are more than `most` bytes.
struct Start {
    text: Vec<u8>,
    most: usize,
}

impl std::io::Write for Start {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if self.text.len() > self.most {
            return Err(std::io::Error::other("there is enough text"));
        }
        self.text.extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A plan without the numbers of long vectors, which nobody wants to read.
fn shorten(plan: &str) -> String {
    let mut out = String::new();
    let mut rest = plan;
    while let Some(i) = rest.find('[') {
        let (before, list) = rest.split_at(i + 1);
        out += before;
        let end = list.find(|c: char| !c.is_ascii_digit() && !"+-.eE, ".contains(c)).unwrap_or(list.len());
        let many = list[..end].matches(',').count() + 1;
        if many > 8 && list[end..].starts_with(']') {
            out += &format!("{many} numbers");
            rest = &list[end..];
        } else {
            rest = list;
        }
    }
    out + rest
}

/// Days and moments a calendar can show. Written out, others would be a text about an error.
fn days_fit(a: &dyn Array) -> Result<()> {
    // The years -262,000 to 262,000.
    const LAST: u64 = 262_000 * 365;
    let last = match a.data_type() {
        DataType::Date32 => {
            let a = a.as_primitive::<Date32Type>();
            min(a).into_iter().chain(max(a)).map(|d| d.unsigned_abs() as u64).max()
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let a = a.as_primitive::<TimestampMicrosecondType>();
            min(a).into_iter().chain(max(a)).map(|t| t.unsigned_abs() / 86_400_000_000).max()
        }
        DataType::Struct(_) => return a.as_struct().columns().iter().try_for_each(|c| days_fit(c)),
        DataType::List(_) => return days_fit(a.as_list::<i32>().values()),
        _ => return Ok(()),
    };
    match last {
        Some(d) if d > LAST => Err(Error::Overflow("a date in this query is too far away to represent".into())),
        _ => Ok(()),
    }
}

pub fn write_json(b: &RecordBatch, out: &mut impl std::io::Write) -> Result<()> {
    use datafusion::arrow::json::{WriterBuilder, writer::LineDelimited};
    if pieces::large(b) {
        return pieces::write(b, out).map_err(|e| Error::Engine(e.to_string()));
    }
    let mut w = WriterBuilder::new()
        .with_explicit_nulls(true)
        .with_encoder_factory(std::sync::Arc::new(exec::json::Raw))
        .build::<_, LineDelimited>(out);
    w.write(b).and_then(|_| w.finish()).map_err(|e| Error::Engine(e.to_string()))
}

/// Asks the command for the vector of a text.
fn embed(command: &str, text: &str, left: Option<Duration>) -> Result<String> {
    let vector = pipe(command, text, left).map_err(|m| Error::Usage(format!("the `--embed` command {m}")))?;
    if exec::vector::parse(&vector).is_none() {
        let m = format!("has to print a list of numbers like [0.1, 0.2], not `{}`", short(&vector));
        return Err(Error::Usage(format!("the `--embed` command {m}")));
    }
    Ok(vector)
}

/// The start of what a command said, for a message.
fn short(said: &str) -> String {
    said.trim().chars().take(300).collect()
}

/// Runs a command with this text on its standard input, and returns what it prints. The error says what it did wrong,
/// to follow a name for the command. After the time that is left, the command is stopped.
fn pipe(command: &str, text: &str, left: Option<Duration>) -> std::result::Result<String, String> {
    use std::io::{Read, Write};
    use std::process::{Command, Stdio};
    let (shell, flag) = if cfg!(windows) { ("cmd", "/C") } else { ("sh", "-c") };
    let mut run = Command::new(shell)
        .args([flag, command])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("can't be started: {e}"))?;
    // Writing from another thread, because the command may print before it has read everything. One that never reads
    // closes its end, which is no fault.
    let (mut to, text) = (run.stdin.take().unwrap(), text.to_string());
    std::thread::spawn(move || _ = to.write_all(text.as_bytes()));
    fn all(mut from: impl Read + Send + 'static) -> mpsc::Receiver<std::io::Result<Vec<u8>>> {
        let (send, get) = mpsc::channel();
        std::thread::spawn(move || {
            let mut said = vec![];
            _ = send.send(from.read_to_end(&mut said).map(|_| said));
        });
        get
    }
    let (out, err) = (all(run.stdout.take().unwrap()), all(run.stderr.take().unwrap()));
    // What it says ends when it does.
    let end = left.map(|t| std::time::Instant::now() + t);
    let mut said = |from: mpsc::Receiver<std::io::Result<Vec<u8>>>| {
        let got = match end {
            None => from.recv().ok(),
            Some(t) => from.recv_timeout(t.saturating_duration_since(std::time::Instant::now())).ok(),
        };
        let Some(got) = got else {
            run.kill().ok();
            run.wait().ok();
            return Err("took too long".to_string());
        };
        got.map(|b| String::from_utf8_lossy(&b).into_owned()).map_err(|e| format!("failed: {e}"))
    };
    let (out, err) = (said(out)?, said(err)?);
    let status = run.wait().map_err(|e| format!("failed: {e}"))?;
    if !status.success() {
        return Err(format!("failed: {}", short(&err)));
    }
    Ok(out)
}

fn parameter(schema: &Schema, name: &str, ty: &Ty, text: &str) -> Result<Core> {
    use syntax::literal::*;
    let bad = || Error::Usage(format!("the parameter `{name}` must be a `{ty}`, not `{text}`"));
    let int = || text.parse::<i64>().ok().filter(|n| n.to_string() == text);
    let l = match ty {
        Ty::Option(t) => return Ok(Core::Some(parameter(schema, name, t, text)?.into())),
        Ty::Bool => Lit::Bool(text.parse().map_err(|_| bad())?),
        Ty::Int => Lit::Int(text.parse().map_err(|_| bad())?),
        Ty::Decimal => {
            let (n, s) = parse_decimal(text).ok_or_else(bad)?;
            Lit::Decimal(n, s)
        }
        Ty::Text => Lit::Text(text.into()),
        Ty::Date => Lit::Date(parse_date(text).ok_or_else(bad)?),
        Ty::Instant => Lit::Instant(parse_instant(text).ok_or_else(bad)?),
        Ty::Vector => Lit::Vector(exec::vector::parse(text).ok_or_else(|| {
            let short: String = text.chars().take(40).collect();
            let hint = "to give text instead, name a command that turns it into one with `--embed`";
            Error::Usage(format!(
                "the parameter `{name}` must be a list of numbers like [0.1, 0.2], not `{short}`; {hint}"
            ))
        })?),
        Ty::Id(_) | Ty::Loose(_) => int().map_or_else(|| Lit::Text(text.into()), Lit::Int),
        Ty::Enum(e) => {
            let i = schema.cases(e).iter().position(|c| c == text).ok_or_else(bad)?;
            return Ok(Core::Case(e.clone(), i as u32));
        }
        _ => return Err(Error::Unsupported(format!("a parameter of type `{ty}`"))),
    };
    Ok(Core::Lit(l))
}
