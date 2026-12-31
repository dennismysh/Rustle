use rustle_lang::check::Checked;
use rustle_lang::error::{Error, Result};
use rustle_lang::output::{Format, Room};
use rustle_lang::sql::{self, Flavour};
use rustle_lang::types::Language;
use rustle_lang::{Database, GUIDE, Limits, Model, Options, Problem, Program, lsp, mcp, syntax};
use std::collections::HashMap;
use std::io::{BufWriter, IsTerminal, Read};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::mpsc;
use std::time::Duration;

const HELP: &str = "\
Rustle: a typed relational query language

  rustle run QUERY.rustle [options]      run a query: a table in a terminal, and otherwise one JSON object per row
  rustle check QUERY.rustle [options]    print the type of the result without reading data
  rustle explain QUERY.rustle [options]  print the plan DataFusion would run
  rustle why QUERY.rustle [FIELD] [NAME=VALUE ...] [options]
                                         show the rows behind a number in the result: which field it is in, and
                                         values that pick its row, as in `why sales.rustle total month=2026-01-01`
  rustle init --data PLACE               draft a schema for the tables there, to save as a .rustle file
  rustle ask SCHEMA.rustle [TABLE] [options]
                                         have a model answer the questions a schema asks about rows, and save the
                                         answers as a table; without `--model`, only count what there is to ask
  rustle test QUERY.rustle ... [--schema FILE]
                                         run the tests that stand beside these queries, on the rows they give
  rustle types QUERY.rustle ... --to LANGUAGE
                                         write the types of what these queries give and of their parameters, in
                                         typescript, python or rust
  rustle from-sql QUERY.sql --schema FILE [--from DATABASE]
                                         write a SQL query as Rustle, with a note wherever it differs; DATABASE is
                                         postgres, mysql or sqlite, and `-` reads the SQL from standard input
  rustle metrics --schema FILE           list the metrics a schema defines, one JSON object each
  rustle guide                           print a short guide to the language, for people and AI assistants
  rustle lsp [--schema FILE]             help a code editor over the Language Server Protocol; it finds the schema beside
                                         a query by itself
  rustle mcp [options]                   serve the tables to an AI assistant over MCP, on standard input and output

  --schema FILE     read this file before the query
  --data PLACE      where the tables are (default: the query's folder); repeat it for several places
                      DIR                      a folder with TABLE.parquet, TABLE.csv, TABLE.json or TABLE.jsonl
                      postgres://user@host/db  a database; also mysql://, mongodb:// and sqlite:FILE
                      env:NAME                 an address kept in the environment variable NAME
  --memory SIZE     memory for joins, sorts and grouping, such as 500MB or 2GB
  --threads N       how many threads to use (default: one per core)
  --max-time TIME   stop a run after this long, such as 30s, 5m or 500ms
  --max-read SIZE   stop before reading more than this, such as 10GB
  --max-rows N      stop after this many rows of the result
                      `mcp` starts with 30s, 10GB and 4GB of memory for each query; `none` lifts a limit
  --format FORMAT   for `run`: table, json, csv or parquet
  --out FILE        for `run`: write the result to a file; its ending says the format, as in sales.csv
  --show N          for `run`: how many rows of a table to show, or `all` (default: 100)
                    for `why`: how many rows to show of each total (default: 20)
  --json            for `why`: print one JSON object
  --model COMMAND   for `ask`: what asks the model; it gets a question, a row and the JSON Schema of the answer as JSON
                    on standard input, and prints the answer as JSON
  --at-most N       for `ask`: how many questions to ask at most (needed if there are more than 1000)
  --at-once N       for `ask`: how many to ask at the same time (default: 4)
  --json-errors     print a mistake as JSON, with its place and a suggested fix
  --no-check        skip checking keys, references and missing values, which runs once
                    for each file, and again after it changes; also read files that change
                    during the query
  --embed COMMAND   turn text given for a `Vector` parameter into one: the command gets the text on standard input
                    and prints a list of numbers
  --user.NAME VALUE say who is asking, for a schema with `asking user { … }` and rules about which rows they see
  --NAME VALUE      set the parameter NAME; min_total can be written --min-total

  Every option can also be written as --NAME=VALUE. `rustle --version` prints the version.";

fn usage(m: impl std::fmt::Display) -> Error {
    Error::Usage(format!("{m}; run `rustle --help` for the options"))
}

/// Joins and grouping allocate a lot from several threads at once, which the system's allocator is slow at.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn read(p: &Path) -> Result<String> {
    let text = std::fs::read_to_string(p).map_err(|e| Error::Data(format!("can't read {}: {e}", p.display())))?;
    // Some editors on Windows start a file with a mark that nobody sees.
    Ok(text.strip_prefix('\u{feff}').map(String::from).unwrap_or(text))
}

/// What the program was started with. `--name=value` is the same as `--name value`.
fn arguments() -> Result<Vec<String>> {
    let mut out = vec![];
    for a in std::env::args_os().skip(1) {
        let a = a.into_string().map_err(|a| usage(format!("{a:?} isn't text in UTF-8")))?;
        match a.split_once('=') {
            Some((name, value)) if name.starts_with("--") => out.extend([name.to_string(), value.to_string()]),
            _ => out.push(a),
        }
    }
    Ok(out)
}

fn size(s: &str) -> Result<usize> {
    let digits = s.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let unit: usize = match s[digits.len()..].to_ascii_uppercase().as_str() {
        "TB" | "T" => 1 << 40,
        "GB" | "G" => 1 << 30,
        "MB" | "M" => 1 << 20,
        "KB" | "K" => 1 << 10,
        _ => return Err(usage(format!("`{s}` isn't a size like 500MB"))),
    };
    digits
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .ok_or_else(|| usage(format!("`{s}` isn't a size like 500MB")))
}

fn time(s: &str) -> Result<Duration> {
    let digits = s.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    let unit = match &s[digits.len()..] {
        "ms" => 1,
        "s" => 1000,
        "m" => 60_000,
        "h" => 3_600_000,
        _ => 0,
    };
    let ms = digits.parse::<u64>().ok().and_then(|n| n.checked_mul(unit)).filter(|n| *n > 0);
    ms.map(Duration::from_millis).ok_or_else(|| usage(format!("`{s}` isn't a time like 30s or 5m")))
}

fn open(data: Vec<PathBuf>, otherwise: PathBuf, options: Options) -> Result<Database> {
    let mut data = data.into_iter();
    let mut db = Database::open(data.next().unwrap_or(otherwise), options)?;
    data.for_each(|p| db.also(p));
    db.remember = rustle_lang::store::passed::place();
    Ok(db)
}

/// A limit, or `none` for no limit.
fn limit<T>(s: &str, read: impl Fn(&str) -> Result<T>) -> Result<Option<T>> {
    if s == "none" { Ok(None) } else { read(s).map(Some) }
}

/// Ends the program if a run is still busy a while after its time is up, such as in the middle of planning.
fn watch(db: &Database) {
    if let Some(left) = db.limits().time {
        std::thread::spawn(move || {
            std::thread::sleep(left + Duration::from_secs(1));
            fail(&Error::Limit("this query ran for longer than it may".into()).into());
        });
    }
}

fn json_errors() -> bool {
    std::env::args_os().any(|a| a == "--json-errors")
}

fn fail(p: &Problem) -> ! {
    clean();
    if json_errors() {
        eprintln!("{}", p.json());
    } else {
        eprintln!("{p}");
    }
    std::process::exit(1)
}

/// Has a model answer the questions of a schema, one table after another, since one can build on another.
async fn answers(db: &Database, checked: &Checked, table: Option<&str>, model: Option<Model>) -> Result<()> {
    let asks: Vec<_> = checked.asks.iter().filter(|a| table.is_none_or(|t| a.table == t)).collect();
    if asks.is_empty() {
        let m = table.map_or("this schema asks nothing".into(), |t| format!("this schema asks nothing for `{t}`"));
        return Err(Error::Usage(format!("{m}; a question looks like `ask moods \"…\" = reviews | select {{ … }}`")));
    }
    let mut failures = vec![];
    for a in asks {
        let done = db.ask(checked, a, model.as_ref()).await?;
        println!("{done}");
        if model.is_none()
            && let Some(q) = &done.example
        {
            println!("  the next question: {q}");
        }
        failures.extend(done.failure);
    }
    match failures.first() {
        Some(m) => {
            Err(Error::Usage(format!("some questions have no usable answer; run this again to retry them: {m}")))
        }
        None => Ok(()),
    }
}

const NONE: &str = "which query? Give one or more files that each have one";

/// Queries by the names of their files.
type Queries = Vec<(String, Checked)>;

/// Reads a command about several queries, which reads no data. It can have one option beside `--schema`.
fn several<T>(
    mut args: impl Iterator<Item = String>,
    option: impl Fn(&str, &str) -> Result<T>,
) -> std::result::Result<(Queries, Option<T>), Box<Problem>> {
    let (mut files, mut schema, mut given) = (vec![], String::new(), None);
    while let Some(a) = args.next() {
        let Some(name) = a.strip_prefix("--") else {
            files.push(PathBuf::from(a));
            continue;
        };
        if name == "json-errors" {
            continue;
        }
        let v = args.next().ok_or_else(|| usage(format!("`--{name}` needs a value")))?;
        if name == "schema" {
            schema = read(Path::new(&v))?;
        } else {
            given = Some(option(name, &v)?);
        }
    }
    if files.is_empty() {
        return Err(usage(NONE).into());
    }
    let mut queries = vec![];
    for f in &files {
        let text = read(f)?;
        // Among several files, one can be the schema.
        if files.len() > 1 && syntax::parse(&text).is_ok_and(|p| p.main.is_none()) {
            continue;
        }
        let checked = Program::new(&schema, &text).compile().inspect_err(|p| {
            if files.len() > 1 && !p.in_schema && !json_errors() {
                eprintln!("in {}:", f.display());
            }
        })?;
        queries.push((f.file_name().unwrap_or_default().to_string_lossy().into_owned(), checked));
    }
    Ok((queries, given))
}

async fn tests(queries: Queries) -> std::result::Result<(), Box<Problem>> {
    let (mut all, mut failed) = (0, 0);
    for (file, q) in queries.iter().filter(|q| !q.1.tests.is_empty()) {
        println!("{file}");
        for t in &q.tests {
            all += 1;
            let wrong = match t.run(q, Options::default()).await {
                Ok(None) => {
                    println!("  passed  {}", t.name);
                    continue;
                }
                Ok(Some(m)) => m,
                Err(e) => e.to_string(),
            };
            failed += 1;
            println!("  FAILED  {}", t.name);
            wrong.lines().for_each(|l| println!("    {l}"));
        }
    }
    if all == 0 {
        let m = "there are no tests here; one looks like `test \"no orders yet\" { given orders = []  expect [] }`";
        return Err(usage(m).into());
    }
    let s = if all == 1 { "" } else { "s" };
    if failed > 0 {
        return Err(Error::Usage(format!("{failed} of {all} test{s} failed")).into());
    }
    println!("{all} test{s} passed");
    Ok(())
}

/// Prints a SQL query as Rustle.
fn from_sql(mut args: impl Iterator<Item = String>) -> Result<()> {
    let (mut query, mut schema, mut flavour) = (None, None, Flavour::Any);
    while let Some(a) = args.next() {
        let mut value = || args.next().ok_or_else(|| usage(format!("`{a}` needs a value")));
        match a.as_str() {
            "--schema" => schema = Some(PathBuf::from(value()?)),
            "--from" => {
                let v = value()?;
                flavour = Flavour::named(&v)
                    .ok_or_else(|| usage(format!("`--from` is postgres, mysql or sqlite, and not `{v}`")))?;
            }
            n if n.starts_with("--") => return Err(usage("`from-sql` only takes `--schema` and `--from`")),
            _ if query.is_some() => return Err(usage("give one SQL file at a time")),
            _ => query = Some(a),
        }
    }
    let sql = match query.as_deref() {
        None => return Err(usage("which SQL? Give a file, or `-` to read it from standard input")),
        Some("-") => {
            let mut s = String::new();
            std::io::stdin().read_to_string(&mut s).map_err(|e| usage(format!("can't read standard input: {e}")))?;
            s
        }
        Some(f) => read(Path::new(f))?,
    };
    let schema = schema.ok_or_else(|| usage("which schema? Give it with `--schema`; `rustle init` drafts one"))?;
    print!("{}", sql::translate(&read(&schema)?, &sql, flavour)?);
    Ok(())
}

async fn go(args: Vec<String>) -> std::result::Result<(), Box<Problem>> {
    let mut args = args.into_iter();
    let command = args.next().unwrap_or("--help".into());
    if matches!(command.as_str(), "--help" | "-h" | "help") || args.as_slice().iter().any(|a| a == "--help") {
        println!("{HELP}");
        return Ok(());
    }
    if matches!(command.as_str(), "--version" | "-V" | "version") {
        println!("rustle {}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if command == "lsp" {
        let schema = match (args.next().as_deref(), args.next(), args.next()) {
            // Editors may say which way to talk; there is one.
            (None | Some("--stdio"), None, None) => None,
            (Some("--schema"), Some(f), None) => Some(std::path::absolute(&f).unwrap_or(f.into())),
            _ => return Err(usage("`lsp` only takes `--schema`").into()),
        };
        let well = lsp::serve(std::io::BufReader::new(std::io::stdin()), std::io::stdout(), schema);
        std::process::exit(if well { 0 } else { 1 });
    }
    if command == "from-sql" {
        return Ok(from_sql(args)?);
    }
    if command == "guide" {
        print!("{GUIDE}");
        return Ok(());
    }
    if !matches!(
        command.as_str(),
        "run" | "check" | "explain" | "init" | "mcp" | "metrics" | "why" | "ask" | "types" | "test"
    ) {
        return Err(usage(format!("unknown command `{command}`")).into());
    }
    let (mut query, mut schema, mut data): (Option<PathBuf>, Option<PathBuf>, Vec<PathBuf>) = (None, None, vec![]);
    let (mut options, mut check) = (Options::default(), true);
    let mut embed = None;
    let (mut params, mut asking) = (HashMap::new(), HashMap::new());
    let (why, ask) = (command == "why", command == "ask");
    let (mut table, mut model, mut at_most, mut at_once) = (None, None, None, 4);
    let (run, mut format, mut out, mut rows) = (command == "run", None, None, None);
    let (mut field, mut at, mut show, mut as_json) = (None, vec![], 20, false);
    if command == "types" {
        let to = |name: &str, v: &str| match (name, Language::named(v)) {
            ("to", Some(l)) => Ok(l),
            ("to", None) => Err(usage(format!("`--to` takes typescript, python or rust, not `{v}`"))),
            _ => Err(usage("`types` only takes `--to` and `--schema`")),
        };
        let (queries, to) = several(args, to)?;
        let to = to.ok_or_else(|| usage("types in which language? Give it with `--to`"))?;
        if queries.is_empty() {
            return Err(usage(NONE).into());
        }
        print!("{}", rustle_lang::types::write(to, &queries));
        return Ok(());
    }
    if command == "test" {
        return tests(several(args, |_, _| Err::<(), _>(usage("`test` only takes `--schema`")))?.0).await;
    }
    if command == "mcp" {
        options.memory = Some(4 << 30);
        options.limits.time = Some(Duration::from_secs(30));
        options.limits.read = Some(10 << 30);
    }
    while let Some(a) = args.next() {
        let Some(name) = a.strip_prefix("--") else {
            if why && query.is_some() {
                if let Some((n, v)) = a.split_once('=') {
                    at.push((n.to_string(), v.to_string()));
                } else if field.replace(a).is_some() {
                    return Err(usage("ask about one field at a time").into());
                }
                continue;
            }
            if ask && query.is_some() {
                if table.replace(a).is_some() {
                    return Err(usage("ask for one table at a time, or for all").into());
                }
                continue;
            }
            if query.replace(a.into()).is_some() {
                return Err(usage("give one query file").into());
            }
            continue;
        };
        if name == "json-errors" {
            continue; // `main` prints them
        }
        if why && name == "json" {
            as_json = true;
            continue;
        }
        if name == "no-check" {
            check = false;
            continue;
        }
        let v = args.next().ok_or_else(|| usage(format!("`--{name}` needs a value")))?;
        match name {
            "schema" => schema = Some(v.into()),
            "data" => data.push(match v.strip_prefix("env:") {
                Some(n) => std::env::var(n).map_err(|_| usage(format!("the variable `{n}` isn't set")))?.into(),
                None => v.into(),
            }),
            "embed" => embed = Some(v),
            "memory" => options.memory = limit(&v, size)?,
            "max-time" => options.limits.time = limit(&v, time)?,
            "max-read" => options.limits.read = limit(&v, size)?.map(|n| n as u64),
            "max-rows" => {
                let rows = |v: &str| v.parse().map_err(|_| usage("`--max-rows` needs a whole number"));
                options.limits.rows = limit(&v, rows)?;
            }
            "threads" => {
                // Each one takes memory, so far more than any machine can use would end the program.
                let n = v.parse().ok().filter(|n| (1..=1024).contains(n));
                options.threads = Some(n.ok_or_else(|| usage("`--threads` needs a number from 1 to 1024"))?);
            }
            "model" if ask => model = Some(v),
            "at-most" if ask => {
                at_most = Some(v.parse().map_err(|_| usage("`--at-most` needs a whole number"))?);
            }
            "at-once" if ask => {
                let n = v.parse().ok().filter(|n| *n > 0);
                at_once = n.ok_or_else(|| usage("`--at-once` needs a number above zero"))?;
            }
            "show" if why => show = v.parse().map_err(|_| usage("`--show` needs a whole number"))?,
            "format" if run => format = Some(v),
            "out" if run => out = Some(v),
            "show" if run => rows = Some(v),
            who if who.contains('.') => {
                asking.insert(name.replace('-', "_"), v);
            }
            _ => {
                params.insert(name.replace('-', "_"), v);
            }
        }
    }
    if let Some(m) = options.memory {
        free_soon(m);
    }
    if command == "init" {
        if query.is_some() || schema.is_some() || !params.is_empty() || !asking.is_empty() {
            return Err(usage("`init` only takes `--data`, `--memory` and `--threads`").into());
        }
        let db = open(data, ".".into(), options)?;
        watch(&db);
        print!("{}", db.draft().await?);
        return Ok(());
    }
    let schema = schema.map(|s| read(&s)).transpose()?;
    if command == "metrics" {
        if query.is_some() || !params.is_empty() || !asking.is_empty() || !data.is_empty() {
            return Err(usage("`metrics` only takes `--schema`").into());
        }
        let schema = schema.ok_or_else(|| usage("which schema? Give it with `--schema`"))?;
        for m in Program::new(&schema, "1").compile()?.metrics {
            println!("{}", m.json());
        }
        return Ok(());
    }
    if command == "mcp" {
        if query.is_some() || !params.is_empty() {
            return Err(usage("`mcp` takes no query and no parameters; the assistant gives those").into());
        }
        let schema = match schema {
            Some(s) => s,
            // The limits are for queries. This reads everything once.
            None => {
                open(data.clone(), ".".into(), Options { limits: Limits::default(), ..options.clone() })?
                    .draft()
                    .await?
            }
        };
        let mut db = open(data, ".".into(), options)?;
        db.check = check;
        db.asking = asking;
        db.embed = embed;
        return Ok(mcp::serve(db, schema).await?);
    }
    let query = query.ok_or_else(|| usage("which query?"))?;
    let (schema, mut text) = (schema.unwrap_or_default(), read(&query)?);
    // A schema has no query of its own.
    if ask && syntax::parse(&text).is_ok_and(|p| p.main.is_none()) {
        text += "\n1";
    }
    let checked = Program::new(&schema, &text).compile()?;
    if command == "check" {
        println!("{}", checked.shown);
        return Ok(());
    }
    let here = query.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let mut db = open(data, here.into(), options)?;
    db.check = check;
    db.asking = asking;
    db.embed = embed;
    watch(&db);
    if ask {
        if !params.is_empty() || !db.asking.is_empty() {
            return Err(usage("`ask` takes no parameters, and nobody to ask for: the answers are for everyone").into());
        }
        let model = model.map(|command| Model { command, at_most, at_once });
        return Ok(answers(&db, &checked, table.as_deref(), model).await?);
    }
    if why {
        let answer = db.why(&checked, &params, field.as_deref(), &at, show).await?;
        if as_json {
            println!("{}", answer.json());
        } else {
            println!("{answer}");
        }
        return Ok(());
    }
    // A query may have a parameter by one of these names, and then that's what is meant.
    for (name, v) in [("format", &mut format), ("out", &mut out), ("show", &mut rows)] {
        if checked.params.iter().any(|p| p.0 == name) {
            params.extend(v.take().map(|v| (name.to_string(), v)));
        }
    }
    if run {
        let show = match rows.as_deref() {
            Some("all") => None,
            // The engine counts rows in numbers with a sign.
            Some(n) => {
                let n: usize = n.parse().map_err(|_| usage("`--show` needs a whole number, or `all`"))?;
                Some(n.min(i64::MAX as usize - 1))
            }
            None if out.is_none() => Some(100),
            None => None,
        };
        let format = match (format, &out) {
            (Some(f), _) => Some(
                Format::named(&f)
                    .ok_or_else(|| usage(format!("`--format` takes table, json, csv or parquet, not `{f}`")))?,
            ),
            (None, Some(f)) => Some(Format::of(Path::new(f)).ok_or_else(|| {
                usage(format!("which format is `{f}`? End its name in .csv, .parquet or .json, or give `--format`"))
            })?),
            (None, None) => None,
        };
        return Ok(write(&db, &checked, &params, format, out.map(PathBuf::from), show).await?);
    }
    let plan = db.plan(&checked, &params).await?;
    print!("{}", db.explain(plan).await?);
    Ok(())
}

/// A file that isn't whole yet, to remove if the program ends early.
static UNFINISHED: Mutex<Option<PathBuf>> = Mutex::new(None);

fn clean() {
    if let Some(p) = UNFINISHED.lock().unwrap_or_else(|e| e.into_inner()).take() {
        std::fs::remove_file(p).ok();
    }
}

/// Waits until somebody stops the program, and leaves no half of a file behind.
async fn stopped() {
    #[cfg(unix)]
    let ended = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut s) => _ = s.recv().await,
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let ended = std::future::pending::<()>();
    let code = tokio::select! {
        r = tokio::signal::ctrl_c() => match r {
            Ok(()) => 130,
            Err(_) => return,
        },
        _ = ended => 143,
    };
    clean();
    std::process::exit(code);
}

/// Standard output, for a program that may stop reading, as `head` does. There is nothing left to do then.
struct Screen(std::io::Stdout);

impl Screen {
    fn heard<T>(r: std::io::Result<T>) -> std::io::Result<T> {
        if r.as_ref().is_err_and(|e| e.kind() == std::io::ErrorKind::BrokenPipe) {
            std::process::exit(0);
        }
        r
    }
}

impl std::io::Write for Screen {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        Screen::heard(self.0.write(b))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Screen::heard(self.0.flush())
    }
}

/// Runs a query and writes what it gives, to a file or to standard output.
async fn write(
    db: &Database,
    q: &Checked,
    params: &HashMap<String, String>,
    format: Option<Format>,
    file: Option<PathBuf>,
    show: Option<usize>,
) -> Result<()> {
    let terminal = file.is_none() && std::io::stdout().is_terminal();
    let format = format.unwrap_or(if terminal { Format::Table } else { Format::Json });
    format.holds(&q.schema, &q.ty)?;
    if terminal && format == Format::Parquet {
        return Err(usage("Parquet isn't for reading in a terminal; give a file with `--out`"));
    }
    let width = terminal.then(|| terminal_size::terminal_size().map(|(w, _)| w.0 as usize)).flatten();
    let room = Room { rows: show, width, memory: db.memory() };
    let Some(file) = file else {
        let out = BufWriter::new(Screen(std::io::stdout()));
        return db.write(q, params, format, out, room).await.map(drop);
    };
    let wrong = |e: std::io::Error| Error::Data(format!("can't write {}: {e}", file.display()));
    // A link stays one, and what it leads to is written.
    let to = file.canonicalize().unwrap_or(file.clone());
    if let Some(t) = db.stored(&q.schema, &to) {
        return Err(Error::Usage(format!("{} holds {t}; write to another file", file.display())));
    }
    let old = std::fs::metadata(&to).ok();
    if old.as_ref().is_some_and(|m| !m.is_file()) {
        let out = std::fs::OpenOptions::new().write(true).open(&to).map_err(wrong)?;
        return db.write(q, params, format, BufWriter::new(out), room).await.map(drop);
    }
    // Under another name until it is whole, so a query that fails halfway doesn't leave half a file, or replace one.
    let name = to.file_name().ok_or_else(|| usage("`--out` needs the name of a file"))?;
    let part = to.with_file_name(format!("{}.{}.part", name.to_string_lossy(), std::process::id()));
    tokio::spawn(stopped());
    let out = std::fs::File::create(&part).map_err(wrong)?;
    *UNFINISHED.lock().unwrap() = Some(part.clone());
    drop(db.write(q, params, format, BufWriter::new(out), room).await?);
    if let Some(m) = old {
        std::fs::set_permissions(&part, m.permissions()).ok();
    }
    std::fs::rename(&part, &to).map_err(wrong)?;
    UNFINISHED.lock().unwrap().take();
    Ok(())
}

/// Whether new memory may come in blocks of 2 MB. The system clears a whole block when the first byte of it is used. That
/// can be most of the work for a small query, while for a large one such blocks save up to a fifth of its time.
fn big_pages(yes: bool) {
    #[cfg(target_os = "linux")]
    // SAFETY: this only sets a flag of the process.
    unsafe {
        libc::prctl(libc::PR_SET_THP_DISABLE, !yes as libc::c_ulong, 0, 0, 0);
    }
}

/// Gives freed memory back to the system sooner than after a second, since the limit is about what the program holds. At
/// once is slower by a few percent, so that is for small limits, where a little more memory matters.
fn free_soon(limit: usize) {
    /// `mi_option_purge_delay`, which the crate has no name for.
    const DELAY: libmimalloc_sys::mi_option_t = 15;
    let ms = if limit < 1 << 30 { 0 } else { 10 };
    // SAFETY: this only sets a number that the allocator reads.
    unsafe { libmimalloc_sys::mi_option_set(DELAY, ms) }
}

/// How much memory the program uses, apart from files. `None` if the system doesn't say.
fn used() -> Option<usize> {
    let pages = std::fs::read_to_string("/proc/self/statm").ok()?;
    let mut pages = pages.split(' ').skip(1).map(|n| n.parse::<usize>());
    let (all, files) = (pages.next()?.ok()?, pages.next()?.ok()?);
    Some(all.saturating_sub(files) << 12)
}

fn main() {
    // Planning recurses once per nested stage, so give it room. It is only used where it is needed.
    let work = || {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().thread_stack_size(256 << 20).build();
        rt.expect("can't start threads").block_on(async { go(arguments()?).await })
    };
    big_pages(false);
    let (done, wait) = mpsc::channel::<()>();
    let work = std::thread::Builder::new().stack_size(256 << 20).spawn(move || {
        let _done = done;
        work()
    });
    // Looks for a tenth of a second at most. What still runs by then is large, or has nothing to do with queries.
    let mut looks = 0;
    while wait.recv_timeout(Duration::from_millis(2)) == Err(mpsc::RecvTimeoutError::Timeout) {
        looks += 1;
        if looks == 50 || used().is_none_or(|bytes| bytes > 12 << 20) {
            big_pages(true);
            break;
        }
    }
    let result = work.unwrap().join();
    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => fail(&e),
        Err(_) => {
            clean();
            std::process::exit(2)
        }
    }
}
