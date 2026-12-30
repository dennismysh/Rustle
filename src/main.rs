use rustle_lang::error::{Error, Result};
use rustle_lang::{Database, GUIDE, Limits, Options, Problem, Program, mcp, write_json};
use std::collections::HashMap;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

const HELP: &str = "\
Rustle: a typed relational query language

  rustle run QUERY.rustle [options]      run a query, printing one JSON object per row
  rustle check QUERY.rustle [options]    print the type of the result without reading data
  rustle explain QUERY.rustle [options]  print the plan DataFusion would run
  rustle why QUERY.rustle [FIELD] [NAME=VALUE ...] [options]
                                         show the rows behind a number in the result: which field it is in, and
                                         values that pick its row, as in `why sales.rustle total month=2026-01-01`
  rustle init --data PLACE               draft a schema for the tables there, to save as a .rustle file
  rustle metrics --schema FILE           list the metrics a schema defines, one JSON object each
  rustle guide                           print a short guide to the language, for people and AI assistants
  rustle mcp [options]                   serve the tables to an AI assistant over MCP, on standard input and output

  --schema FILE     read this file before the query
  --data PLACE      where the tables are (default: the query's folder); repeat it for several places
                      DIR                      a folder with TABLE.parquet and TABLE.csv
                      postgres://user@host/db  a database; also mysql:// and sqlite:FILE
                      env:NAME                 an address kept in the environment variable NAME
  --memory SIZE     memory for joins, sorts and grouping, such as 500MB or 2GB
  --threads N       how many threads to use (default: one per core)
  --max-time TIME   stop a run after this long, such as 30s, 5m or 500ms
  --max-read SIZE   stop before reading more than this, such as 10GB
  --max-rows N      stop after this many rows of the result
                      `mcp` starts with 30s, 10GB and 4GB of memory for each query; `none` lifts a limit
  --show N          for `why`: how many rows to show of each total (default: 20)
  --json            for `why`: print one JSON object
  --json-errors     print a mistake as JSON, with its place and a suggested fix
  --no-check        skip checking keys, references and missing values
  --embed COMMAND   turn text given for a `Vector` parameter into one: the command gets the text on standard input
                    and prints a list of numbers
  --user.NAME VALUE say who is asking, for a schema with `asking user { … }` and rules about which rows they see
  --NAME VALUE      set the parameter NAME; min_total can be written --min-total";

fn usage(m: impl std::fmt::Display) -> Error {
    Error::Usage(format!("{m}; run `rustle --help` for the options"))
}

/// Joins and grouping allocate a lot from several threads at once, which the system's allocator is slow at.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn read(p: &Path) -> Result<String> {
    std::fs::read_to_string(p).map_err(|e| Error::Data(format!("can't read {}: {e}", p.display())))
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

fn fail(p: &Problem) -> ! {
    if std::env::args().any(|a| a == "--json-errors") {
        eprintln!("{}", p.json());
    } else {
        eprintln!("{p}");
    }
    std::process::exit(1)
}

async fn go(args: Vec<String>) -> std::result::Result<(), Box<Problem>> {
    let mut args = args.into_iter();
    let command = args.next().unwrap_or("--help".into());
    if matches!(command.as_str(), "--help" | "-h" | "help") {
        println!("{HELP}");
        return Ok(());
    }
    if command == "guide" {
        print!("{GUIDE}");
        return Ok(());
    }
    if !matches!(command.as_str(), "run" | "check" | "explain" | "init" | "mcp" | "metrics" | "why") {
        return Err(usage(format!("unknown command `{command}`")).into());
    }
    let (mut query, mut schema, mut data): (Option<PathBuf>, Option<PathBuf>, Vec<PathBuf>) = (None, None, vec![]);
    let (mut options, mut check) = (Options::default(), true);
    let mut embed = None;
    let (mut params, mut asking) = (HashMap::new(), HashMap::new());
    let why = command == "why";
    let (mut field, mut at, mut show, mut as_json) = (None, vec![], 20, false);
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
                let n = v.parse().ok().filter(|n| *n > 0);
                options.threads = Some(n.ok_or_else(|| usage("`--threads` needs a number above zero"))?);
            }
            "show" if why => show = v.parse().map_err(|_| usage("`--show` needs a whole number"))?,
            who if who.contains('.') => {
                asking.insert(name.replace('-', "_"), v);
            }
            _ => {
                params.insert(name.replace('-', "_"), v);
            }
        }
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
    let checked = Program::new(&schema.unwrap_or_default(), &read(&query)?).compile()?;
    if command == "check" {
        println!("{}", checked.ty);
        return Ok(());
    }
    let here = query.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let mut db = open(data, here.into(), options)?;
    db.check = check;
    db.asking = asking;
    db.embed = embed;
    watch(&db);
    if why {
        let answer = db.why(&checked, &params, field.as_deref(), &at, show).await?;
        if as_json {
            println!("{}", answer.json());
        } else {
            println!("{answer}");
        }
        return Ok(());
    }
    let plan = db.plan(&checked, &params).await?;
    if command == "explain" {
        print!("{}", db.explain(plan).await?);
        return Ok(());
    }
    let mut out = BufWriter::new(std::io::stdout().lock());
    db.run(plan, |b| write_json(&b, &mut out)).await?;
    Ok(out.flush().map_err(|e| Error::Engine(e.to_string()))?)
}

fn main() {
    // Planning recurses once per nested stage, so give it room. It is only used where it is needed.
    let work = || {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().thread_stack_size(256 << 20).build();
        rt.expect("can't start threads").block_on(go(std::env::args().skip(1).collect()))
    };
    let result = std::thread::Builder::new().stack_size(256 << 20).spawn(work).unwrap().join();
    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => fail(&e),
        Err(_) => std::process::exit(2),
    }
}
