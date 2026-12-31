//! Runs many queries in one process, for the comparison tests in `tests/differential`.
//! With `EAGER` set, small tables are treated like large ones.
//! Each line of input is a JSON object with `src`, `data`, `params` and perhaps `asking`, or `why` with `field` and `at`,
//! `check` as `false` to trust the data,
//! or a `format` to write it in, perhaps to the file `out`, or else a SQL query to translate as `sql`, with its `schema` and `flavour`; each line of output has `rows` or `error`.
use rustle_lang::output::{Format, Room};
use rustle_lang::sql::{Flavour, translate};
use rustle_lang::{Database, Options, compile};
use std::collections::HashMap;
use std::io::BufRead;

async fn one(job: &serde_json::Value) -> rustle_lang::error::Result<String> {
    if let Some(sql) = job["sql"].as_str() {
        let flavour = Flavour::named(job["flavour"].as_str().unwrap()).unwrap_or(Flavour::Any);
        let t = translate(job["schema"].as_str().unwrap(), sql, flavour)?;
        return Ok(serde_json::json!({ "text": t.text, "notes": t.notes }).to_string());
    }
    let q = compile(job["src"].as_str().unwrap())?;
    let params: HashMap<String, String> = serde_json::from_value(job["params"].clone()).unwrap();
    let memory = job["memory"].as_u64().map(|m| m as usize);
    let mut db = Database::open(
        job["data"].as_str().unwrap(),
        Options {
            memory,
            threads: Some(job["threads"].as_u64().unwrap_or(2) as usize),
            eager: std::env::var_os("EAGER").is_some(),
            ..Options::default()
        },
    )?;
    db.check = job["check"].as_bool().unwrap_or(true);
    if let Some(who) = job.get("asking") {
        db.asking = serde_json::from_value(who.clone()).unwrap();
    }
    if let Some(w) = job.get("why") {
        let at: Vec<(String, String)> = serde_json::from_value(w["at"].clone()).unwrap();
        return Ok(db.why(&q, &params, w["field"].as_str(), &at, 10_000).await?.json());
    }
    if let Some(f) = job["format"].as_str() {
        let bytes = db.write(&q, &params, Format::named(f).unwrap(), vec![], Room::default()).await?;
        let text = match job["out"].as_str() {
            Some(p) => std::fs::write(p, bytes).map(|()| String::new()).unwrap(),
            None => String::from_utf8(bytes).unwrap(),
        };
        return Ok(serde_json::json!({ "text": text, "type": q.ty.to_string() }).to_string());
    }
    let plan = db.plan(&q, &params).await?;
    db.json(plan).await
}

/// The same as `rustle` has, so that measuring this says something about that.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    let work = || {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().thread_stack_size(16 << 20).build().unwrap();
        for line in std::io::stdin().lock().lines() {
            let job = serde_json::from_str(&line.unwrap()).unwrap();
            // Rows pass through as text, because parsing them would round the decimals.
            let run = std::panic::AssertUnwindSafe(|| rt.block_on(one(&job)));
            let result = std::panic::catch_unwind(run)
                .unwrap_or_else(|_| Err(rustle_lang::error::Error::Engine("panicked".into())));
            match result {
                Ok(rows) => println!("{{\"rows\": [{}]}}", rows.trim_end().replace('\n', ",")),
                Err(e) => println!("{}", serde_json::json!({ "error": e.to_string() })),
            }
        }
    };
    std::thread::Builder::new().stack_size(64 << 20).spawn(work).unwrap().join().unwrap();
}
