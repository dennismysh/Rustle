//! Rustle for a web page. Everything runs in the page itself, on files that never leave it.
//!
//! Each answer is JSON text. Rows stay as Rustle prints them, because JavaScript would round long decimals.
use rustle_lang::check::{Checked, Schema, Ty};
use rustle_lang::error::{Error, Result};
use rustle_lang::{Database, Files, Options, Problem, Program};
use serde_json::{Value, json};
use std::collections::HashMap;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = console)]
    fn error(message: &str);
}

#[wasm_bindgen(start)]
fn start() {
    std::panic::set_hook(Box::new(|p| error(&p.to_string())));
}

/// Rows and text enough to look at.
const BYTES: usize = 2_000_000;

/// A page can have 4 GB at most. Running out of it ends the engine without a word.
const MEMORY: usize = 2 << 30;

fn options() -> Options {
    Options { threads: Some(1), eager: false, memory: Some(MEMORY), ..Options::default() }
}

fn wait<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    let rt = tokio::runtime::Builder::new_current_thread().build().map_err(|e| Error::Engine(e.to_string()))?;
    rt.block_on(work)
}

fn answer(r: std::result::Result<Value, Box<Problem>>) -> String {
    r.unwrap_or_else(|p| json!({ "problem": p.json() })).to_string()
}

/// A type as a page needs it to lay out a value.
fn shape(schema: &Schema, ty: &Ty) -> Value {
    match ty {
        Ty::Option(t) => shape(schema, t),
        Ty::Coll(c) => json!({ "kind": if c.list { "list" } else { "set" }, "of": shape(schema, &c.elem) }),
        Ty::Row(_) | Ty::Record(_) => {
            let r = schema.record(ty).unwrap();
            let fields = r.fields.iter().filter(|f| !r.virt.contains(&f.0));
            let fields = fields.map(|(n, t)| json!({ "name": n, "type": t.to_string(), "shape": shape(schema, t) }));
            json!({ "kind": "record", "fields": fields.collect::<Vec<_>>() })
        }
        Ty::Int | Ty::Decimal | Ty::Auto | Ty::Duration => json!({ "kind": "number" }),
        Ty::Json => json!({ "kind": "json" }),
        _ => json!({ "kind": "value" }),
    }
}

fn open(names: &[(String, &Ty, bool)]) -> Value {
    names.iter().map(|(n, t, needed)| json!({ "name": n, "type": t.to_string(), "needed": needed })).collect()
}

fn about(q: &Checked) -> Value {
    let needed = |t: &Ty| !matches!(t, Ty::Option(_));
    let params: Vec<_> = q.params.iter().map(|(n, t, d)| (n.clone(), t, d.is_none() && needed(t))).collect();
    let asking: Vec<_> = q.asking.iter().map(|(n, t)| (n.clone(), t, needed(t))).collect();
    json!({
        "type": q.ty.to_string(), "shape": shape(&q.schema, &q.ty), "tests": q.tests.len(),
        "params": open(&params), "asking": open(&asking),
    })
}

/// The files that someone queries.
#[wasm_bindgen]
#[derive(Default)]
pub struct Playground {
    files: Vec<(String, bytes::Bytes)>,
}

#[wasm_bindgen]
impl Playground {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Playground {
        Playground::default()
    }

    /// Adds a file, in place of any with the same name.
    pub fn put(&mut self, name: String, bytes: Vec<u8>) {
        self.remove(&name);
        self.files.push((name, bytes.into()));
    }

    pub fn remove(&mut self, name: &str) {
        self.files.retain(|f| f.0 != name);
    }

    async fn database(&self) -> Result<Database> {
        Database::of(Files::new(self.files.iter().cloned()).await?, options())
    }

    /// A schema for the files, as text.
    pub fn draft(&self) -> String {
        let draft = wait(async { self.database().await?.draft().await });
        answer(draft.map(|s| json!({ "schema": s })).map_err(Box::from))
    }

    /// The type of a query and what it leaves open, or what is wrong with it.
    pub fn check(&self, schema: &str, query: &str) -> String {
        answer(Program::new(schema, query).compile().map(|q| about(&q)))
    }

    /// Runs a query for its first rows. `given` has the values it leaves open, by name.
    pub fn run(&self, schema: &str, query: &str, given: &str, rows: usize) -> String {
        answer(self.rows(schema, query, given, rows))
    }

    fn rows(&self, schema: &str, query: &str, given: &str, most: usize) -> std::result::Result<Value, Box<Problem>> {
        let q = Program::new(schema, query).compile()?;
        let given: HashMap<String, String> =
            serde_json::from_str(given).map_err(|e| Error::Usage(format!("the values given: {e}")))?;
        let (asking, params) = given.into_iter().partition(|(n, _)| q.asking.iter().any(|a| a.0 == *n));
        let (rows, more) = wait(async {
            let mut db = self.database().await?;
            db.asking = asking;
            let plan = db.plan(&q, &params).await?;
            db.first(plan, most, BYTES).await
        })?;
        let mut out = about(&q);
        out["rows"] = rows.into();
        out["more"] = more.into();
        Ok(out)
    }

    /// Runs the tests that stand beside a query.
    pub fn test(&self, schema: &str, query: &str) -> String {
        answer(Program::new(schema, query).compile().map(|q| {
            let one = |t: &rustle_lang::test::Test| {
                let wrong = wait(t.run(&q, options())).unwrap_or_else(|e| Some(e.to_string()));
                json!({ "name": t.name, "wrong": wrong })
            };
            json!({ "tests": q.tests.iter().map(one).collect::<Vec<_>>() })
        }))
    }
}
