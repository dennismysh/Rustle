//! Rustle: a typed relational query language that runs on Apache DataFusion.
//!
//! Text becomes a syntax tree (`syntax`), then a checked core form (`check`, `core`), then a
//! DataFusion plan (`plan`), which `exec` runs over the files that `store` opened.
//! Only `plan`, `exec` and `store` know about DataFusion.
pub mod check;
pub mod core;
pub mod error;
pub mod exec;
pub mod plan;
pub mod store;
pub mod syntax;

use check::{Checked, Schema, Ty};
use core::Core;
use datafusion::arrow::array::RecordBatch;
use datafusion::logical_expr::LogicalPlan;
use error::{Error, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use syntax::ast::Lit;

pub use exec::Options;

/// Folders of files and databases to query.
pub struct Database {
    engine: exec::Engine,
    places: Vec<PathBuf>,
    /// Look for repeated keys, missing values and broken references before the first query.
    pub check: bool,
}

/// Parses and checks a program without touching any data.
pub fn compile(src: &str) -> Result<Checked> {
    check::check(&syntax::parse(src)?)
}

impl Database {
    /// Opens a folder of files, or a database by its address: `postgres://`, `mysql://`, `sqlite:` or a `.db` file.
    pub fn open(dir: impl Into<PathBuf>, options: Options) -> Result<Database> {
        Ok(Database { engine: exec::Engine::new(options)?, places: vec![dir.into()], check: true })
    }

    /// Looks for tables here as well. Each table has to be in one place only.
    pub fn also(&mut self, place: impl Into<PathBuf>) {
        self.places.push(place.into());
    }

    /// Drafts a schema for everything stored here, as text to save in a `.rustle` file.
    pub async fn draft(&self) -> Result<String> {
        store::draft(&self.engine, self.places.clone()).await
    }

    /// Plans a query, opening the tables it needs. Parameters are given as text.
    pub async fn plan(&self, q: &Checked, params: &HashMap<String, String>) -> Result<LogicalPlan> {
        let mut given = HashMap::new();
        for (n, ty, default) in &q.params {
            match (params.get(n), default) {
                (Some(text), _) => given.insert(n.clone(), parameter(&q.schema, n, ty, text)?),
                (None, Some(c)) => given.insert(n.clone(), c.clone()),
                (None, None) if matches!(ty, Ty::Option(_)) => given.insert(n.clone(), Core::None),
                (None, None) => {
                    return Err(Error::Data(format!("the parameter `{n}` has no value; add `--{n} VALUE`")));
                }
            };
        }
        if let Some(n) = params.keys().find(|n| !q.params.iter().any(|p| p.0 == **n)) {
            return Err(Error::Data(format!("this query has no parameter `{n}`")));
        }
        let mut store = store::Store::new(self.places.clone());
        let mut open = HashMap::new();
        loop {
            match plan::plan(&q.schema, &open, &given, &q.main, &q.ty) {
                Ok(p) => {
                    if self.check {
                        store.check_references(&self.engine, &q.schema, &open).await?;
                    }
                    return Ok(p);
                }
                Err(plan::Failure::Error(e)) => return Err(e),
                Err(plan::Failure::Open(t)) => {
                    let s = store.open(&self.engine, &q.schema, &t, self.check).await?;
                    open.insert(t, s);
                }
            }
        }
    }

    /// Runs a plan, handing over the rows in batches.
    pub async fn run(&self, plan: LogicalPlan, each: impl FnMut(RecordBatch) -> Result<()>) -> Result<()> {
        self.engine.run(plan, each).await
    }

    /// Runs a plan and returns its rows as one JSON object per line.
    pub async fn json(&self, plan: LogicalPlan) -> Result<String> {
        let mut out = vec![];
        self.run(plan, |b| write_json(&b, &mut out)).await?;
        Ok(String::from_utf8(out).expect("JSON is valid text"))
    }

    pub async fn explain(&self, plan: LogicalPlan) -> Result<String> {
        self.engine.explain(plan).await
    }
}

pub fn write_json(b: &RecordBatch, out: &mut impl std::io::Write) -> Result<()> {
    use datafusion::arrow::json::{WriterBuilder, writer::LineDelimited};
    let mut w = WriterBuilder::new().with_explicit_nulls(true).build::<_, LineDelimited>(out);
    w.write(b).and_then(|_| w.finish()).map_err(|e| Error::Engine(e.to_string()))
}

fn parameter(schema: &Schema, name: &str, ty: &Ty, text: &str) -> Result<Core> {
    use syntax::literal::*;
    let bad = || Error::Data(format!("`--{name}` must be a `{ty}`, not `{text}`"));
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
        Ty::Id(_) | Ty::Loose(_) => int().map_or_else(|| Lit::Text(text.into()), Lit::Int),
        Ty::Enum(e) => {
            let i = schema.cases(e).iter().position(|c| c == text).ok_or_else(bad)?;
            return Ok(Core::Case(e.clone(), i as u32));
        }
        _ => return Err(Error::Unsupported(format!("a parameter of type `{ty}`"))),
    };
    Ok(Core::Lit(l))
}
