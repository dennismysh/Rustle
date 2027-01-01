//! Rustle as an extension of Postgres: `select * from rustle('orders | where status == Paid | count')`.
//!
//! The query is checked against a schema, as everywhere. Then Postgres runs it as SQL (`rustle_lang::inside`), or
//! Rustle's own engine does.
mod bridge;
mod receive;

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use rustle_lang::check::Checked;
use rustle_lang::error::Error;
use rustle_lang::inside::Form;
use rustle_lang::{Database, Options, Program};
use std::collections::HashMap;

::pgrx::pg_module_magic!(name, version);

/// Gives memory back after a query, which a connection that lives for days needs. What Postgres allocates isn't touched.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// How much Rustle's own engine may use in one query.
static THREADS: GucSetting<i32> = GucSetting::<i32>::new(3);
static MEMORY: GucSetting<i32> = GucSetting::<i32>::new(512);
/// Whether the SQL works out the totals of each row, of all keys at once, or whichever Postgres expects to cost less.
static TOTALS: GucSetting<Option<std::ffi::CString>> = GucSetting::<Option<std::ffi::CString>>::new(Some(c"auto"));
/// From what cost on a query runs in Rustle's own engine, if nobody said which to use. Below this Postgres wins: it finds a
/// few rows with an index, or adds up a table with several workers, before Rustle has started its threads.
static LARGE: GucSetting<i32> = GucSetting::<i32>::new(50_000);

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    /// `mi_option_purge_delay`, which the crate has no name for: how long to keep memory that nobody uses.
    const DELAY: libmimalloc_sys::mi_option_t = 15;
    // SAFETY: this only sets a number that the allocator reads.
    unsafe { libmimalloc_sys::mi_option_set(DELAY, 0) };
    let flags = GucFlags::default();
    let (name, short) = (c"rustle.threads", c"Threads of Rustle's engine in one query.");
    GucRegistry::define_int_guc(name, short, c"", &THREADS, 1, 256, GucContext::Userset, flags);
    let (name, short) = (c"rustle.memory", c"Memory of Rustle's engine in one query.");
    GucRegistry::define_int_guc(
        name,
        short,
        c"",
        &MEMORY,
        64,
        i32::MAX / 2,
        GucContext::Userset,
        flags | GucFlags::UNIT_MB,
    );
    let (name, short) =
        (c"rustle.large", c"Queries that Postgres expects to cost more than this run in Rustle's engine.");
    GucRegistry::define_int_guc(name, short, c"", &LARGE, 0, i32::MAX, GucContext::Userset, flags);
    let (name, short) = (c"rustle.totals", c"How SQL gets at totals: auto, rows or groups.");
    GucRegistry::define_string_guc(name, short, c"", &TOTALS, GucContext::Userset, flags);
}

/// Ends the statement with a mistake of the person who wrote it, or a fault of ours.
fn fail(e: Error) -> ! {
    let code = match &e {
        Error::Parse(..) => PgSqlErrorCode::ERRCODE_SYNTAX_ERROR,
        Error::Type(..) => PgSqlErrorCode::ERRCODE_DATATYPE_MISMATCH,
        Error::Unsupported(_) => PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
        Error::Data(_) => PgSqlErrorCode::ERRCODE_INTEGRITY_CONSTRAINT_VIOLATION,
        Error::Usage(_) => PgSqlErrorCode::ERRCODE_INVALID_PARAMETER_VALUE,
        Error::Overflow(_) => PgSqlErrorCode::ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
        Error::Limit(_) => PgSqlErrorCode::ERRCODE_PROGRAM_LIMIT_EXCEEDED,
        Error::Engine(_) => PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
    };
    let (text, help) = match e.to_string().split_once('\u{0}') {
        Some((a, b)) => (a.to_string(), Some(b.to_string())),
        None => (e.to_string(), None),
    };
    if let Some(h) = help {
        ereport!(ERROR, code, text, h);
    }
    ereport!(ERROR, code, text);
}

/// Checks a query. What could repair it goes behind a zero, which no message has.
fn compile(schema: &str, query: &str) -> Result<Checked, Error> {
    Program::new(schema, query).compile_guarded().map_err(|p| {
        let Some(help) = p.corrected.as_ref().map(|c| format!("This would work: {c}")).or(p.help.clone()) else {
            return p.error;
        };
        match p.error {
            Error::Parse(at, m) => Error::Parse(at, format!("{m}\u{0}{help}")),
            Error::Type(at, m) => Error::Type(at, format!("{m}\u{0}{help}")),
            e => e,
        }
    })
}

/// What a query gets for its parameters, as text.
fn given(params: pgrx::JsonB) -> HashMap<String, String> {
    let serde_json::Value::Object(all) = params.0 else {
        fail(Error::Usage("the parameters have to be a JSON object, as in '{\"city\": \"Durham\"}'".into()))
    };
    all.into_iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(n, v)| (n, if let serde_json::Value::String(s) = v { s } else { v.to_string() }))
        .collect()
}

/// The schema that was saved, if one was.
fn saved() -> Option<String> {
    Spi::get_one("SELECT max(schema) FROM rustle.saved").unwrap_or_else(|e| error!("{e}"))
}

/// The schema to use: the one given, or the one saved, or what Postgres says about its tables.
async fn known(db: &Database, schema: Option<String>) -> Result<String, Error> {
    match schema {
        Some(s) => Ok(s),
        None => db.draft().await,
    }
}

/// The schema that queries are checked against.
#[pg_extern(stable)]
fn rustle_schema() -> String {
    let schema = saved();
    bridge::run(async move |link| {
        let db = Database::inside(link, Options::default())?;
        known(&db, schema).await
    })
    .unwrap_or_else(|e| fail(e))
}

/// The type of a query's answer. It reads no data.
#[pg_extern(stable)]
fn rustle_check(query: String, schema: default!(Option<String>, "NULL")) -> String {
    let schema = schema.or_else(saved);
    bridge::run(async move |link| {
        let db = Database::inside(link, Options::default())?;
        Ok(compile(&known(&db, schema).await?, &query)?.shown.to_string())
    })
    .unwrap_or_else(|e| fail(e))
}

/// Writes a query as SQL, once the rows that its parameters refer to are found.
fn written(query: String, params: pgrx::JsonB, schema: Option<String>, form: Form) -> Result<String, Error> {
    let (schema, params) = (schema.or_else(saved), given(params));
    let q = bridge::run(async move |link| {
        let db = Database::inside(link, Options::default())?;
        let q = compile(&known(&db, schema).await?, &query)?;
        db.sql(&q, &params, form).await
    })?;
    for (sql, m) in q.needs {
        let there = Spi::connect(|c| c.select(sql.as_str(), Some(1), &[]).map(|t| !t.is_empty()));
        if !there.unwrap_or_else(|e| error!("{e}")) {
            return Err(Error::Data(m));
        }
    }
    let Some(other) = q.at_once else { return Ok(q.sql) };
    Ok(match TOTALS.get().as_deref().map(|t| t.to_str()) {
        Some(Ok("rows")) => q.sql,
        Some(Ok("groups")) => other,
        _ if cost(&other) < cost(&q.sql) => other,
        _ => q.sql,
    })
}

/// What Postgres expects a query to cost.
fn cost(sql: &str) -> f64 {
    let plan = Spi::get_one::<pgrx::Json>(&format!("EXPLAIN (FORMAT JSON) {sql}")).unwrap_or_else(|e| error!("{e}"));
    plan.and_then(|p| p.0[0]["Plan"]["Total Cost"].as_f64()).unwrap_or(f64::INFINITY)
}

/// A query as SQL, with a column for each field. Good for a view, or to see what Postgres will do.
#[pg_extern(stable)]
fn rustle_sql(
    query: String,
    params: default!(pgrx::JsonB, "'{}'"),
    schema: default!(Option<String>, "NULL"),
) -> String {
    written(query, params, schema, Form::Columns).unwrap_or_else(|e| fail(e))
}

/// The rows of a query from Rustle's own engine, a few at a time.
struct Rows {
    work: bridge::Work<String>,
    lines: std::vec::IntoIter<String>,
    /// Whether any row is on its way already.
    given: bool,
}

impl Iterator for Rows {
    type Item = String;

    fn next(&mut self) -> Option<String> {
        loop {
            if let Some(l) = self.lines.next() {
                return Some(l);
            }
            let some = self.work.next().unwrap_or_else(|e| match e {
                // `rustle` can still ask Postgres to do it, and goes by this code.
                Error::Engine(m) if !self.given && m.starts_with("this query needs more than the") => {
                    ereport!(ERROR, PgSqlErrorCode::ERRCODE_INSUFFICIENT_RESOURCES, m);
                }
                e => fail(e),
            })?;
            self.given = true;
            self.lines = some.lines().map(String::from).collect::<Vec<_>>().into_iter();
        }
    }
}

/// What the SQL of Rustle's queries calls.
#[pg_schema]
mod rustle {
    use super::*;
    use rustle_lang::core::Step;
    use rustle_lang::exec;
    use rustle_lang::inside::read_named;

    /// Microseconds from 1970, where Rustle counts from, to 2000, where Postgres does.
    const EPOCH: i64 = 946_684_800_000_000;

    /// The SQL that `rustle` runs, which gives one column of JSON.
    #[pg_extern(stable)]
    fn plan(query: String, params: pgrx::JsonB, schema: Option<String>) -> String {
        written(query, params, schema, Form::Json).unwrap_or_else(|e| fail(e))
    }

    /// The same, or nothing if the SQL can't do it. Also says whether Rustle's own engine is the better choice.
    #[pg_extern(stable)]
    fn choose(
        query: String,
        params: pgrx::JsonB,
        schema: Option<String>,
    ) -> TableIterator<'static, (name!(sql, Option<String>), name!(own, bool))> {
        TableIterator::once(match written(query, params, schema, Form::Json) {
            Ok(sql) => {
                let own = cost(&sql) > LARGE.get() as f64;
                (Some(sql), own)
            }
            Err(Error::Unsupported(_)) => (None, true),
            Err(e) => fail(e),
        })
    }

    /// The rows that `rustle` gives with `engine => 'rustle'`. Postgres only reads the tables.
    #[pg_extern(stable)]
    fn run(query: String, params: pgrx::JsonB, schema: Option<String>) -> SetOfIterator<'static, String> {
        let (schema, params) = (schema.or_else(saved), given(params));
        let (threads, memory) = (THREADS.get() as usize, (MEMORY.get() as usize) << 20);
        let work = bridge::start(threads, async move |link, out| {
            let options = Options { memory: Some(memory), threads: Some(threads), ..Options::default() };
            let db = Database::inside(link, options)?;
            let q = compile(&known(&db, schema).await?, &query)?;
            let plan = db.plan(&q, &params).await?;
            db.run(plan, |b| {
                let mut text = vec![];
                rustle_lang::write_json(&b, &mut text)?;
                out.put(String::from_utf8(text).expect("JSON is valid text"))
            })
            .await
        });
        SetOfIterator::new(Rows { work: work.unwrap_or_else(|e| fail(e)), lines: vec![].into_iter(), given: false })
    }

    /// Reads a part of a JSON value.
    #[pg_extern(immutable, parallel_safe, strict)]
    fn json(data: &str, steps: &str, read: &str) -> Option<String> {
        let steps: Vec<serde_json::Value> = serde_json::from_str(steps).ok()?;
        let steps: Option<Vec<Step>> = steps
            .iter()
            .map(|s| match s {
                serde_json::Value::String(s) => Some(Step::Field(s.clone())),
                s => Some(Step::At(s.as_u64()?.try_into().ok()?)),
            })
            .collect();
        exec::json::pick(data, &steps?, read_named(read)?)
    }

    /// The parts of a JSON list, or of an object with their names.
    #[pg_extern(immutable, parallel_safe, strict)]
    fn parts(
        data: &str,
        names: bool,
    ) -> TableIterator<'static, (name!(place, i64), name!(name, String), name!(value, String))> {
        let data = data.trim_start_matches([' ', '\t', '\n', '\r']);
        let all = if data.starts_with(if names { '{' } else { '[' }) { exec::json::items(data) } else { vec![] };
        TableIterator::new(all.into_iter().enumerate().map(|(i, (n, v))| (i as i64, n, v)))
    }

    /// Reads a value from text.
    #[pg_extern(immutable, parallel_safe, strict)]
    fn read(text: &str, read: &str) -> Option<String> {
        exec::reading::pick(text, read_named(read)?)
    }

    /// A moment from microseconds since 1970.
    #[pg_extern(immutable, parallel_safe, strict)]
    fn instant(micros: i64) -> Option<TimestampWithTimeZone> {
        TimestampWithTimeZone::try_from(micros.checked_sub(EPOCH)?).ok()
    }

    #[pg_extern(immutable, parallel_safe, strict)]
    fn instant_text(at: TimestampWithTimeZone) -> Option<String> {
        let micros = pgrx::pg_sys::TimestampTz::from(at);
        let at = chrono::DateTime::from_timestamp_micros(micros.checked_add(EPOCH)?)?;
        Some(at.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
    }

    #[pg_extern(immutable, parallel_safe, strict)]
    fn duration_text(micros: i64) -> String {
        chrono::TimeDelta::microseconds(micros).to_string()
    }
}

extension_sql!(
    r#"
CREATE TABLE rustle.saved (one boolean PRIMARY KEY DEFAULT true CHECK (one), schema text NOT NULL);
COMMENT ON TABLE rustle.saved IS 'The schema that Rustle checks queries against. Without one, it asks Postgres.';
SELECT pg_catalog.pg_extension_config_dump('rustle.saved', '');
GRANT USAGE ON SCHEMA rustle TO PUBLIC;
GRANT SELECT ON rustle.saved TO PUBLIC;

-- Division with so many digits after the point, rounded half to even.
CREATE FUNCTION rustle.divide(a numeric, b numeric, digits int) RETURNS numeric
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE
  up numeric := a * ('1e' || digits)::numeric;
  q numeric := div(up, b);
  rest numeric := 2 * abs(up - q * b);
BEGIN
  IF rest > abs(b) OR (rest = abs(b) AND mod(q, 2) <> 0) THEN
    q := q + sign(up) * sign(b);
  END IF;
  RETURN round(q * ('1e-' || digits)::numeric, digits);
END $$;
"#,
    name = "tables",
    requires = [rustle]
);

extension_sql!(
    r#"
-- Runs a Rustle query and gives each row as JSON, with the rights of whoever asks.
CREATE FUNCTION rustle(query text, params jsonb DEFAULT '{}', schema text DEFAULT NULL, engine text DEFAULT 'auto')
RETURNS SETOF json LANGUAGE plpgsql STABLE AS $$
DECLARE
  instead text;
  own boolean;
BEGIN
  CASE engine
    WHEN 'auto' THEN
      SELECT c.sql, c.own INTO instead, own FROM rustle.choose(query, params, schema) c;
      IF instead IS NULL THEN
        RETURN QUERY SELECT r::json FROM rustle.run(query, params, schema) r;
        RETURN;
      ELSIF own THEN
        BEGIN
          RETURN QUERY SELECT r::json FROM rustle.run(query, params, schema) r;
          RETURN;
        EXCEPTION WHEN insufficient_resources THEN
          -- It needs more memory than it may have, and no row was given yet. Postgres can use the disk.
          IF SQLSTATE <> '53000' THEN RAISE; END IF;
        END;
      END IF;
      RETURN QUERY EXECUTE instead;
    WHEN 'postgres' THEN RETURN QUERY EXECUTE rustle.plan(query, params, schema);
    WHEN 'rustle' THEN RETURN QUERY SELECT r::json FROM rustle.run(query, params, schema) r;
    ELSE RAISE invalid_parameter_value USING MESSAGE = 'there is no engine "' || engine || '"; use "auto", "postgres" or "rustle"';
  END CASE;
END $$;
"#,
    name = "query",
    requires = [rustle::plan, rustle::choose, rustle::run, "tables"]
);
