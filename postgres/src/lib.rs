//! Rustle as an extension of Postgres: `select * from rustle('orders | where status == Paid | count')`.
//!
//! The query is checked against a schema, as everywhere. Then Postgres runs it as SQL (`rustle_lang::inside`), or
//! Rustle's own engine does.
mod bridge;

use pgrx::prelude::*;
use rustle_lang::check::Checked;
use rustle_lang::error::Error;
use rustle_lang::inside::Form;
use rustle_lang::{Database, Options, Program};
use std::collections::HashMap;

::pgrx::pg_module_magic!(name, version);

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
    bridge::run(1, async move |link| {
        let db = Database::inside(link, Options::default())?;
        known(&db, schema).await
    })
    .unwrap_or_else(|e| fail(e))
}

/// The type of a query's answer. It reads no data.
#[pg_extern(stable)]
fn rustle_check(query: String, schema: default!(Option<String>, "NULL")) -> String {
    let schema = schema.or_else(saved);
    bridge::run(1, async move |link| {
        let db = Database::inside(link, Options::default())?;
        Ok(compile(&known(&db, schema).await?, &query)?.shown.to_string())
    })
    .unwrap_or_else(|e| fail(e))
}

/// Writes a query as SQL, once the rows that its parameters refer to are found.
fn written(query: String, params: pgrx::JsonB, schema: Option<String>, form: Form) -> String {
    let (schema, params) = (schema.or_else(saved), given(params));
    let q = bridge::run(1, async move |link| {
        let db = Database::inside(link, Options::default())?;
        let q = compile(&known(&db, schema).await?, &query)?;
        db.sql(&q, &params, form).await
    })
    .unwrap_or_else(|e| fail(e));
    for (sql, m) in q.needs {
        let there = Spi::connect(|c| c.select(sql.as_str(), Some(1), &[]).map(|t| !t.is_empty()));
        if !there.unwrap_or_else(|e| error!("{e}")) {
            fail(Error::Data(m));
        }
    }
    q.sql
}

/// A query as SQL, with a column for each field. Good for a view, or to see what Postgres will do.
#[pg_extern(stable)]
fn rustle_sql(
    query: String,
    params: default!(pgrx::JsonB, "'{}'"),
    schema: default!(Option<String>, "NULL"),
) -> String {
    written(query, params, schema, Form::Columns)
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
        written(query, params, schema, Form::Json)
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
-- Runs a Rustle query and gives each row as JSON. Postgres runs it with the rights of whoever asks.
CREATE FUNCTION rustle(query text, params jsonb DEFAULT '{}', schema text DEFAULT NULL) RETURNS SETOF json
LANGUAGE plpgsql STABLE AS $$
BEGIN
  RETURN QUERY EXECUTE rustle.plan(query, params, schema);
END $$;
"#,
    name = "query",
    requires = [rustle::plan, "tables"]
);
