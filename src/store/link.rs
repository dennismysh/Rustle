//! The connection to a database.
use super::mongo;
use super::remote::{Cell, Find, Kind, Product, Trouble};
use crate::error::{Error, Result};
use crate::exec::Budget;
use Product::*;
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::Int64Type;
use futures::TryStreamExt;
use sqlx::{AssertSqlSafe, Column as _, ConnectOptions, Row, TypeInfo, ValueRef};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

pub type Fault = sqlx::Error;

pub enum Link {
    Postgres(sqlx::PgConnection),
    MySql(sqlx::MySqlConnection),
    Sqlite(sqlx::SqliteConnection),
    Mongo(Box<mongo::Link>),
    Inside(Box<dyn Inside>),
}

/// The way to the Postgres database that Rustle itself runs in. It takes the SQL that Rustle would send.
#[async_trait::async_trait]
pub trait Inside: Send {
    /// Turns true when the query has ended, however it did.
    fn stop(&self) -> Arc<AtomicBool>;

    /// Hands over the rows as columns, many at a time. Without `kinds` they hold whole numbers or texts, by their type.
    /// Otherwise they are of these kinds, and hold what [`Column::kept`](super::remote::Column::kept) selects. Each piece
    /// has `size` rows, but for the last.
    async fn read(
        &mut self,
        sql: String,
        binds: &[String],
        kinds: Option<Vec<Kind>>,
        size: usize,
        each: EachPiece<'_>,
    ) -> std::result::Result<(), Told>;
}

/// Some rows as columns, and how many rows they are.
pub type Piece = (Vec<ArrayRef>, usize);

pub type EachPiece<'a> =
    &'a mut (dyn FnMut(Piece) -> std::result::Result<(), datafusion::error::DataFusionError> + Send);

/// What went wrong inside Postgres, or in handling its rows.
pub enum Told {
    Postgres(String),
    /// A value that doesn't fit its column, by the column's place.
    Value(usize, String),
    Ours(datafusion::error::DataFusionError),
}

/// What went wrong, in the database's words.
pub fn said(e: &sqlx::Error) -> String {
    match e {
        sqlx::Error::Database(e) => e.message().into(),
        // Those of MongoDB, which has a connection of its own.
        sqlx::Error::AnyDriverError(e) => e.to_string(),
        e => e.to_string(),
    }
}

macro_rules! rows {
    ($link:expr, $sql:expr, $binds:expr, $size:expr, $cell:expr, $each:expr) => {{
        let mut q = sqlx::query(AssertSqlSafe($sql)).persistent(false);
        for b in $binds {
            q = q.bind(b.as_str());
        }
        let mut rows = q.fetch($link);
        while let Some(row) = rows.try_next().await? {
            let mut cells = Vec::with_capacity($size);
            for i in 0..row.columns().len() {
                cells.push($cell(&row, i)?);
            }
            $each(cells)?;
        }
    }};
}

/// Postgres and MySQL send what the query casts to: a whole number, or text.
macro_rules! typed_cell {
    ($row:ty, $int:expr) => {
        |row: &$row, i: usize| -> std::result::Result<Cell, sqlx::Error> {
            Ok(if $int(row.column(i).type_info().name()) {
                row.try_get::<Option<i64>, _>(i)?.map_or(Cell::Null, Cell::Int)
            } else {
                row.try_get::<Option<String>, _>(i)?.map_or(Cell::Null, Cell::Text)
            })
        }
    };
}

impl Link {
    /// Connects, and starts a transaction that can only read. `fail` and `odd` say what went wrong with the connection
    /// or the address.
    pub async fn open(
        product: Product,
        place: &str,
        budget: &Arc<Budget>,
        fail: impl Fn(Fault) -> Error,
        odd: impl Fn(Fault) -> Error,
    ) -> Result<Link> {
        let (fail, odd) = (&fail, &odd);
        let left = budget.left().map(|t| t.as_millis().max(1));
        Ok(match product {
            Postgres => {
                let o: sqlx::postgres::PgConnectOptions = place.parse().map_err(odd)?;
                let mut c = o.connect().await.map_err(fail)?;
                let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY";
                sqlx::raw_sql(begin).execute(&mut c).await.map_err(fail)?;
                // The database would work on after nobody waits for the answer.
                if let Some(ms) = left {
                    let stop = format!("SET LOCAL statement_timeout = {ms}");
                    sqlx::raw_sql(AssertSqlSafe(stop)).execute(&mut c).await.map_err(fail)?;
                }
                Link::Postgres(c)
            }
            MySql => {
                let place = place.replacen("mariadb:", "mysql:", 1);
                let o: sqlx::mysql::MySqlConnectOptions = place.parse().map_err(odd)?;
                let mut c = o.connect().await.map_err(fail)?;
                for s in [
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                    "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
                ] {
                    sqlx::raw_sql(s).execute(&mut c).await.map_err(fail)?;
                }
                if let Some(ms) = left {
                    let stop = format!("SET SESSION max_execution_time = {ms}");
                    if sqlx::raw_sql(AssertSqlSafe(stop)).execute(&mut c).await.is_err() {
                        let stop = format!("SET SESSION max_statement_time = {}", ms as f64 / 1000.0);
                        sqlx::raw_sql(AssertSqlSafe(stop)).execute(&mut c).await.map_err(fail)?;
                    }
                }
                Link::MySql(c)
            }
            Mongo => Link::Mongo(mongo::Link::open(place, budget, fail, odd).await?.into()),
            Sqlite => {
                let file = place.strip_prefix("sqlite:").unwrap_or(place);
                let file = file.strip_prefix("//").unwrap_or(file);
                let o = sqlx::sqlite::SqliteConnectOptions::new().filename(file).read_only(true);
                let mut c = o.connect().await.map_err(fail)?;
                sqlx::raw_sql("BEGIN").execute(&mut c).await.map_err(fail)?;
                if left.is_some() {
                    let budget = budget.clone();
                    let mut handle = c.lock_handle().await.map_err(fail)?;
                    handle.set_progress_handler(10_000, move || budget.left().is_none_or(|t| !t.is_zero()));
                }
                Link::Sqlite(c)
            }
        })
    }

    /// Asks MongoDB for the rows of a scan.
    pub async fn find(
        &mut self,
        f: &Find,
        each: impl FnMut(Vec<Cell>) -> std::result::Result<(), datafusion::error::DataFusionError> + Send,
    ) -> std::result::Result<(), Trouble> {
        match self {
            Link::Mongo(m) => m.rows(f, each).await,
            _ => unreachable!("only MongoDB is asked this way"),
        }
    }

    /// Runs a statement that only Postgres needs: after a failure it answers nothing until the transaction goes back.
    pub async fn postgres(&mut self, sql: &'static str) -> std::result::Result<(), Fault> {
        if let Link::Postgres(c) = self {
            sqlx::raw_sql(sql).execute(c).await?;
        }
        Ok(())
    }

    pub async fn read(
        &mut self,
        sql: String,
        binds: &[String],
        mut each: impl FnMut(Vec<Cell>) -> std::result::Result<(), datafusion::error::DataFusionError> + Send,
    ) -> std::result::Result<(), Trouble> {
        match self {
            Link::Postgres(c) => {
                let cell = typed_cell!(sqlx::postgres::PgRow, |t: &str| t == "INT8");
                rows!(c, sql, binds, 8, cell, each)
            }
            Link::MySql(c) => {
                // MariaDB casts to the smallest type of whole numbers that fits, and MySQL to a BIGINT.
                let whole = |t: &str| t.trim_end_matches(" UNSIGNED").ends_with("INT") || t == "BOOLEAN";
                let cell = typed_cell!(sqlx::mysql::MySqlRow, whole);
                rows!(c, sql, binds, 8, cell, each)
            }
            Link::Sqlite(c) => {
                // Here each value has its own type, whatever the column says.
                let cell = |row: &sqlx::sqlite::SqliteRow, i: usize| -> std::result::Result<Cell, sqlx::Error> {
                    let v = row.try_get_raw(i)?;
                    if v.is_null() {
                        return Ok(Cell::Null);
                    }
                    let ty = v.type_info().name().to_string();
                    Ok(match ty.as_str() {
                        "INTEGER" => Cell::Int(row.try_get_unchecked(i)?),
                        "REAL" => Cell::Real(row.try_get_unchecked(i)?),
                        "TEXT" => String::from_utf8(row.try_get_unchecked(i)?)
                            .map_or_else(|e| Cell::Broken(String::from_utf8_lossy(e.as_bytes()).into()), Cell::Text),
                        _ => return Err(sqlx::Error::Protocol("a value stored as raw bytes".into())),
                    })
                };
                rows!(c, sql, binds, 8, cell, each)
            }
            Link::Mongo(_) => unreachable!("MongoDB doesn't take SQL"),
            Link::Inside(i) => {
                let mut rows = |(columns, n): Piece| {
                    let cell = |c: &ArrayRef, i| match c.as_primitive_opt::<Int64Type>() {
                        _ if c.is_null(i) => Cell::Null,
                        Some(c) => Cell::Int(c.value(i)),
                        None => Cell::Text(c.as_string::<i32>().value(i).into()),
                    };
                    (0..n).try_for_each(|i| each(columns.iter().map(|c| cell(c, i)).collect()))
                };
                return i.read(sql, binds, None, 4096, &mut rows).await.map_err(|e| match e {
                    Told::Postgres(m) => Trouble::Database(sqlx::Error::AnyDriverError(m.into())),
                    Told::Value(_, m) => Trouble::Database(sqlx::Error::AnyDriverError(m.into())),
                    Told::Ours(e) => Trouble::Ours(e),
                });
            }
        }
        Ok(())
    }
}
