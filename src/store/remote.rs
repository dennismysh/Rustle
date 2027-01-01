//! Reading tables that live in a Postgres, MySQL, SQLite or MongoDB database.
//!
//! A query sees the database as it was at one moment, and can only read. Rows arrive as whole numbers or as text, so
//! that nothing is rounded on the way.
use super::link::{Fault, Link, said};
use super::scan;
use crate::check::{Table, Ty};
use crate::error::{Error, Result};
use crate::exec::Budget;
use crate::syntax::literal::*;
use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::logical_expr::LogicalPlan;
use std::collections::HashSet;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Product {
    Postgres,
    MySql,
    Sqlite,
    /// Speaks no SQL, so most of what it needs is in `mongo.rs`.
    Mongo,
}
use Product::*;

pub struct Remote {
    pub product: Product,
    /// Where it is, without the password.
    pub place: String,
    /// One connection in one transaction, so that everything a query reads is from the same moment.
    pub(super) link: tokio::sync::Mutex<Link>,
    budget: Arc<Budget>,
    /// Whether this is the database that Rustle runs in. Then a query is a part of a transaction that may be halfway
    /// through a change, and only what Postgres checks at once can be counted on.
    pub inside: bool,
}

impl std::fmt::Debug for Remote {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(&self.place)
    }
}

/// How a column is stored.
#[derive(Clone, Debug, PartialEq)]
pub enum Kind {
    Int,
    Bool,
    /// Digits in all, and after the point.
    Decimal(u8, i8),
    Text,
    Uuid,
    /// Anything else, read the way the database prints it.
    Printed,
    /// An enum type of Postgres.
    Label(Arc<Labels>),
    Date,
    Instant,
}

/// The name of an enum type as SQL writes it, and its texts.
#[derive(Debug, PartialEq)]
pub struct Labels {
    pub ty: String,
    pub all: Vec<String>,
}

/// What MongoDB keeps a field as. It never finds a value by looking for one of another kind.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Stored {
    /// What a column of a SQL database is declared as.
    Column,
    Number,
    Text,
    ObjectId,
    Uuid,
    Bool,
    Moment,
    /// Anything, or not known.
    Any,
}

/// What to ask MongoDB for.
#[derive(Debug)]
pub struct Find {
    /// The table's name in the query, and in the database.
    pub table: String,
    pub from: String,
    pub columns: Vec<Column>,
    /// A filter in MongoDB's own JSON.
    pub filter: serde_json::Value,
    pub limit: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct Column {
    pub field: String,
    /// The column's name, quoted for the database. For MongoDB it's the path to the field.
    pub sql: String,
    pub kind: Kind,
    /// Whether the database compares this column the way its values read. SQLite may not.
    pub comparable: bool,
    /// A whole number that may not fit, so it's read as text.
    pub wide: bool,
    pub stored: Stored,
}

/// What a database promises about a table, so it needn't be checked again.
#[derive(Clone, Debug, Default)]
pub struct Promises {
    /// About how many rows the table has.
    pub rows: Option<usize>,
    /// The table's own name for itself.
    pub id: String,
    pub present: HashSet<String>,
    pub unique: Vec<HashSet<String>>,
    /// A column, and the table and column it always finds.
    pub refers: Vec<(String, String, String)>,
    /// The same for references that Postgres knows of, but whose row may not be there for a query.
    pub maybe: Vec<(String, String, String)>,
    /// Columns of JSON or vectors that can hold nothing else.
    pub sure: HashSet<String>,
    /// Whether it makes sure of that. SQLite doesn't unless each program that writes asks it to.
    pub enforced: bool,
    /// Whether a MongoDB collection has its own idea of equal texts.
    pub folds: bool,
    /// For MongoDB, what its documents turned out to hold.
    pub columns: Vec<Column>,
}

/// A column as the database describes it.
pub struct Found {
    pub name: String,
    pub ty: String,
    /// The type in full, for messages.
    pub full: String,
    digits: Option<(i64, i64)>,
    /// The texts of an enum type of Postgres.
    labels: Vec<String>,
}

/// A field, its column as SQL writes it, the type of that, and its cases if that is an enum.
pub type Own = (String, String, String, Vec<String>);

/// Types that hold vectors: those of the pgvector extension, and arrays.
const VECTORS: [&str; 4] = ["vector", "halfvec", "_float4", "_float8"];

fn is_json(f: &Found) -> bool {
    ["json", "jsonb"].contains(&f.ty.as_str())
}

pub fn is_database(place: &str) -> bool {
    product(place).is_some()
}

/// An address of something else. Files are never looked for there: it can be a misspelled address with a password in it.
fn is_foreign(place: &str) -> bool {
    let word = |s: &str| s.len() > 1 && s.chars().all(|c| c.is_ascii_alphanumeric() || "+-.".contains(c));
    place.split_once("://").is_some_and(|(scheme, _)| word(scheme)) && !is_database(place)
}

/// Stops at an address that Rustle can't open.
pub fn known(p: &std::path::Path) -> Result<()> {
    match p.to_str().filter(|p| is_foreign(p) && !std::path::Path::new(p).exists()) {
        None => Ok(()),
        Some(p) => Err(Error::Usage(format!(
            "Rustle can't open {}: an address starts with postgres://, mysql://, mongodb:// or sqlite:",
            shown(p)
        ))),
    }
}

fn product(place: &str) -> Option<Product> {
    let scheme = place.split_once(':').map_or("", |x| x.0);
    let ext = std::path::Path::new(place).extension().and_then(|e| e.to_str()).unwrap_or("");
    match scheme {
        "postgres" | "postgresql" => Some(Postgres),
        "mysql" | "mariadb" => Some(MySql),
        "sqlite" => Some(Sqlite),
        "mongodb" | "mongodb+srv" => Some(Mongo),
        _ if matches!(ext, "db" | "sqlite" | "sqlite3") && !std::path::Path::new(place).is_dir() => Some(Sqlite),
        _ => None,
    }
}

/// A place as it can be shown.
pub fn place(p: &std::path::Path) -> String {
    p.to_str().filter(|p| is_database(p) || is_foreign(p)).map_or_else(|| p.display().to_string(), shown)
}

/// An address without its user, password and settings.
fn shown(place: &str) -> String {
    let Some((scheme, rest)) = place.split_once("://") else { return place.into() };
    let rest = rest.rsplit_once('@').map_or(rest, |x| x.1);
    let rest = rest.split('?').next().unwrap_or("");
    format!("{scheme}://{rest}")
}

/// Whether a Postgres table has others that inherit from it. Reading it reads those too, and its keys and references
/// say nothing about them. A partitioned table's do.
fn inherited(id: &str) -> String {
    format!(
        "EXISTS (SELECT FROM pg_inherits h JOIN pg_class p ON p.oid = h.inhparent
           WHERE h.inhparent = {id} AND p.relkind = 'r')"
    )
}

/// Whether SQLite keeps whatever goes into a column of this type as text, or turns what looks like a number into one.
fn is_text(ty: &str) -> bool {
    !ty.contains("int") && ["char", "clob", "text"].iter().any(|x| ty.contains(x))
}
fn is_number(ty: &str) -> bool {
    !is_text(ty) && !ty.is_empty() && !ty.contains("blob")
}

/// One value of a row.
#[derive(Debug)]
pub enum Cell {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    /// Text that isn't valid Unicode, as well as it can be shown. Only SQLite stores that.
    Broken(String),
}

/// A failure while reading rows: the database's, or ours in handling them.
pub enum Trouble {
    Database(Fault),
    Ours(datafusion::error::DataFusionError),
}
impl From<Fault> for Trouble {
    fn from(e: Fault) -> Self {
        Trouble::Database(e)
    }
}
impl From<datafusion::error::DataFusionError> for Trouble {
    fn from(e: datafusion::error::DataFusionError) -> Self {
        Trouble::Ours(e)
    }
}

type Rows = Vec<Vec<Cell>>;

fn text(c: &Cell) -> String {
    match c {
        Cell::Text(s) => s.clone(),
        Cell::Int(i) => i.to_string(),
        _ => String::new(),
    }
}
fn int(c: &Cell) -> Option<i64> {
    match c {
        Cell::Int(i) => Some(*i),
        Cell::Text(s) => s.parse().ok(),
        _ => None,
    }
}
/// A whole number of up to 15 digits that is stored as a fraction, as SQLite does in columns of type `real`.
fn whole(x: f64) -> Option<i64> {
    (x.fract() == 0.0 && x.abs() < 1e15).then_some(x as i64)
}

impl Remote {
    pub async fn connect(place: &str, budget: &Arc<Budget>) -> Result<Remote> {
        let product = product(place).unwrap();
        let shown = shown(place);
        let fail = |e: Fault| Error::Data(format!("can't open the database {shown}: {}", said(&e)));
        // The reason can repeat the address, and with it the password.
        let odd = |_: Fault| Error::Data(format!("can't make sense of the address {shown}"));
        let link = Link::open(product, place, budget, fail, odd).await?;
        Ok(Remote { product, place: shown, link: link.into(), budget: budget.clone(), inside: false })
    }

    /// The Postgres database that Rustle runs in.
    #[cfg(not(target_family = "wasm"))]
    pub fn inside(link: Box<dyn super::Inside>, budget: &Arc<Budget>) -> Remote {
        let place = "this database".to_string();
        Remote { product: Postgres, place, link: Link::Inside(link).into(), budget: budget.clone(), inside: true }
    }

    /// Runs a query and hands over each row. Queries take turns.
    pub async fn read(
        &self,
        sql: String,
        binds: &[String],
        mut each: impl FnMut(Vec<Cell>) -> std::result::Result<(), datafusion::error::DataFusionError> + Send,
    ) -> std::result::Result<(), Trouble> {
        let each = |cells: Vec<Cell>| {
            let size = |c: &Cell| if let Cell::Text(s) | Cell::Broken(s) = c { s.len() } else { 8 };
            if !self.budget.read(cells.iter().map(size).sum::<usize>() as u64) {
                return Err(datafusion::error::DataFusionError::External(Box::new(self.budget.too_much())));
            }
            each(cells)
        };
        self.link.lock().await.read(sql, binds, each).await
    }

    /// The same for the Postgres that Rustle runs in: many rows at a time, column by column.
    #[cfg(not(target_family = "wasm"))]
    pub async fn read_kept(
        &self,
        sql: String,
        binds: &[String],
        kinds: Vec<Kind>,
        size: usize,
        mut each: impl FnMut(super::Piece) -> std::result::Result<(), datafusion::error::DataFusionError> + Send,
    ) -> std::result::Result<(), super::Told> {
        let mut each = |piece: super::Piece| {
            let size = |c: &ArrayRef| c.as_string_opt::<i32>().map_or(8 * c.len(), |c| c.value_data().len());
            if !self.budget.read(piece.0.iter().map(size).sum::<usize>() as u64) {
                return Err(datafusion::error::DataFusionError::External(Box::new(self.budget.too_much())));
            }
            each(piece)
        };
        match &mut *self.link.lock().await {
            Link::Inside(i) => i.read(sql, binds, Some(kinds), size, &mut each).await,
            _ => unreachable!("only the Postgres that Rustle runs in is asked this way"),
        }
    }

    /// The same for MongoDB.
    pub async fn find(
        &self,
        f: &Find,
        each: impl FnMut(Vec<Cell>) -> std::result::Result<(), datafusion::error::DataFusionError> + Send,
    ) -> std::result::Result<(), Trouble> {
        self.link.lock().await.find(f, each).await
    }

    /// Runs a statement if this is Postgres.
    pub async fn postgres(&self, sql: &'static str) -> Result<()> {
        self.link.lock().await.postgres(sql).await.map_err(|e| Error::Data(format!("{}: {}", self.place, said(&e))))
    }

    pub fn failed(&self, e: &Fault) -> String {
        format!("{}: {}", self.place, said(e))
    }

    async fn all(&self, sql: impl Into<String>, binds: &[String]) -> Result<Rows> {
        let mut out = vec![];
        let each = |r| {
            out.push(r);
            Ok(())
        };
        match self.read(sql.into(), binds, each).await {
            Ok(()) => Ok(out),
            Err(Trouble::Database(e)) => Err(Error::Data(self.failed(&e))),
            Err(Trouble::Ours(e)) => Err(e.into()),
        }
    }

    async fn guess(&self, sql: impl Into<String>, binds: &[String]) -> Result<Option<usize>> {
        let r = self.all(sql, binds).await?;
        Ok(r.first().and_then(|r| int(&r[0])).and_then(|n| n.try_into().ok()))
    }

    fn quote(&self, name: &str) -> String {
        let q = if self.product == MySql { "`" } else { "\"" };
        format!("{q}{}{q}", name.replace(q, &q.repeat(2)))
    }

    /// The table's columns and what is known about them, or `None` if there is no such table.
    /// Its keys come first among the unique ones.
    pub async fn describe(&self, name: &str) -> Result<Option<(Vec<Found>, Promises)>> {
        let parts: Vec<&str> = name.split('.').collect();
        let mut p = Promises::default();
        if self.product == Mongo {
            // Its documents say what they hold, and all of them have a key.
            p.unique.push(["_id".to_string()].into());
            return Ok(Some((vec![], p)));
        }
        let columns;
        let now = self.inside;
        let (unique, refers): (Rows, Rows);
        match self.product {
            Postgres => {
                let quoted = parts.iter().map(|x| self.quote(x)).collect::<Vec<_>>().join(".");
                let id = self.all("SELECT to_regclass($1)::oid::int8", &[quoted]).await?;
                let Some(id) = int(&id[0][0]) else { return Ok(None) };
                p.id = id.to_string();
                // These are the same for every table, so that Postgres can keep its plans for them.
                let it = [p.id.clone()];
                p.rows = self.guess("SELECT reltuples::int8 FROM pg_class WHERE oid = $1::int8::oid", &it).await?;
                columns = self
                    .all(
                        format!(
                            "SELECT a.attname::text, coalesce(b.typname, t.typname)::text,
                               format_type(a.atttypid, a.atttypmod),
                               (a.attnotnull AND r.relkind <> 'f' AND NOT {})::int4::int8,
                               (CASE WHEN t.typtype = 'd' THEN d.typtypmod ELSE a.atttypmod END)::int8,
                               (CASE WHEN t.typtype = 'e' THEN (SELECT json_agg(enumlabel ORDER BY enumsortorder)
                                 FROM pg_enum WHERE enumtypid = t.oid) END)::text
                             FROM pg_attribute a JOIN pg_class r ON r.oid = a.attrelid
                               JOIN pg_type t ON t.oid = a.atttypid
                               LEFT JOIN LATERAL (
                                 WITH RECURSIVE up AS (
                                   SELECT t.typbasetype, t.typtypmod WHERE t.typtype = 'd' UNION ALL
                                   SELECT n.typbasetype, n.typtypmod FROM up JOIN pg_type n ON n.oid = up.typbasetype
                                   WHERE n.typtype = 'd')
                                 SELECT up.* FROM up JOIN pg_type n ON n.oid = up.typbasetype WHERE n.typtype <> 'd'
                               ) d ON true
                               LEFT JOIN pg_type b ON b.oid = d.typbasetype
                             WHERE a.attrelid = $1::int8::oid AND a.attnum > 0 AND NOT a.attisdropped
                             ORDER BY a.attnum",
                            inherited("a.attrelid")
                        ),
                        &it,
                    )
                    .await?;
                unique = self
                    .all(
                        format!(
                            "SELECT i.indexrelid::int8, a.attname::text
                             FROM pg_index i, unnest(i.indkey::int2[]) WITH ORDINALITY k(n, at), pg_attribute a
                             WHERE i.indrelid = $1::int8::oid AND i.indisunique AND i.indisvalid AND i.indpred IS NULL
                               AND i.indexprs IS NULL AND k.at <= i.indnkeyatts
                               AND (i.indimmediate OR NOT {now}) AND NOT {}
                               AND a.attrelid = i.indrelid AND a.attnum = k.n
                             ORDER BY i.indisprimary DESC, 1, k.at",
                            inherited("i.indrelid")
                        ),
                        &it,
                    )
                    .await?;
                refers = self
                    .all(
                        format!(
                            "SELECT a.attname::text, c.confrelid::int8, b.attname::text,
                               (c.convalidated AND NOT (c.condeferrable AND {now}) AND NOT t.relrowsecurity)::int4::int8
                             FROM pg_constraint c
                               JOIN pg_class t ON t.oid = c.confrelid
                               JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
                               JOIN pg_attribute b ON b.attrelid = c.confrelid AND b.attnum = c.confkey[1]
                             WHERE c.conrelid = $1::int8::oid AND c.contype = 'f'
                               AND cardinality(c.conkey) = 1 AND NOT {}
                               AND a.atttypid IN ('int2'::regtype, 'int4'::regtype, 'int8'::regtype, 'uuid'::regtype,
                                 'text'::regtype, 'varchar'::regtype, 'bpchar'::regtype, 'numeric'::regtype)
                               AND NOT EXISTS (SELECT FROM pg_collation l
                                 WHERE l.oid = a.attcollation AND NOT l.collisdeterministic)",
                            inherited("c.conrelid")
                        ),
                        &it,
                    )
                    .await?;
            }
            MySql => {
                let (schema, table) = match parts[..] {
                    [s, t] => (s.to_string(), t.to_string()),
                    _ => (
                        self.all("SELECT CAST(DATABASE() AS CHAR)", &[])
                            .await?
                            .pop()
                            .map_or(String::new(), |r| text(&r[0])),
                        name.to_string(),
                    ),
                };
                let at = [schema, table];
                p.id = at.join(".");
                let rows = "SELECT CAST(table_rows AS SIGNED) FROM information_schema.tables
                    WHERE table_schema = ? AND table_name = ?";
                p.rows = self.guess(rows, &at).await?;
                columns = self
                    .all(
                        "SELECT CAST(column_name AS CHAR), CAST(data_type AS CHAR), CAST(column_type AS CHAR),
                           CAST(is_nullable = 'NO' AS SIGNED), CAST(numeric_precision AS SIGNED),
                           CAST(numeric_scale AS SIGNED)
                         FROM information_schema.columns WHERE table_schema = ? AND table_name = ?
                         ORDER BY ordinal_position",
                        &at,
                    )
                    .await?;
                unique = self
                    .all(
                        "SELECT CAST(index_name AS CHAR), CAST(column_name AS CHAR)
                         FROM information_schema.statistics WHERE table_schema = ? AND table_name = ? AND non_unique = 0
                         ORDER BY index_name <> 'PRIMARY', index_name, seq_in_index",
                        &at,
                    )
                    .await?;
                refers = self
                    .all(
                        "SELECT CAST(max(column_name) AS CHAR),
                           CAST(concat(max(referenced_table_schema), '.', max(referenced_table_name)) AS CHAR),
                           CAST(max(referenced_column_name) AS CHAR)
                         FROM information_schema.key_column_usage
                         WHERE table_schema = ? AND table_name = ? AND referenced_table_name IS NOT NULL
                         GROUP BY constraint_name HAVING count(*) = 1",
                        &at,
                    )
                    .await?;
            }
            Mongo => unreachable!("it was asked above"),
            Sqlite => {
                p.id = name.to_lowercase();
                // Views have no row numbers.
                p.rows = self.guess(format!("SELECT max(rowid) FROM {}", self.quote(name)), &[]).await.unwrap_or(None);
                let at = [name.to_string()];
                let is = "(\"notnull\" OR (pk = 1 AND upper(type) = 'INTEGER'
                    AND (SELECT count(*) FROM pragma_table_info(?1) WHERE pk > 0) = 1))";
                // The other one leaves out columns that are worked out from others. A hidden 1 belongs to a virtual table.
                let sql = format!("SELECT name, type, type, {is} FROM pragma_table_xinfo(?1) WHERE hidden <> 1");
                columns = self.all(sql, &at).await?;
                unique = self
                    .all(
                        "SELECT 'key', name FROM pragma_table_info(?1) WHERE pk > 0 UNION ALL
                         SELECT l.name, i.name FROM pragma_index_list(?1) l, pragma_index_info(l.name) i
                         WHERE l.\"unique\" AND NOT l.partial",
                        &at,
                    )
                    .await?;
                // Without a column, a reference means the key.
                refers = self
                    .all(
                        "SELECT max(\"from\"), lower(max(\"table\")), coalesce(max(\"to\"), '')
                         FROM pragma_foreign_key_list(?1) GROUP BY id HAVING count(*) = 1",
                        &at,
                    )
                    .await?;
            }
        }
        if columns.is_empty() {
            return Ok(None);
        }
        p.enforced = self.product != Sqlite;
        let mut sets: Vec<(String, HashSet<String>)> = vec![];
        for r in &unique {
            let (index, column) = (text(&r[0]), text(&r[1]));
            match sets.iter_mut().find(|s| s.0 == index) {
                Some(s) => s.1.insert(column),
                None => {
                    sets.push((index, [column].into()));
                    true
                }
            };
        }
        p.unique = sets.into_iter().map(|s| s.1).collect();
        // Only Postgres says more.
        let (sure, maybe): (Vec<_>, Vec<_>) = refers.iter().partition(|r| r.get(3).is_none_or(|c| int(c) == Some(1)));
        let refers = |all: Vec<&Vec<Cell>>| all.iter().map(|r| (text(&r[0]), text(&r[1]), text(&r[2]))).collect();
        (p.refers, p.maybe) = (refers(sure), refers(maybe));
        p.present = columns.iter().filter(|c| int(&c[3]) == Some(1)).map(|c| text(&c[0])).collect();
        let found = columns.iter().map(|c| Found {
            name: text(&c[0]),
            ty: text(&c[1]).to_lowercase(),
            full: text(&c[2]),
            digits: match self.product {
                // Postgres packs both into one number: 16 bits, then 11 with a sign.
                Postgres => int(&c[4])
                    .filter(|m| *m >= 4)
                    .map(|m| (((m - 4) >> 16) & 0xffff, (((m - 4) & 0x7ff) ^ 1024) - 1024)),
                MySql => int(&c[4]).zip(int(&c[5])),
                Sqlite | Mongo => None,
            },
            labels: match (self.product, c.get(5)) {
                (Postgres, Some(Cell::Text(all))) => serde_json::from_str(all).unwrap_or_default(),
                _ => vec![],
            },
        });
        Ok(Some((found.collect(), p)))
    }

    /// The column of a field and how to read it, if it can hold what the field has to.
    fn fitting<'f>(
        &self,
        t: &Table,
        n: &str,
        want: &Ty,
        found: &'f [Found],
    ) -> Result<(&'f Found, (Kind, bool, bool))> {
        let (name, from) = (t.from.as_deref().unwrap_or(&t.name), t.column(n));
        let Some(f) = found.iter().find(|f| f.name == from) else {
            let all = found.iter().map(|f| f.name.as_str()).collect::<Vec<_>>().join(", ");
            let hint = if from == n {
                format!("; if it has another name, write `{n}: … from \"name\"`")
            } else {
                String::new()
            };
            return Err(Error::Data(format!(
                "table `{name}` in {} has no column `{from}`, only {all}{hint}",
                self.place
            )));
        };
        let Some(kind) = self.kind(f, want) else {
            let what = if ["float4", "float8", "float", "double"].contains(&f.ty.as_str()) {
                "which holds rounded numbers; cast it to an exact type in a view".to_string()
            } else {
                format!("which can't be read as `{want}`")
            };
            return Err(Error::Data(format!("`{}.{n}` is stored as {}, {what}", t.name, f.full)));
        };
        Ok((f, kind))
    }

    /// What Postgres has for the fields of a table, for a query that it runs itself: the field, its column, the type of
    /// that, and its cases if that is an enum. The promises go by field.
    pub async fn columns(&self, t: &Table) -> Result<Option<(Vec<Own>, Promises)>> {
        let Some((found, mut p)) = self.describe(t.from.as_deref().unwrap_or(&t.name)).await? else { return Ok(None) };
        let mut out = vec![];
        for (n, ty) in t.fields.iter().filter(|f| f.1 != Ty::Auto) {
            let want = if let Ty::Option(t) = ty { t } else { ty };
            let (f, _) = self.fitting(t, n, want, &found)?;
            let cases = if matches!(want, Ty::Enum(_)) { self.labels(f).await? } else { vec![] };
            out.push((n.clone(), self.quote(&f.name), f.ty.clone(), cases));
        }
        let field = |c: &String| t.fields.iter().map(|f| &f.0).find(|n| t.column(n) == c).cloned();
        p.present = p.present.iter().filter_map(field).collect();
        p.unique = p.unique.iter().filter_map(|u| u.iter().map(field).collect()).collect();
        p.refers = p.refers.iter().filter_map(|(c, to, k)| Some((field(c)?, to.clone(), k.clone()))).collect();
        Ok(Some((out, p)))
    }

    /// A plan that reads a table's fields, and what the database promises about them, by field.
    pub async fn table(self: &Arc<Self>, t: &Table) -> Result<Option<(LogicalPlan, Promises)>> {
        if self.product == Mongo {
            return self.mongo_table(t).await;
        }
        let name = t.from.as_deref().unwrap_or(&t.name);
        let Some((found, mut p)) = self.describe(name).await? else { return Ok(None) };
        let quoted = self.from(t);
        let mut columns = vec![];
        for (n, ty) in &t.fields {
            if *ty == Ty::Auto {
                continue;
            }
            let from = t.column(n);
            let want = if let Ty::Option(t) = ty { t } else { ty };
            let (f, (mut kind, mut comparable, wide)) = self.fitting(t, n, want, &found)?;
            let sql = self.quote(from);
            // The type `decimal(6, 0)` or `real` doesn't say whether SQLite keeps numbers or text there.
            let id = matches!(want, Ty::Id(_) | Ty::Loose(_));
            if self.product == Sqlite && id && kind == Kind::Text && !is_text(&f.ty) {
                let sql = format!("SELECT 1 FROM {quoted} WHERE typeof({sql}) IN ('integer', 'real') LIMIT 1");
                if !self.all(sql, &[]).await?.is_empty() {
                    (kind, comparable) = (Kind::Int, is_number(&f.ty));
                }
            }
            if let Kind::Decimal(0, s) = kind {
                kind = self.measure(&t.name, n, &quoted, &sql, s).await?;
            }
            columns.push(Column { field: n.clone(), sql, kind, comparable, wide, stored: Stored::Column });
        }
        // From here on, columns go by the names of their fields.
        let field = |c: &String| t.fields.iter().map(|f| &f.0).find(|n| t.column(n) == c).cloned();
        let kind = |n: &String| columns.iter().find(|c| c.field == *n);
        // MySQL reads a date of all zeros as nothing.
        let zero =
            |n: &String| self.product == MySql && kind(n).is_some_and(|c| matches!(c.kind, Kind::Date | Kind::Instant));
        p.present = p.present.iter().filter_map(field).filter(|n| !zero(n)).collect();
        let sure = |f: &&Found| self.product != Sqlite && (is_json(f) || VECTORS[..2].contains(&f.ty.as_str()));
        p.sure = found.iter().filter(sure).filter_map(|f| field(&f.name)).collect();
        p.unique = p.unique.iter().filter_map(|u| u.iter().map(field).collect()).collect();
        // SQLite may keep 7 and '7' apart where they read the same.
        p.unique.retain(|u: &HashSet<String>| u.iter().all(|n| kind(n).is_some_and(|c| c.comparable)));
        // MySQL lets `a` refer to `A`.
        let same = |n: &String| {
            p.enforced && self.product != MySql || p.enforced && kind(n).is_some_and(|c| c.kind == Kind::Int)
        };
        p.refers = p
            .refers
            .iter()
            .filter_map(|(c, to, k)| Some((field(c)?, to.clone(), k.clone())))
            .filter(|r| same(&r.0))
            .collect();
        Ok(Some((scan::table(self.clone(), &t.name, quoted, columns, &p)?, p)))
    }

    /// The tables and views that need no schema in front, and a remark about the others.
    pub async fn tables(&self) -> Result<(Vec<String>, Option<String>)> {
        let sql = match self.product {
            Mongo => return Ok((self.mongo_tables().await?, None)),
            Postgres => {
                "SELECT c.relname::text FROM pg_class c
                 WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition AND pg_table_is_visible(c.oid)
                   AND c.relnamespace <> 'pg_catalog'::regnamespace AND has_table_privilege(c.oid, 'SELECT')
                   AND NOT EXISTS (SELECT FROM pg_depend d
                     WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')
                 ORDER BY c.relkind IN ('v', 'm'), c.relname COLLATE \"C\""
            }
            MySql => {
                "SELECT CAST(table_name AS CHAR) FROM information_schema.tables
                 WHERE table_schema = DATABASE() AND table_type <> 'SEQUENCE'
                 ORDER BY table_type LIKE '%VIEW%', table_name"
            }
            Sqlite => {
                // Shadow tables are where a virtual table keeps its data.
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite~_%' ESCAPE '~'
                   AND name NOT IN (SELECT name FROM pragma_table_list WHERE type = 'shadow')
                 ORDER BY type, name"
            }
        };
        let found = self.all(sql, &[]).await?.iter().map(|r| text(&r[0])).collect();
        let mut note = None;
        if self.inside {
            note = Some("It has the tables of the schemas in `search_path`, and no others.".into());
        } else if self.product == Postgres {
            let sql = "SELECT string_agg(n.nspname, ', ' ORDER BY n.nspname) FROM pg_namespace n
                WHERE n.nspname !~ '^pg_' AND n.nspname <> ALL ('{information_schema,rustle}')
                  AND NOT n.nspname = ANY(current_schemas(false)) AND has_schema_privilege(n.oid, 'USAGE')
                  AND EXISTS (SELECT FROM pg_class c WHERE c.relnamespace = n.oid AND c.relkind IN ('r', 'p', 'v', 'm', 'f'))";
            let others = text(&self.all(sql, &[]).await?[0][0]);
            if !others.is_empty() {
                note = Some(format!(
                    "Not looked at: the schemas {}. To draft one, add ?options=-csearch_path%3DNAME to the address.",
                    others.replace('\n', " ")
                ));
            }
        }
        Ok((found, note))
    }

    /// The texts that a column's enum type allows, if it has one.
    pub async fn labels(&self, f: &Found) -> Result<Vec<String>> {
        match self.product {
            Postgres => Ok(f.labels.clone()),
            MySql if f.ty == "enum" => {
                // enum('a','it''s')
                let list = f.full.trim_start_matches(|c| c != '(').trim_start_matches('(').trim_end_matches(')');
                let list = list.strip_prefix('\'').and_then(|l| l.strip_suffix('\'')).unwrap_or(list);
                Ok(list.split("','").map(|x| x.replace("''", "'")).collect())
            }
            _ => Ok(vec![]),
        }
    }

    /// The type to give a column of Postgres or MySQL.
    pub fn usual(&self, f: &Found) -> Option<Ty> {
        if is_json(f) {
            return Some(Ty::Json);
        }
        if VECTORS.contains(&f.ty.as_str()) {
            return Some(Ty::Vector);
        }
        // MySQL has no type for true and false, and uses these.
        let bool = self.product == Postgres || ["tinyint(1)", "bit(1)"].contains(&f.full.as_str());
        let all = [Ty::Bool, Ty::Int, Ty::Decimal, Ty::Date, Ty::Instant, Ty::Text];
        all.into_iter().filter(|t| *t != Ty::Bool || bool).find(|t| self.kind(f, t).is_some())
    }

    /// Which SQLite columns hold raw bytes.
    pub async fn blobs(&self, table: &str, all: &[Found]) -> Result<Vec<bool>> {
        let sums: Vec<_> = all.iter().map(|f| format!("max(typeof({}) = 'blob')", self.quote(&f.name))).collect();
        let r = self.all(format!("SELECT {} FROM {}", sums.join(", "), self.quote(table)), &[]).await?;
        Ok(r[0].iter().map(|c| int(c) == Some(1)).collect())
    }

    /// Hands over each row of a SQLite table.
    pub async fn each(&self, table: &str, all: &[&Found], mut f: impl FnMut(&[Cell]) + Send) -> Result<()> {
        let cols: Vec<_> = all.iter().map(|f| self.quote(&f.name)).collect();
        if cols.is_empty() {
            return Ok(());
        }
        let sql = format!("SELECT {} FROM {}", cols.join(", "), self.quote(table));
        let each = |r: Vec<Cell>| {
            f(&r);
            Ok(())
        };
        self.read(sql, &[], each).await.map_err(|e| match e {
            Trouble::Database(e) => Error::Data(self.failed(&e)),
            Trouble::Ours(e) => e.into(),
        })
    }

    /// Whether no two rows of a SQLite table share these columns and none lacks one. The database finds out, since
    /// handing over every row takes many times as long.
    pub async fn unique(&self, table: &str, all: &[&str]) -> Result<bool> {
        let cols: Vec<_> = all.iter().map(|c| self.quote(c)).collect();
        let by: Vec<_> = cols.iter().map(|c| format!("{c} COLLATE BINARY")).collect();
        let missing: Vec<_> = cols.iter().map(|c| format!("{c} IS NULL")).collect();
        let (from, by, missing) = (self.quote(table), by.join(", "), missing.join(" OR "));
        let none = self.all(format!("SELECT 1 FROM {from} WHERE {missing} LIMIT 1"), &[]).await?.is_empty();
        let twice = format!("SELECT 1 FROM {from} GROUP BY {by} HAVING count(*) > 1 LIMIT 1");
        Ok(none && self.all(twice, &[]).await?.is_empty())
    }

    /// How many rows of a SQLite table have something in a column, and how many of those aren't in another's.
    pub async fn lost(&self, from: (&str, &str), to: (&str, &str)) -> Result<(i64, i64)> {
        let (c, k) = (self.quote(from.1), self.quote(to.1));
        let keys = format!("SELECT {k} COLLATE BINARY FROM {} WHERE {k} IS NOT NULL", self.quote(to.0));
        let sql = format!(
            "SELECT count(*), coalesce(sum({c} COLLATE BINARY NOT IN ({keys})), 0) FROM {} WHERE {c} IS NOT NULL",
            self.quote(from.0)
        );
        let r = self.all(sql, &[]).await?;
        Ok((int(&r[0][0]).unwrap_or(0), int(&r[0][1]).unwrap_or(0)))
    }

    /// How many rows have nothing in these fields, or a text that isn't one of those given. The database counts.
    pub async fn count(&self, t: &Table, tests: &[(&str, Option<&[String]>)]) -> Result<Vec<i64>> {
        let name = t.from.as_deref().unwrap_or(&t.name);
        let Some((found, _)) = self.describe(name).await? else { return Ok(vec![0; tests.len()]) };
        let as_int = |x: String| match self.product {
            Postgres => format!("{x}::int8"),
            MySql => format!("CAST({x} AS SIGNED)"),
            Sqlite | Mongo => x,
        };
        let sums = tests.iter().map(|(n, cases)| {
            let c = self.quote(t.column(n));
            let f = found.iter().find(|f| f.name == t.column(n)).unwrap();
            // An enum type of Postgres holds its own texts and no others.
            if let Some(cases) = cases
                && !f.labels.is_empty()
                && f.labels.iter().all(|l| cases.contains(l))
            {
                return None;
            }
            let ty = &f.ty;
            let bad = match (self.product, cases) {
                (MySql, None) if ["date", "datetime", "timestamp"].contains(&ty.as_str()) => {
                    format!("DATEDIFF({c}, '1970-01-01') IS NULL")
                }
                (_, None) => format!("{c} IS NULL"),
                (p, Some(cases)) => {
                    // Exactly these texts, whatever the column's own idea of equal texts.
                    let c = match p {
                        Postgres => format!("{c}::text COLLATE \"C\""),
                        MySql => format!("HEX(CAST({c} AS CHAR CHARACTER SET utf8mb4))"),
                        Sqlite | Mongo => format!("{c} COLLATE BINARY"),
                    };
                    let hex = |s: &str| s.bytes().map(|b| format!("{b:02X}")).collect::<String>();
                    let all: Vec<_> =
                        cases
                            .iter()
                            .map(|s| {
                                if p == MySql {
                                    format!("'{}'", hex(s))
                                } else {
                                    format!("'{}'", s.replace('\'', "''"))
                                }
                            })
                            .collect();
                    format!("{c} NOT IN ({})", all.join(", "))
                }
            };
            Some(as_int(format!("sum(CASE WHEN {bad} THEN 1 ELSE 0 END)")))
        });
        let sums: Vec<Option<String>> = sums.collect();
        let asked: Vec<&str> = sums.iter().flatten().map(String::as_str).collect();
        if asked.is_empty() {
            return Ok(vec![0; tests.len()]);
        }
        let r = self.all(format!("SELECT {} FROM {}", asked.join(", "), self.from(t)), &[]).await?;
        let mut counts = r[0].iter().map(|c| int(c).unwrap_or(0));
        Ok(sums.iter().map(|s| s.as_ref().and_then(|_| counts.next()).unwrap_or(0)).collect())
    }

    /// The table's name, quoted.
    pub fn from(&self, t: &Table) -> String {
        let name = t.from.as_deref().unwrap_or(&t.name);
        if self.product == Sqlite {
            return self.quote(name);
        }
        name.split('.').map(|x| self.quote(x)).collect::<Vec<_>>().join(".")
    }

    /// How to read a column as a type, if that loses nothing.
    fn kind(&self, f: &Found, want: &Ty) -> Option<(Kind, bool, bool)> {
        let is = |xs: &[&str]| xs.contains(&f.ty.as_str());
        if self.product == Sqlite {
            // SQLite's rules for what a declared type prefers to store.
            let has = |xs: &[&str]| xs.iter().any(|x| f.ty.contains(x));
            let whole = has(&["int"]);
            let text = is_text(&f.ty);
            let number = is_number(&f.ty);
            return Some(match want {
                Ty::Int | Ty::Duration => (Kind::Int, number, false),
                Ty::Bool => (Kind::Bool, number, false),
                Ty::Decimal => (Kind::Decimal(0, -1), number, false),
                Ty::Id(_) | Ty::Loose(_) if whole => (Kind::Int, true, false),
                Ty::Id(_) | Ty::Loose(_) | Ty::Text | Ty::Enum(_) => (Kind::Text, text, false),
                Ty::Vector => (Kind::Text, false, false),
                Ty::Date => (Kind::Date, text, false),
                Ty::Instant => (Kind::Instant, false, false),
                Ty::Json => (Kind::Printed, false, false),
                _ => return None,
            });
        }
        let kind = match self.product {
            Postgres => match f.ty.as_str() {
                "int2" | "int4" | "int8" => Kind::Int,
                "bool" => Kind::Bool,
                "numeric" => Kind::Decimal(0, -1),
                "text" | "varchar" => Kind::Text,
                "uuid" => Kind::Uuid,
                "date" => Kind::Date,
                "timestamp" | "timestamptz" => Kind::Instant,
                "float4" | "float8" => return None,
                _ if !f.labels.is_empty() => Kind::Label(Labels { ty: f.full.clone(), all: f.labels.clone() }.into()),
                _ => Kind::Printed,
            },
            _ => match f.ty.as_str() {
                "tinyint" | "bit" if *want == Ty::Bool => Kind::Bool,
                "tinyint" | "smallint" | "mediumint" | "int" | "bigint" | "year" => Kind::Int,
                "decimal" => Kind::Decimal(0, -1),
                "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" => Kind::Text,
                "date" => Kind::Date,
                "datetime" | "timestamp" => Kind::Instant,
                // MariaDB has the last three.
                "json" | "time" | "set" | "uuid" | "inet4" | "inet6" => Kind::Printed,
                _ => return None,
            },
        };
        let kind = match (kind, f.digits) {
            (Kind::Decimal(..), Some((p, s))) if (1..=38).contains(&p) && (0..=p).contains(&s) => {
                Kind::Decimal(p as u8, s as i8)
            }
            (Kind::Decimal(..), Some((_, s))) if self.product == MySql => Kind::Decimal(0, s as i8),
            (k, _) => k,
        };
        // Databases that came from Oracle have keys of type numeric(6, 0).
        let kind = match (want, kind) {
            (Ty::Id(_) | Ty::Loose(_) | Ty::Int, Kind::Decimal(1..=18, 0)) => Kind::Int,
            (_, k) => k,
        };
        let fits = match want {
            Ty::Int | Ty::Duration => kind == Kind::Int,
            Ty::Bool => kind == Kind::Bool,
            Ty::Decimal => matches!(kind, Kind::Int | Kind::Decimal(..)),
            Ty::Text | Ty::Enum(_) => matches!(kind, Kind::Text | Kind::Uuid | Kind::Printed | Kind::Label(_)),
            Ty::Json => kind == Kind::Text || is_json(f),
            Ty::Vector => kind == Kind::Text || is_json(f) || VECTORS.contains(&f.ty.as_str()),
            Ty::Id(_) | Ty::Loose(_) => {
                matches!(kind, Kind::Int | Kind::Text | Kind::Uuid | Kind::Printed | Kind::Label(_))
            }
            Ty::Date => kind == Kind::Date,
            Ty::Instant => kind == Kind::Instant,
            _ => false,
        };
        let wide = is(&["bigint"]) && f.full.contains("unsigned");
        fits.then_some((kind, true, wide))
    }

    /// The digits a column of decimals needs, when its type doesn't say.
    async fn measure(&self, table: &str, field: &str, from: &str, c: &str, scale: i8) -> Result<Kind> {
        let (mut whole, mut frac) = (1, 0);
        let mut odd = None;
        if self.product == Sqlite {
            let each = |r: Vec<Cell>| {
                match decimal(&r[0]) {
                    Ok(Some((n, s))) => {
                        let digits = n.unsigned_abs().checked_ilog10().map_or(1, |d| d as i64 + 1);
                        whole = whole.max(digits - s as i64);
                        frac = frac.max(s as i64);
                    }
                    Ok(None) => {}
                    Err(m) => odd = Some(m),
                }
                Ok(())
            };
            self.read(format!("SELECT DISTINCT {c} FROM {from}"), &[], each).await.map_err(|e| match e {
                Trouble::Database(e) => Error::Data(self.failed(&e)),
                Trouble::Ours(e) => e.into(),
            })?;
        } else {
            let sql = if self.product == Postgres {
                format!("SELECT max(length(trunc(abs({c}))::text))::int8, max(scale({c}))::int8 FROM {from}")
            } else {
                format!(
                    "SELECT CAST(max(char_length(truncate(abs({c}), 0))) AS SIGNED), CAST({scale} AS SIGNED) FROM {from}"
                )
            };
            let r = self.all(sql, &[]).await?;
            whole = int(&r[0][0]).unwrap_or(1);
            frac = int(&r[0][1]).unwrap_or(0);
        }
        if let Some(m) = odd {
            return Err(Error::Data(format!("`{table}.{field}`: {m}")));
        }
        if whole + frac > 38 {
            return Err(Error::Data(format!("`{table}.{field}` needs more than 38 digits")));
        }
        Ok(Kind::Decimal((whole + frac) as u8, frac as i8))
    }
}

impl Kind {
    pub fn arrow(&self) -> DataType {
        match self {
            Kind::Int => DataType::Int64,
            Kind::Bool => DataType::Boolean,
            Kind::Decimal(p, s) => DataType::Decimal128(*p, *s),
            Kind::Text | Kind::Uuid | Kind::Printed | Kind::Label(_) => DataType::Utf8,
            Kind::Date => DataType::Date32,
            Kind::Instant => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        }
    }
}

impl Column {
    /// What to select from the Postgres that Rustle runs in, which hands over most values the way it keeps them.
    pub fn kept(&self) -> String {
        match self.kind {
            Kind::Int | Kind::Printed => self.select(Postgres),
            _ => self.sql.clone(),
        }
    }

    /// What to select, so that it arrives as a 64-bit number or text.
    pub fn select(&self, p: Product) -> String {
        let c = &self.sql;
        match (p, &self.kind) {
            // A column of JSON may hold numbers, which SQLite keeps as such.
            (Sqlite, Kind::Printed) => format!("CAST({c} AS TEXT)"),
            // It has no type for these. A number could be a count of seconds, of thousandths or of days, so it's refused.
            (Sqlite, Kind::Date | Kind::Instant) => format!("CAST({c} AS TEXT)"),
            (Sqlite | Mongo, _) => c.clone(),
            (Postgres, Kind::Int) => format!("{c}::int8"),
            (Postgres, Kind::Bool) => format!("{c}::int4::int8"),
            (Postgres, Kind::Date) => format!("({c} - date '1970-01-01')::int8"),
            (Postgres, Kind::Instant) => format!("(extract(epoch from {c}) * 1000000)::int8"),
            (Postgres, _) => format!("{c}::text"),
            (MySql, Kind::Int | Kind::Bool) if !self.wide => format!("CAST({c} AS SIGNED)"),
            (MySql, Kind::Date) => format!("CAST(DATEDIFF({c}, '1970-01-01') AS SIGNED)"),
            (MySql, Kind::Instant) => format!("CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', {c}) AS SIGNED)"),
            (MySql, _) => format!("CAST({c} AS CHAR)"),
        }
    }
}

/// A stored value as an exact decimal: its digits, and how many follow the point.
///
/// SQLite keeps 12.50 as the nearest binary fraction. Any decimal of up to 15 digits survives that, and is the
/// shortest one that reads back as the same fraction. With more digits, what was meant can't be known.
pub fn decimal(c: &Cell) -> std::result::Result<Option<(i128, u8)>, String> {
    let odd = |x: &dyn std::fmt::Display| format!("{x} isn't a plain decimal like 12.50");
    match c {
        Cell::Null => Ok(None),
        Cell::Int(i) => Ok(Some((*i as i128, 0))),
        Cell::Text(s) => parse_decimal(s).map(Some).ok_or_else(|| odd(s)),
        Cell::Broken(s) => Err(odd(s)),
        Cell::Real(x) => {
            let s = format!("{x}");
            let digits = s.trim_start_matches(['-', '0', '.']).bytes().filter(u8::is_ascii_digit).count();
            let known = digits <= 15 || s.trim_end_matches('0').bytes().filter(u8::is_ascii_digit).count() <= 15;
            if !known {
                let s = if s.len() > 40 { format!("{x:e}") } else { s };
                return Err(format!("{s} is stored as a rounded number, so its exact value isn't known"));
            }
            parse_decimal(&s).map(Some).ok_or_else(|| odd(&s))
        }
    }
}

/// `2026-01-31 09:30:00`, with or without a `T`, a fraction and a `Z`, and in UTC.
pub fn instant(s: &str) -> Option<i64> {
    let s = s.replacen(' ', "T", 1);
    let s = s.strip_suffix("+00:00").or(s.strip_suffix("+00")).unwrap_or(&s);
    parse_instant(&format!("{}Z", s.strip_suffix('Z').unwrap_or(s)))
}

/// Collects one column of the answer.
pub enum Builder {
    Int(Int64Builder),
    Bool(BooleanBuilder),
    Decimal(Decimal128Builder, u8, i8),
    Text(StringBuilder),
    Date(Date32Builder),
    Instant(TimestampMicrosecondBuilder),
}

impl Builder {
    pub fn new(k: &Kind) -> Builder {
        match k {
            Kind::Int => Builder::Int(Default::default()),
            Kind::Bool => Builder::Bool(Default::default()),
            Kind::Decimal(p, s) => Builder::Decimal(Decimal128Builder::new().with_data_type(k.arrow()), *p, *s),
            Kind::Text | Kind::Uuid | Kind::Printed | Kind::Label(_) => Builder::Text(Default::default()),
            Kind::Date => Builder::Date(Default::default()),
            Kind::Instant => Builder::Instant(TimestampMicrosecondBuilder::new().with_timezone("UTC")),
        }
    }

    pub fn push(&mut self, c: Cell) -> std::result::Result<(), String> {
        let odd = |c: &Cell, what: &str| {
            let v = match c {
                Cell::Text(s) => format!("{s:?}"),
                Cell::Broken(s) => return Err(format!("{s:?} isn't stored as UTF-8")),
                Cell::Real(x) => x.to_string(),
                c => text(c),
            };
            Err(format!("{v} isn't {what}"))
        };
        match self {
            Builder::Int(b) => match (&c, int(&c)) {
                (Cell::Null, _) => b.append_null(),
                (Cell::Real(x), _) if whole(*x).is_some() => b.append_option(whole(*x)),
                (_, Some(i)) => b.append_value(i),
                _ => return odd(&c, "a whole number that fits in 64 bits"),
            },
            Builder::Bool(b) => match c {
                Cell::Null => b.append_null(),
                Cell::Int(i @ (0 | 1)) => b.append_value(i == 1),
                c => return odd(&c, "true or false"),
            },
            Builder::Decimal(b, p, s) => match decimal(&c)? {
                None => b.append_null(),
                Some((n, scale)) => {
                    let up = (*s as u32).checked_sub(scale as u32).and_then(|d| n.checked_mul(10i128.pow(d)));
                    match up.filter(|n| n.unsigned_abs() < 10u128.pow(*p as u32)) {
                        Some(n) => b.append_value(n),
                        None => return odd(&c, "within its column's digits"),
                    }
                }
            },
            Builder::Text(b) => match &c {
                Cell::Null => b.append_null(),
                Cell::Text(s) => b.append_value(s),
                _ => return odd(&c, "text"),
            },
            Builder::Date(b) => match &c {
                Cell::Null => b.append_null(),
                Cell::Int(i) if i32::try_from(*i).is_ok() => b.append_value(*i as i32),
                Cell::Text(s) if parse_date(s).is_some() => b.append_option(parse_date(s)),
                _ => return odd(&c, "a date like 2026-01-31"),
            },
            Builder::Instant(b) => match &c {
                Cell::Null => b.append_null(),
                Cell::Int(i) => b.append_value(*i),
                Cell::Text(s) if instant(s).is_some() => b.append_option(instant(s)),
                _ => return odd(&c, "a moment like 2026-01-31 09:30:00"),
            },
        }
        Ok(())
    }

    pub fn finish(&mut self) -> ArrayRef {
        match self {
            Builder::Int(b) => Arc::new(b.finish()),
            Builder::Bool(b) => Arc::new(b.finish()),
            Builder::Decimal(b, ..) => Arc::new(b.finish()),
            Builder::Text(b) => Arc::new(b.finish()),
            Builder::Date(b) => Arc::new(b.finish()),
            Builder::Instant(b) => Arc::new(b.finish()),
        }
    }
}
