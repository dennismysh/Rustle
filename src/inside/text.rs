//! SQL that is still being written: pieces of text, columns, and queries inside queries.
//!
//! A column is named by the table it comes from, wherever that table ends up. Only once everything is written out does
//! [`Writer`] find the way to it, and let each query on the way pass it on. So rows can be wrapped in another query, as
//! `take` needs, without changing what was said about them before.
use super::value::{Scalar, Val};
use crate::error::{Error, Result};
use std::cell::RefCell;
use std::rc::Rc;

pub type Block = Rc<RefCell<Select>>;

#[derive(Clone, Debug)]
pub enum Piece {
    Text(String),
    /// A table's name in the query, and the column's, quoted.
    Column(String, String),
    Query(Block),
    /// Writes nothing. It says that this expression can stop the whole query, as numbers that don't fit do.
    Risky,
}

impl PartialEq for Piece {
    fn eq(&self, other: &Piece) -> bool {
        match (self, other) {
            (Piece::Text(a), Piece::Text(b)) => a == b,
            (Piece::Column(a, b), Piece::Column(c, d)) => a == c && b == d,
            (Piece::Query(a), Piece::Query(b)) => Rc::ptr_eq(a, b),
            (Piece::Risky, Piece::Risky) => true,
            _ => false,
        }
    }
}

/// An expression. Anything but a single name or call stands in brackets of its own.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Sql(pub Vec<Piece>);

pub fn raw(s: impl Into<String>) -> Sql {
    Sql(vec![Piece::Text(s.into())])
}

pub fn column(table: &str, name: &str) -> Sql {
    Sql(vec![Piece::Column(table.into(), name.into())])
}

/// Puts expressions in the places of `{}`. The form never holds text from a query or a schema.
pub fn fill(form: &str, args: &[&Sql]) -> Sql {
    let mut out: Vec<Piece> = vec![];
    let mut add = |p: Piece| match (out.last_mut(), p) {
        (Some(Piece::Text(a)), Piece::Text(b)) => a.push_str(&b),
        (_, p) => out.push(p),
    };
    let mut parts = form.split("{}");
    add(Piece::Text(parts.next().unwrap_or("").into()));
    let mut args = args.iter();
    for text in parts {
        args.next().expect("an expression for each place").0.iter().cloned().for_each(&mut add);
        add(Piece::Text(text.into()));
    }
    out.retain(|p| !matches!(p, Piece::Text(t) if t.is_empty()));
    Sql(out)
}

/// A text as SQL writes it, whatever `standard_conforming_strings` says.
pub fn quoted(s: &str) -> String {
    let s = s.replace('\'', "''");
    if s.contains('\\') { format!("E'{}'", s.replace('\\', "\\\\")) } else { format!("'{s}'") }
}

pub fn name(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

impl Sql {
    pub fn is(&self, text: &str) -> bool {
        matches!(&self.0[..], [Piece::Text(t)] if t == text)
    }
    pub fn yes(&self) -> bool {
        self.is("true")
    }
    pub fn no(&self) -> bool {
        self.is("false")
    }
    pub fn has_columns(&self) -> bool {
        self.0.iter().any(|p| matches!(p, Piece::Column(..) | Piece::Query(_)))
    }
    /// The same expression, marked as one that can stop the query.
    pub fn risky(mut self) -> Sql {
        self.0.push(Piece::Risky);
        self
    }
    pub fn is_risky(&self) -> bool {
        self.0.iter().any(|p| match p {
            Piece::Query(q) => q.borrow().is_risky(),
            p => *p == Piece::Risky,
        })
    }
    /// The tables it reads, apart from those of queries inside it.
    pub fn tables(&self) -> impl Iterator<Item = &String> {
        self.0.iter().filter_map(|p| if let Piece::Column(t, _) = p { Some(t) } else { None })
    }
    /// The tables it reads, and the ones that queries inside it read from around them.
    pub fn all_tables(&self) -> Vec<String> {
        let one = |p: &Piece| match p {
            Piece::Text(_) | Piece::Risky => vec![],
            Piece::Column(t, _) => vec![t.clone()],
            Piece::Query(q) => q.borrow().all_tables(),
        };
        self.0.iter().flat_map(one).collect()
    }
    pub fn has_query(&self) -> bool {
        self.0.iter().any(|p| matches!(p, Piece::Query(_)))
    }
}

#[derive(Clone, Debug)]
pub enum Reads {
    Table(String),
    /// A function that gives rows, and the names of its columns.
    Call(Sql, String),
    Query(Block),
}

#[derive(Clone, Debug)]
pub struct Item {
    pub name: String,
    pub from: Reads,
    /// What a `LEFT JOIN` joins on. Without it, every row goes with every row.
    pub on: Option<Sql>,
}

/// A value to sort by, whether it goes down, and whether it can be missing.
#[derive(Clone, Debug, PartialEq)]
pub struct Key {
    pub sql: Sql,
    pub down: bool,
    pub maybe: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Select {
    /// The names of columns, and what is in them.
    pub columns: Vec<(String, Sql)>,
    pub from: Vec<Item>,
    pub tests: Vec<Sql>,
    /// How many of the first columns make the groups.
    pub group: usize,
    /// How many of the first columns tell rows apart. The others are the same wherever those are.
    pub distinct: usize,
    pub order: Vec<Key>,
    pub take: Option<i64>,
    pub skip: i64,
    /// Rows were merged, so only its own columns can be read from outside.
    pub closed: bool,
    /// Instead of all of the above: two queries, and the word between them.
    pub both: Option<(Block, &'static str, Block)>,
    /// Rows that were looked up by a key already: the table, the key, and how to tell that the row is there.
    pub followed: Vec<(String, Sql, String)>,
    /// Totals over some rows that were worked out already: how the program says those rows, the name of the query that
    /// goes through them, and a row there.
    pub folded: Vec<(String, String, Val)>,
    /// Whether it gives one row of totals.
    pub total: bool,
    /// The column that a row around it is matched with, and what with. That is one of the tests too.
    pub link: Option<(Scalar, Scalar)>,
    /// How many columns were added so that queries around this one can read them.
    pub passed: usize,
}

impl Select {
    pub fn block(self) -> Block {
        Rc::new(RefCell::new(self))
    }

    /// Whether this query can read a column of this table.
    pub fn reads(&self, table: &str) -> bool {
        self.from.iter().any(|i| i.name == table || matches!(&i.from, Reads::Query(q) if q.borrow().passes(table)))
    }
    fn passes(&self, table: &str) -> bool {
        !self.closed && self.reads(table)
    }

    /// Every expression in it, apart from those of the queries it reads from.
    fn all_sql(&self) -> impl Iterator<Item = &Sql> {
        let on = self.from.iter().filter_map(|i| i.on.as_ref());
        self.columns.iter().map(|c| &c.1).chain(&self.tests).chain(self.order.iter().map(|k| &k.sql)).chain(on)
    }

    fn is_risky(&self) -> bool {
        self.all_sql().any(Sql::is_risky)
            || self.from.iter().any(|i| match &i.from {
                Reads::Table(_) => false,
                Reads::Call(f, _) => f.is_risky(),
                Reads::Query(q) => q.borrow().is_risky(),
            })
            || self.both.as_ref().is_some_and(|(a, _, b)| a.borrow().is_risky() || b.borrow().is_risky())
    }

    /// Lets only the rows through that pass a test. Postgres may apply tests in any order, so one that can stop the query
    /// says itself that it comes after the others.
    pub fn test(&mut self, p: Sql) {
        let p = if p.is_risky() && !self.tests.is_empty() {
            let form = format!("(CASE WHEN {} THEN {{}} ELSE false END)", vec!["{}"; self.tests.len()].join(" AND "));
            fill(&form, &self.tests.iter().chain([&p]).collect::<Vec<_>>())
        } else {
            p
        };
        self.tests.push(p);
    }

    /// The tables around it that it reads.
    pub fn all_tables(&self) -> Vec<String> {
        let mut out: Vec<String> = self.all_sql().flat_map(Sql::all_tables).collect();
        for i in &self.from {
            match &i.from {
                Reads::Table(_) => {}
                Reads::Call(f, _) => out.extend(f.all_tables()),
                Reads::Query(q) => out.extend(q.borrow().all_tables()),
            }
        }
        if let Some((a, _, b)) = &self.both {
            out.extend([a.borrow().all_tables(), b.borrow().all_tables()].concat());
        }
        out.retain(|t| !self.reads(t));
        out
    }
}

/// Writes queries out. It knows the queries around the one it is at, the closest last.
pub struct Writer {
    pub around: Vec<Block>,
}

fn lost<T>() -> Result<T> {
    Err(Error::Unsupported("reading these rows again in Postgres, after they were merged or combined".into()))
}

impl Writer {
    /// How to name a column here.
    fn find(&self, table: &str, column: &str) -> Result<String> {
        for block in self.around.iter().rev() {
            let b = block.borrow();
            for i in &b.from {
                if i.name == table {
                    // A group that isn't there has counted nothing.
                    let counts = |q: &Block| {
                        q.borrow().columns.iter().any(|c| {
                            c.0 == column && matches!(c.1.0.first(), Some(Piece::Text(t)) if t.starts_with("count("))
                        })
                    };
                    if let (Some(_), Reads::Query(q)) = (&i.on, &i.from)
                        && counts(q)
                    {
                        return Ok(format!("coalesce({table}.{column}, 0)"));
                    }
                    return Ok(format!("{table}.{column}"));
                }
                if let Reads::Query(q) = &i.from
                    && q.borrow().passes(table)
                {
                    let want = super::text::column(table, column);
                    let mut q = q.borrow_mut();
                    if let Some((n, _)) = q.columns.iter().find(|c| c.1 == want) {
                        return Ok(format!("{}.{n}", i.name));
                    }
                    q.passed += 1;
                    let n = format!("p{}", q.passed);
                    q.columns.push((n.clone(), want));
                    return Ok(format!("{}.{n}", i.name));
                }
            }
        }
        lost()
    }

    pub fn sql(&mut self, s: &Sql) -> Result<String> {
        let mut out = String::new();
        for p in &s.0 {
            match p {
                Piece::Text(t) => out += t,
                Piece::Risky => {}
                Piece::Column(t, c) => out += &self.find(t, c)?,
                Piece::Query(q) => out += &self.query(q)?,
            }
        }
        Ok(out)
    }

    /// What is in the query first, and what it reads from last: until then, more columns may be asked of that.
    pub fn query(&mut self, block: &Block) -> Result<String> {
        if let Some((a, word, b)) = &block.borrow().both {
            return Ok(format!("{} {word} {}", self.query(a)?, self.query(b)?));
        }
        self.around.push(block.clone());
        let out = self.inside(block);
        self.around.pop();
        out
    }

    fn inside(&mut self, block: &Block) -> Result<String> {
        // Columns can only be added by a query around this one, which has asked by now.
        let b = block.borrow();
        let mut out = String::from("SELECT");
        if b.distinct > 0 && b.distinct == b.columns.len() {
            out += " DISTINCT";
        } else if b.distinct > 0 {
            out += &format!(" DISTINCT ON ({})", places(b.distinct));
        }
        let mut columns = vec![];
        for (n, e) in &b.columns {
            columns.push(format!("{} AS {n}", self.sql(e)?));
        }
        if !columns.is_empty() {
            out += &format!(" {}", columns.join(", "));
        }
        let tests = b.tests.iter().map(|t| self.sql(t)).collect::<Result<Vec<_>>>()?;
        let mut order = vec![];
        for k in &b.order {
            let nulls = if k.maybe { if k.down { " NULLS LAST" } else { " NULLS FIRST" } } else { "" };
            order.push(format!("{}{}{nulls}", self.sql(&k.sql)?, if k.down { " DESC" } else { "" }));
        }
        let mut from = vec![];
        for (i, item) in b.from.iter().enumerate().rev() {
            let on = item.on.as_ref().map(|on| self.sql(on)).transpose()?;
            let (what, inner) = match &item.from {
                Reads::Table(t) => (format!("{t} AS {}", item.name), false),
                Reads::Call(f, columns) => (format!("{} AS {}{columns}", self.sql(f)?, item.name), true),
                Reads::Query(q) => (format!("({}) AS {}", self.query(q)?, item.name), true),
            };
            let lateral = if inner && (i > 0 || self.around.len() > 1) { "LATERAL " } else { "" };
            from.push(match on {
                Some(on) if i == 0 => format!("(SELECT 1) AS one LEFT JOIN {lateral}{what} ON {on}"),
                Some(on) => format!("LEFT JOIN {lateral}{what} ON {on}"),
                None if i == 0 => format!("{lateral}{what}"),
                None => format!("CROSS JOIN {lateral}{what}"),
            });
        }
        from.reverse();
        if !from.is_empty() {
            out += &format!(" FROM {}", from.join(" "));
        }
        if !tests.is_empty() {
            out += &format!(" WHERE {}", tests.join(" AND "));
        }
        if b.group > 0 {
            out += &format!(" GROUP BY {}", places(b.group));
        }
        if !order.is_empty() {
            out += &format!(" ORDER BY {}", order.join(", "));
        }
        if let Some(n) = b.take {
            out += &format!(" LIMIT {n}");
        }
        if b.skip > 0 {
            out += &format!(" OFFSET {}", b.skip);
        }
        Ok(out)
    }
}

fn places(n: usize) -> String {
    (1..=n).map(|i| i.to_string()).collect::<Vec<_>>().join(", ")
}
