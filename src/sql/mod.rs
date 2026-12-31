//! `rustle from-sql`: writes a SQL query as Rustle, for a schema.
//!
//! A translation gives the same rows as the SQL, or it isn't given. Where Rustle can't say quite the same, such as a sum
//! of nothing that is 0 and not NULL, a note says so. A join becomes a reference where the schema has one.
//!
//! `from` finds how each table is reached, `value` writes expressions with the three-valued logic of SQL spelled out
//! where a value can be missing, and `select` puts the stages in order.
mod from;
mod over;
mod select;
mod value;

use crate::check::{Schema, Ty};
use crate::error::{Error, Result};
use crate::problem::Program;
use sqlparser::ast::{BinaryOperator, Expr, Ident, Query, Select, SelectItem, Statement, Visit, Visitor};
use sqlparser::dialect::{Dialect, GenericDialect, MySqlDialect, PostgreSqlDialect, SQLiteDialect};
use sqlparser::parser::Parser;
use std::collections::{BTreeSet, HashMap};
use std::fmt::Display;
use std::ops::ControlFlow;

/// Whose SQL it is. They differ in where NULLs sort.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flavour {
    Any,
    Postgres,
    MySql,
    Sqlite,
}

impl Flavour {
    pub fn named(s: &str) -> Option<Flavour> {
        Some(match s {
            "postgres" | "postgresql" => Flavour::Postgres,
            "mysql" | "mariadb" => Flavour::MySql,
            "sqlite" => Flavour::Sqlite,
            _ => return None,
        })
    }

    fn dialect(self) -> Box<dyn Dialect> {
        match self {
            Flavour::Any => Box::new(GenericDialect {}),
            Flavour::Postgres => Box::new(PostgreSqlDialect {}),
            Flavour::MySql => Box::new(MySqlDialect {}),
            Flavour::Sqlite => Box::new(SQLiteDialect {}),
        }
    }
}

/// A query in Rustle.
#[derive(Clone, Debug)]
pub struct Translation {
    pub text: String,
    /// Where it differs from the SQL, or needs something from whoever runs it.
    pub notes: Vec<String>,
}

impl Display for Translation {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        for n in &self.notes {
            writeln!(f, "// {n}")?;
        }
        writeln!(f, "{}", self.text)
    }
}

fn cant<T>(what: impl Display, why: impl Display) -> Result<T> {
    let what: String = what.to_string().split_whitespace().collect::<Vec<_>>().join(" ");
    let short = if what.chars().count() > 80 { what.chars().take(77).chain("...".chars()).collect() } else { what };
    Err(Error::Usage(format!("can't translate `{short}`: {why}")))
}

pub fn translate(schema: &str, sql: &str, flavour: Flavour) -> Result<Translation> {
    let all = Parser::parse_sql(&*flavour.dialect(), sql).map_err(|e| {
        Error::Usage(format!("can't read this SQL: {}", e.to_string().trim_start_matches("sql parser error: ")))
    })?;
    let q = match &all[..] {
        [Statement::Query(q)] => q,
        [] => return Err(Error::Usage("there is no SQL here".into())),
        [s] => return cant(s, "only queries can be; Rustle doesn't change data"),
        _ => return Err(Error::Usage("give one SQL query at a time".into())),
    };
    let known =
        Program::new(schema, "\n0").compile().map_err(|p| Error::Usage(format!("the schema doesn't check: {p}")))?;
    // A total that counts a value more than once has to say so. Rustle's own check finds which ones do.
    let (mut repeated, mut tries) = (BTreeSet::new(), 0);
    loop {
        let mut w = Writer::new(&known.schema, flavour, repeated.clone());
        let text = w.program(q)?;
        let error = match Program::new(schema, &text).compile() {
            Ok(_) => {
                if !repeated.is_empty() {
                    w.note(
                        "`repeated(...)` marks a total where the SQL counts a value more than once, because of its joins. \
                         That is often a mistake.",
                    );
                }
                return Ok(Translation { text, notes: w.notes });
            }
            Err(p) => p,
        };
        let double = |e: &Error| crate::problem::message(e).contains("more than once");
        if double(&error.error) && tries < w.sums.len() {
            // The first total that this moves the mistake away from is the one it is about.
            let place = |e: &Error| crate::problem::position(e).map(|p| (p.line, p.col));
            let old = place(&error.error);
            let better = w.sums.iter().filter(|i| !repeated.contains(*i)).find(|i| {
                let mut with = repeated.clone();
                with.insert(i.to_string());
                let mut w = Writer::new(&known.schema, flavour, with);
                let Ok(text) = w.program(q) else { return false };
                match Program::new(schema, &text).compile() {
                    Ok(_) => true,
                    Err(p) => !double(&p.error) || place(&p.error) > old,
                }
            });
            if let Some(i) = better {
                repeated.insert(i.clone());
                tries += 1;
                continue;
            }
        }
        if let Some(text) = named_params(schema, &text) {
            return Ok(Translation { text, notes: w.notes });
        }
        return Err(Error::Usage(format!(
            "can't translate this query: the closest there is doesn't check: {}\n\n{text}",
            error.error
        )));
    }
}

/// The same program where parameters have one of the types that the schema names, if it checks then.
fn named_params(schema: &str, text: &str) -> Option<String> {
    let types = crate::syntax::parse(schema).ok()?.types;
    let reach = |text: &str| match Program::new(schema, text).compile() {
        Ok(_) => (usize::MAX, 0),
        Err(p) => crate::problem::position(&p.error).map_or((0, 0), |p| (p.line as usize, p.col as usize)),
    };
    let mut lines: Vec<String> = text.lines().map(String::from).collect();
    let mut best = reach(text);
    for i in 0..lines.iter().take_while(|l| l.starts_with("param ")).count() {
        let (name, plain) = lines[i].split_once(": ").map(|(a, b)| (a.to_string(), b.to_string()))?;
        for (n, ..) in types.iter().filter(|t| t.1 == plain) {
            let before = std::mem::replace(&mut lines[i], format!("{name}: {n}"));
            let now = reach(&lines.join("\n"));
            if now > best {
                best = now;
                break;
            }
            lines[i] = before;
        }
    }
    (best.0 == usize::MAX).then(|| lines.join("\n"))
}

struct Names(Vec<String>);

impl Visitor for Names {
    type Break = ();
    fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> {
        for p in &s.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = p {
                self.0.push(word(&alias.value));
            }
        }
        ControlFlow::Continue(())
    }
}

/// How tightly the outermost sign of an expression binds.
mod tight {
    /// A pipe, or an `if`.
    pub const LOOSE: u8 = 0;
    pub const OR: u8 = 1;
    pub const AND: u8 = 2;
    pub const COMPARE: u8 = 3;
    pub const DEFAULT: u8 = 4;
    pub const ADD: u8 = 5;
    pub const MULTIPLY: u8 = 6;
    pub const UNARY: u8 = 7;
    pub const ATOM: u8 = 8;
}

/// Something that takes its type from what it stands beside.
#[derive(Clone, Debug, PartialEq)]
enum Open {
    No,
    /// A text, which can also mean a date or a case.
    Text(String),
    Number,
    /// A placeholder.
    Param(String),
    /// A year, which SQL has as a number and Rustle as its first day.
    Year,
    /// The same from SQLite's `strftime`, which gives a text.
    YearText,
}

/// An expression in Rustle.
#[derive(Clone, Debug)]
struct Value {
    text: String,
    ty: Ty,
    tight: u8,
    open: Open,
    /// The rows of the sums in it: in SQL it is NULL if there are none, and here such a sum is 0.
    rows: Option<Rows>,
}

#[derive(Clone, Debug)]
struct Rows {
    of: Vec<String>,
    /// Whether the value is 0 here if there are none.
    zero: bool,
}

impl Rows {
    /// Whether one of the sums has no rows.
    fn empty(&self) -> Value {
        let empty = |r: &String| Value::new(format!("{r} | empty"), Ty::Bool, tight::LOOSE);
        match &self.of[..] {
            [one] => empty(one),
            all => value::or(all.iter().map(empty).collect()),
        }
    }
}

impl Value {
    fn new(text: impl Into<String>, ty: Ty, tight: u8) -> Value {
        Value { text: text.into(), ty, tight, open: Open::No, rows: None }
    }

    fn atom(text: impl Into<String>, ty: Ty) -> Value {
        Value::new(text, ty, tight::ATOM)
    }

    fn none() -> Value {
        Value::atom("none", Ty::Never.opt())
    }

    /// The text, in brackets if it stands beside something that binds tighter.
    fn at(&self, tight: u8) -> String {
        if self.tight < tight { format!("({})", self.text) } else { self.text.clone() }
    }

    fn optional(&self) -> bool {
        matches!(self.ty, Ty::Option(_))
    }

    /// The type of the value if it's there.
    fn plain(&self) -> &Ty {
        if let Ty::Option(t) = &self.ty { t } else { &self.ty }
    }
}

/// A column of a table, or of a query inside this one.
#[derive(Clone, Debug)]
struct Column {
    name: String,
    /// What SQL calls it.
    known_as: Vec<String>,
    ty: Ty,
}

/// How to get to the row of a table in `FROM`.
#[derive(Clone, Debug, PartialEq)]
enum Reach {
    /// Not joined yet.
    Pending,
    /// The row itself has its columns.
    Row,
    /// The row has a field with this name that holds them.
    Field(String),
    /// Through a reference: which table has it, and its field.
    Reference(usize, String),
    /// Many rows, which are only there inside a total.
    Late(Late),
    /// There is none, so every column is missing.
    Missing,
    /// It belongs to the query around this one.
    Outside,
}

/// A `LEFT JOIN` to many rows.
#[derive(Clone, Debug, PartialEq)]
struct Late {
    /// The table before it, and its field with these rows, or none if the schema has no such field.
    many: Option<(usize, String)>,
    /// What else has to hold for these rows.
    on: Vec<Expr>,
    parent: Option<usize>,
}

#[derive(Clone, Debug)]
struct Source {
    /// Its name in the SQL.
    alias: String,
    /// The table in the schema, if it is one.
    table: Option<String>,
    /// All its rows, in Rustle.
    text: String,
    columns: Vec<Column>,
    /// Columns that tell its rows apart.
    key: Vec<usize>,
    reach: Reach,
}

/// Where a column is: its table and its place there.
type Place = (usize, usize);

/// A grouping: its expression as each row has it, and its name in a group.
#[derive(Clone, Debug)]
struct Group {
    row: String,
    out: Value,
}

/// The rows that totals are about.
#[derive(Clone, Debug)]
enum Totals {
    /// The set with this name.
    Of(String),
    /// The rows of late joins, for the one row there is.
    Joined,
}

/// A query that is being written, for the names in it.
#[derive(Clone, Debug, Default)]
struct Scope {
    sources: Vec<Source>,
    /// A name for the row, for queries inside this one, and whether they needed it.
    name: String,
    named: bool,
    groups: Option<Vec<Group>>,
    totals: Option<Totals>,
    /// Names here stand for something further out.
    hidden: bool,
    /// What each function with OVER gives, by its SQL.
    windows: Vec<(String, Value)>,
    /// Whether they left its rows as a list.
    list: bool,
    /// Whether its rows were put in groups for that, so that a name for the first rows is gone.
    regrouped: bool,
    /// The first `LEFT JOIN` to many rows: the name of the table and its key.
    late: Option<(String, String)>,
}

/// Stands after the first rows of a pipe, until it is known if they need a name.
const NAME: char = '\u{1}';

/// What the columns of a query have to be like, to go with another one.
struct Like {
    names: Vec<String>,
    /// Which can be missing on the other side.
    optional: Vec<bool>,
    /// Which are a Decimal there.
    decimal: Vec<bool>,
    /// Which are an ordinary value there, and not a reference.
    bare: Vec<bool>,
}

/// The type of a value if it's there.
fn plain(ty: &Ty) -> &Ty {
    if let Ty::Option(t) = ty { t } else { ty }
}

impl Like {
    fn new(o: &Output) -> Like {
        Like {
            names: o.columns.iter().map(|c| c.0.clone()).collect(),
            optional: o.columns.iter().map(|c| matches!(c.1, Ty::Option(_))).collect(),
            bare: o.columns.iter().map(|c| !matches!(plain(&c.1), Ty::Id(_) | Ty::Loose(_))).collect(),
            decimal: o.columns.iter().map(|c| c.1 == Ty::Decimal || c.1 == Ty::Decimal.opt()).collect(),
        }
    }
}

/// Columns that a query gives.
#[derive(Clone, Debug)]
struct Output {
    /// Rows, and then what happens to them.
    stages: Vec<String>,
    columns: Vec<(String, Ty)>,
    /// What SQL calls them, for the first ones.
    known_as: Vec<String>,
    /// Columns that tell its rows apart.
    key: Vec<usize>,
    /// It is one record, and not a set.
    single: bool,
    /// It is a list even without the order of the query.
    list: bool,
}

impl Output {
    /// Makes it a set, as what comes next needs one.
    fn unlist(&mut self) {
        if !self.list && self.stages.last().is_some_and(|s| s.starts_with("sort ")) {
            self.stages.pop();
        }
        if std::mem::take(&mut self.list) {
            self.stages.push("distinct".into());
        }
    }

    fn line(&self) -> String {
        self.stages.join(" | ")
    }

    fn lines(&self) -> String {
        pretty(&self.stages, "")
    }
}

struct Writer<'a> {
    schema: &'a Schema,
    flavour: Flavour,
    notes: Vec<String>,
    params: Vec<(String, String)>,
    /// Placeholders by what SQL calls them, with the name and type they got.
    given: HashMap<String, (String, Ty)>,
    lets: Vec<(String, String)>,
    /// Queries that `WITH` names.
    named: HashMap<String, Source>,
    scopes: Vec<Scope>,
    /// Names that already mean something.
    taken: Vec<String>,
    /// The totals so far, and which of them count a value more than once.
    sums: Vec<String>,
    repeated: BTreeSet<String>,
    /// Whether what was last written depends on a value that can be missing.
    unsure: bool,
    /// How deep the query being written is inside others in FROM and WITH.
    inner: usize,
    /// What `Scope::late` was in the last FROM that failed: the name of the table and its key.
    late: Option<(String, String)>,
    /// Columns that were added to the last result to keep its rows apart.
    added: Vec<Expr>,
}

const RESERVED: [&str; 17] = [
    "this", "db", "if", "match", "some", "none", "true", "false", "every", "rows", "as", "in", "is", "then", "else",
    "desc", "to",
];

impl<'a> Writer<'a> {
    fn new(schema: &'a Schema, flavour: Flavour, repeated: BTreeSet<String>) -> Writer<'a> {
        let mut taken: Vec<String> = RESERVED.map(String::from).to_vec();
        for t in &schema.tables {
            taken.push(t.name.clone());
            taken.extend(t.fields.iter().map(|f| f.0.clone()));
            taken.extend(t.many.iter().map(|f| f.0.clone()));
        }
        taken.extend(schema.enums.iter().flat_map(|e| e.1.clone()));
        Writer {
            schema,
            flavour,
            notes: vec![],
            params: vec![],
            given: HashMap::new(),
            lets: vec![],
            named: HashMap::new(),
            scopes: vec![],
            taken,
            sums: vec![],
            repeated,
            unsure: false,
            inner: 0,
            late: None,
            added: vec![],
        }
    }

    fn program(&mut self, q: &Query) -> Result<String> {
        // Names of columns, so that nothing else is called the same.
        let mut names = Names(vec![]);
        let _ = q.visit(&mut names);
        self.taken.extend(names.0);
        let main = self.query(q, true, None)?.lines();
        let params = self.params.iter().map(|(n, t)| format!("param {n}: {t}\n"));
        let lets = self.lets.iter().map(|(n, t)| format!("let {n} = {t}\n"));
        Ok(params.chain(lets).collect::<String>() + &main)
    }

    fn note(&mut self, n: impl Into<String>) {
        let n = n.into();
        if !self.notes.contains(&n) {
            self.notes.push(n);
        }
    }

    /// A name that means nothing yet, like this one.
    fn fresh(&mut self, like: &str) -> String {
        let like = word(like);
        let free = |n: &String| !self.taken.contains(n);
        let name = std::iter::once(like.clone()).chain((2..).map(|i| format!("{like}{i}"))).find(free).unwrap();
        self.taken.push(name.clone());
        name
    }

    fn scope(&mut self) -> &mut Scope {
        self.scopes.last_mut().unwrap()
    }

    /// A name that stands first in an expression about the current row. A table can have the same one.
    fn first(&self, name: &str) -> String {
        if self.schema.table(name).is_some() { format!("this.{name}") } else { name.into() }
    }

    /// All rows of a table, where a field can have the same name.
    fn all(&self, table: &str, in_row: bool) -> String {
        let field = self
            .schema
            .tables
            .iter()
            .any(|t| t.fields.iter().any(|f| f.0 == table) || t.many.iter().any(|f| f.0 == table));
        if field && in_row { format!("db.{table}") } else { table.into() }
    }
}

/// Parts of a text between signs that stand outside all brackets and quotes.
fn parts<'t>(text: &'t str, sign: &str) -> Vec<&'t str> {
    let (mut out, mut from, mut depth, mut quote) = (vec![], 0, 0, false);
    for (i, c) in text.char_indices() {
        match c {
            '"' => quote = !quote,
            _ if quote => {}
            '(' | '{' | '[' => depth += 1,
            ')' | '}' | ']' => depth -= 1,
            _ => {}
        }
        if depth == 0 && !quote && i >= from && text[i..].starts_with(sign) {
            out.push(&text[from..i]);
            from = i + sign.len();
        }
    }
    out.push(&text[from..]);
    out
}

/// One stage on a line, and one field on a line where they are long.
fn pretty(stages: &[impl AsRef<str>], indent: &str) -> String {
    const WIDE: usize = 100;
    let all = stages.iter().map(|s| s.as_ref()).collect::<Vec<_>>();
    let line = all.join(" | ");
    if all.len() < 3 && line.len() + indent.len() <= WIDE {
        return line;
    }
    let split = |s: &&str| {
        let inside = |word: &str, close: &str| s.strip_prefix(word).and_then(|s| s.strip_suffix(close));
        if s.len() + indent.len() + 2 <= WIDE {
            return s.to_string();
        }
        if let Some(fields) = inside("select { ", " }").or(inside("{ ", " }")) {
            let word = if s.starts_with("select") { "select {" } else { "{" };
            let step = format!(",\n{indent}    ");
            return format!("{word}\n{indent}    {}\n{indent}  }}", parts(fields, ", ").join(&step));
        }
        if let Some(set) = inside("union (", ")") {
            let deeper = format!("{indent}    ");
            return format!("union (\n{deeper}{}\n{indent}  )", pretty(&parts(set, " | "), &deeper));
        }
        s.to_string()
    };
    all.iter().map(split).collect::<Vec<_>>().join(&format!("\n{indent}| "))
}

/// A SQL name as Rustle can write it.
fn word(name: &str) -> String {
    let mut s: String = name.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    if !s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') {
        s.insert(0, '_');
    }
    if RESERVED.contains(&s.as_str()) {
        s.push('_');
    }
    s
}

fn same_name(a: &str, b: &Ident) -> bool {
    a.eq_ignore_ascii_case(&b.value)
}

fn all_of(e: &Expr) -> Vec<Expr> {
    let mut all = vec![];
    split(e, &mut all);
    all
}

/// The conditions of which one has to hold.
fn either(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::Nested(e) => either(e, out),
        Expr::BinaryOp { left, op: BinaryOperator::Or, right } => {
            either(left, out);
            either(right, out);
        }
        e => out.push(e.clone()),
    }
}

/// The conditions that all have to hold.
fn split(e: &Expr, out: &mut Vec<Expr>) {
    use BinaryOperator::{And, Or};
    match e {
        Expr::Nested(e) => split(e, out),
        Expr::BinaryOp { left, op: And, right } => {
            split(left, out);
            split(right, out);
        }
        Expr::BinaryOp { op: Or, .. } => {
            // `a and b or a and c` always needs `a`, which can be what joins two tables.
            let mut ways = vec![];
            either(e, &mut ways);
            let mut ways: Vec<Vec<Expr>> = ways.iter().map(all_of).collect();
            let shared: Vec<Expr> = ways[0].iter().filter(|x| ways.iter().all(|w| w.contains(x))).cloned().collect();
            if shared.is_empty() {
                out.push(e.clone());
                return;
            }
            ways.iter_mut().for_each(|w| w.retain(|x| !shared.contains(x)));
            out.extend(shared);
            if ways.iter().all(|w| !w.is_empty()) {
                let join =
                    |a: Expr, op: BinaryOperator, b: Expr| Expr::BinaryOp { left: a.into(), op, right: b.into() };
                let and = |w: Vec<Expr>| w.into_iter().map(|x| Expr::Nested(x.into())).reduce(|a, b| join(a, And, b));
                out.extend(ways.into_iter().filter_map(and).reduce(|a, b| join(a, Or, b)));
            }
        }
        e => out.push(e.clone()),
    }
}
