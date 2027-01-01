//! Queries as SQL that Postgres runs itself.
//!
//! The same checked program that `plan` turns into steps for Rustle's own engine becomes one `SELECT` here. Postgres
//! plans and runs it like any other, with its indexes, statistics, permissions and transactions.
//!
//! A query inside a row stays one: `orders | select { id, total: items | sum(price) }` has a `LATERAL` query that adds
//! up the items of each order. An index on `items.order` makes that fast. Totals over the rows of a group are worked
//! out where the groups are made.
//!
//! Where Postgres doesn't say that something holds, such as that a reference finds its row, the query is refused: a
//! wrong schema would give a wrong answer.
mod text;
mod value;

use crate::check::{Checked, Schema, Table, Ty};
use crate::core::*;
use crate::error::{Error, Result};
use crate::exec::arrange;
use crate::store::remote::{Promises, Remote};
use crate::syntax::ast::{Agg, Lit as Written, Op, SetOp, Unit};
use std::collections::HashMap;
use std::rc::Rc;
use text::*;
use value::*;

/// What the answer looks like.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Form {
    /// One column of JSON, with an object for each row.
    Json,
    /// A column for each field. Records and sets inside a row are JSON.
    Columns,
}

/// A query for Postgres.
pub struct Query {
    pub sql: String,
    /// The same with totals worked out for all keys at once, and then joined, instead of for each row that wants them.
    /// Which is faster depends on how many rows do, and Postgres can tell.
    pub at_once: Option<String>,
    /// Queries that have to give a row for the answer to be right, and what to say if one doesn't.
    pub needs: Vec<(String, String)>,
}

/// What Postgres says about a table.
struct Stored {
    /// Its name as SQL writes it.
    from: String,
    /// How to read each field.
    fields: Vec<(String, Column)>,
    promises: Promises,
}

/// The name of a column, its type in Postgres, and the cases if that is an enum.
struct Column {
    sql: String,
    ty: String,
    cases: Vec<String>,
}

enum Failure {
    /// Writing stopped because it needs to know this table first.
    Open(String),
    /// The rows of a group can't be had where the groups are made.
    Apart,
    Error(Error),
}
impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Failure::Error(e)
    }
}
type R<T> = std::result::Result<T, Failure>;

/// Writes the aggregates that a total is made of, and what to do with them in the form of `{}`.
type Make<'m, W> = &'m mut dyn FnMut(&mut W, &Rows) -> R<(Vec<Sql>, String)>;

fn unsupported<T>(m: impl Into<String>) -> R<T> {
    Err(Error::Unsupported(format!("{} in Postgres", m.into())).into())
}
fn bug<T>() -> R<T> {
    Err(Error::Engine("expected a plain value; this is a bug in Rustle".into()).into())
}

/// Writes a query. `given` has a value for each parameter.
pub async fn write(remote: &Remote, q: &Checked, given: &HashMap<String, Core>, form: Form) -> Result<Query> {
    if !q.rules.tests.is_empty() {
        let m = "rules about who sees which rows: use Postgres' own row level security, which Rustle respects,";
        return Err(Error::Unsupported(format!("{m} in Postgres")));
    }
    let mut stored = HashMap::new();
    loop {
        let w = Write {
            schema: &q.schema,
            stored: &stored,
            given,
            top: vec![],
            env: Env::default(),
            names: 0,
            group: None,
            needs: vec![],
        };
        match w.whole(&q.main, &q.ty, form) {
            Ok(query) => {
                references(&q.schema, &stored)?;
                return Ok(query);
            }
            Err(Failure::Error(e)) => return Err(e),
            Err(Failure::Apart) => return Err(Error::Engine("a group got lost; this is a bug in Rustle".into())),
            Err(Failure::Open(t)) => {
                let s = open(remote, q.schema.table(&t).unwrap()).await?;
                stored.insert(t, s);
            }
        }
    }
}

/// Looks a table up, and makes sure that Postgres promises what the schema says.
async fn open(remote: &Remote, t: &Table) -> Result<Stored> {
    let bad = |m: String| Err(Error::Data(m));
    let Some((found, promises)) = remote.columns(t).await? else {
        return bad(format!(
            "there is no table `{}` here, or you may not use its schema",
            t.from.as_ref().unwrap_or(&t.name)
        ));
    };
    let mut fields = vec![];
    for (n, ty) in &t.fields {
        let Some(f) = found.iter().find(|f| f.0 == *n) else {
            return Err(Error::Unsupported(format!(
                "`{}` in Postgres: it has no key, and rows without one can't be numbered there; give the table a primary key",
                t.name
            )));
        };
        let (_, column, ty_name, cases) = f;
        if !matches!(ty, Ty::Option(_)) && !promises.present.contains(n) {
            return bad(format!("`{}.{n}` can be NULL in Postgres, so its type has to be `{ty}?`", t.name));
        }
        fields.push((n.clone(), Column { sql: column.clone(), ty: ty_name.clone(), cases: cases.clone() }));
    }
    if !promises.unique.iter().any(|u| u.iter().all(|c| t.key.contains(c))) {
        let key = t.key.join(", ");
        return bad(format!(
            "Postgres doesn't make sure that no two rows of `{}` have the same {key}; add a primary key or a unique constraint",
            t.name
        ));
    }
    Ok(Stored { from: remote.from(t), fields, promises })
}

/// Every reference between tables of a query has to be one that Postgres makes sure of.
fn references(schema: &Schema, stored: &HashMap<String, Stored>) -> Result<()> {
    for (name, s) in stored {
        for (n, ty) in &schema.table(name).unwrap().fields {
            let ty = if let Ty::Option(t) = ty { t } else { ty };
            let Ty::Id(to) = ty else { continue };
            let target = schema.table(to).unwrap();
            let Some(other) = stored.get(to).filter(|_| to != name || target.key != [n.clone()]) else { continue };
            let key = target.column(&target.key[0]);
            if !s.promises.refers.iter().any(|r| r.0 == *n && r.1 == other.promises.id && r.2 == key) {
                return Err(Error::Data(format!(
                    "Postgres doesn't make sure that `{name}.{n}` finds its row in `{to}`; declare it `loose {to}`, or add a foreign key that is checked at once"
                )));
            }
        }
    }
    Ok(())
}

/// Rows that are being put together. They are always distinct: no two agree on `ident`.
struct Rows {
    block: Block,
    row: Val,
    ident: Vec<Sql>,
    /// What rows were joined by, which is the same on both sides.
    equal: Vec<(Sql, Sql)>,
    /// Set for lists.
    order: Option<Vec<Key>>,
    /// How many of those were asked for. The others settle ties.
    asked: usize,
    /// Set while these are all the rows that groups are made of.
    grouped: Option<Grouped>,
}

#[derive(Default)]
struct Grouped {
    /// Which rows count.
    tests: Vec<Sql>,
    /// Set if rows that agree on these count once.
    distinct: Option<Vec<Sql>>,
}

impl Rows {
    /// Whether no two rows can be the same in all of these.
    fn is_told_apart(&self, by: &[Sql]) -> bool {
        let mut known = by.to_vec();
        loop {
            let pairs = self.equal.iter().flat_map(|(a, b)| [(a, b), (b, a)]);
            let new = pairs.filter(|(a, b)| known.contains(a) && !known.contains(b)).map(|x| x.1.clone()).next();
            let Some(e) = new else { break };
            known.push(e);
        }
        self.ident.iter().all(|k| known.contains(k))
    }
}

struct Write<'a> {
    schema: &'a Schema,
    stored: &'a HashMap<String, Stored>,
    given: &'a HashMap<String, Core>,
    /// The queries being written, each inside the one before.
    top: Vec<Block>,
    env: Env,
    names: usize,
    /// The group whose rows may be read where it is made.
    group: Option<Rc<Group>>,
    needs: Vec<(String, String)>,
}

/// A whole number as an `int`, which some functions insist on. No text is as long as the largest of those.
const SHORT: &str = "least(greatest({}, -1000000000), 1000000000)::int";

fn function(name: &str, args: &[&Sql]) -> Sql {
    fill(&format!("rustle.{name}({})", vec!["{}"; args.len()].join(", ")), args)
}

/// The steps into a JSON value as JSON.
pub fn steps_json(steps: &[Step]) -> String {
    let all: Vec<serde_json::Value> = steps
        .iter()
        .map(|s| match s {
            Step::Field(n) => n.as_str().into(),
            Step::At(i) => (*i).into(),
        })
        .collect();
    serde_json::Value::from(all).to_string()
}

/// How a function in Postgres is told what to read.
pub fn read_name(r: Read) -> String {
    match r {
        Read::Decimal(n) => format!("decimal{n}"),
        r => format!("{r:?}").to_lowercase(),
    }
}
pub fn read_named(s: &str) -> Option<Read> {
    [Read::Json, Read::Text, Read::Int, Read::Bool, Read::Date, Read::Instant, Read::Kind]
        .into_iter()
        .find(|r| read_name(*r) == s)
        .or_else(|| s.strip_prefix("decimal")?.parse().ok().map(Read::Decimal))
}

impl Write<'_> {
    fn fresh(&mut self, like: &str) -> String {
        self.names += 1;
        let c = like.chars().next().filter(char::is_ascii_alphabetic).unwrap_or('t').to_ascii_lowercase();
        format!("{c}{}", self.names)
    }
    fn top(&self) -> &Block {
        self.top.last().unwrap()
    }
    fn bind(&mut self, slot: Slot, v: Val) {
        Rc::make_mut(&mut self.env).insert(slot, v);
    }
    /// Starts work on the rows of a collection, naming the current one.
    fn enter(&mut self, rows: &Rows, slot: Slot) {
        self.top.push(rows.block.clone());
        self.bind(slot, rows.row.clone());
    }
    fn cases(&self) -> impl Fn(&str) -> Vec<String> + use<'_> {
        let schema = self.schema;
        move |n: &str| schema.cases(n).to_vec()
    }

    fn whole(mut self, main: &Core, ty: &Ty, form: Form) -> R<Query> {
        let (row, ty, order) = match ty {
            Ty::Coll(c) => {
                let rows = self.rows(main)?;
                self.top.push(rows.block);
                (rows.row, &c.elem, rows.order.unwrap_or_default())
            }
            ty => {
                self.top.push(Select::default().block());
                (self.ev(main)?, ty, vec![])
            }
        };
        let record = matches!(row, Val::Rec(_));
        let mut columns = vec![];
        if form == Form::Json {
            let e = self.json(&row, ty, false)?;
            columns.push(("row".into(), if record { e } else { fill("json_build_object('value', {})", &[&e]) }));
        } else if let Val::Rec(_) = &row {
            for f in self.in_order(&row, ty) {
                let t = arrange::field(self.schema, ty, &f.name).unwrap_or(Ty::Never);
                columns.push((name(&f.name), self.native(&f.val, &t)?));
            }
        } else {
            columns.push(("value".into(), self.native(&row, ty)?));
        }
        let top = self.top.pop().unwrap();
        {
            let mut b = top.borrow_mut();
            b.columns = columns;
            b.order = order;
        }
        let sql = Writer { around: vec![] }.query(&top)?;
        let at_once = if at_once(&top) { Some(Writer { around: vec![] }.query(&top)?) } else { None };
        Ok(Query { sql, at_once, needs: self.needs })
    }

    /// The fields of a record that are part of the answer, in the order of its type.
    fn in_order(&self, v: &Val, ty: &Ty) -> Vec<Field> {
        let Val::Rec(fs) = v else { return vec![] };
        let mut fs: Vec<Field> = fs.iter().filter(|f| !f.virt).cloned().collect();
        fs.sort_by_key(|f| arrange::place(self.schema, ty, &f.name));
        fs
    }

    /// A value as a column of the answer.
    fn native(&mut self, v: &Val, ty: &Ty) -> R<Sql> {
        let s = match v {
            Val::S(s) => s.clone(),
            Val::Opt(is, x) => match &**x {
                Val::S(s) => or_null(is, s),
                Val::Never => return Ok(raw("NULL::text")),
                _ => return self.json(v, ty, false),
            },
            _ => return self.json(v, ty, false),
        };
        Ok(match s.ty {
            Type::Json => fill("{}::json", &[&s.usual()]),
            Type::Duration => fill("({} * interval '1 microsecond')", &[&s.usual()]),
            _ => s.usual(),
        })
    }

    /// A value as part of a JSON answer. With `compared`, sets are sorted, so that equal ones look the same.
    fn json(&mut self, v: &Val, ty: &Ty, compared: bool) -> R<Sql> {
        let ty = if let Ty::Option(t) = ty { t } else { ty };
        Ok(match v {
            Val::Never => raw("NULL::text"),
            Val::S(s) => self.json_scalar(s),
            Val::Opt(is, x) => match &**x {
                Val::S(s) => self.json_scalar(&or_null(is, s)),
                Val::Opt(..) => return unsupported("an option inside an option in the result"),
                _ if is.no() => raw("NULL::text"),
                x => {
                    let e = self.json(x, ty, compared)?;
                    if is.yes() { e } else { fill("(CASE WHEN {} THEN {} END)", &[is, &e]) }
                }
            },
            Val::Rec(_) => {
                let fields = self.in_order(v, ty);
                let mut all = vec![];
                for f in &fields {
                    let t = arrange::field(self.schema, ty, &f.name).unwrap_or(Ty::Never);
                    all.push((raw(quoted(&f.name)), self.json(&f.val, &t, compared)?));
                }
                if all.is_empty() {
                    return unsupported("a record with no fields");
                }
                // A function takes at most a hundred arguments.
                if all.len() > 50 {
                    let mut out = raw("row_to_json((SELECT r FROM (SELECT ");
                    for (i, (f, (_, e))) in fields.iter().zip(&all).enumerate() {
                        out.0.extend(raw(if i > 0 { ", " } else { "" }).0);
                        out.0.extend(e.0.iter().cloned());
                        out.0.extend(raw(format!(" AS {}", name(&f.name))).0);
                    }
                    out.0.extend(raw(") AS r))").0);
                    return Ok(out);
                }
                let args: Vec<&Sql> = all.iter().flat_map(|(n, e)| [n, e]).collect();
                fill(&format!("json_build_object({})", vec!["{}"; args.len()].join(", ")), &args)
            }
            Val::Array { json, .. } => json.clone(),
            Val::Gone => return lost(),
            _ => self.array(v, ty, compared)?,
        })
    }

    fn json_scalar(&self, s: &Scalar) -> Sql {
        let e = s.usual();
        match s.ty {
            Type::Instant => function("instant_text", &[&e]),
            Type::Duration => function("duration_text", &[&e]),
            Type::Json => fill("{}::json", &[&e]),
            _ => e,
        }
    }

    /// A collection as a list in JSON.
    fn array(&mut self, v: &Val, ty: &Ty, compared: bool) -> R<Sql> {
        let elem = if let Ty::Coll(c) = ty { c.elem.clone() } else { Ty::Never };
        self.total(v.clone(), &mut |me, rows| {
            let item = me.json(&rows.row, &elem, compared)?;
            let mut order = rows.order.clone().unwrap_or_default();
            if order.is_empty() && compared {
                order.push(Key { sql: fill("to_jsonb({})", &[&item]), down: false, maybe: true });
            }
            let mut all = fill("json_agg({}", &[&item]);
            for (i, k) in order.iter().enumerate() {
                let nulls = if k.maybe { if k.down { " NULLS LAST" } else { " NULLS FIRST" } } else { "" };
                let form = format!(
                    "{}{{}}{}{nulls}",
                    if i == 0 { " ORDER BY " } else { ", " },
                    if k.down { " DESC" } else { "" }
                );
                all.0.extend(fill(&form, &[&k.sql]).0);
            }
            all.0.extend(raw(")").0);
            Ok((vec![all], "coalesce({}, '[]'::json)".into()))
        })
    }

    // Rows

    fn look_up(&self, table: &str) -> R<&Stored> {
        self.stored.get(table).ok_or_else(|| Failure::Open(table.into()))
    }

    /// The fields of a stored row, in a query where the table has this name.
    fn stored_row(&self, table: &str, at: &str) -> R<(Val, Vec<Scalar>)> {
        let s = self.look_up(table)?;
        let t = self.schema.table(table).unwrap();
        let mut fields = vec![];
        for ((n, ty), (_, c)) in t.fields.iter().zip(&s.fields) {
            let (ty, optional) = if let Ty::Option(t) = ty { (&**t, true) } else { (ty, false) };
            let v = self.stored_value(&t.name, n, ty, c, column(at, &c.sql))?;
            fields.push(Field {
                name: n.clone(),
                val: if optional { Val::nullable(v) } else { Val::S(v) },
                virt: false,
            });
        }
        let row = Val::Rec(fields.clone());
        let key: Vec<Scalar> =
            t.key
                .iter()
                .map(|k| {
                    if let Some(Val::S(s)) = row.field(k) { s.clone() } else { unreachable!("a key is never optional") }
                })
                .collect();
        for (n, of, via) in &t.many {
            let val = Val::Many { table: of.clone(), via: via.clone(), key: key[0].clone() };
            fields.push(Field { name: n.clone(), val, virt: true });
        }
        Ok((Val::Rec(fields), key))
    }

    fn stored_value(&self, table: &str, field: &str, ty: &Ty, c: &Column, e: Sql) -> R<Scalar> {
        let text = |t: Type| match c.ty.as_str() {
            "text" | "varchar" => Scalar::new(e.clone(), t),
            _ => Scalar::new(fill("{}::text", &[&e]), t),
        };
        Ok(match (ty, c.ty.as_str()) {
            (Ty::Enum(n), _) => {
                if c.cases != self.schema.cases(n) {
                    return Err(Error::Data(format!(
                        "`{table}.{field}` is stored as {}, and only an enum type of Postgres with the same cases in the same order can be a `{n}`; \
                         make it a `Text`, or change the column",
                        c.ty
                    ))
                    .into());
                }
                Scalar { sql: e, ty: Type::Enum(n.clone()), held: Held::Enum }
            }
            (Ty::Json, _) => text(Type::Json),
            (Ty::Decimal, _) => Scalar::new(e, Type::Decimal),
            (Ty::Duration, "int8") => Scalar::new(e, Type::Duration),
            (Ty::Duration, _) => Scalar { sql: e, ty: Type::Duration, held: Held::Small },
            (_, "int2" | "int4") => Scalar { sql: e, ty: Type::Int, held: Held::Small },
            (_, "int8") => Scalar::new(e, Type::Int),
            (Ty::Int | Ty::Id(_) | Ty::Loose(_), "numeric") => Scalar::new(fill("{}::bigint", &[&e]), Type::Int),
            (Ty::Bool, _) => Scalar::new(e, Type::Bool),
            (Ty::Date, _) => Scalar::new(e, Type::Date),
            (Ty::Instant, "timestamp") => Scalar { sql: e, ty: Type::Instant, held: Held::Local },
            (Ty::Instant, _) => Scalar::new(e, Type::Instant),
            (Ty::Vector, _) => return unsupported("vectors"),
            (_, "uuid") => Scalar { sql: e, ty: Type::Text, held: Held::Uuid },
            _ => text(Type::Text),
        })
    }

    fn scan(&mut self, table: &str) -> R<Rows> {
        let from = self.look_up(table)?.from.clone();
        let at = self.fresh(table);
        let (row, key) = self.stored_row(table, &at)?;
        let block = Select { from: vec![Item { name: at, from: Reads::Table(from), on: None }], ..Select::default() };
        Ok(Rows {
            block: block.block(),
            row,
            ident: key.into_iter().map(|k| k.sql).collect(),
            equal: vec![],
            order: None,
            asked: 0,
            grouped: None,
        })
    }

    /// A collection, ready to be changed.
    fn rows(&mut self, c: &Core) -> R<Rows> {
        match c {
            Core::Var(_)
            | Core::Get(..)
            | Core::Param(_)
            | Core::If(..)
            | Core::CaseOption(..)
            | Core::CaseEnum(..) => {
                let v = self.ev(c)?;
                self.rows_of(v)
            }
            Core::Let(s, v, body) => {
                let v = self.ev(v)?;
                self.bind(*s, v);
                self.rows(body)
            }
            Core::Func(Func::Repeated, args) => self.rows(&args[0]),
            c => self.stage(c),
        }
    }

    fn rows_of(&mut self, v: Val) -> R<Rows> {
        match v {
            Val::Later(c, env) => {
                let env = std::mem::replace(&mut self.env, env);
                let rows = self.stage(&c);
                self.env = env;
                rows
            }
            Val::Many { table, via, key } => {
                let mut r = self.scan(&table)?;
                let link = match r.row.field(&via) {
                    Some(Val::S(s)) => s.clone(),
                    Some(Val::Opt(_, v)) => match &**v {
                        Val::S(s) => s.clone(),
                        _ => return bug(),
                    },
                    _ => return bug(),
                };
                {
                    let mut b = r.block.borrow_mut();
                    b.tests.push(equals(&link, &key));
                    b.link = Some((link.clone(), key.clone()));
                }
                r.equal.push((link.sql, key.sql));
                Ok(r)
            }
            Val::Rows(g) => {
                if self.group.as_ref().is_some_and(|x| Rc::ptr_eq(x, &g)) {
                    return Ok(Rows {
                        block: g.block.clone(),
                        row: g.row.clone(),
                        // Nobody asks: these rows are only counted or added up.
                        ident: vec![],
                        equal: vec![],
                        order: None,
                        asked: 0,
                        grouped: Some(Grouped::default()),
                    });
                }
                // All rows again, and of those the ones with this key.
                let env = std::mem::replace(&mut self.env, g.env.clone());
                let rows = self.rows(&g.from).and_then(|rows| {
                    self.enter(&rows, g.slot);
                    let key = self.ev(&g.by);
                    self.top.pop();
                    rows.block.borrow_mut().tests.push(equal(&key?, &g.key)?);
                    Ok(Rows { order: None, asked: 0, ..rows })
                });
                self.env = env;
                rows
            }
            Val::Array { .. } | Val::Gone => lost(),
            _ => bug(),
        }
    }

    /// Wraps rows in a query of their own, with these columns. Returns the name that it goes by.
    fn wrap(&mut self, rows: &mut Rows, columns: Vec<(String, Sql)>) -> R<String> {
        self.alone(rows)?;
        rows.block.borrow_mut().columns.extend(columns);
        let at = self.fresh("q");
        let item = Item { name: at.clone(), from: Reads::Query(rows.block.clone()), on: None };
        rows.block = Select { from: vec![item], ..Select::default() }.block();
        Ok(at)
    }

    /// Stops if these are the rows that groups are made of, which have to stay as they are.
    fn alone(&self, rows: &Rows) -> R<()> {
        if rows.grouped.is_some() { Err(Failure::Apart) } else { Ok(()) }
    }

    /// Merges equal rows.
    fn distinct(&mut self, rows: &mut Rows) -> R<()> {
        if let Some(g) = &mut rows.grouped {
            let mut by = vec![];
            rows.row.visible(&mut by);
            let Val::Rec(fs) = &rows.row else { return Err(Failure::Apart) };
            // Each field has to be a column for this.
            if by.len() != fs.iter().filter(|f| !f.virt).count() || by.is_empty() || g.distinct.is_some() {
                return Err(Failure::Apart);
            }
            // What is the same in every row tells none apart.
            by.retain(Sql::has_columns);
            if by.is_empty() {
                return Err(Failure::Apart);
            }
            g.distinct = Some(by);
            return Ok(());
        }
        self.top.push(rows.block.clone());
        let mut columns = vec![];
        let row = self.store(&rows.row.clone(), &raw("true"), &mut columns);
        self.top.pop();
        let row = row?;
        if columns.is_empty() {
            return unsupported("a `select` whose fields are all `none`");
        }
        let names: Vec<String> = (1..=columns.len()).map(|i| format!("k{i}")).collect();
        let at = self.fresh("d");
        {
            let mut b = rows.block.borrow_mut();
            b.columns = names.iter().cloned().zip(columns.iter().map(|c| c.0.clone())).collect();
            b.distinct = columns.len();
            b.closed = true;
            for (n, (_, json)) in names.iter().zip(&columns) {
                b.columns.extend(json.clone().map(|j| (beside_key(n), j)));
            }
        }
        // A row that still holds its key can still list what refers to it.
        let kept = |e: &Sql| Some(column(&at, &names[columns.iter().position(|c| c.0 == *e)?]));
        let row = keep_many(passed(&row, &at, &mut names.iter().cloned()), &kept);
        let item = Item { name: at.clone(), from: Reads::Query(rows.block.clone()), on: None };
        *rows = Rows {
            block: Select { from: vec![item], ..Select::default() }.block(),
            row,
            ident: names.iter().map(|n| column(&at, n)).collect(),
            equal: vec![],
            order: None,
            asked: 0,
            grouped: None,
        };
        Ok(())
    }

    /// Turns a value into columns that identify it, and the JSON of those that are collections. Returns what is in them.
    fn store(&mut self, v: &Val, guard: &Sql, columns: &mut Vec<(Sql, Option<Sql>)>) -> R<Val> {
        Ok(match v {
            Val::Never => Val::Never,
            Val::S(s) => {
                let s = or_null(guard, &if matches!(s.held, Held::Written(_)) { s.made_usual() } else { s.clone() });
                columns.push((s.sql.clone(), None));
                Val::S(s)
            }
            Val::Opt(is, x) => {
                let g = and(guard, is);
                match &**x {
                    Val::S(s) if simple(is, s) && guard.yes() => {
                        columns.push((s.sql.clone(), None));
                        v.clone()
                    }
                    Val::S(_) => {
                        let Val::S(s) = self.store(x, &g, columns)? else { return bug() };
                        Val::nullable(s)
                    }
                    Val::Never => Val::Opt(raw("false"), Val::Never.into()),
                    x => {
                        columns.push((g.clone(), None));
                        Val::Opt(g.clone(), self.store(x, &g, columns)?.into())
                    }
                }
            }
            Val::Rec(fs) => {
                let mut fs: Vec<Field> = fs.clone();
                fs.sort_by(|a, b| a.name.cmp(&b.name));
                let mut out = vec![];
                for x in &fs {
                    let val = if x.virt { x.val.clone() } else { self.store(&x.val, guard, columns)? };
                    out.push(Field { val, ..x.clone() });
                }
                Val::Rec(out)
            }
            Val::Array { json, key } => {
                let g = |e: &Sql| if guard.yes() { e.clone() } else { fill("(CASE WHEN {} THEN {} END)", &[guard, e]) };
                columns.push((g(key), Some(g(json))));
                v.clone()
            }
            Val::Gone => return lost(),
            _ => {
                let json = self.array(v, &Ty::Never, true)?;
                let v = Val::Array { key: fill("{}::jsonb", &[&json]), json };
                return self.store(&v, guard, columns);
            }
        })
    }

    /// Joins the row that a key points at.
    fn follow(&mut self, table: &str, key: &Scalar, loose: bool) -> R<Val> {
        // The query furthest out that knows the key has to do it only once for each of its rows.
        let home = |b: &Block| key.sql.tables().all(|t| b.borrow().reads(t));
        let at = if key.sql.has_query() || !key.sql.has_columns() { None } else { self.top.iter().position(home) };
        let at = at.unwrap_or(self.top.len() - 1);
        let block = self.top[at].clone();
        let known = block.borrow().followed.iter().find(|f| f.0 == table && f.1 == key.sql).map(|f| f.2.clone());
        let n = match known {
            Some(n) => n,
            None => {
                let from = self.look_up(table)?.from.clone();
                let n = self.fresh(table);
                let (_, own) = self.stored_row(table, &n)?;
                let on = equals(&own[0], key);
                if !loose && !key.sql.has_columns() {
                    // Only a parameter gives a key as a plain value.
                    let t = self.schema.table(table).unwrap();
                    let test = Select {
                        from: vec![Item { name: n.clone(), from: Reads::Table(from.clone()), on: None }],
                        tests: vec![on.clone()],
                        ..Select::default()
                    };
                    let sql = Writer { around: vec![] }.query(&test.block())?;
                    let m = format!("a parameter refers to a row that isn't in `{}`", t.name);
                    self.needs.push((sql, m));
                }
                let mut b = block.borrow_mut();
                b.from.push(Item { name: n.clone(), from: Reads::Table(from), on: Some(on) });
                b.followed.push((table.into(), key.sql.clone(), n.clone()));
                n
            }
        };
        let (row, own) = self.stored_row(table, &n)?;
        if loose {
            return Ok(Val::Opt(some(&own[0].sql), row.into()));
        }
        // The row's key is the reference itself, which keeps it recognisable as a key.
        let Val::Rec(mut fs) = row else { return bug() };
        for f in &mut fs {
            match &mut f.val {
                Val::S(s) if s.sql == own[0].sql => *s = key.clone(),
                Val::Many { key: k, .. } => *k = key.clone(),
                _ => {}
            }
        }
        Ok(Val::Rec(fs))
    }

    // Stages

    fn stage(&mut self, c: &Core) -> R<Rows> {
        match c {
            Core::Table(t) => self.scan(t),
            Core::Where(src, slot, p) => {
                let mut rows = self.rows(src)?;
                self.enter(&rows, *slot);
                let p = self.scalar(p);
                rows.block = self.top.pop().unwrap();
                self.test(&mut rows, p?.usual());
                Ok(rows)
            }
            Core::With(src, slot, n, e) => {
                let mut rows = self.rows(src)?;
                self.enter(&rows, *slot);
                let v = self.ev(e).and_then(|v| self.once(v));
                self.top.pop();
                let Val::Rec(fs) = &mut rows.row else { return bug() };
                fs.push(Field { name: n.clone(), val: v?, virt: false });
                Ok(rows)
            }
            Core::Select(src, slot, fs) => {
                let mut rows = self.rows(src)?;
                self.enter(&rows, *slot);
                let row = self.fields(fs);
                self.top.pop();
                rows.row = Val::Rec(row?);
                let mut seen = vec![];
                rows.row.visible(&mut seen);
                // A list keeps equal rows. A set merges them, unless the key shows there are none.
                if rows.order.is_none() && (rows.grouped.is_some() || !rows.is_told_apart(&seen)) {
                    self.distinct(&mut rows)?;
                }
                Ok(rows)
            }
            Core::Distinct(src) => {
                let mut rows = self.rows(src)?;
                if rows.order.take().is_some() {
                    let mut seen = vec![];
                    rows.row.visible(&mut seen);
                    if rows.grouped.is_some() || !rows.is_told_apart(&seen) {
                        self.distinct(&mut rows)?;
                    }
                }
                Ok(rows)
            }
            Core::Group(src, slot, k, n) => self.grouped(src, *slot, k, n),
            Core::Flatten(src, slot, e, n, optional) => self.flattened(src, *slot, e, n, *optional),
            Core::Set(op, a, b) => self.combined(*op, a, b),
            Core::Sort(src, slot, keys) => self.sorted(src, *slot, keys),
            Core::Take(src, n) => {
                let n = self.constant(n, "take")?;
                let mut rows = self.rows(src)?;
                self.cut(&mut rows, Some(n), 0)?;
                Ok(rows)
            }
            Core::Skip(src, n) => {
                let n = self.constant(n, "skip")?;
                let mut rows = self.rows(src)?;
                self.cut(&mut rows, None, n)?;
                Ok(rows)
            }
            Core::Number(src, n, shared) => {
                let mut rows = self.rows(src)?;
                let mut order = rows.order.clone().unwrap_or_default();
                if *shared {
                    order.truncate(rows.asked);
                }
                let place = over(if *shared { "rank()" } else { "row_number()" }, &order, "");
                let at = self.wrap(&mut rows, vec![("place".into(), place)])?;
                let val = Val::S(Scalar::new(column(&at, "place"), Type::Int));
                let Val::Rec(fs) = &mut rows.row else { return bug() };
                fs.push(Field { name: n.clone(), val, virt: false });
                Ok(rows)
            }
            Core::Lag(src, n) => {
                let mut rows = self.rows(src)?;
                let order = rows.order.clone().unwrap_or_default();
                let mut columns = vec![];
                let at = self.fresh("q");
                let before = lagged(&rows.row, &mut |e| {
                    if !e.has_columns() {
                        return e.clone();
                    }
                    let n = format!("l{}", columns.len() + 1);
                    columns.push((n.clone(), over_of(&fill("lag({})", &[e]), &order, "")));
                    column(&at, &n)
                });
                columns.push(("before".into(), over("lag(true)", &order, "")));
                self.alone(&rows)?;
                rows.block.borrow_mut().columns.extend(columns);
                let item = Item { name: at.clone(), from: Reads::Query(rows.block.clone()), on: None };
                rows.block = Select { from: vec![item], ..Select::default() }.block();
                let Val::Rec(fs) = &mut rows.row else { return bug() };
                let val = Val::Opt(some(&column(&at, "before")), before.into());
                fs.push(Field { name: n.clone(), val, virt: false });
                Ok(rows)
            }
            Core::Scan(src, slot, acc, n, start, step) => self.carried(src, *slot, *acc, n, start, step),
            Core::Expand(_) => unsupported("`expand`"),
            Core::Parts(x, names) => {
                let text = self.json_text(x)?;
                let at = self.fresh("j");
                let call = function("parts", &[&text, &raw(names.to_string())]);
                let part = Val::S(Scalar::new(column(&at, "value"), Type::Json));
                let place = Scalar::new(column(&at, "place"), Type::Int);
                let first = if *names { Scalar::new(column(&at, "name"), Type::Text) } else { place.clone() };
                let field = |n: &str, val| Field { name: n.into(), val, virt: false };
                let row =
                    Val::Rec(vec![field(if *names { "name" } else { "at" }, Val::S(first)), field("value", part)]);
                let item = Item { name: at, from: Reads::Call(call, "(place, name, value)".into()), on: None };
                Ok(Rows {
                    block: Select { from: vec![item], ..Select::default() }.block(),
                    row,
                    ident: vec![place.sql],
                    equal: vec![],
                    order: None,
                    asked: 0,
                    grouped: None,
                })
            }
            Core::Every(n, unit, a, b) => self.every(*n, *unit, a, b),
            _ => bug(),
        }
    }

    /// Keeps the rows that pass.
    fn test(&self, rows: &mut Rows, p: Sql) {
        if p.yes() {
            return;
        }
        match &mut rows.grouped {
            Some(g) => g.tests.push(p),
            None => rows.block.borrow_mut().test(p),
        }
    }

    fn constant(&mut self, c: &Core, what: &str) -> R<i64> {
        match self.scalar(c)?.held {
            Held::Written(Lit::Int(n)) => Ok(n.max(0)),
            _ => unsupported(format!("a computed number after `{what}`")),
        }
    }

    fn cut(&mut self, rows: &mut Rows, take: Option<i64>, skip: i64) -> R<()> {
        self.alone(rows)?;
        {
            let mut b = rows.block.borrow_mut();
            (b.order, b.take, b.skip) = (rows.order.clone().unwrap_or_default(), take, skip);
        }
        self.wrap(rows, vec![]).map(drop)
    }

    /// Rows that are the same in `k`, as a set in each group.
    fn grouped(&mut self, src: &Core, slot: Slot, k: &Core, n: &str) -> R<Rows> {
        let env = self.env.clone();
        let rows = self.rows(src)?;
        self.alone(&rows)?;
        self.enter(&rows, slot);
        let mut columns = vec![];
        let key = self.ev(k).and_then(|k| self.store(&k, &raw("true"), &mut columns));
        self.top.pop();
        let key = key?;
        if columns.is_empty() {
            return unsupported("a group by something that is always `none`");
        }
        if columns.iter().any(|c| c.1.is_some()) {
            return unsupported("groups by a set");
        }
        let names: Vec<String> = (1..=columns.len()).map(|i| format!("k{i}")).collect();
        {
            let mut b = rows.block.borrow_mut();
            b.columns = names.iter().cloned().zip(columns.iter().map(|c| c.0.clone())).collect();
            b.group = columns.len();
            b.closed = true;
        }
        let at = self.fresh("g");
        let kept = |e: &Sql| Some(column(&at, &names[columns.iter().position(|c| c.0 == *e)?]));
        let key = keep_many(passed(&key, &at, &mut names.iter().cloned()), &kept);
        let group = Group {
            block: rows.block.clone(),
            name: at.clone(),
            around: self.top.clone(),
            row: rows.row,
            from: Rc::new(src.clone()),
            slot,
            by: k.clone(),
            env,
            key: key.clone(),
        };
        let item = Item { name: at.clone(), from: Reads::Query(rows.block), on: None };
        Ok(Rows {
            block: Select { from: vec![item], ..Select::default() }.block(),
            row: Val::Rec(vec![
                Field { name: n.into(), val: key, virt: false },
                Field { name: "rows".into(), val: Val::Rows(group.into()), virt: false },
            ]),
            ident: names.iter().map(|n| column(&at, n)).collect(),
            equal: vec![],
            order: None,
            asked: 0,
            grouped: None,
        })
    }

    /// Each row with each of the rows it has in `e`.
    fn flattened(&mut self, src: &Core, slot: Slot, e: &Core, n: &str, optional: bool) -> R<Rows> {
        let mut rows = self.rows(src)?;
        self.enter(&rows, slot);
        if optional {
            let v = self.ev(e);
            self.top.pop();
            let Val::Opt(is, val) = v? else { return bug() };
            self.test(&mut rows, is);
            let Val::Rec(fs) = &mut rows.row else { return bug() };
            fs.push(Field { name: n.into(), val: *val, virt: false });
            return Ok(rows);
        }
        let inner = self.alone(&rows).and_then(|()| self.rows(e));
        self.top.pop();
        let inner = inner?;
        self.alone(&inner)?;
        {
            // What comes after a query inside it can read from it.
            let b = inner.block.borrow();
            let mut a = rows.block.borrow_mut();
            a.from.extend(b.from.iter().cloned());
            b.tests.iter().for_each(|t| a.test(t.clone()));
            a.followed.extend(b.followed.iter().cloned());
        }
        rows.ident.extend(inner.ident);
        rows.equal.extend(inner.equal);
        let Val::Rec(fs) = &mut rows.row else { return bug() };
        fs.push(Field { name: n.into(), val: inner.row, virt: false });
        Ok(rows)
    }

    /// Rows of two sets, by whether each has them.
    fn combined(&mut self, op: SetOp, a: &Core, b: &Core) -> R<Rows> {
        let (mut a, mut b) = (self.rows(a)?, self.rows(b)?);
        self.alone(&a)?;
        self.alone(&b)?;
        a.row.fill(&b.row);
        b.row.fill(&a.row);
        let mut sides = vec![];
        for r in [&a, &b] {
            self.top.push(r.block.clone());
            let mut columns = vec![];
            let row = self.store(&usual_row(&r.row), &raw("true"), &mut columns);
            self.top.pop();
            sides.push((row?, columns));
        }
        let ((mut row, x), (other, y)) = (sides.remove(0), sides.remove(0));
        if x.len() != y.len() || x.iter().chain(&y).any(|c| c.1.is_some()) {
            return unsupported("set operations on rows that hold other sets");
        }
        if x.is_empty() {
            return unsupported("a `select` whose fields are all `none`");
        }
        widen(&mut row, &other);
        let names: Vec<String> = (1..=x.len()).map(|i| format!("k{i}")).collect();
        for (r, columns) in [(&a, x), (&b, y)] {
            r.block.borrow_mut().columns = names.iter().cloned().zip(columns.into_iter().map(|c| c.0)).collect();
        }
        let word = match op {
            SetOp::Union => "UNION",
            SetOp::Minus => "EXCEPT",
            SetOp::Intersect => "INTERSECT",
        };
        let at = self.fresh("u");
        let both = Select { both: Some((a.block, word, b.block)), closed: true, ..Select::default() }.block();
        let item = Item { name: at.clone(), from: Reads::Query(both), on: None };
        Ok(Rows {
            block: Select { from: vec![item], ..Select::default() }.block(),
            row: keep_many(passed(&row, &at, &mut names.iter().cloned()), &|_| None),
            ident: names.iter().map(|n| column(&at, n)).collect(),
            equal: vec![],
            order: None,
            asked: 0,
            grouped: None,
        })
    }

    /// A set as a list.
    fn sorted(&mut self, src: &Core, slot: Slot, keys: &[(Core, bool)]) -> R<Rows> {
        let mut rows = self.rows(src)?;
        self.enter(&rows, slot);
        let mut order = vec![];
        let mut go = || {
            for (k, down) in keys {
                let v = self.ev(k)?;
                self.order_by(&v, &raw("true"), *down, &mut order);
            }
            let asked = order.len();
            // Ties go to the row's plain fields by name, until the key has settled them.
            let settled =
                |o: &[Key]| !rows.ident.is_empty() && rows.ident.iter().all(|k| o.iter().any(|x| bare(&x.sql) == *k));
            if let Val::Rec(fs) = &rows.row {
                let mut fs: Vec<&Field> = fs.iter().filter(|x| !x.virt && !x.val.is_rows()).collect();
                fs.sort_by(|a, b| a.name.cmp(&b.name));
                for x in fs {
                    if settled(&order) {
                        break;
                    }
                    self.order_by(&x.val, &raw("true"), false, &mut order);
                }
            }
            for k in &rows.ident {
                if !order.iter().any(|x: &Key| bare(&x.sql) == *k) {
                    order.push(Key { sql: k.clone(), down: false, maybe: true });
                }
            }
            Ok(asked)
        };
        let asked: R<usize> = go();
        self.top.pop();
        rows.asked = asked?;
        rows.order = Some(order);
        Ok(rows)
    }

    /// Appends sort keys for a value. What is the same in each row is no use, and a bare number would mean a column.
    fn order_by(&self, v: &Val, guard: &Sql, down: bool, out: &mut Vec<Key>) {
        let mut add = |sql: Sql, maybe: bool| {
            if sql.has_columns() && !out.iter().any(|x| x.sql == sql) {
                out.push(Key { sql, down, maybe });
            }
        };
        match v {
            Val::S(s) => add(ordered(&or_null(guard, s), &self.cases()), !guard.yes()),
            Val::Opt(is, x) => {
                let g = and(guard, is);
                match &**x {
                    Val::S(s) => {
                        add(ordered(&or_null(&if guard.yes() { is.clone() } else { g }, s), &self.cases()), true)
                    }
                    Val::Never => {}
                    x => {
                        add(g.clone(), false);
                        self.order_by(x, &g, down, out);
                    }
                }
            }
            Val::Rec(fs) => {
                let mut fs: Vec<&Field> = fs.iter().filter(|x| !x.virt).collect();
                fs.sort_by(|a, b| a.name.cmp(&b.name));
                fs.iter().for_each(|x| self.order_by(&x.val, guard, down, out));
            }
            _ => {}
        }
    }

    /// Rows with a value that is worked out from the row before.
    fn carried(&mut self, src: &Core, slot: Slot, acc: Slot, n: &str, start: &Core, step: &Core) -> R<Rows> {
        let mut rows = self.rows(src)?;
        let me = |c: &Core| matches!(c, Core::Var(s) if *s == acc);
        let free = |c: &Core| !format!("{c:?}").contains(&format!("Var({acc})"));
        let add = match step {
            Core::Bin(Op::Add, a, b) if me(a) && free(b) => b,
            Core::Bin(Op::Add, a, b) if me(b) && free(a) => a,
            _ => return unsupported("a `scan` that does more than add to its running value"),
        };
        self.enter(&rows, slot);
        let both = self.scalar(start).and_then(|a| Ok((a, self.scalar(add)?)));
        self.top.pop();
        let (start, s) = both?;
        if !matches!(s.ty, Type::Int | Type::Decimal | Type::Duration) {
            return unsupported("a `scan` over anything but numbers");
        }
        let ty = if start.ty == Type::Decimal { Type::Decimal } else { s.ty.clone() };
        let order = rows.order.clone().unwrap_or_default();
        let sum = over_of(&fill("sum({})", &[&s.usual()]), &order, " ROWS UNBOUNDED PRECEDING");
        let sum = fill(&format!("({{}} + {{}})::{}", stored(&ty)), &[&start.usual(), &sum]);
        let at = self.wrap(&mut rows, vec![("running".into(), sum)])?;
        let Val::Rec(fs) = &mut rows.row else { return bug() };
        fs.push(Field { name: n.into(), val: Val::S(Scalar::new(column(&at, "running"), ty)), virt: false });
        Ok(rows)
    }

    /// The steps in time between two ends.
    fn every(&mut self, n: u32, unit: Unit, a: &Core, b: &Core) -> R<Rows> {
        let block = Select::default().block();
        self.top.push(block.clone());
        let found = [a, b].map(|c| self.ev(c));
        self.top.pop();
        let mut ends = vec![];
        for v in found {
            ends.push(match v? {
                Val::S(s) => Some(s),
                Val::Opt(is, v) => match *v {
                    Val::S(s) => Some(or_null(&is, &s)),
                    _ => None,
                },
                _ => None,
            });
        }
        let ty = ends.iter().flatten().next().map_or(Type::Date, |s| s.ty.clone());
        let end = |s: &Option<Scalar>| match s {
            Some(s) if s.ty == Type::Date => fill("{}::timestamp", &[&s.usual()]),
            Some(s) => fill("({} AT TIME ZONE 'UTC')", &[&s.usual()]),
            None => raw("NULL::timestamp"),
        };
        let columns = vec![("low".to_string(), end(&ends[0])), ("high".to_string(), end(&ends[1]))];
        let (e, k) = (self.fresh("e"), self.fresh("s"));
        // The shortest that a step can be, in days or seconds.
        let (word, least) = match unit {
            Unit::Minute => ("mins", 60),
            Unit::Hour => ("hours", 3600),
            Unit::Day => ("days", 86_400),
            Unit::Week => ("weeks", 7 * 86_400),
            Unit::Month => ("months", 28 * 86_400),
            Unit::Year => ("years", 365 * 86_400),
        };
        let (low, high, at) = (column(&e, "low"), column(&e, "high"), column(&k, "n"));
        let least = least as i64 * n as i64;
        let most = fill(
            &format!("generate_series(0, floor(extract(epoch FROM ({{}} - {{}})) / {least})::int)"),
            &[&high, &low],
        );
        let to = |by: &str| {
            let t = fill(&format!("({{}} + make_interval({word} => ({{}}{by}) * {n}))"), &[&low, &at]);
            (fill(if ty == Type::Date { "{}::date" } else { "({} AT TIME ZONE 'UTC')" }, &[&t]), t)
        };
        let ((start, first), (next, _)) = (to(""), to(" + 1"));
        block.borrow_mut().columns = columns;
        let from = vec![
            Item { name: e, from: Reads::Query(block), on: None },
            Item { name: k, from: Reads::Call(most, "(n)".into()), on: None },
        ];
        let field = |n: &str, e: Sql| Field { name: n.into(), val: Val::S(Scalar::new(e, ty.clone())), virt: false };
        let block = Select { from, tests: vec![fill("({} <= {})", &[&first, &high])], ..Select::default() };
        Ok(Rows {
            block: block.block(),
            row: Val::Rec(vec![field("start", start.clone()), field("next", next)]),
            ident: vec![start],
            equal: vec![],
            order: None,
            asked: 0,
            grouped: None,
        })
    }

    // Totals

    /// One value from all rows of a collection. `make` says what to work out from a row, and what to do with that in the
    /// form of `{}`.
    fn total(&mut self, v: Val, make: Make<'_, Self>) -> R<Sql> {
        self.total_from(&mut |me| me.rows_of(v.clone()), None, make)
    }

    fn total_from(
        &mut self,
        from: &mut dyn FnMut(&mut Self) -> R<Rows>,
        known: Option<String>,
        make: Make<'_, Self>,
    ) -> R<Sql> {
        if let Some(e) = self.with_groups(from, make)? {
            return Ok(e);
        }
        let rows = from(self)?;
        self.alone(&rows)?;
        self.top.push(rows.block.clone());
        let made = make(self, &rows);
        self.top.pop();
        let (sums, form) = made?;
        let at = self.fresh("t");
        let sums = sums.iter().map(|s| add_up(&rows.block, s, &raw("true"))).collect::<Vec<_>>();
        {
            let mut b = rows.block.borrow_mut();
            (b.closed, b.total) = (true, true);
        }
        let mut top = self.top().borrow_mut();
        top.from.push(Item { name: at.clone(), from: Reads::Query(rows.block.clone()), on: None });
        top.folded.extend(known.map(|k| (k, at.clone(), rows.row)));
        Ok(answer(&form, &at, &sums))
    }

    /// The same where groups are made, if the rows are those of a group. Then they are only read once.
    fn with_groups(&mut self, from: &mut dyn FnMut(&mut Self) -> R<Rows>, make: Make<'_, Self>) -> R<Option<Sql>> {
        let Some(g) = self.last_group() else { return Ok(None) };
        // All of it has to make sense where the groups are made. If it doesn't, nothing was changed.
        let (was, names, group) = (g.block.borrow().clone(), self.names, self.group.take());
        let top = std::mem::replace(&mut self.top, [&g.around[..], std::slice::from_ref(&g.block)].concat());
        self.group = Some(g.clone());
        let env = self.env.clone();
        let mut go = || -> R<Sql> {
            let rows = from(self)?;
            let Some(w) = &rows.grouped else { return Err(Failure::Apart) };
            let (mut sums, form) = make(self, &rows)?;
            match &w.distinct {
                Some(by) if sums.iter().all(|s| s.is("count(*)")) => {
                    let form = format!("count(DISTINCT ROW({}))", vec!["{}"; by.len()].join(", "));
                    sums = vec![fill(&form, &by.iter().collect::<Vec<_>>())];
                }
                Some(_) => return Err(Failure::Apart),
                None => {}
            }
            let tests = w.tests.iter().fold(raw("true"), |a, t| and(&a, t));
            let sums = sums.iter().map(|s| add_up(&g.block, s, &tests)).collect::<Vec<_>>();
            Writer { around: g.around.clone() }.query(&g.block).map_err(|_| Failure::Apart)?;
            Ok(answer(&form, &g.name, &sums))
        };
        let done = go();
        (self.top, self.group, self.env) = (top, group, env);
        match done {
            Ok(e) => Ok(Some(e)),
            Err(Failure::Open(t)) => Err(Failure::Open(t)),
            Err(_) => {
                *g.block.borrow_mut() = was;
                self.names = names;
                Ok(None)
            }
        }
    }

    /// The group whose rows are closest at hand, if the query around can read it.
    fn last_group(&self) -> Option<Rc<Group>> {
        fn find(v: &Val, out: &mut Vec<Rc<Group>>) {
            match v {
                Val::Rows(g) => out.push(g.clone()),
                Val::Opt(_, v) => find(v, out),
                Val::Rec(fs) => fs.iter().for_each(|f| find(&f.val, out)),
                _ => {}
            }
        }
        let mut all = vec![];
        self.env.values().for_each(|v| find(v, &mut all));
        let top = self.top();
        all.into_iter().filter(|g| top.borrow().reads(&g.name)).max_by_key(|g| g.around.len())
    }

    fn fold(&mut self, agg: Agg, src: &Core, slot: Slot, body: Option<&Core>) -> R<Val> {
        let mut made: Option<Scalar> = None;
        let mut make = |me: &mut Self, rows: &Rows| -> R<(Vec<Sql>, String)> {
            me.bind(slot, rows.row.clone());
            let s = body.map(|x| me.scalar(x)).transpose()?;
            let (sum, form, of) = totals(agg, s)?;
            made = Some(of);
            Ok((sum, form))
        };
        // Another total over the same rows can share them.
        let known = format!("{src:?}");
        let e = match self.share(&known, &mut make)? {
            Some(e) => e,
            None => self.total_from(&mut |me| me.rows(src), Some(known), &mut make)?,
        };
        let s = made.unwrap();
        Ok(match agg {
            Agg::Count | Agg::Sum => Val::S(s.with(e)),
            _ => Val::nullable(s.with(e)),
        })
    }

    /// Adds a total to a query that already goes through the same rows.
    fn share(&mut self, known: &str, make: Make<'_, Self>) -> R<Option<Sql>> {
        let top = self.top().clone();
        let at = top.borrow().folded.iter().find(|f| f.0 == known).map(|f| (f.1.clone(), f.2.clone()));
        let Some((at, row)) = at else { return Ok(None) };
        let block: Block = match top.borrow().from.iter().find(|i| i.name == at).map(|i| &i.from) {
            Some(Reads::Query(q)) => q.clone(),
            _ => return Ok(None),
        };
        let was = block.borrow().clone();
        let rows =
            Rows { block: block.clone(), row, ident: vec![], equal: vec![], order: None, asked: 0, grouped: None };
        self.top.push(block.clone());
        let made = make(self, &rows);
        self.top.pop();
        let (sums, form) = made?;
        let sums = sums.iter().map(|s| add_up(&block, s, &raw("true"))).collect::<Vec<_>>();
        // It can't read what was joined after it.
        let later: Vec<String> =
            top.borrow().from.iter().skip_while(|i| i.name != at).map(|i| i.name.clone()).collect();
        if block.borrow().all_tables().iter().any(|t| later.contains(t)) {
            *block.borrow_mut() = was;
            return Ok(None);
        }
        Ok(Some(answer(&form, &at, &sums)))
    }

    /// Whether there is any row that passes, or none that fails.
    fn any(&mut self, agg: Agg, src: &Core, slot: Slot, body: Option<&Core>) -> R<Sql> {
        let mut make = |me: &mut Self, rows: &Rows| -> R<(Vec<Sql>, String)> {
            me.bind(slot, rows.row.clone());
            let p = match body {
                Some(b) => me.scalar(b)?.usual(),
                None => raw("true"),
            };
            let p = if agg == Agg::All { not(&p) } else { p };
            let count = if p.yes() { raw("count(*)") } else { fill("count(CASE WHEN {} THEN 1 END)", &[&p]) };
            Ok((vec![count], if agg == Agg::Any { "({} > 0)" } else { "({} = 0)" }.into()))
        };
        if let Some(e) = self.with_groups(&mut |me| me.rows(src), &mut make)? {
            return Ok(e);
        }
        let mut rows = self.rows(src)?;
        if let Some(b) = body {
            self.enter(&rows, slot);
            let p = self.scalar(b);
            self.top.pop();
            let p = p?.usual();
            self.test(&mut rows, if agg == Agg::All { not(&p) } else { p });
        }
        let e = Sql(vec![Piece::Text("EXISTS (".into()), Piece::Query(rows.block), Piece::Text(")".into())]);
        Ok(if agg == Agg::Any { e } else { not(&e) })
    }

    // Values

    /// A column of a row that an optional reference points at, or nothing. The join left it NULL where there is no row, so
    /// it can stand alone, and Postgres knows what is in it.
    fn joined(&self, is: &Sql, a: &Val, b: &Val) -> Option<Val> {
        let (Val::Opt(x, v), Val::Opt(none, _)) = (a, b) else { return None };
        let Val::S(v) = &**v else { return None };
        let [Piece::Column(t, _)] = &v.sql.0[..] else { return None };
        let same = |f: &(String, Sql, String)| f.2 == *t && *is == some(&f.1);
        let known = self.top.iter().any(|q| q.borrow().followed.iter().any(same));
        (known && none.no() && (x.yes() || simple(x, v))).then(|| Val::nullable(v.clone()))
    }

    fn scalar(&mut self, c: &Core) -> R<Scalar> {
        match self.ev(c)? {
            Val::S(s) => Ok(s),
            _ => bug(),
        }
    }

    fn fields(&mut self, fs: &Fields) -> R<Vec<Field>> {
        fs.iter().map(|(n, x)| Ok(Field { name: n.clone(), val: self.ev(x)?, virt: false })).collect()
    }

    /// Makes a long calculation a column of its own, so that it's only written and worked out once.
    fn once(&mut self, v: Val) -> R<Val> {
        fn size(e: &Sql) -> usize {
            e.0.iter().map(|p| if let Piece::Text(t) = p { t.len() } else { 10 }).sum()
        }
        Ok(match v {
            Val::S(s) if size(&s.sql) > 200 => Val::S(s.with(self.apart(&s.sql))),
            Val::Opt(is, v) => {
                let v = self.once(*v)?;
                let is = if size(&is) > 200 { self.apart(&is) } else { is };
                Val::Opt(is, v.into())
            }
            v => v,
        })
    }
    fn apart(&mut self, e: &Sql) -> Sql {
        let at = self.fresh("x");
        // Postgres would write it out at each use again, if it weren't for something it can't move.
        let b = Select { columns: vec![("v".into(), e.clone())], take: Some(1), closed: true, ..Select::default() };
        self.top().borrow_mut().from.push(Item { name: at.clone(), from: Reads::Query(b.block()), on: None });
        column(&at, "v")
    }

    fn ev(&mut self, c: &Core) -> R<Val> {
        Ok(match c {
            Core::Lit(l) => Val::S(literal(l)?),
            Core::Case(n, i) => {
                Val::S(Scalar::lit(Lit::Case(self.schema.cases(n)[*i as usize].clone(), *i), Type::Enum(n.clone())))
            }
            Core::None => Val::Opt(raw("false"), Val::Never.into()),
            Core::Some(x) => Val::Opt(raw("true"), self.ev(x)?.into()),
            Core::Var(s) => self.env[s].clone(),
            Core::Param(n) => match self.given.get(n) {
                Some(c) => self.ev(c)?,
                None => return Err(Error::Data(format!("the parameter `{n}` has no value")).into()),
            },
            // A reference is the key of the row it points at, so reading that needs no join.
            Core::Get(x, n) if matches!(&**x, Core::Deref(_, t) if self.schema.table(t).unwrap().key == [n.clone()]) => {
                let Core::Deref(k, _) = &**x else { unreachable!() };
                self.ev(k)?
            }
            Core::Get(x, n) => match self.ev(x)?.field(n) {
                Some(Val::Gone) | None => {
                    return unsupported(format!("reading `{n}` here, after rows were merged or combined,"));
                }
                Some(v) => v.clone(),
            },
            Core::Deref(x, t) => {
                let k = self.scalar(x)?;
                self.follow(t, &k, false)?
            }
            Core::DerefLoose(x, t) => {
                let k = self.scalar(x)?;
                self.follow(t, &k, true)?
            }
            Core::Let(s, v, body) => {
                let v = self.ev(v)?;
                let v = self.once(v)?;
                self.bind(*s, v);
                self.ev(body)?
            }
            Core::Record(fs) => Val::Rec(self.fields(fs)?),
            Core::If(c, a, b) => {
                let c = self.scalar(c)?.usual();
                let (a, b) = (self.ev(a)?, self.ev(b)?);
                merge(&c, &a, &b)?
            }
            Core::CaseOption(x, none, s, some) => {
                let Val::Opt(is, v) = self.ev(x)? else { return bug() };
                if is.no() {
                    return self.ev(none);
                }
                self.bind(*s, *v);
                let a = self.ev(some)?;
                if is.yes() {
                    return Ok(a);
                }
                let b = self.ev(none)?;
                match self.joined(&is, &a, &b) {
                    Some(v) => v,
                    None => merge(&is, &a, &b)?,
                }
            }
            Core::CaseEnum(x, arms) => {
                let x = self.scalar(x)?;
                let Type::Enum(n) = &x.ty else { return bug() };
                let all = self.schema.cases(n);
                let (last, rest) = arms.split_last().unwrap();
                let mut v = self.ev(&last.1)?;
                for (cases, body) in rest.iter().rev() {
                    let a = self.ev(body)?;
                    let list: Vec<String> = cases.iter().map(|c| quoted(&all[*c as usize])).collect();
                    let e = if matches!(x.held, Held::Written(_)) { x.usual() } else { x.sql.clone() };
                    let mut c = fill("({} IN (", &[&e]);
                    c.0.extend(raw(format!("{}))", list.join(", "))).0);
                    v = merge(&c, &a, &v)?;
                }
                v
            }
            Core::Not(x) => Val::bool(not(&self.scalar(x)?.usual())),
            Core::Neg(x) => {
                let s = self.scalar(x)?;
                if let Held::Written(Lit::Int(n)) = s.held
                    && let Some(n) = n.checked_neg()
                {
                    return Ok(Val::S(Scalar::lit(Lit::Int(n), s.ty)));
                }
                Val::S(Scalar::new(fill("(0 - {})", &[&s.usual()]), s.ty))
            }
            Core::Duration(x, us) => {
                let s = self.scalar(x)?;
                Val::S(Scalar::new(fill(&format!("({{}} * {us}::bigint)"), &[&s.usual()]), Type::Duration))
            }
            Core::Bin(op, a, b) => {
                let (a, b) = (self.ev(a)?, self.ev(b)?);
                match op {
                    Op::Eq => Val::bool(equal(&a, &b)?),
                    Op::Ne => Val::bool(not(&equal(&a, &b)?)),
                    _ => {
                        let (Val::S(a), Val::S(b)) = (a, b) else { return bug() };
                        match op {
                            Op::And => Val::bool(and(&a.usual(), &b.usual())),
                            Op::Or => Val::bool(or(&a.usual(), &b.usual())),
                            Op::Lt | Op::Gt | Op::Le | Op::Ge => Val::bool(compare(op.text(), &a, &b, &self.cases())),
                            Op::Div => divide(&a, &b, 12),
                            _ => Val::S(math(*op, &a, &b)?),
                        }
                    }
                }
            }
            Core::Func(Func::Repeated, args) => self.ev(&args[0])?,
            Core::Func(f, args) => {
                let a = args.iter().map(|x| self.scalar(x)).collect::<R<Vec<_>>>()?;
                call(*f, &a)?
            }
            Core::Json(x, steps, read) => {
                // Steps into a value that was itself reached by steps are taken together.
                let (mut x, mut steps) = (&**x, steps.clone());
                while let Core::Json(y, first, Read::Json) = x {
                    steps = [&first[..], &steps].concat();
                    x = y;
                }
                let text = self.json_text(x)?;
                let all = raw(quoted(&steps_json(&steps)));
                let e = function("json", &[&text, &all, &raw(quoted(&read_name(*read)))]);
                let s = Scalar::new(typed(&e, *read), read_type(*read));
                if matches!(read, Read::Json | Read::Kind) { Val::S(s) } else { Val::nullable(s) }
            }
            Core::Fold(agg @ (Agg::Empty | Agg::Any | Agg::All), src, slot, body) => {
                Val::bool(self.any(*agg, src, *slot, body.as_deref())?)
            }
            Core::Fold(agg, src, slot, body) => self.fold(*agg, src, *slot, body.as_deref())?,
            Core::First(src) => {
                let rows = self.rows(src)?;
                self.alone(&rows)?;
                let at = self.fresh("f");
                {
                    let mut b = rows.block.borrow_mut();
                    b.order = rows.order.clone().unwrap_or_default();
                    b.take = Some(1);
                    b.columns.push(("there".into(), raw("true")));
                }
                let item = Item { name: at.clone(), from: Reads::Query(rows.block), on: Some(raw("true")) };
                self.top().borrow_mut().from.push(item);
                Val::Opt(some(&column(&at, "there")), rows.row.into())
            }
            c => Val::Later(Rc::new(c.clone()), self.env.clone()),
        })
    }

    /// JSON that may be an option, as text that is NULL for `none`.
    fn json_text(&mut self, c: &Core) -> R<Sql> {
        Ok(match self.ev(c)? {
            Val::S(s) => s.usual(),
            Val::Opt(is, v) => match *v {
                Val::S(s) => or_null(&is, &s).usual(),
                _ => raw("NULL::text"),
            },
            _ => return bug(),
        })
    }
}

fn lost<T>() -> R<T> {
    unsupported("reading a nested set again, after rows were merged or combined,")
}

/// Keeps the lists of rows that refer to a key where the key is still there, and drops the others.
fn keep_many(v: Val, at: &dyn Fn(&Sql) -> Option<Sql>) -> Val {
    match v {
        Val::Rec(fs) => {
            let fs = fs.into_iter().map(|f| {
                let val = match f.val {
                    Val::Many { table, via, key } if f.virt => match at(&key.sql) {
                        Some(sql) => Val::Many { table, via, key: key.with(sql) },
                        None => Val::Gone,
                    },
                    v => keep_many(v, at),
                };
                Field { val, ..f }
            });
            Val::Rec(fs.collect())
        }
        Val::Opt(is, v) => Val::Opt(is, keep_many(*v, at).into()),
        v => v,
    }
}

/// A sort key without the order of its letters.
fn bare(e: &Sql) -> Sql {
    let mut e = e.clone();
    if let [_, Piece::Text(t)] = &e.0[..]
        && t == " COLLATE \"C\""
    {
        e.0.pop();
    }
    e
}

/// The row before, as columns that `lag` makes.
fn lagged(v: &Val, f: &mut dyn FnMut(&Sql) -> Sql) -> Val {
    match v {
        Val::S(s) => Val::S(s.with(f(&s.sql))),
        Val::Opt(is, x) => match &**x {
            Val::S(s) if simple(is, s) => Val::nullable(s.with(f(&s.sql))),
            x => Val::Opt(f(is), lagged(x, f).into()),
        },
        Val::Rec(fs) => Val::Rec(fs.iter().map(|x| Field { val: lagged(&x.val, f), ..x.clone() }).collect()),
        Val::Many { table, via, key } => {
            Val::Many { table: table.clone(), via: via.clone(), key: key.with(f(&key.sql)) }
        }
        Val::Never => Val::Never,
        _ => Val::Gone,
    }
}

/// A row with every value held the usual way, so that two can share columns.
fn usual_row(v: &Val) -> Val {
    match v {
        Val::S(s) => Val::S(s.made_usual()),
        Val::Opt(is, x) => match &**x {
            Val::S(s) => Val::nullable(or_null(is, s).made_usual()),
            x => Val::Opt(is.clone(), usual_row(x).into()),
        },
        Val::Rec(fs) => Val::Rec(fs.iter().map(|x| Field { val: usual_row(&x.val), ..x.clone() }).collect()),
        v => v.clone(),
    }
}

/// Makes numbers decimals where the other row has them.
fn widen(v: &mut Val, other: &Val) {
    match (v, other) {
        (Val::S(a), Val::S(b)) if b.ty == Type::Decimal => a.ty = Type::Decimal,
        (Val::Opt(_, a), Val::Opt(_, b)) => widen(a, b),
        (Val::Rec(fs), b) => {
            fs.iter_mut().for_each(|f| b.field(&f.name).into_iter().for_each(|b| widen(&mut f.val, b)))
        }
        _ => {}
    }
}

fn over(f: &str, order: &[Key], frame: &str) -> Sql {
    over_of(&raw(f), order, frame)
}
fn over_of(f: &Sql, order: &[Key], frame: &str) -> Sql {
    let mut out = fill("{} OVER (", &[f]);
    for (i, k) in order.iter().enumerate() {
        let nulls = if k.maybe { if k.down { " NULLS LAST" } else { " NULLS FIRST" } } else { "" };
        let form =
            format!("{}{{}}{}{nulls}", if i == 0 { "ORDER BY " } else { ", " }, if k.down { " DESC" } else { "" });
        out.0.extend(fill(&form, &[&k.sql]).0);
    }
    out.0.extend(raw(format!("{frame})")).0);
    out
}

/// Turns totals that a row looks up by a key into groups by that key, which are joined. Says whether there were any.
fn at_once(block: &Block) -> bool {
    let (mut any, mut inner) = (false, vec![]);
    let mut b = block.borrow_mut();
    let b = &mut *b;
    for i in &mut b.from {
        let Reads::Query(q) = &i.from else { continue };
        inner.push(q.clone());
        if i.on.is_some() {
            continue;
        }
        let mut t = q.borrow_mut();
        let Some((link, key)) = t.link.clone().filter(|_| t.total && t.group == 0) else { continue };
        let test = equals(&link, &key);
        let mut apart = Select { tests: t.tests.iter().filter(|x| **x != test).cloned().collect(), ..t.clone() };
        // Nothing else may depend on the row around it.
        if apart.tests.len() + 1 != t.tests.len() || !apart.all_tables().is_empty() {
            continue;
        }
        apart.columns.insert(0, ("key".into(), link.sql.clone()));
        apart.group = 1;
        *t = apart;
        i.on = Some(equals(&link.with(column(&i.name, "key")), &key));
        any = true;
    }
    let all = b.columns.iter().map(|c| &c.1).chain(&b.tests).chain(b.order.iter().map(|k| &k.sql));
    inner.extend(all.flat_map(|s| &s.0).filter_map(|p| if let Piece::Query(q) = p { Some(q.clone()) } else { None }));
    inner.extend(b.both.iter().flat_map(|(x, _, y)| [x.clone(), y.clone()]));
    // All of them, so without stopping at the first.
    inner.iter().fold(any, |any, q| at_once(q) | any)
}

/// Adds an aggregate to a query, over the rows that pass the tests, and returns the name of its column.
///
/// Postgres gives an aggregate to the closest query whose columns it reads. One that reads only columns from further out
/// would be worked out there, so then it gets to read something here too.
fn add_up(block: &Block, sum: &Sql, tests: &Sql) -> String {
    let mut b = block.borrow_mut();
    let all = [sum, tests].map(Sql::all_tables).concat();
    let mut tests = tests.clone();
    if !all.is_empty() && !all.iter().any(|t| b.reads(t)) {
        let here = raw(format!("(({}.* IS NULL) IS NOT NULL)", b.from[0].name));
        tests = and(&tests, &here);
    }
    let sum = if tests.yes() { sum.clone() } else { fill("{} FILTER (WHERE {})", &[sum, &tests]) };
    if let Some(c) = b.columns[b.group..].iter().find(|c| c.1 == sum) {
        return c.0.clone();
    }
    let n = format!("v{}", b.columns.len() + 1);
    b.columns.push((n.clone(), sum));
    n
}

/// What a total is, given the columns that it is made of.
fn answer(form: &str, at: &str, sums: &[String]) -> Sql {
    let sums: Vec<Sql> = sums.iter().map(|n| column(at, n)).collect();
    fill(form, &sums.iter().collect::<Vec<_>>())
}

/// What to ask Postgres for, what to make of its answer, and the type of that.
fn totals(agg: Agg, s: Option<Scalar>) -> R<(Vec<Sql>, String, Scalar)> {
    let Some(s) = s else {
        return Ok((vec![raw("count(*)")], "{}".into(), Scalar::new(raw("0"), Type::Int)));
    };
    let e = s.usual();
    Ok(match agg {
        Agg::Sum => {
            // Postgres adds up whole numbers without a limit, and stops here if the total is too large.
            let form = if s.ty == Type::Decimal { "coalesce({}, 0)" } else { "coalesce({}, 0)::bigint" };
            (vec![fill("sum({})", &[&e])], form.into(), s.made_usual())
        }
        Agg::Avg => {
            let sums = vec![fill("sum({})", &[&e]), raw("count(*)")];
            (sums, "rustle.divide({}, {}, 12)".into(), Scalar::new(raw("0"), Type::Decimal))
        }
        Agg::Min | Agg::Max => {
            let (f, b) = if agg == Agg::Min { ("min", "bool_and") } else { ("max", "bool_or") };
            match (&s.ty, &s.held) {
                (Type::Bool, _) => (vec![fill(&format!("{b}({{}})"), &[&e])], "{}".into(), s.made_usual()),
                (Type::Text, _) => {
                    (vec![fill(&format!("{f}({{}} COLLATE \"C\")"), &[&e])], "{}".into(), s.made_usual())
                }
                (Type::Enum(_), Held::Enum) => (vec![fill(&format!("{f}({{}})"), &[&s.sql])], "{}".into(), s.clone()),
                (Type::Enum(_), _) => return unsupported("the first or last of worked out cases"),
                _ => (vec![fill(&format!("{f}({{}})"), &[&e])], "{}".into(), s.made_usual()),
            }
        }
        _ => return bug(),
    })
}

fn literal(l: &Written) -> R<Scalar> {
    Ok(match l {
        Written::Bool(b) => Scalar::bool(raw(b.to_string())),
        Written::Int(n) => Scalar::lit(Lit::Int(*n), Type::Int),
        Written::Decimal(n, s) => {
            let digits = format!("{:0>1$}", n.unsigned_abs(), *s as usize + 1);
            let (a, b) = digits.split_at(digits.len() - *s as usize);
            let sign = if *n < 0 { "-" } else { "" };
            Scalar::new(raw(format!("'{sign}{a}{}{b}'::numeric", if b.is_empty() { "" } else { "." })), Type::Decimal)
        }
        Written::Text(t) => Scalar::lit(Lit::Text(t.clone()), Type::Text),
        Written::Date(d) => {
            let (y, m, d) = crate::syntax::literal::civil(*d as i64);
            Scalar::new(raw(format!("'{y:04}-{m:02}-{d:02}'::date")), Type::Date)
        }
        Written::Instant(t) => Scalar::lit(Lit::Instant(*t), Type::Instant),
        Written::Vector(_) => return unsupported("vectors"),
    })
}

/// `none` when dividing by zero.
fn divide(a: &Scalar, b: &Scalar, digits: u8) -> Val {
    let (a, b) = (a.usual(), b.usual());
    let e = function("divide", &[&a, &fill("nullif({}, 0)", &[&b]), &raw(digits.to_string())]);
    Val::Opt(fill("({} <> 0)", &[&b]), Val::S(Scalar::new(e, Type::Decimal)).into())
}

fn math(op: Op, a: &Scalar, b: &Scalar) -> R<Scalar> {
    use Type::*;
    let sign = op.text();
    let (x, y) = (a.usual(), b.usual());
    let all = |form: &str, ty: Type| {
        // Numbers of 64 bits and dates can go out of range.
        let e = fill(form, &[&x, &y]);
        Scalar::new(if matches!(ty, Decimal | Text) { e } else { e.risky() }, ty)
    };
    Ok(match (&a.ty, &b.ty) {
        (Date, Date) => all("(({} - {})::bigint * 86400000000)", Duration),
        (Date, _) => all(&format!("({{}} {sign} ({{}} / 86400000000)::int)"), Date),
        (Instant, Instant) => all("(extract(epoch FROM ({} - {})) * 1000000)::bigint", Duration),
        (Instant, _) => all(&format!("({{}} {sign} {{}} * interval '1 microsecond')"), Instant),
        (Text, _) => all("({} || {})", Text),
        (x, y) => {
            let ty = if *x == Decimal || *y == Decimal {
                Decimal
            } else if *x == Duration || *y == Duration {
                Duration
            } else {
                Int
            };
            all(&format!("({{}} {sign} {{}})"), ty)
        }
    })
}

fn read_type(r: Read) -> Type {
    match r {
        Read::Json => Type::Json,
        Read::Text | Read::Kind => Type::Text,
        Read::Int => Type::Int,
        Read::Decimal(_) => Type::Decimal,
        Read::Bool => Type::Bool,
        Read::Date => Type::Date,
        Read::Instant => Type::Instant,
    }
}

/// What a function read, which comes as text, as its type.
fn typed(e: &Sql, r: Read) -> Sql {
    match r {
        Read::Json | Read::Text | Read::Kind => e.clone(),
        Read::Decimal(n) => fill(&format!("round({{}}::numeric, {n})"), &[e]),
        // As microseconds.
        Read::Instant => fill("rustle.instant({}::bigint)", &[e]),
        r => fill(&format!("{{}}::{}", stored(&read_type(r))), &[e]),
    }
}

fn call(f: Func, a: &[Scalar]) -> R<Val> {
    let x: Vec<Sql> = a.iter().map(Scalar::usual).collect();
    let all: Vec<&Sql> = x.iter().collect();
    let s = |form: &str, ty: Type| Ok(Val::S(Scalar::new(fill(form, &all), ty)));
    // Letters change case by the rules of Unicode, whatever the language of the database.
    match f {
        Func::Divide(n) => Ok(divide(&a[0], &a[1], n)),
        Func::Month | Func::Year => {
            let part = if f == Func::Year { "year" } else { "month" };
            let at = if a[0].ty == Type::Instant { "{} AT TIME ZONE 'UTC'" } else { "{}::timestamp" };
            s(&format!("date_trunc('{part}', {at})::date"), Type::Date)
        }
        Func::Date => s("({} AT TIME ZONE 'UTC')::date", Type::Date),
        Func::Text if a[0].ty == Type::Date => s("to_char({}, 'YYYY-MM-DD')", Type::Text),
        Func::Text => s("{}::text", Type::Text),
        Func::Length => s("char_length({})::bigint", Type::Int),
        Func::Substring if a.len() == 2 => s(&format!("substring({{}}, {SHORT})"), Type::Text),
        Func::Substring => s(&format!("substring({{}}, {SHORT}, greatest({SHORT}, 0))"), Type::Text),
        Func::Like => s("({} LIKE {})", Type::Bool),
        Func::Lower => s("lower({} COLLATE \"und-x-icu\")", Type::Text),
        Func::Upper => s("upper({} COLLATE \"und-x-icu\")", Type::Text),
        Func::Trim => s("btrim({})", Type::Text),
        Func::Contains => s("(strpos({}, {}) > 0)", Type::Bool),
        Func::StartsWith => s("starts_with({}, {})", Type::Bool),
        Func::EndsWith => Ok(Val::bool(fill("(right({}, char_length({})) = {})", &[&x[0], &x[1], &x[1]]))),
        Func::Read(r) => {
            let e = function("read", &[&x[0], &raw(quoted(&read_name(r)))]);
            Ok(Val::nullable(Scalar::new(typed(&e, r), read_type(r))))
        }
        Func::Near => unsupported("vectors"),
        Func::Mentions => unsupported("`mentions`"),
        Func::Repeated => bug(),
    }
}
