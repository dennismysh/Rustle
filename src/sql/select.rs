//! Queries: which stages a SELECT becomes, and in which order.
use super::from::{From, Keys};
use super::*;
use sqlparser::ast::{
    Distinct, GroupByExpr, JoinOperator, LimitClause, OrderBy, OrderByKind, OrderBySort, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier, TableFactor, UnaryOperator, Value as Lit,
};

/// A field of the result.
struct Item {
    name: String,
    value: Value,
}

/// `LIMIT` and `OFFSET`.
#[derive(Clone, Copy)]
pub struct Page {
    skip: u64,
    take: Option<u64>,
}

impl Page {
    fn stages(&self) -> impl Iterator<Item = String> {
        let skip = (self.skip > 0).then(|| format!("skip {}", self.skip));
        skip.into_iter().chain(self.take.map(|n| format!("take {n}")))
    }
}

pub struct Sort {
    pub text: String,
    pub ty: Ty,
    pub desc: bool,
    pub nulls_first: Option<bool>,
}

fn number(e: &Expr) -> Option<u64> {
    if let Expr::Value(v) = e
        && let Lit::Number(n, _) = &v.value
    {
        n.parse().ok()
    } else {
        None
    }
}

impl Writer<'_> {
    /// Writes a query. `alone` keeps rows that look the same apart, and `like` says what its columns have to be.
    pub fn query(&mut self, q: &Query, alone: bool, like: Option<&Like>) -> Result<Output> {
        let before = self.named.clone();
        let r = self.query_with(q, alone, like);
        self.named = before;
        r
    }

    fn query_with(&mut self, q: &Query, alone: bool, like: Option<&Like>) -> Result<Output> {
        if let Some(w) = &q.with {
            if w.recursive && w.cte_tables.iter().any(|c| recursive(c.alias.name.value.as_str(), &c.query)) {
                return cant(
                    "WITH RECURSIVE",
                    "follow a reference to the same table with `expand`, as in `staff | expand reports as depth to 5`",
                );
            }
            for c in &w.cte_tables {
                let mut s = self.part(&c.alias.name.value, &c.query)?;
                if !c.alias.columns.is_empty() {
                    if c.alias.columns.len() != s.columns.len() {
                        return cant(&c.alias, "it names more or fewer columns than there are");
                    }
                    for (own, n) in s.columns.iter_mut().zip(&c.alias.columns) {
                        own.known_as = vec![n.name.value.clone()];
                    }
                }
                let name = self.fresh(&c.alias.name.value);
                let body = std::mem::replace(&mut s.text, name.clone());
                let body = body.strip_prefix('(').and_then(|b| b.strip_suffix(')')).unwrap().to_string();
                self.lets.push((name, body));
                self.named.insert(c.alias.name.value.to_ascii_lowercase(), s);
            }
        }
        if !q.locks.is_empty() || q.for_clause.is_some() || !q.pipe_operators.is_empty() {
            return cant(q, "Rustle has nothing like the end of this query");
        }
        let limit = self.limit(q)?;
        match &*q.body {
            SetExpr::Select(s) => self.select(s, q.order_by.as_ref(), limit, alone, like),
            SetExpr::Query(inner) if q.order_by.is_none() && limit.is_none() => self.query(inner, alone, like),
            SetExpr::Values(_) => cant(&q.body, "rows can't be written out in a query"),
            body => {
                let mut out = self.sets(body, alone, like)?;
                let mut sorts = vec![];
                for (e, desc, nulls_first) in order(q.order_by.as_ref())? {
                    let i = match (number(e), e) {
                        (Some(n), _) => (n as usize).checked_sub(1).filter(|i| *i < out.columns.len()),
                        (_, Expr::Identifier(n)) => out
                            .known_as
                            .iter()
                            .position(|c| same_name(c, n))
                            .or_else(|| out.columns.iter().position(|c| same_name(&c.0, n))),
                        _ => None,
                    };
                    let Some(i) = i else { return cant(e, "it isn't a column of the result") };
                    let (text, ty) = out.columns[i].clone();
                    sorts.push(Sort { text, ty, desc, nulls_first });
                }
                self.end(&mut out, sorts, limit)?;
                Ok(out)
            }
        }
    }

    fn limit(&mut self, q: &Query) -> Result<Option<Page>> {
        let written = |e: &Expr| match number(e) {
            Some(n) => Ok(n),
            None => cant(e, "how many rows to take or to leave out has to be written out"),
        };
        let (mut skip, mut take) = match &q.limit_clause {
            None => (0, None),
            Some(LimitClause::LimitOffset { limit, offset, limit_by }) if limit_by.is_empty() => (
                offset.as_ref().map_or(Ok(0), |o| written(&o.value))?,
                match limit {
                    // SQLite needs a LIMIT before an OFFSET, and takes any negative number as none.
                    Some(Expr::UnaryOp { op: UnaryOperator::Minus, expr })
                        if self.flavour == Flavour::Sqlite && number(expr).is_some() =>
                    {
                        None
                    }
                    l => l.as_ref().map(written).transpose()?,
                },
            ),
            Some(LimitClause::OffsetCommaLimit { offset, limit }) => (written(offset)?, Some(written(limit)?)),
            Some(l) => return cant(l, "Rustle has no LIMIT BY"),
        };
        if let Some(f) = &q.fetch {
            take = match &f.quantity {
                None => Some(1),
                Some(e) if !f.percent && !f.with_ties => Some(written(e)?),
                _ => return cant(f, "how many rows to take has to be written out"),
            };
        }
        // MySQL has no way to leave out the limit, so people write the largest number there is.
        if take.is_some_and(|n| n > i64::MAX as u64) {
            take = None;
        }
        skip = skip.min(i64::MAX as u64);
        Ok((skip > 0 || take.is_some()).then_some(Page { skip, take }))
    }

    /// Adds the order and the limit.
    fn end(&mut self, out: &mut Output, mut sorts: Vec<Sort>, limit: Option<Page>) -> Result<()> {
        if out.single {
            return match limit {
                Some(p) if p.skip > 0 || p.take == Some(0) => cant("LIMIT", "it leaves out the only row there is"),
                _ => Ok(()),
            };
        }
        if limit.is_some() && sorts.is_empty() {
            self.note("SQL gives any rows when there is a LIMIT and no ORDER BY. Here they are sorted first, so they stay the same.");
            for i in &out.key {
                let (text, ty) = out.columns[*i].clone();
                sorts.push(Sort { text, ty, desc: false, nulls_first: None });
            }
        }
        if let Some(s) = self.sort(&sorts)? {
            out.stages.push(s);
        }
        out.stages.extend(limit.iter().flat_map(Page::stages));
        out.list |= limit.is_some();
        Ok(())
    }

    pub fn sort(&mut self, sorts: &[Sort]) -> Result<Option<String>> {
        let mut all: Vec<String> = vec![];
        for s in sorts {
            let optional = matches!(s.ty, Ty::Option(_));
            let plain = if let Ty::Option(t) = &s.ty { t } else { &s.ty };
            if let Ty::Enum(n) = plain {
                let cases = self.schema.cases(n).join(", ");
                self.note(format!("{n} sorts in the order of its cases ({cases}), and not by the alphabet."));
            }
            if *plain == Ty::Text && matches!(self.flavour, Flavour::Postgres | Flavour::MySql) {
                self.note(value::ALPHABET);
            }
            if matches!(plain, Ty::Json | Ty::Vector | Ty::Never) {
                return cant(&s.text, "it has no order");
            }
            // A field can have the name of a table.
            let head = s.text.split(['.', '?']).next().unwrap();
            let text = if s.text.contains([' ', '{']) {
                format!("({})", s.text)
            } else {
                format!("{}{}", self.first(head), &s.text[head.len()..])
            };
            if optional {
                // `none` comes first in Rustle, and last with `desc`.
                let first = s.nulls_first.unwrap_or((self.flavour == Flavour::Postgres) == s.desc);
                if s.nulls_first.is_none() && self.flavour == Flavour::Any {
                    self.note(
                        "Missing values sort as the lowest, as in MySQL and SQLite. In Postgres they are the highest.",
                    );
                }
                if first == s.desc {
                    all.push(format!("({text} is {})", if first { "some" } else { "none" }));
                }
            }
            let one = format!("{text}{}", if s.desc { " desc" } else { "" });
            if !all.contains(&one) {
                all.push(one);
            }
        }
        Ok((!all.is_empty()).then(|| format!("sort {}", all.join(", "))))
    }

    /// `UNION` and the like.
    fn sets(&mut self, e: &SetExpr, alone: bool, like: Option<&Like>) -> Result<Output> {
        let SetExpr::SetOperation { left, op, set_quantifier, right } = e else {
            let mut out = match e {
                SetExpr::Select(s) => self.select(s, None, None, alone, like)?,
                SetExpr::Query(q) => self.query(q, alone, like)?,
                _ => return cant(e, "only SELECT can stand here"),
            };
            out.unlist();
            return Ok(out);
        };
        let word = match op {
            SetOperator::Union => "union",
            SetOperator::Intersect => "intersect",
            SetOperator::Except | SetOperator::Minus => "minus",
        };
        let all = match set_quantifier {
            SetQuantifier::None | SetQuantifier::Distinct => false,
            // Asked only whether there is any.
            SetQuantifier::All if *op == SetOperator::Union => alone,
            _ => return cant(format!("{op} {set_quantifier}"), "Rustle has the plain one only"),
        };
        if all {
            return self.union_all(e, like);
        }
        let (a, b) = self.pair(e, like, |w, l| w.sets(left, false, l), |w, l| w.sets(right, false, l))?;
        let columns = Self::together(e, &a, &b)?;
        columns.iter().for_each(|c| self.told_apart(&c.1));
        let mut stages = a.stages;
        stages.push(joined(word, &b.stages));
        let key = (0..columns.len()).collect();
        Ok(Output { stages, columns, known_as: a.known_as, key, single: false, list: false })
    }

    /// Writes two queries, again if a column can be missing in one of them only.
    fn pair(
        &mut self,
        e: &SetExpr,
        like: Option<&Like>,
        a: impl Fn(&mut Self, Option<&Like>) -> Result<Output>,
        b: impl Fn(&mut Self, Option<&Like>) -> Result<Output>,
    ) -> Result<(Output, Output)> {
        let start = (self.lets.len(), self.taken.clone());
        let x = a(self, like)?;
        let same = Like::new(&x);
        let y = b(self, Some(&same))?;
        if x.columns.len() != y.columns.len() {
            return cant(e, "the two sides have different numbers of columns");
        }
        let other = Like::new(&y);
        // A column that is NULL throughout goes with any other.
        let more = |a: &[bool], b: &[bool]| a.iter().zip(b).any(|(a, b)| *b && !a);
        if !more(&same.optional, &other.optional)
            && !more(&same.decimal, &other.decimal)
            && !more(&same.bare, &other.bare)
        {
            return Ok((x, y));
        }
        let both = |a: &[bool], b: &[bool]| a.iter().zip(b).map(|(a, b)| *a || *b).collect();
        let bare = both(&same.bare, &other.bare);
        let (optional, decimal) = (both(&same.optional, &other.optional), both(&same.decimal, &other.decimal));
        self.lets.truncate(start.0);
        self.taken = start.1;
        let same = Like { names: same.names, optional, decimal, bare };
        Ok((a(self, Some(&same))?, b(self, Some(&same))?))
    }

    /// Every row of each query, with a field that says which one it is from: Rustle keeps equal rows once.
    fn union_all(&mut self, e: &SetExpr, like: Option<&Like>) -> Result<Output> {
        let mut all = vec![];
        let mut first = e;
        while let SetExpr::SetOperation { left, op: SetOperator::Union, set_quantifier: SetQuantifier::All, right } =
            first
        {
            all.insert(0, &**right);
            first = left;
        }
        all.insert(0, first);
        let side = |i: usize| {
            let e = all[i];
            move |w: &mut Self, l: Option<&Like>| {
                let mut o = w.sets(e, false, l)?;
                if o.key.contains(&usize::MAX) {
                    return cant(e, "Rustle keeps each row once. For UNION ALL, select the key of the table too");
                }
                let own: Vec<String> = o.columns.iter().map(|c| c.0.clone()).collect();
                o.stages.push(format!("with {} = {}", unused("part", &own), i + 1));
                Ok(o)
            }
        };
        let (mut out, second) = self.pair(e, like, side(0), side(1))?;
        out.columns = Self::together(e, &out, &second)?;
        out.stages.push(joined("union", &second.stages));
        for i in 2..all.len() {
            let same = Like::new(&out);
            let next = side(i)(self, Some(&same))?;
            out.columns = Self::together(e, &out, &next)?;
            out.stages.push(joined("union", &next.stages));
        }
        let own: Vec<String> = out.columns.iter().map(|c| c.0.clone()).collect();
        let part = unused("part", &own);
        self.note(format!("Rustle keeps each row once, so `{part}` tells which query of the UNION ALL a row is from."));
        out.columns.push((part, Ty::Int));
        out.key = (0..out.columns.len()).collect();
        Ok(out)
    }

    /// The columns of two queries that are put together.
    fn together(e: &SetExpr, a: &Output, b: &Output) -> Result<Vec<(String, Ty)>> {
        if a.single || b.single {
            return cant(e, "a query that gives one row of totals can't be put together with others");
        }
        if a.columns.len() != b.columns.len() {
            return cant(e, "the two sides have different numbers of columns");
        }
        let mut columns = vec![];
        for ((n, x), (_, y)) in a.columns.iter().zip(&b.columns) {
            let bare = |t: &Ty| if let Ty::Option(t) = t { (**t).clone() } else { t.clone() };
            let optional = matches!(x, Ty::Option(_)) || matches!(y, Ty::Option(_));
            if optional && !(matches!(x, Ty::Option(_)) && matches!(y, Ty::Option(_))) {
                return cant(e, format!("`{n}` can be missing on one side only; use COALESCE there"));
            }
            let id = |t: &Ty| matches!(bare(t), Ty::Id(_) | Ty::Loose(_));
            if id(x) != id(y) && ![bare(x), bare(y)].contains(&Ty::Never) {
                return cant(
                    e,
                    format!("`{n}` is an id on one side and an ordinary value on the other, and those don't mix"),
                );
            }
            if matches!((bare(x), bare(y)), (Ty::Id(_), Ty::Loose(_)) | (Ty::Loose(_), Ty::Id(_))) {
                return cant(e, format!("`{n}` is a `loose` reference on one side only, and those don't mix"));
            }
            if let (Ty::Id(x), Ty::Id(y)) = (bare(x), bare(y))
                && x != y
            {
                return cant(
                    e,
                    format!("`{n}` is an id of {x} on one side and of {y} on the other, and those don't mix"),
                );
            }
            let t = match (bare(x), bare(y)) {
                (Ty::Never, t) | (Ty::Int, t @ Ty::Decimal) => t,
                (t, _) => t,
            };
            columns.push((n.clone(), if optional { t.opt() } else { t }));
        }
        Ok(columns)
    }

    /// Finds what a query inside this one is about, for EXISTS and IN. `test` can add a condition to its rows, given its
    /// only column, or nothing if that is the first column of a finished set.
    pub fn inside(
        &mut self,
        q: &Query,
        test: impl FnOnce(&mut Self, Option<&Expr>) -> Result<Option<Value>>,
    ) -> Result<(String, Option<Value>)> {
        if let SetExpr::Select(s) = &*q.body
            && q.with.is_none()
            && q.limit_clause.is_none()
            && q.fetch.is_none()
            && !grouped(self, s)
            && !s.from.is_empty()
            && !matches!(s.distinct, Some(Distinct::On(_)))
            && s.having.is_none()
            && s.qualify.is_none()
        {
            let f = self.from(s)?;
            let column = match &s.projection[..] {
                [SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }] => Some(e),
                _ => None,
            };
            let test = match (column, test) {
                (Some(e), t) => t(self, Some(e)),
                // `EXISTS (SELECT * …)`; there is nothing to compare.
                (None, t) => t(self, Some(&Expr::Value(Lit::Null.into()))),
            };
            let (text, stages) = self.close(f);
            let set = std::iter::once(text).chain(stages).collect::<Vec<_>>().join(" | ");
            return Ok((set, test?));
        }
        let out = self.query(q, false, None)?;
        if out.single {
            return cant(q, "a query that gives one row of totals; compare with `=` instead");
        }
        let columns =
            out.columns.iter().map(|(n, ty)| Column { name: n.clone(), known_as: vec![n.clone()], ty: ty.clone() });
        let source = Source {
            alias: "part".into(),
            table: None,
            text: out.line(),
            columns: columns.collect(),
            key: vec![],
            reach: Reach::Row,
        };
        let name = self.fresh("part");
        self.scopes.push(Scope { sources: vec![source], name: name.clone(), ..Default::default() });
        let test = test(self, None);
        self.scopes.pop();
        self.taken.retain(|t| *t != name);
        Ok((out.line(), test?))
    }

    /// Leaves the scope of `from`, and gives its rows a name if something inside needed it.
    fn close(&mut self, f: From) -> (String, Vec<String>) {
        let s = self.scopes.pop().unwrap();
        self.taken.retain(|t| *t != s.name && !s.sources.iter().any(|x| x.reach == Reach::Field(t.clone())));
        let name = if s.named { format!(" as {}", s.name) } else { String::new() };
        (f.text.replace(NAME, &name), f.stages)
    }

    /// A query in brackets that stands for one value.
    pub fn scalar(&mut self, q: &Query) -> Result<Value> {
        let SetExpr::Select(s) = &*q.body else { return cant(q, "it has to be a plain SELECT to give one value") };
        let e = match &s.projection[..] {
            [SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }] => e,
            _ => return cant(q, "it has to give one column"),
        };
        // The second of `SELECT DISTINCT x … LIMIT 1 OFFSET 1` is the second different one.
        let apart = match &s.distinct {
            Some(Distinct::On(_)) => true,
            Some(Distinct::Distinct) => self.limit(q)?.is_some_and(|p| p.skip > 0),
            _ => false,
        };
        if q.with.is_some()
            || apart
            || s.qualify.is_some()
            || s.having.is_some()
            || !matches!(&s.group_by, GroupByExpr::Expressions(g, _) if g.is_empty())
        {
            let first = matches!(self.limit(q)?, Some(Page { take: Some(1), .. })) && q.order_by.is_some();
            if !first {
                return cant(q, "only one total, or the first row of a sorted query, can stand for one value");
            }
            self.inner += 1;
            let out = self.query(q, false, None);
            self.inner -= 1;
            let out = out?;
            let (name, ty) = out.columns[0].clone();
            let ty = if matches!(ty, Ty::Option(_)) { ty } else { ty.opt() };
            return Ok(Value::atom(format!("({} | first)?.{name}", out.line()), ty));
        }
        if s.from.is_empty() {
            return self.value(e);
        }
        if self.has_total(e) {
            if self.limit(q)?.is_some_and(|p| p.skip > 0 || p.take == Some(0)) {
                return cant(q, "its LIMIT leaves out the only row there is");
            }
            let f = self.from(s)?;
            let pieces: Vec<String> = std::iter::once(f.text.clone()).chain(f.stages.iter().cloned()).collect();
            let scope = self.scope();
            scope.totals = Some(Totals::Of(pieces.join(" | ")));
            scope.groups = Some(vec![]);
            let v = self.value(e);
            let n = self.scopes.len() - 1;
            let name = if self.scopes[n].named { format!(" as {}", self.scopes[n].name) } else { String::new() };
            self.close(f);
            let v = v?;
            let named = |s: &String| s.replace(NAME, &name);
            let rows = v.rows.as_ref().map(|r| Rows { of: r.of.iter().map(named).collect(), zero: r.zero });
            return Ok(Value { text: named(&v.text), rows, ..v });
        }
        // `(SELECT name FROM customers c WHERE c.id = o.customer)` is what the reference leads to.
        if let Some(v) = self.lookup(s, e)? {
            return Ok(v);
        }
        let f = self.from(s)?;
        let called = self.called(e);
        let v = (|| -> Result<_> {
            let v = self.value(e)?;
            let mut sorts = vec![];
            for (e, desc, nulls_first) in order(q.order_by.as_ref())? {
                let v = self.value(e)?;
                sorts.push(Sort { text: v.text, ty: v.ty, desc, nulls_first });
            }
            Ok((v, self.sort(&sorts)?))
        })();
        let limit = self.limit(q);
        let keyed = f.keys.is_empty();
        let (text, mut stages) = self.close(f);
        let (v, sort) = v?;
        match (sort, limit?) {
            (Some(sort), Some(Page { skip, take: Some(1) })) => {
                stages.push(sort);
                stages.extend(Page { skip, take: None }.stages());
            }
            _ if keyed => stages.push("sort 1".into()),
            _ => return cant(q, value::SEVERAL),
        }
        let set = std::iter::once(text).chain(stages).collect::<Vec<_>>().join(" | ");
        let field = short(&word(&called), &v);
        let ty = if v.optional() { v.ty } else { v.ty.opt() };
        Ok(Value::atom(format!("({set} | select {{ {field} }} | first)?.{}", word(&called)), ty))
    }

    /// A value from the one row that a reference leads to.
    fn lookup(&mut self, s: &Select, e: &Expr) -> Result<Option<Value>> {
        let mut tests = vec![];
        if let Some(e) = &s.selection {
            split(e, &mut tests);
        }
        let ([only], [test]) = (&s.from[..], &tests[..]) else { return Ok(None) };
        if !only.joins.is_empty() || self.scopes.last().is_none_or(|s| s.groups.is_some()) {
            return Ok(None);
        }
        let source = self.source(&only.relation, &[])?;
        self.scopes.push(Scope { sources: vec![Source { reach: Reach::Row, ..source.clone() }], ..Default::default() });
        let link = self.link(test);
        self.scopes.pop();
        let Some(((1, (y, c)), (0, _))) = link else { return Ok(None) };
        let own = self.scope();
        let field = own.sources[y].columns[c].name.clone();
        if matches!(own.sources[y].reach, Reach::Late(_) | Reach::Pending | Reach::Missing | Reach::Outside) {
            return Ok(None);
        }
        own.sources.push(Source { reach: Reach::Reference(y, field), ..source });
        let last = own.sources.len() - 1;
        let v = if self.names_only(e, last) { self.value(e).map(Some) } else { Ok(None) };
        self.scope().sources.pop();
        v
    }

    /// Whether every column in an expression can only be one of this table.
    fn names_only(&self, e: &Expr, s: usize) -> bool {
        self.needs(e).is_some_and(|n| n == [s]) && {
            let mut fine = true;
            let _ = sqlparser::ast::visit_expressions(e, |e| {
                fine &= !matches!(e, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) || self.place(e).is_some();
                std::ops::ControlFlow::<()>::Continue(())
            });
            fine
        }
    }

    /// Names the columns that `*` stands for, and the others.
    fn items(&mut self, s: &Select) -> Result<Vec<(Option<String>, Expr)>> {
        let mut out = vec![];
        for p in &s.projection {
            match p {
                SelectItem::UnnamedExpr(e) => out.push((None, e.clone())),
                SelectItem::ExprWithAlias { expr, alias } => out.push((Some(alias.value.clone()), expr.clone())),
                SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o) => {
                    if o.to_string() != "" {
                        return cant(p, "name the columns");
                    }
                    let only = match p {
                        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), _) => {
                            n.0.last().and_then(|p| p.as_ident()).cloned()
                        }
                        _ => None,
                    };
                    let before = out.len();
                    for x in &self.scopes.last().unwrap().sources {
                        if only.as_ref().is_some_and(|o| !same_name(&x.alias, o)) {
                            continue;
                        }
                        for c in &x.columns {
                            let ids = vec![Ident::new(&x.alias), Ident::new(&c.known_as[0])];
                            out.push((None, Expr::CompoundIdentifier(ids)));
                        }
                    }
                    if out.len() == before {
                        return cant(p, "there is no such table");
                    }
                }
                _ => return cant(p, "Rustle has nothing like it"),
            }
        }
        Ok(out)
    }

    fn select(
        &mut self,
        s: &Select,
        by: Option<&OrderBy>,
        limit: Option<Page>,
        alone: bool,
        like: Option<&Like>,
    ) -> Result<Output> {
        if s.from.is_empty() {
            return cant(s, "a query without a table");
        }
        if s.top.is_some() || s.into.is_some() || s.qualify.is_some() || !s.lateral_views.is_empty() {
            return cant(s, "Rustle has no TOP, INTO, QUALIFY or LATERAL VIEW");
        }
        let distinct = match &s.distinct {
            None | Some(Distinct::All) => false,
            Some(Distinct::Distinct) => true,
            Some(Distinct::On(e)) => {
                let by = e.first().map(|e| e.to_string()).unwrap_or_default();
                return cant(
                    "DISTINCT ON",
                    format!(
                        "take the first of each group: `… | group {by} | select {{ {by}, first: rows | sort … | first }}`"
                    ),
                );
            }
        };
        if over::selected(s).is_empty()
            && !grouped(self, s)
            && let Some((inner, without)) = self.halves(s)?
        {
            return self.either(s, inner, without, by, limit, alone && !distinct, like);
        }
        let f = self.from(s)?;
        let made = self.fields(s, &f, by, limit, alone && !distinct, distinct, like);
        let regrouped = self.scope().regrouped;
        let (text, _) = self.close(From { text: f.text.clone(), stages: vec![], keys: vec![] });
        let name = text[f.text.len() - 1..].to_string();
        let mut out = made?;
        if regrouped && !name.is_empty() {
            return cant(s, "a query inside this one looks at its row, and OVER (PARTITION BY …) regroups the rows");
        }
        for x in &mut out.stages {
            *x = x.replace(NAME, &name);
        }
        Ok(out)
    }

    /// A LEFT JOIN to many rows, as the rows that have some and those that have none.
    fn halves(&mut self, s: &Select) -> Result<Option<(Select, Select)>> {
        let lefts = s.from.iter().flat_map(|t| &t.joins);
        use JoinOperator::*;
        if !lefts.clone().any(|j| matches!(j.join_operator, Left(_) | LeftOuter(_) | Right(_) | RightOuter(_))) {
            return Ok(None);
        }
        let before = (self.notes.len(), self.params.len(), self.taken.clone(), self.given.clone());
        let tried = self.from(s);
        let mut late = self.late.take();
        let stays = match &tried {
            Ok(_) => {
                late = self.scope().late.clone();
                let any = (0..self.scope().sources.len()).any(|i| self.late(i));
                self.scopes.pop();
                any
            }
            Err(e) => e.to_string().contains(from::MANY),
        };
        self.notes.truncate(before.0);
        self.params.truncate(before.1);
        (self.taken, self.given) = (before.2, before.3);
        let (true, Some((alias, key))) = (stays, late) else { return Ok(None) };
        let none = Expr::IsNull(Box::new(Expr::CompoundIdentifier(vec![Ident::new(alias.clone()), Ident::new(key)])));
        let mut known = vec![];
        s.selection.iter().for_each(|e| split(e, &mut known));
        if known.contains(&none) {
            return Ok(None);
        }
        let (mut inner, mut without) = (s.clone(), s.clone());
        for t in &mut inner.from {
            let first = t.relation.clone();
            for j in &mut t.joins {
                let own = |t: &TableFactor| {
                    let (n, a) = match t {
                        TableFactor::Table { name, alias, .. } => {
                            (name.0.last().and_then(|p| p.as_ident()).cloned(), alias)
                        }
                        TableFactor::Derived { alias, .. } => (None, alias),
                        _ => return false,
                    };
                    a.as_ref().map(|a| a.name.clone()).or(n).is_some_and(|n| same_name(&alias, &n))
                };
                match j.join_operator.clone() {
                    Left(c) | LeftOuter(c) if own(&j.relation) => j.join_operator = Inner(c),
                    Right(c) | RightOuter(c) if own(&first) => j.join_operator = Inner(c),
                    _ => {}
                }
            }
        }
        without.selection = Some(match without.selection.take() {
            None => none,
            Some(e) => Expr::BinaryOp {
                left: Box::new(Expr::Nested(Box::new(e))),
                op: sqlparser::ast::BinaryOperator::And,
                right: Box::new(none),
            },
        });
        Ok(Some((inner, without)))
    }

    #[allow(clippy::too_many_arguments)]
    fn either(
        &mut self,
        s: &Select,
        mut inner: Select,
        mut without: Select,
        by: Option<&OrderBy>,
        limit: Option<Page>,
        alone: bool,
        like: Option<&Like>,
    ) -> Result<Output> {
        // Both need the columns that tell rows apart, so look which those are.
        let (notes, taken) = (self.notes.len(), self.taken.clone());
        let mut added = vec![];
        let mut keys = vec![];
        let mut columns = vec![];
        for second in [false, true] {
            self.added.clear();
            let x = self.select(if second { &without } else { &inner }, None, None, alone, like)?;
            self.taken = taken.clone();
            keys.extend(x.key);
            columns = x.columns;
            for h in [&mut inner, &mut without] {
                h.projection.extend(self.added.iter().map(|e| SelectItem::UnnamedExpr(e.clone())));
            }
            added.append(&mut self.added);
        }
        if !added.is_empty() {
            self.notes.truncate(notes);
            let names: Vec<_> = columns[columns.len() - added.len()..].iter().map(|c| format!("`{}`", c.0)).collect();
            if self.scopes.is_empty() && self.inner == 0 {
                self.note(format!(
                    "Rustle keeps each row once, so {} {} added to keep rows apart that would look the same.",
                    names.join(" and "),
                    if names.len() > 1 { "are" } else { "is" }
                ));
            }
        }
        let key = keys;
        let e = SetExpr::Select(Box::new(s.clone()));
        let half = |h: Select| move |w: &mut Self, l: Option<&Like>| w.select(&h, None, None, false, l);
        let (a, b) = self.pair(&e, like, half(inner.clone()), half(without))?;
        let columns = Self::together(&e, &a, &b)?;
        self.note(
            "The LEFT JOIN is two queries here: rows with a match and rows without. In Rustle a row can also hold the set of \
             its matches, as in `orders | select { id, items: items | select { line, qty } }`, which is shorter.",
        );
        let mut stages = a.stages;
        stages.push(joined("union", &b.stages));
        let mut out = Output { stages, columns, known_as: a.known_as, key, single: false, list: false };
        let mut sorts = vec![];
        for (e, desc, nulls_first) in order(by)? {
            let same = |p: &SelectItem| match p {
                SelectItem::UnnamedExpr(x) => {
                    x == e
                        || matches!((x, e), (Expr::CompoundIdentifier(x), Expr::Identifier(e)) if x.last() == Some(e))
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    expr == e || matches!(e, Expr::Identifier(n) if same_name(&alias.value, n))
                }
                _ => false,
            };
            let i =
                number(e).and_then(|n| (n as usize).checked_sub(1)).or_else(|| inner.projection.iter().position(same));
            let Some((text, ty)) = i.and_then(|i| out.columns.get(i)).cloned() else {
                return cant(e, "select it too, to sort by it after a LEFT JOIN to many rows");
            };
            sorts.push(Sort { text, ty, desc, nulls_first });
        }
        self.end(&mut out, sorts, limit)?;
        self.added = added;
        Ok(out)
    }

    /// Everything after FROM and WHERE.
    #[allow(clippy::too_many_arguments)]
    fn fields(
        &mut self,
        s: &Select,
        f: &From,
        by: Option<&OrderBy>,
        limit: Option<Page>,
        alone: bool,
        distinct: bool,
        like: Option<&Like>,
    ) -> Result<Output> {
        let items = self.items(s)?;
        let mut stages: Vec<String> = std::iter::once(f.text.clone()).chain(f.stages.iter().cloned()).collect();
        let mut orders = order(by)?;
        // `ORDER BY total` means the column of the result, before one of a table.
        for (e, ..) in &mut orders {
            if let Some(n) = number(e) {
                let Some(i) = (n as usize).checked_sub(1).and_then(|n| items.get(n)) else {
                    return cant(*e, "there is no such column");
                };
                *e = &i.1;
            } else if let Expr::Identifier(n) = *e
                && let Some(i) = items.iter().find(|i| i.0.as_ref().is_some_and(|a| same_name(a, n)))
            {
                *e = &i.1;
            }
        }

        // What tells the rows of the result apart, and what to call it.
        let mut keys: Vec<(String, Value)> = vec![];
        let mut single = false;
        let totals = grouped(self, s);
        if totals {
            let GroupByExpr::Expressions(by, extra) = &s.group_by else {
                return cant(&s.group_by, "name what to group by");
            };
            if !extra.is_empty() {
                return cant(&s.group_by, "Rustle has no ROLLUP or CUBE");
            }
            let mut by: Vec<Expr> = by.clone();
            for e in &mut by {
                if let Some(n) = number(e) {
                    let Some(i) = (n as usize).checked_sub(1).and_then(|n| items.get(n)) else {
                        return cant(&*e, "there is no such column");
                    };
                    *e = i.1.clone();
                } else if let Expr::Identifier(n) = &*e
                    && !self.find(None, n).is_ok_and(|f| f.is_some_and(|f| f.0 == 0))
                    && let Some(i) = items.iter().find(|i| i.0.as_ref().is_some_and(|a| same_name(a, n)))
                {
                    *e = i.1.clone();
                }
            }
            let places: Vec<Place> =
                by.iter().filter_map(|e| self.place(e)).filter(|p| p.0 == 0).map(|p| p.1).collect();
            let covered = |k: &Vec<Place>| k.iter().any(|p| places.contains(p));
            let mut tests = vec![];
            if !by.is_empty() && f.keys.iter().all(covered) {
                // Each group is one row, so it is that row.
                self.scope().totals = Some(Totals::Joined);
            } else if by.is_empty() {
                single = true;
                self.scope().totals = Some(Totals::Of(stages.join(" | ")));
                self.scope().groups = Some(vec![]);
            } else {
                self.dependent(&mut by, &items, &orders, s, &places);
                let mut groups: Vec<(String, Value)> = vec![];
                for e in &by {
                    let v = self.value(e)?;
                    if matches!(v.plain(), Ty::Json | Ty::Vector) {
                        return cant(e, "it can't be grouped by");
                    }
                    self.told_apart(&v.ty);
                    if groups.iter().any(|g| g.1.text == v.text) {
                        continue;
                    }
                    let alias = items.iter().find(|i| i.1 == *e).and_then(|i| i.0.clone());
                    let name = alias.unwrap_or_else(|| self.called(e));
                    let name = self.field(&name, &groups.iter().map(|g| g.0.clone()).collect::<Vec<_>>());
                    groups.push((name, v));
                }
                let mut known = vec![];
                if let [(name, v)] = &groups[..] {
                    let short = *name == v.text;
                    stages.push(if short {
                        format!("group {name}")
                    } else {
                        format!("group {} as {name}", v.at(tight::OR))
                    });
                    known.push(Group { row: v.text.clone(), out: Value::atom(name.clone(), v.ty.clone()) });
                } else {
                    let k = self.fresh("by");
                    self.taken.retain(|t| *t != k);
                    let all: Vec<_> = groups.iter().map(|(n, v)| short(n, v)).collect();
                    stages.push(format!("group {{ {} }} as {k}", all.join(", ")));
                    for (n, v) in &groups {
                        known.push(Group { row: v.text.clone(), out: Value::atom(format!("{k}.{n}"), v.ty.clone()) });
                    }
                }
                keys = groups.iter().zip(&known).map(|(g, k)| (g.0.clone(), k.out.clone())).collect();
                self.scope().groups = Some(known);
                self.scope().totals = Some(Totals::Of("rows".into()));
            }
            if let Some(h) = &s.having {
                let mut all = vec![];
                split(&self.aliased(h, &items), &mut all);
                for h in &all {
                    tests.push(self.holds(h, true)?);
                }
                let t = value::and(tests);
                if t.text != "true" {
                    if single {
                        return cant(h, "HAVING without GROUP BY");
                    }
                    stages.push(format!("where {}", t.at(tight::OR)));
                }
            }
        }
        self.windows(&items, &orders, &mut stages)?;
        if !totals || (!single && keys.is_empty()) {
            if let Some(h) = s.having.as_ref().filter(|_| !totals) {
                return cant(h, "HAVING without GROUP BY");
            }
            for (s, c) in place_of(&f.keys) {
                if self.scope().sources[s].reach == Reach::Missing {
                    continue;
                }
                let name = self.scope().sources[s].columns[c].name.clone();
                keys.push((name, self.column(0, s, c)?));
            }
        }

        let mut fields: Vec<Item> = vec![];
        for (i, (alias, e)) in items.iter().enumerate() {
            let value = self.value(e)?;
            let value = match (&value.open, value.plain()) {
                (Open::Param(p), _) => return cant(p, "nothing says which type it has"),
                _ => Value { open: Open::No, ..value },
            };
            let taken: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
            if value.rows.is_some() {
                self.note(value::NOTHING);
            }
            let on = |l: fn(&Like) -> &Vec<bool>| like.is_some_and(|x| l(x).get(i) == Some(&true));
            let value = if on(|l| &l.bare) { self.bare(value) } else { value };
            let value = if on(|l| &l.decimal) { self.decimal(value)? } else { value };
            let value = if on(|l| &l.optional) { value::some(&value) } else { value };
            let name = match like {
                Some(l) if i < l.names.len() => l.names[i].clone(),
                _ => {
                    let like = alias.clone().unwrap_or_else(|| self.called(e));
                    let name = unused(&word(&like), &taken);
                    if alias.as_ref().is_some_and(|a| *a != name) {
                        self.note(format!("`{}` is called `{name}` here.", alias.as_ref().unwrap()));
                    }
                    name
                }
            };
            fields.push(Item { name, value });
        }

        // Rows are kept once, so something has to tell them apart.
        let mut key = vec![];
        let mut added = vec![];
        for (name, v) in &keys {
            // An option that was made certain is the same value.
            let same = |i: &Item| i.value.text == v.text;
            let alike = |i: &Item| {
                f.keys.iter().any(|k| {
                    let texts: Vec<String> = k.iter().filter_map(|(s, c)| self.peek(*s, *c)).collect();
                    texts.contains(&v.text) && texts.contains(&i.value.text)
                })
            };
            if let Some(i) = fields.iter().position(|i| same(i) || alike(i)) {
                key.push(i);
            } else if distinct || !alone {
                key = vec![usize::MAX];
                break;
            } else {
                let taken: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
                let name = unused(name, &taken);
                added.push(name.clone());
                if let Some((s, c)) =
                    place_of(&f.keys).into_iter().find(|p| self.peek(p.0, p.1).as_ref() == Some(&v.text))
                {
                    let s = &self.scope().sources[s];
                    let ids = vec![Ident::new(&s.alias), Ident::new(&s.columns[c].known_as[0])];
                    self.added.push(Expr::CompoundIdentifier(ids));
                }
                key.push(fields.len());
                fields.push(Item { name, value: v.clone() });
            }
        }
        if !added.is_empty() && self.scopes.len() == 1 && self.inner == 0 {
            let n = added.iter().map(|a| format!("`{a}`")).collect::<Vec<_>>().join(" and ");
            let is = if added.len() > 1 { "are" } else { "is" };
            self.note(format!(
                "Rustle keeps each row once, so {n} {is} added to keep rows apart that would look the same."
            ));
        }
        if distinct {
            key = (0..fields.len()).collect();
            fields.iter().for_each(|f| self.told_apart(&f.value.ty));
        }

        // By a column of the result if it is one, and otherwise before the rest is dropped.
        let (mut after, mut before) = (vec![], vec![]);
        for (e, desc, nulls_first) in orders {
            let v = self.value(e)?;
            if matches!(v.open, Open::Number | Open::Text(_)) {
                continue;
            }
            if let Some(i) = fields.iter().find(|i| i.value.text == v.text) {
                after.push(Sort { text: i.name.clone(), ty: v.ty.clone(), desc, nulls_first });
            } else {
                after.push(Sort { text: String::new(), ty: v.ty.clone(), desc, nulls_first });
            }
            before.push(Sort { text: v.text, ty: v.ty, desc, nulls_first });
        }
        let columns: Vec<_> = fields.iter().map(|f| (f.name.clone(), f.value.ty.clone())).collect();
        let known_as = items.iter().zip(&fields).map(|((alias, e), f)| match (alias, e) {
            (Some(a), _) => a.clone(),
            (None, Expr::Identifier(n)) => n.value.clone(),
            (None, Expr::CompoundIdentifier(n)) => n.last().unwrap().value.clone(),
            _ => f.name.clone(),
        });
        let known_as = known_as.collect();
        let all: Vec<_> = fields.iter().map(|f| short(&f.name, &f.value)).collect();
        let line = format!("{{ {} }}", all.join(", "));
        if single {
            let mut out = Output { stages: vec![line], columns, known_as, key: vec![], single, list: false };
            self.end(&mut out, vec![], limit)?;
            return Ok(out);
        }
        if after.iter().any(|s| s.text.is_empty()) {
            if distinct {
                return cant(by.unwrap(), "after DISTINCT, only its own columns can sort");
            }
            stages.extend(self.sort(&before)?);
            stages.extend(limit.iter().flat_map(Page::stages));
            stages.push(format!("select {line}"));
            return Ok(Output { stages, columns, known_as, key, single, list: true });
        }
        stages.push(format!("select {line}"));
        let mut list = self.scope().list;
        if list && distinct {
            stages.push("distinct".into());
            list = false;
        }
        let mut out = Output { stages, columns, known_as, key, single, list };
        if out.key.contains(&usize::MAX) && limit.is_some() {
            return cant(s, "Rustle keeps each row once, so add the key before taking the first few");
        }
        self.end(&mut out, after, limit)?;
        Ok(out)
    }

    /// The text of a column, if it can be reached.
    fn peek(&self, s: usize, c: usize) -> Option<String> {
        let source = &self.scopes.last().unwrap().sources[s];
        if source.reach == Reach::Missing {
            return None;
        }
        let (path, optional) = self.path(0, s).ok()?;
        let name = &source.columns[c].name;
        if path.is_empty() {
            return Some(self.first(name));
        }
        Some(format!("{path}{}{name}", if optional { "?." } else { "." }))
    }

    /// Columns that follow from a key that is grouped by. SQL lets them stand alone; here they are grouped by too.
    fn dependent(
        &self,
        by: &mut Vec<Expr>,
        items: &[(Option<String>, Expr)],
        orders: &[(&Expr, bool, Option<bool>)],
        s: &Select,
        places: &[Place],
    ) {
        let mut more = vec![];
        let all = items.iter().map(|i| &i.1).chain(orders.iter().map(|o| o.0)).chain(&s.having);
        for e in all {
            self.alone(e, &mut more);
        }
        for e in more {
            let Some((0, (s, c))) = self.place(&e) else { continue };
            let source = &self.scopes.last().unwrap().sources[s];
            // The key can be there as the reference to it.
            let whole = !source.key.is_empty()
                && source.key.iter().all(|k| {
                    places.contains(&(s, *k))
                        || matches!(&source.reach, Reach::Reference(y, f) if places.iter().any(|p| {
                            p.0 == *y && self.scopes.last().unwrap().sources[*y].columns[p.1].name == *f
                        }))
                });
            if whole && !places.contains(&(s, c)) && !by.contains(&e) {
                by.push(e);
            }
        }
    }

    /// The columns of an expression that aren't inside a total or a query.
    fn alone(&self, e: &Expr, out: &mut Vec<Expr>) {
        match e {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => out.push(e.clone()),
            Expr::Nested(e)
            | Expr::UnaryOp { expr: e, .. }
            | Expr::Cast { expr: e, .. }
            | Expr::Extract { expr: e, .. }
            | Expr::IsNull(e)
            | Expr::IsNotNull(e) => self.alone(e, out),
            Expr::BinaryOp { left, right, .. } => {
                self.alone(left, out);
                self.alone(right, out);
            }
            Expr::Function(f) if !value::is_total(f) => {
                for a in value::arguments(f).unwrap_or_default() {
                    self.alone(a, out);
                }
            }
            Expr::Case { operand, conditions, else_result, .. } => {
                let parts = conditions.iter().flat_map(|c| [&c.condition, &c.result]);
                for e in parts.chain(operand.as_deref()).chain(else_result.as_deref()) {
                    self.alone(e, out);
                }
            }
            _ => {}
        }
    }

    /// `HAVING n > 2`, where `n` is a column of the result.
    fn aliased(&self, e: &Expr, items: &[(Option<String>, Expr)]) -> Expr {
        let mut e = e.clone();
        let _ = sqlparser::ast::visit_expressions_mut(&mut e, |x| {
            if let Expr::Identifier(n) = x
                && self.find(None, n).is_ok_and(|f| f.is_none())
                && let Some(i) = items.iter().find(|i| i.0.as_ref().is_some_and(|a| same_name(a, n)))
            {
                *x = Expr::Nested(Box::new(i.1.clone()));
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
        e
    }

    /// A name for a column that SQL leaves without one.
    fn called(&self, e: &Expr) -> String {
        match e {
            Expr::Nested(e) | Expr::Cast { expr: e, .. } => self.called(e),
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => match self.place(e) {
                Some((d, (s, c))) => {
                    let source = &self.scopes[self.scopes.len() - 1 - d].sources[s];
                    source.columns[c].name.clone()
                }
                None => "value".into(),
            },
            Expr::Extract { field, .. } => field.to_string().to_lowercase(),
            Expr::Subquery(q) => match &*q.body {
                SetExpr::Select(s) => match &s.projection[..] {
                    [SelectItem::ExprWithAlias { alias, .. }] => alias.value.clone(),
                    [SelectItem::UnnamedExpr(e @ Expr::Function(_))] => self.called(e),
                    [SelectItem::UnnamedExpr(Expr::Identifier(n))] => n.value.clone(),
                    [SelectItem::UnnamedExpr(Expr::CompoundIdentifier(n))] => n.last().unwrap().value.clone(),
                    _ => "value".into(),
                },
                _ => "value".into(),
            },
            Expr::Function(f) => {
                let n = f.name.to_string().to_ascii_lowercase();
                match n.as_str() {
                    "coalesce" | "ifnull" | "nvl" | "round" => {
                        value::arguments(f).ok().and_then(|a| a.first().map(|e| self.called(e))).unwrap_or(n)
                    }
                    "date" | "strftime" | "date_trunc" => "period".into(),
                    _ => n,
                }
            }
            _ => "value".into(),
        }
    }

    /// A name for the field of a group. It can be that of a field, but not that of a table.
    pub fn field(&self, like: &str, taken: &[String]) -> String {
        let mut taken = taken.to_vec();
        taken.extend(self.schema.tables.iter().map(|t| t.name.clone()));
        taken.extend(self.lets.iter().map(|l| l.0.clone()));
        taken.extend(self.params.iter().map(|p| p.0.clone()));
        unused(&word(like), &taken)
    }
}

/// `union (…)`.
fn joined(word: &str, stages: &[String]) -> String {
    let last = stages.join(" | ");
    format!("{word} {}", if stages.len() > 1 { format!("({last})") } else { last })
}

fn unused(like: &str, taken: &[String]) -> String {
    let more = (2..).map(|i| format!("{like}{i}"));
    std::iter::once(like.to_string()).chain(more).find(|n| !taken.contains(n)).unwrap()
}

/// One column for each part of the key, the first way there is to it.
fn place_of(keys: &Keys) -> Vec<Place> {
    keys.iter().map(|k| k[0]).collect()
}

/// `name: value`, or only the value if its name is the same.
fn short(name: &str, v: &Value) -> String {
    let path = !v.text.is_empty() && v.text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
    if path && v.text.rsplit('.').next() == Some(name) && !v.text.starts_with("this.") {
        return v.text.clone();
    }
    format!("{name}: {}", v.text)
}

fn grouped(w: &Writer, s: &Select) -> bool {
    let by = !matches!(&s.group_by, GroupByExpr::Expressions(g, _) if g.is_empty());
    let total = |p: &SelectItem| match p {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => w.has_total(e),
        _ => false,
    };
    by || s.projection.iter().any(total) || s.having.as_ref().is_some_and(|h| w.has_total(h))
}

type Order<'a> = Vec<(&'a Expr, bool, Option<bool>)>;

fn order(by: Option<&OrderBy>) -> Result<Order<'_>> {
    let Some(by) = by else { return Ok(vec![]) };
    let OrderByKind::Expressions(all) = &by.kind else { return cant(by, "name the columns") };
    let mut out = vec![];
    for o in all {
        let desc = match &o.options.sort {
            None | Some(OrderBySort::Asc) => false,
            Some(OrderBySort::Desc) => true,
            Some(_) => return cant(o, "Rustle sorts up or down"),
        };
        out.push((&o.expr, desc, o.options.nulls_first));
    }
    Ok(out)
}

/// Whether a query reads the table with its own name.
fn recursive(name: &str, q: &Query) -> bool {
    let mut found = false;
    let _ = sqlparser::ast::visit_relations(q, |r| {
        found |= r.to_string().eq_ignore_ascii_case(name);
        std::ops::ControlFlow::<()>::Continue(())
    });
    found
}
