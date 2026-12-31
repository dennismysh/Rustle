//! Tables and joins. A join along a reference needs no join in Rustle: the row has the other one, or the set of them.
use super::*;
use sqlparser::ast::{
    BinaryOperator, JoinConstraint, JoinOperator, Select, SetExpr, SetQuantifier, TableAlias, TableFactor,
    visit_expressions,
};
use std::ops::ControlFlow;

/// Columns that together tell the rows of a query apart. Each can be any of a few that are always equal.
pub(super) type Keys = Vec<Vec<Place>>;

pub(super) struct From {
    pub text: String,
    pub stages: Vec<String>,
    pub keys: Keys,
}

pub(super) const MANY: &str = "a LEFT JOIN to many rows only works for totals so far. In Rustle a row can hold the set of the others, \
                    as in `select { id, items: items | select { line, qty } }`";

struct Join {
    source: usize,
    left: bool,
    on: Vec<Expr>,
}

fn equal(e: &Expr) -> Option<(&Expr, &Expr)> {
    match e {
        Expr::Nested(e) => equal(e),
        Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => Some((left, right)),
        _ => None,
    }
}

impl Writer<'_> {
    /// Finds how to reach every table, and opens a scope with them. What `where` asks for goes into the stages.
    pub fn from(&mut self, s: &Select) -> Result<From> {
        let (mut joins, mut pool) = (vec![], vec![]);
        if let Some(e) = &s.selection {
            split(e, &mut pool);
        }
        let mut sources = vec![];
        for t in &s.from {
            let first = self.source(&t.relation, &sources)?;
            sources.push(first);
            joins.push(Join { source: sources.len() - 1, left: false, on: vec![] });
            for j in &t.joins {
                let next = self.source(&j.relation, &sources)?;
                sources.push(next);
                let source = sources.len() - 1;
                use JoinOperator::*;
                let (left, on) = match &j.join_operator {
                    Join(c) | Inner(c) | CrossJoin(c) | StraightJoin(c) => (false, c),
                    Left(c) | LeftOuter(c) => (true, c),
                    Right(c) | RightOuter(c) if s.from.len() == 1 && t.joins.len() == 1 => {
                        joins[0].source = 1;
                        (true, c)
                    }
                    _ => return cant(j, "write it with INNER and LEFT joins"),
                };
                let on = match on {
                    JoinConstraint::On(e) => {
                        let mut all = vec![];
                        split(e, &mut all);
                        all
                    }
                    JoinConstraint::Using(names) => {
                        let mut all = vec![];
                        for n in names {
                            let Some(id) = n.0.last().and_then(|p| p.as_ident()) else { return cant(j, "odd USING") };
                            let has = |i: &usize| {
                                sources[*i].columns.iter().any(|c| c.known_as.iter().any(|k| same_name(k, id)))
                            };
                            let Some(before) = (0..source).find(has) else { return cant(j, "no such column") };
                            let of = |i: usize| {
                                Box::new(Expr::CompoundIdentifier(vec![Ident::new(&sources[i].alias), id.clone()]))
                            };
                            all.push(Expr::BinaryOp { left: of(before), op: BinaryOperator::Eq, right: of(source) });
                        }
                        all
                    }
                    JoinConstraint::None => vec![],
                    JoinConstraint::Natural => return cant(j, "a NATURAL join doesn't say which columns it compares"),
                };
                let source = if left && joins.len() == 1 && joins[0].source == 1 { 0 } else { source };
                if left {
                    joins.push(self::Join { source, left, on });
                } else {
                    pool.extend(on);
                    joins.push(self::Join { source, left, on: vec![] });
                }
            }
        }
        self.scopes.push(Scope { sources, ..Default::default() });
        let r = self.reach(joins, pool);
        if r.is_err() {
            self.late = self.scopes.pop().unwrap().late;
        }
        r
    }

    /// Reads one item of `FROM`.
    pub fn source(&mut self, t: &TableFactor, before: &[Source]) -> Result<Source> {
        if let TableFactor::Table { sample: Some(_), .. } | TableFactor::Derived { sample: Some(_), .. } = t {
            return cant(t, "Rustle has no TABLESAMPLE; it reads all rows");
        }
        if let TableFactor::Table { version, partitions, with_ordinality, json_path, .. } = t
            && (version.is_some() || !partitions.is_empty() || *with_ordinality || json_path.is_some())
        {
            return cant(t, "Rustle reads a whole table, as it is now");
        }
        let named = |a: &Option<TableAlias>, or: &str| a.as_ref().map_or(or.to_string(), |a| a.name.value.clone());
        let mut s = match t {
            TableFactor::Table { name, alias, args: None, .. } => {
                let Some(id) = name.0.last().and_then(|p| p.as_ident()) else { return cant(name, "odd name") };
                let own = named(alias, &id.value);
                if let Some(s) = self.named.get(&id.value.to_ascii_lowercase()) {
                    let mut s = Source { alias: own, ..s.clone() };
                    rename(&mut s, alias)?;
                    s
                } else {
                    let stored = |t: &&crate::check::Table| {
                        let from = t
                            .from
                            .as_deref()
                            .map(|f| f.rsplit(['/', '.']).find(|p| !crate::store::ENDINGS.contains(p)));
                        same_name(&t.name, id) || from.flatten().is_some_and(|f| same_name(f, id))
                    };
                    // `archive.orders` is the table that is stored there, and not one in `sales`.
                    let place = match &name.0[..] {
                        [.., s, _] => s.as_ident().map(|s| s.value.to_ascii_lowercase()),
                        _ => None,
                    };
                    let of = |t: &&crate::check::Table| {
                        let from = t.from.as_deref().filter(|f| !f.contains('/'))?;
                        let (s, n) = from.rsplit_once('.')?;
                        (!crate::store::ENDINGS.contains(&n)).then(|| s.to_ascii_lowercase())
                    };
                    let mut all = self.schema.tables.iter().filter(stored);
                    let found = match &place {
                        None => all.next(),
                        Some(p) => {
                            let all: Vec<_> = all.collect();
                            let exact = all.iter().find(|t| of(t).as_ref() == Some(p));
                            exact.or_else(|| all.iter().find(|t| of(t).is_none())).copied()
                        }
                    };
                    let Some(t) = found else {
                        return cant(name, "the schema has no such table");
                    };
                    let columns = t.fields.iter().map(|(n, ty)| {
                        let mut known_as = vec![t.column(n).to_string(), n.clone()];
                        if matches!(ty, Ty::Option(t) if matches!(**t, Ty::Id(_) | Ty::Loose(_)))
                            || matches!(ty, Ty::Id(_) | Ty::Loose(_))
                        {
                            known_as.push(format!("{n}_id"));
                        }
                        Column { name: n.clone(), known_as, ty: ty.clone() }
                    });
                    Source {
                        alias: own,
                        table: Some(t.name.clone()),
                        text: self.all(&t.name, !self.scopes.is_empty()),
                        columns: columns.collect(),
                        key: t.key.iter().map(|k| t.fields.iter().position(|f| f.0 == *k).unwrap()).collect(),
                        reach: Reach::Pending,
                    }
                }
            }
            TableFactor::Derived { lateral: false, subquery, alias, .. } => {
                let own = named(alias, "part");
                let mut s = self.part(&own, subquery)?;
                rename(&mut s, alias)?;
                s
            }
            TableFactor::NestedJoin { table_with_joins, alias: None } if table_with_joins.joins.is_empty() => {
                self.source(&table_with_joins.relation, before)?
            }
            t => return cant(t, "only tables and queries can stand in FROM"),
        };
        if before.iter().any(|b| b.alias.eq_ignore_ascii_case(&s.alias)) {
            return cant(t, "give each table its own name");
        }
        s.reach = Reach::Pending;
        Ok(s)
    }

    /// A query in brackets, as a source of rows.
    pub fn part(&mut self, alias: &str, q: &Query) -> Result<Source> {
        // It can't see the tables around it.
        let around = std::mem::take(&mut self.scopes);
        self.inner += 1;
        let out = self.query(q, true, None);
        self.inner -= 1;
        self.scopes = around;
        let out = out?;
        if out.single {
            return cant(q, "a query that gives one row of totals can't be joined; put it in SELECT, in brackets");
        }
        let mut out = out;
        if matches!(
            &*q.body,
            SetExpr::SetOperation { set_quantifier: SetQuantifier::None | SetQuantifier::Distinct, .. }
        ) || matches!(&*q.body, SetExpr::Select(s) if s.distinct.is_some())
        {
            // What is left of two sets has no key of a table.
            out.stages.push("distinct".into());
        } else {
            out.unlist();
        }
        let text = format!("({})", out.line());
        let mut known = out.known_as.into_iter();
        let columns = out.columns.into_iter().map(|(n, ty)| {
            let sql = known.next().unwrap_or_else(|| n.clone());
            Column { known_as: vec![sql, n.clone()], name: n, ty }
        });
        Ok(Source {
            alias: alias.into(),
            table: None,
            text,
            columns: columns.collect(),
            key: out.key,
            reach: Reach::Pending,
        })
    }

    /// The tables of the current query that an expression needs, or none if a query inside makes that hard to say.
    pub fn needs(&self, e: &Expr) -> Option<Vec<usize>> {
        let mut all = vec![];
        let flow = visit_expressions(e, |e| {
            let found = match e {
                Expr::Identifier(n) => self.find(None, n),
                Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
                    self.find(Some(&ids[ids.len() - 2]), &ids[ids.len() - 1])
                }
                Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => return ControlFlow::Break(()),
                _ => return ControlFlow::Continue(()),
            };
            if let Ok(Some((0, s, _))) = found {
                all.push(s);
            }
            ControlFlow::Continue(())
        });
        all.sort();
        all.dedup();
        flow.is_continue().then_some(all)
    }

    /// Where a plain column is: how many queries further out, and its place there.
    pub fn place(&self, e: &Expr) -> Option<(usize, Place)> {
        let found = match e {
            Expr::Nested(e) => return self.place(e),
            Expr::Identifier(n) => self.find(None, n),
            Expr::CompoundIdentifier(ids) if ids.len() >= 2 => {
                self.find(Some(&ids[ids.len() - 2]), &ids[ids.len() - 1])
            }
            _ => return None,
        };
        found.ok().flatten().map(|(d, s, c)| (d, (s, c)))
    }

    /// The reference from one table to another that this condition follows: the column with the reference, and the key
    /// it is compared with.
    pub fn link(&self, e: &Expr) -> Option<((usize, Place), (usize, Place))> {
        let (a, b) = equal(e)?;
        let (a, b) = (self.place(a)?, self.place(b)?);
        let is = |from: (usize, Place), to: (usize, Place)| {
            let at = |(d, (s, c)): (usize, Place)| {
                let s = &self.scopes[self.scopes.len() - 1 - d].sources[s];
                (s, &s.columns[c], c)
            };
            let ((_, col, _), (target, _, key)) = (at(from), at(to));
            let ty = if let Ty::Option(t) = &col.ty { t } else { &col.ty };
            from != to
                && target.key == [key]
                && matches!(ty, Ty::Id(t) | Ty::Loose(t) if Some(t) == target.table.as_ref())
        };
        // Two keys that refer to each other's table go either way, and the first is as good.
        if is(a, b) && a.1.0 != b.1.0 || is(a, b) && a.0 != b.0 {
            Some((a, b))
        } else if is(b, a) && (a.1.0 != b.1.0 || a.0 != b.0) {
            Some((b, a))
        } else {
            None
        }
    }

    /// The field of a table with the rows of another that refer to it.
    fn many(&self, one: &str, of: &str, via: &str) -> Option<String> {
        let t = self.schema.table(one)?;
        t.many.iter().find(|m| m.1 == of && m.2 == via).map(|m| m.0.clone())
    }

    fn reach(&mut self, mut joins: Vec<Join>, mut pool: Vec<Expr>) -> Result<From> {
        // A LEFT JOIN whose missing rows are dropped later is an INNER JOIN.
        for j in &mut joins {
            if j.left && pool.iter().any(|e| self.rejects_missing(e, j.source)) {
                j.left = false;
                pool.append(&mut j.on);
            }
        }
        let inner = joins.iter().all(|j| !j.left);
        let base = if inner { self.best_base(&joins, &pool) } else { 0 };
        let base = joins.remove(base).source;
        // `orders` can't be the name of one of them too.
        let s = &self.scope().sources[base];
        let like = if s.table.as_ref() == Some(&s.alias) { s.alias[..1].to_string() } else { s.alias.clone() };
        self.scope().name = self.fresh(&like);

        let mut stages = vec![];
        let mut text = self.scope().sources[base].text.clone();
        // Rows that refer to one further out: that one has them.
        let parent = pool.iter().position(|e| {
            let Some(((0, (s, _)), (d, _))) = self.link(e) else { return false };
            s == base && d > 0 && self.outer_many(e).is_some()
        });
        if let Some(i) = parent {
            text = self.outer_many(&pool.remove(i)).unwrap();
        }
        self.scope().sources[base].reach = Reach::Row;
        let mut keys: Keys = self.scope().sources[base].key.iter().map(|k| vec![(base, *k)]).collect();
        self.filter(&mut pool, &mut stages, false)?;

        while !joins.is_empty() {
            // Along a reference if there is one, and otherwise the next table, compared row by row.
            let linked = joins.iter().position(|j| {
                let on = if j.left { &j.on } else { &pool };
                on.iter().any(|e| self.follows(e, j.source).is_some())
            });
            let next =
                if joins[0].left { 0 } else { linked.filter(|i| !joins[..=*i].iter().any(|j| j.left)).unwrap_or(0) };
            let mut j = joins.remove(next);
            let x = j.source;
            let on = if j.left { &mut j.on } else { &mut pool };
            let found = on.iter().enumerate().find_map(|(i, e)| Some((i, self.follows(e, x)?)));
            match found {
                Some((i, Follow::One(y, column))) => {
                    on.remove(i);
                    let key = self.scope().sources[x].key[0];
                    for k in &mut keys {
                        if k.contains(&(y, column)) {
                            k.push((x, key));
                        }
                    }
                    let field = self.scope().sources[y].columns[column].name.clone();
                    self.scope().sources[x].reach = Reach::Reference(y, field);
                    if j.left {
                        if let Some(e) = j.on.first() {
                            return cant(e, "a LEFT JOIN to one row can only compare its key");
                        }
                    } else {
                        let (path, optional) = self.path(0, x)?;
                        if optional {
                            let alias = self.alias(x);
                            let head = path.split(['.', '?']).next().unwrap();
                            let path = format!("{}{}", self.first(head), &path[head.len()..]);
                            // `loose people?` has two ways to be missing.
                            let ty = &self.scope().sources[y].columns[column].ty;
                            if matches!(ty, Ty::Option(t) if matches!(**t, Ty::Loose(_))) {
                                let link = self.fresh("link");
                                stages.push(format!("flatten {path} as {link}"));
                                stages.push(format!("flatten {link} as {alias}"));
                            } else {
                                stages.push(format!("flatten {path} as {alias}"));
                            }
                            self.scope().sources[x].reach = Reach::Field(alias);
                        }
                    }
                }
                Some((i, Follow::Many(y, column, field))) => {
                    on.remove(i);
                    if j.left {
                        self.found_late(x);
                        self.scope().sources[x].reach =
                            Reach::Late(Late { many: Some((y, field)), on: j.on, parent: self.late(y).then_some(y) });
                    } else {
                        let set = self.member(0, y, &field)?;
                        let alias = self.alias(x);
                        stages.push(format!("flatten {set} as {alias}"));
                        let s = &mut self.scope().sources;
                        s[x].reach = Reach::Field(alias);
                        let one = (y, s[y].key[0]);
                        keys.retain(|k| !k.contains(&one));
                        let own = s[x].key.clone();
                        keys.extend(own.iter().map(|k| if *k == column { vec![(x, *k), one] } else { vec![(x, *k)] }));
                    }
                }
                // It hangs on a table that isn't there.
                None if j.left && j.on.iter().any(|e| self.on_missing(e, x)) => {
                    self.scope().sources[x].reach = Reach::Missing;
                }
                None if j.left => {
                    self.found_late(x);
                    let parent = j.on.iter().filter_map(|e| self.needs(e)).flatten().find(|s| *s != x && self.late(*s));
                    if let Some(e) = j.on.iter().find(|e| self.needs(e).is_none()) {
                        return cant(e, "a query inside a LEFT JOIN condition");
                    }
                    self.scope().sources[x].reach = Reach::Late(Late { many: None, on: j.on, parent });
                }
                None => {
                    let (mut mine, mut rest) = (vec![], vec![]);
                    let there =
                        |w: &Self, s: usize| s == x || w.scopes.last().unwrap().sources[s].reach != Reach::Pending;
                    for e in pool {
                        let ok = self.needs(&e).is_some_and(|n| n.contains(&x) && n.iter().all(|s| there(self, *s)));
                        if ok { mine.push(e) } else { rest.push(e) }
                    }
                    pool = rest;
                    let set = self.matching(x, &mine)?;
                    let alias = self.alias(x);
                    stages.push(format!("flatten {set} as {alias}"));
                    self.scope().sources[x].reach = Reach::Field(alias);
                    let own = self.scope().sources[x].key.clone();
                    keys.extend(own.iter().map(|k| vec![(x, *k)]));
                }
            }
            self.filter(&mut pool, &mut stages, false)?;
        }
        self.filter(&mut pool, &mut stages, true)?;
        Ok(From { text: format!("{text}{NAME}"), stages, keys })
    }

    fn found_late(&mut self, s: usize) {
        let scope = self.scope();
        let s = &scope.sources[s];
        if let (None, Some(k)) = (&scope.late, s.key.first()) {
            scope.late = Some((s.alias.clone(), s.columns[*k].known_as[0].clone()));
        }
    }

    /// Whether a condition compares a table with one that has no row, which is never true.
    fn on_missing(&self, e: &Expr, x: usize) -> bool {
        let gone = |s: &usize| *s != x && self.scopes.last().unwrap().sources[*s].reach == Reach::Missing;
        equal(e).is_some_and(|(a, b)| self.place(a).is_some() && self.place(b).is_some())
            && self.needs(e).is_some_and(|n| n.iter().any(gone))
    }

    /// The table that leads to all others by references, or else the first.
    fn best_base(&self, joins: &[Join], pool: &[Expr]) -> usize {
        let links: Vec<_> = pool.iter().filter_map(|e| self.link(e)).filter(|(a, b)| a.0 == 0 && b.0 == 0).collect();
        let all = |b: &usize| {
            let mut got = vec![joins[*b].source];
            while let Some(l) = links.iter().find(|(a, b)| got.contains(&a.1.0) && !got.contains(&b.1.0)) {
                got.push(l.1.1.0);
            }
            got.len() == joins.len()
        };
        (0..joins.len()).find(all).unwrap_or(0)
    }

    /// Whether this condition is false for sure when the table has no row.
    fn rejects_missing(&self, e: &Expr, source: usize) -> bool {
        let mine = |e: &Expr| self.place(e).is_some_and(|(d, (s, _))| d == 0 && s == source);
        match e {
            Expr::Nested(e) => self.rejects_missing(e, source),
            Expr::BinaryOp { left, op, right } => {
                use BinaryOperator::*;
                matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq) && (mine(left) || mine(right))
            }
            Expr::IsNotNull(e)
            | Expr::InList { expr: e, .. }
            | Expr::Between { expr: e, .. }
            | Expr::Like { expr: e, .. }
            | Expr::ILike { expr: e, .. } => mine(e),
            _ => false,
        }
    }

    /// Adds the conditions that can be checked by now, or all that are left.
    fn filter(&mut self, pool: &mut Vec<Expr>, stages: &mut Vec<String>, last: bool) -> Result<()> {
        let ready = |w: &Self, e: &Expr| {
            let there = |s: &usize| w.scopes.last().unwrap().sources[*s].reach != Reach::Pending;
            last || w.needs(e).is_some_and(|n| n.iter().all(there))
        };
        let (now, later): (Vec<_>, Vec<_>) = pool.drain(..).partition(|e| ready(self, e));
        *pool = later;
        let mut tests = vec![];
        // Whether a table has no row comes first, because it says what the others mean.
        let absent = |w: &Self, e: &Expr| matches!(e, Expr::IsNull(c) if w.place(c).is_some_and(|(d, (s, _))| d == 0 && w.late(s)));
        let (first, now): (Vec<_>, Vec<_>) = now.into_iter().partition(|e| absent(self, e));
        for e in first.into_iter().chain(now) {
            // `WHERE x.id IS NULL` after a LEFT JOIN keeps the rows without any.
            if let Expr::IsNull(c) = &e
                && let Some((0, (s, c))) = self.place(c)
                && self.late(s)
            {
                if matches!(self.scope().sources[s].columns[c].ty, Ty::Option(_)) {
                    return cant(&e, "test the key of the joined table");
                }
                let set = self.late_rows(s)?;
                tests.push(Value::new(format!("{set} | empty"), Ty::Bool, tight::LOOSE));
                self.scope().sources[s].reach = Reach::Missing;
                self.scope().late = None;
                continue;
            }
            tests.push(self.holds(&e, true)?);
        }
        let all = value::and(tests);
        if all.text != "true" {
            stages.push(format!("where {}", all.at(tight::OR)));
        }
        Ok(())
    }

    pub fn late(&self, s: usize) -> bool {
        matches!(self.scopes.last().unwrap().sources[s].reach, Reach::Late(_))
    }

    /// A name for the row of a joined table, among the fields of the row.
    fn alias(&mut self, s: usize) -> String {
        let like = self.scope().sources[s].alias.clone();
        self.fresh(&like)
    }

    /// All rows of a table that fit the row there is.
    fn matching(&mut self, x: usize, on: &[Expr]) -> Result<String> {
        let mut sources = self.scope().sources.clone();
        for (i, s) in sources.iter_mut().enumerate() {
            s.reach = if i == x { Reach::Row } else { Reach::Outside };
        }
        let own = &sources[x];
        let like = if own.table.as_ref() == Some(&own.alias) { &own.alias[..1] } else { &own.alias[..] };
        let name = self.fresh(like);
        let text = match &sources[x].table {
            Some(t) if *t == sources[x].text => self.all(t, true),
            _ => sources[x].text.clone(),
        };
        self.scopes.push(Scope { sources, name, ..Default::default() });
        let test = on.iter().map(|e| self.holds(e, true)).collect::<Result<_>>().map(value::and);
        let s = self.scopes.pop().unwrap();
        self.taken.retain(|n| *n != s.name);
        let test = test?;
        if test.text == "true" {
            return Ok(text);
        }
        let name = if s.named { format!(" as {}", s.name) } else { String::new() };
        Ok(format!("({text}{name} | where {})", test.at(tight::OR)))
    }

    /// The rows of a late join, for the row there is.
    pub fn late_rows(&mut self, s: usize) -> Result<String> {
        let Reach::Late(l) = self.scope().sources[s].reach.clone() else { unreachable!("asked for a late join") };
        let Some((y, field)) = &l.many else { return self.matching(s, &l.on) };
        let set = self.member(0, *y, field)?;
        if l.on.is_empty() {
            return Ok(set);
        }
        let all = std::mem::replace(&mut self.scope().sources[s].text, set);
        let r = self.matching(s, &l.on);
        self.scope().sources[s].text = all;
        r
    }

    /// How this condition leads to a table from one that is there.
    fn follows(&self, e: &Expr, x: usize) -> Option<Follow> {
        let ((0, from), (0, to)) = self.link(e)? else { return None };
        let s = &self.scopes.last().unwrap().sources;
        let there = |i: usize| i != x && !matches!(s[i].reach, Reach::Pending | Reach::Missing | Reach::Outside);
        if to.0 == x && there(from.0) {
            return Some(Follow::One(from.0, from.1));
        }
        if from.0 == x && there(to.0) && !self.path(0, to.0).is_ok_and(|p| p.1) {
            let field = self.many(s[to.0].table.as_ref()?, s[x].table.as_ref()?, &s[x].columns[from.1].name)?;
            return Some(Follow::Many(to.0, from.1, field));
        }
        None
    }

    /// The rows a row further out has, by this condition, as a text for where the current query stands.
    fn outer_many(&mut self, e: &Expr) -> Option<String> {
        let ((0, from), (d, to)) = self.link(e)? else { return None };
        if d == 0 {
            return None;
        }
        let of = self.scope().sources[from.0].clone();
        let one = self.scopes[self.scopes.len() - 1 - d].sources[to.0].clone();
        let field = self.many(one.table.as_ref()?, of.table.as_ref()?, &of.columns[from.1].name)?;
        let own = self.scopes.pop().unwrap();
        let grouped = self.scopes[self.scopes.len() - d].groups.is_some();
        let there = !grouped && self.path(d - 1, to.0).is_ok_and(|p| !p.1);
        let text = if there { self.member(d - 1, to.0, &field).ok() } else { None };
        self.scopes.push(own);
        text
    }

    /// The row of a table, as a path from the current row, and whether it can be missing.
    pub fn path(&self, depth: usize, s: usize) -> Result<(String, bool)> {
        let scope = &self.scopes[self.scopes.len() - 1 - depth];
        match &scope.sources[s].reach {
            Reach::Row => Ok((String::new(), false)),
            Reach::Field(n) => Ok((n.clone(), false)),
            Reach::Reference(y, f) => {
                let (path, optional) = self.path(depth, *y)?;
                let ty = &scope.sources[*y].columns.iter().find(|c| c.name == *f).unwrap().ty;
                let link = if path.is_empty() {
                    ""
                } else if optional {
                    "?."
                } else {
                    "."
                };
                Ok((format!("{path}{link}{f}"), optional || matches!(ty, Ty::Option(_) | Ty::Loose(_))))
            }
            Reach::Late(_) => cant(&scope.sources[s].alias, MANY),
            Reach::Pending => cant(&scope.sources[s].alias, "it is used before it is joined"),
            Reach::Missing | Reach::Outside => cant(&scope.sources[s].alias, "it has no row here"),
        }
    }

    /// A field of the row of a table.
    pub fn member(&mut self, depth: usize, s: usize, field: &str) -> Result<String> {
        let (path, optional) = self.path(depth, s)?;
        let link = if path.is_empty() {
            ""
        } else if optional {
            "?."
        } else {
            "."
        };
        let text = format!("{path}{link}{field}");
        if depth == 0 {
            let head = text.split(['.', '?']).next().unwrap();
            return Ok(format!("{}{}", self.first(head), &text[head.len()..]));
        }
        let n = self.scopes.len() - 1 - depth;
        self.scopes[n].named = true;
        Ok(format!("{}.{text}", self.scopes[n].name))
    }

    /// Looks a column up, from the innermost query outwards.
    pub fn find(&self, table: Option<&Ident>, name: &Ident) -> Result<Option<(usize, usize, usize)>> {
        for (depth, scope) in self.scopes.iter().rev().enumerate() {
            if scope.hidden {
                continue;
            }
            let mut found = vec![];
            for (s, x) in scope.sources.iter().enumerate() {
                if x.reach == Reach::Outside || table.is_some_and(|t| !same_name(&x.alias, t)) {
                    continue;
                }
                // What SQL calls a column comes before what it could also be called.
                let by =
                    |i: usize| x.columns.iter().position(|c| c.known_as.get(i).is_some_and(|k| same_name(k, name)));
                if let Some(c) = (0..3).find_map(by) {
                    found.push((depth, s, c));
                }
            }
            match found[..] {
                [] => {}
                [one] => return Ok(Some(one)),
                _ => return cant(name, "it could be a column of several tables"),
            }
        }
        Ok(None)
    }
}

enum Follow {
    /// A reference of this table, in this column.
    One(usize, usize),
    /// The rows that refer to this table by that column of theirs, which it has as this field.
    Many(usize, usize, String),
}

/// `(…) AS t (a, b)`.
fn rename(s: &mut Source, alias: &Option<TableAlias>) -> Result<()> {
    let Some(a) = alias.as_ref().filter(|a| !a.columns.is_empty()) else { return Ok(()) };
    if a.columns.len() != s.columns.len() {
        return cant(a, "it names more or fewer columns than there are");
    }
    for (c, n) in s.columns.iter_mut().zip(&a.columns) {
        c.known_as = vec![n.name.value.clone()];
    }
    Ok(())
}
