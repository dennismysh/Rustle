use super::ast::*;
use super::lexer::{Kind, Token};
use super::literal::{parse_date, parse_decimal, parse_instant};
use crate::error::{Error, Pos, Result};
use std::cell::RefCell;

/// Words that start a stage.
pub(crate) const STAGES: [&str; 26] = [
    "where",
    "with",
    "select",
    "group",
    "flatten",
    "union",
    "minus",
    "intersect",
    "sort",
    "take",
    "skip",
    "first",
    "distinct",
    "expand",
    "scan",
    "lag",
    "number",
    "rank",
    "count",
    "empty",
    "sum",
    "min",
    "max",
    "avg",
    "any",
    "all",
];

struct Parser {
    toks: Vec<Token>,
    at: usize,
    /// For a program that breaks off: what could stand at its end.
    open: Option<RefCell<Wanted>>,
    /// How many parts are being read inside each other.
    deep: usize,
}

/// What fits where a program breaks off, as far as grammar can tell. Everything else is up to the types there.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Wanted {
    pub words: Vec<String>,
    pub names: Names,
}

#[derive(Debug, Default, PartialEq)]
pub(crate) enum Names {
    #[default]
    None,
    Types,
    /// Types of a table's fields.
    Columns,
    Tables,
    /// A field of this table that refers to that one.
    Via(String, String),
    /// Whatever a test can be given.
    Given,
}

/// More levels than anyone writes, and far fewer than would overflow the stack.
const DEEPEST: usize = 1_000;
/// Brackets around brackets leave nothing behind, so there can be more of them.
const BRACKETS: usize = 10;

pub fn program(toks: Vec<Token>) -> Result<Program> {
    Parser { toks, at: 0, open: None, deep: 0 }.program()
}

/// Parses the start of a program, which can break off anywhere. If it ends in a name without letters, that stands for
/// what is still to be written. Whatever is open there counts as closed. Says whether it makes sense up to there.
pub(crate) fn beginning(mut toks: Vec<Token>) -> (Program, Wanted, bool) {
    // Closing brackets that the layout added.
    if let Some(i) = toks.iter().rposition(|t| t.kind == Kind::Ident && t.text.is_empty()) {
        toks.truncate(i + 1);
        toks.push(Token { kind: Kind::End, text: String::new(), pos: toks[i].pos, tab: false });
    }
    let mut d = Program::default();
    let mut p = Parser { toks, at: 0, open: Some(Default::default()), deep: 0 };
    // What comes before a mistake is still good.
    let well = p.items(&mut d).is_ok();
    (d, p.open.unwrap().into_inner(), well)
}

impl Parser {
    /// Whether the program breaks off here, so that whatever is needed can be taken as given.
    fn over(&self) -> bool {
        self.open.is_some() && self.tok().kind == Kind::End
    }
    /// Whether this is the place for what is still to be written.
    fn hole(&self) -> bool {
        self.open.is_some() && self.tok().kind == Kind::Ident && self.tok().text.is_empty()
    }
    fn want(&self, names: impl FnOnce() -> Names) {
        if self.hole() {
            self.open.as_ref().unwrap().borrow_mut().names = names();
        }
    }
    fn tok(&self) -> &Token {
        &self.toks[self.at]
    }
    fn peek(&self, n: usize) -> &Token {
        &self.toks[(self.at + n).min(self.toks.len() - 1)]
    }
    fn pos(&self) -> Pos {
        self.tok().pos
    }
    fn next(&mut self) -> Token {
        let t = self.tok().clone();
        self.at = (self.at + 1).min(self.toks.len() - 1);
        t
    }
    fn at(&self, s: &str) -> bool {
        if self.hole() && s.starts_with(|c: char| c.is_ascii_alphabetic()) {
            self.open.as_ref().unwrap().borrow_mut().words.push(s.into());
        }
        self.tok().is(s)
    }
    fn eat(&mut self, s: &str) -> bool {
        if self.over() {
            return matches!(s, "}" | ")" | "]");
        }
        let yes = self.at(s);
        if yes {
            self.next();
        }
        yes
    }
    /// Whether the name just read is called. A bracket on the next line starts something new, such as the query after
    /// a definition that ends in a name.
    fn calls(&self) -> bool {
        self.at("(") && self.at > 0 && self.toks[self.at - 1].pos.line == self.pos().line
    }
    fn found(&self) -> String {
        match self.tok().kind {
            Kind::End => "the end of the program".into(),
            Kind::Dedent => "a new line".into(),
            _ => format!("`{}`", self.tok().text),
        }
    }
    fn fail<T>(&self, m: impl Into<String>) -> Result<T> {
        Err(Error::Parse(self.pos(), m.into()))
    }
    fn need(&mut self, s: &str) -> Result<()> {
        if self.eat(s) || self.over() { Ok(()) } else { self.fail(format!("expected `{s}`, found {}", self.found())) }
    }
    fn ident(&mut self) -> Result<String> {
        if self.over() {
            return Ok("?".into());
        }
        if self.tok().kind != Kind::Ident {
            return self.fail(format!("expected a name, found {}", self.found()));
        }
        Ok(self.next().text)
    }

    fn program(mut self) -> Result<Program> {
        let mut d = Program::default();
        self.items(&mut d)?;
        Ok(d)
    }

    fn items(&mut self, d: &mut Program) -> Result<()> {
        while self.tok().kind != Kind::End {
            if self.hole() {
                // It could only go on with what comes before it.
                if self.at > 0 && self.toks[self.at - 1].pos.line == self.pos().line {
                    break;
                }
                *self.open.as_ref().unwrap().borrow_mut() = Wanted::default();
            }
            let pos = self.pos();
            let word = self.peek(1).kind == Kind::Ident;
            let special = |n: &str, pos| match STAGES.contains(&n) || ["this", "rows", "db"].contains(&n) {
                true => Err(Error::Parse(pos, format!("`{n}` already means something; pick another name"))),
                false => Ok(()),
            };
            let taken = |n: &str, d: &Program| {
                let used = d.enums.iter().any(|x| x.0 == n)
                    || d.types.iter().any(|x| x.0 == n)
                    || d.tables.iter().any(|x| x.name == n)
                    || d.params.iter().any(|x| x.name == n)
                    || d.functions.iter().any(|x| x.name == n)
                    || d.lets.iter().any(|x| x.0 == n)
                    || d.metrics.iter().any(|x| x.name == n)
                    || d.asking.iter().any(|x| x.name == n);
                if used { Err(Error::Parse(pos, format!("`{n}` is defined twice"))) } else { Ok(()) }
            };
            if self.at("enum") && word {
                self.next();
                let n = self.ident()?;
                taken(&n, d)?;
                self.need("{")?;
                let mut cases = vec![self.ident()?];
                while self.eat(",") && !self.at("}") {
                    let pos = self.pos();
                    let c = self.ident()?;
                    if cases.contains(&c) {
                        return Err(Error::Parse(pos, format!("`{n}` has the case `{c}` twice")));
                    }
                    cases.push(c);
                }
                self.need("}")?;
                d.enums.push((n, cases));
            } else if self.at("type") && word && self.peek(2).is("=") {
                self.next();
                let n = self.ident()?;
                taken(&n, d)?;
                self.need("=")?;
                self.want(|| Names::Types);
                let pos = self.pos();
                d.types.push((n, self.ident()?, pos));
            } else if self.at("table") && word {
                let t = self.table()?;
                taken(&t.name, d)?;
                d.tables.push(t);
            } else if self.at("param") && word {
                self.next();
                let name = self.ident()?;
                taken(&name, d)?;
                self.need(":")?;
                let ty = self.ty()?;
                let default = if self.eat("=") { Some(self.pipe()?) } else { None };
                d.params.push(Param { name, ty, default });
            } else if self.at("fn") && word {
                self.next();
                let name = self.ident()?;
                taken(&name, d)?;
                self.need("(")?;
                let mut params: Vec<(String, TypeExpr)> = vec![];
                while !self.eat(")") {
                    let pos = self.pos();
                    let p = self.ident()?;
                    if params.iter().any(|x| x.0 == p) {
                        return Err(Error::Parse(pos, format!("`{name}` has two parameters called `{p}`")));
                    }
                    self.need(":")?;
                    params.push((p, self.ty()?));
                    if !self.at(")") {
                        self.need(",")?;
                    }
                }
                self.need("=")?;
                let body = self.pipe()?;
                d.functions.push(Function { name, params, body });
            } else if self.at("let") && word {
                self.next();
                let n = self.ident()?;
                taken(&n, d)?;
                self.need("=")?;
                let e = self.pipe()?;
                d.lets.push((n, e));
            } else if self.at("metric") && word && (self.peek(2).is("=") || self.peek(2).kind == Kind::Str) {
                self.next();
                let pos = self.pos();
                let name = self.ident()?;
                taken(&name, d)?;
                special(&name, pos)?;
                let text = self.tok().kind == Kind::Str;
                let about = text.then(|| self.next().text.trim_matches('"').to_string());
                self.need("=")?;
                d.metrics.push(Metric { pos, name, about, body: self.pipe()? });
            } else if self.at("ask") && word && self.peek(2).kind == Kind::Str {
                self.next();
                let pos = self.pos();
                let table = self.ident()?;
                if d.asks.iter().any(|a| a.table == table) {
                    let m = format!("`{table}` already has a question; ask for all its fields in one");
                    return Err(Error::Parse(pos, m));
                }
                let question = self.next().text.trim_matches('"').to_string();
                self.need("=")?;
                d.asks.push(Ask { pos, table, question, rows: self.pipe()? });
            } else if self.at("asking") && word && self.peek(2).is("{") {
                self.next();
                let pos = self.pos();
                let name = self.ident()?;
                taken(&name, d)?;
                special(&name, pos)?;
                if let Some(a) = &d.asking {
                    let m = format!("`asking {}` already says who is asking; add the fields there", a.name);
                    return Err(Error::Parse(pos, m));
                }
                self.need("{")?;
                let mut fields: Vec<(String, TypeExpr)> = vec![];
                while !self.eat("}") {
                    let here = self.pos();
                    let n = self.ident()?;
                    if fields.iter().any(|f| f.0 == n) {
                        return Err(Error::Parse(here, format!("field `{n}` appears twice")));
                    }
                    self.need(":")?;
                    fields.push((n, self.ty()?));
                    self.eat(",");
                }
                d.asking = Some(Asking { pos, name, fields });
            } else if self.peek(1).is("visible") && self.peek(2).is("where") && self.tok().kind == Kind::Ident {
                let table = self.ident()?;
                if d.rules.iter().any(|r| r.table == table) {
                    let m = format!("`{table}` already has a rule; join the two with `&&`");
                    return Err(Error::Parse(pos, m));
                }
                self.next();
                self.next();
                let after = [d.functions.len(), d.lets.len(), d.metrics.len()];
                d.rules.push(Rule { pos, table, test: self.or()?, after });
            } else if self.at("given") && word && (self.peek(2).is("=") || self.peek(2).is(".")) {
                self.given(&mut d.given)?;
            } else if self.at("test") && self.peek(1).kind == Kind::Str {
                d.tests.push(self.test()?);
            } else if d.main.is_none() {
                d.main = Some(self.pipe()?);
            } else {
                return self.fail(format!("unexpected {} after the query", self.found()));
            }
        }
        Ok(())
    }

    fn given(&mut self, all: &mut Vec<Given>) -> Result<()> {
        self.next();
        let pos = self.pos();
        self.want(|| Names::Given);
        let mut name = self.ident()?;
        if self.eat(".") {
            name = format!("{name}.{}", self.ident()?);
        }
        if all.iter().any(|g| g.name == name) {
            return Err(Error::Parse(pos, format!("`{name}` is given twice")));
        }
        self.need("=")?;
        all.push(Given { pos, name, value: self.value()? });
        Ok(())
    }

    fn test(&mut self) -> Result<Test> {
        let pos = self.next().pos;
        let name = self.next().text.trim_matches('"').to_string();
        self.need("{")?;
        let (mut given, mut expect) = (vec![], None);
        while !self.eat("}") {
            if self.at("given") {
                self.given(&mut given)?;
            } else if self.at("expect") && expect.is_none() {
                self.next();
                expect = Some(self.value()?);
            } else {
                let m = "a test holds `given NAME = …` for each table and parameter, and one `expect …`";
                return self.fail(format!("{m}, found {}", self.found()));
            }
            self.eat(",");
        }
        let nothing = Value { pos, kind: ValueKind::None };
        let Some(expect) = expect.or(self.over().then_some(nothing)) else {
            let m = format!("the test \"{name}\" expects nothing; add `expect` and the answer, such as `expect []`");
            return Err(Error::Parse(pos, m));
        };
        Ok(Test { pos, name, given, expect })
    }

    /// A value in a test, which is written out.
    fn value(&mut self) -> Result<Value> {
        self.inside(Self::written)
    }

    fn written(&mut self) -> Result<Value> {
        let pos = self.pos();
        if self.over() {
            return Ok(Value { pos, kind: ValueKind::None });
        }
        if self.eat("[") {
            let mut all = vec![];
            while !self.eat("]") {
                all.push(self.value()?);
                if !self.at("]") {
                    self.need(",")?;
                }
            }
            return Ok(Value { pos, kind: ValueKind::List(all) });
        }
        if self.eat("{") {
            let mut all: Vec<(Pos, String, Value)> = vec![];
            while !self.eat("}") {
                let at = self.pos();
                // JSON can have names that no field has.
                let n = match self.tok().kind {
                    Kind::Str => self.next().text.trim_matches('"').to_string(),
                    _ => self.ident()?,
                };
                if all.iter().any(|f| f.1 == n) {
                    return Err(Error::Parse(at, format!("field `{n}` appears twice")));
                }
                self.need(":")?;
                all.push((at, n, self.value()?));
                if !self.at("}") {
                    self.need(",")?;
                }
            }
            return Ok(Value { pos, kind: ValueKind::Record(all) });
        }
        let minus = self.eat("-");
        let plain = matches!(self.tok().kind, Kind::Num | Kind::Str | Kind::Date | Kind::Instant);
        if minus && self.tok().kind != Kind::Num || !minus && !plain && self.tok().kind != Kind::Ident {
            return self.fail(format!("expected a value, found {}", self.found()));
        }
        let kind = if plain {
            match self.atom()?.kind {
                ExprKind::Lit(Lit::Int(n)) if minus => ValueKind::Lit(Lit::Int(-n)),
                ExprKind::Lit(Lit::Decimal(n, s)) if minus => ValueKind::Lit(Lit::Decimal(-n, s)),
                ExprKind::Lit(l) => ValueKind::Lit(l),
                _ => unreachable!("a single token is a literal"),
            }
        } else {
            match self.next().text.as_str() {
                "none" => ValueKind::None,
                w @ ("true" | "false") => ValueKind::Lit(Lit::Bool(w == "true")),
                w => ValueKind::Word(w.into()),
            }
        };
        Ok(Value { pos, kind })
    }

    fn table(&mut self) -> Result<Table> {
        let pos = self.pos();
        self.next();
        let mut t =
            Table { pos, name: self.ident()?, fields: vec![], key: vec![], many: vec![], from: None, columns: vec![] };
        self.need("{")?;
        while !self.eat("}") {
            let here = self.pos();
            let field = self.peek(1).is(":");
            if (self.at("unique") || self.at("check")) && !field {
                return Err(Error::Unsupported("`unique` and `check`, which arrive with writes".into()));
            }
            if self.at("key") && self.peek(1).is("(") {
                self.next();
                self.next();
                loop {
                    let pos = self.pos();
                    let n = self.ident()?;
                    if t.key.contains(&n) {
                        return Err(Error::Parse(pos, format!("the key names `{n}` twice")));
                    }
                    t.key.push(n);
                    if !self.eat(",") {
                        break;
                    }
                }
                self.need(")")?;
                continue;
            }
            let key = !field && self.eat("key");
            let n = self.ident()?;
            if t.fields.iter().any(|f| f.0 == n) || t.many.iter().any(|f| f.0 == n) {
                return Err(Error::Parse(here, format!("field `{n}` appears twice")));
            }
            self.need(":")?;
            if key {
                t.key.push(n.clone());
            }
            if self.eat("many") {
                self.want(|| Names::Tables);
                let of = self.ident()?;
                self.need("via")?;
                self.want(|| Names::Via(of.clone(), t.name.clone()));
                t.many.push((n, of, self.ident()?));
            } else {
                t.fields.push((n.clone(), self.ty()?));
                if let Some(o) = &self.open
                    && o.borrow().names == Names::Types
                {
                    o.borrow_mut().names = Names::Columns;
                }
                // `from` can also be the next field.
                if self.at("from") && self.peek(1).kind == Kind::Str {
                    self.next();
                    t.columns.push((n, self.next().text.trim_matches('"').to_string()));
                }
            }
        }
        if self.eat("from") {
            if self.tok().kind != Kind::Str {
                return self.fail("expected a file name in quotes");
            }
            t.from = Some(self.next().text.trim_matches('"').to_string());
        }
        Ok(t)
    }

    fn ty(&mut self) -> Result<TypeExpr> {
        self.inside(Self::named)
    }

    fn named(&mut self) -> Result<TypeExpr> {
        let pos = self.pos();
        let t = if self.eat("[") {
            let t = self.ty()?;
            self.need("]")?;
            TypeExpr::List(t.into())
        } else if self.eat("{") {
            if self.at("..") || self.peek(1).is(":") {
                let (mut fields, mut open): (Vec<(String, TypeExpr)>, _) = (vec![], false);
                while !self.eat("}") {
                    if self.eat("..") {
                        open = true;
                    } else {
                        let pos = self.pos();
                        let n = self.ident()?;
                        if fields.iter().any(|f| f.0 == n) {
                            return Err(Error::Parse(pos, format!("field `{n}` appears twice")));
                        }
                        self.need(":")?;
                        fields.push((n, self.ty()?));
                    }
                    if !self.at("}") {
                        self.need(",")?;
                    }
                }
                TypeExpr::Record(fields, open)
            } else {
                let t = self.ty()?;
                self.need("}")?;
                TypeExpr::Set(t.into())
            }
        } else if self.at("loose") && self.peek(1).kind == Kind::Ident && self.peek(1).pos.line == pos.line {
            self.next();
            TypeExpr::Loose(pos, self.ident()?)
        } else {
            self.want(|| Names::Types);
            TypeExpr::Name(pos, self.ident()?)
        };
        Ok(if self.eat("?") { TypeExpr::Option(t.into()) } else { t })
    }

    fn pipe(&mut self) -> Result<Expr> {
        let e = self.or()?;
        let pos = e.pos;
        let alias = if self.eat("as") { Some(self.ident()?) } else { None };
        let mut stages = vec![];
        while self.eat("|") {
            let mut s = self.stage()?;
            while self.tok().kind == Kind::Dedent {
                self.next();
                s.dedent = true;
            }
            stages.push(s);
        }
        if stages.is_empty() && alias.is_none() {
            return Ok(e);
        }
        Ok(Expr { pos, kind: ExprKind::Pipe(e.into(), alias, stages) })
    }

    fn fields(&mut self) -> Result<Vec<(String, Expr)>> {
        self.need("{")?;
        let mut out: Vec<(String, Expr)> = vec![];
        while !self.eat("}") {
            let pos = self.pos();
            let (n, e) = if self.tok().kind == Kind::Ident && self.peek(1).is(":") {
                let n = self.ident()?;
                self.next();
                (n, self.pipe()?)
            } else {
                let e = self.pipe()?;
                (self.auto_name(&e)?, e)
            };
            if out.iter().any(|f| f.0 == n) {
                return Err(Error::Parse(pos, format!("field `{n}` appears twice; rename one")));
            }
            out.push((n, e));
            if !self.at("}") {
                self.need(",")?;
            }
        }
        Ok(out)
    }

    fn auto_name(&self, e: &Expr) -> Result<String> {
        match &e.kind {
            ExprKind::Name(n) | ExprKind::Get(_, n, ..) => Ok(n.clone()),
            _ if self.over() => Ok("?".into()),
            _ => Err(Error::Parse(e.pos, "a computed field needs a name, as in `total: …`".into())),
        }
    }

    fn stage(&mut self) -> Result<Stage> {
        let pos = self.pos();
        let n = self.ident()?;
        let agg = |a| Ok::<_, Error>(StageKind::Agg(a, None));
        let kind = match n.as_str() {
            "where" => StageKind::Where(self.or()?),
            "with" => {
                let x = self.ident()?;
                self.need("=")?;
                StageKind::With(x, self.or()?)
            }
            "select" => StageKind::Select(self.fields()?),
            "group" => {
                let e = self.or()?;
                let n = if self.eat("as") { self.ident()? } else { self.auto_name(&e)? };
                StageKind::Group(e, n)
            }
            "flatten" => {
                let e = self.or()?;
                self.need("as")?;
                StageKind::Flatten(e, self.ident()?)
            }
            "union" => StageKind::Set(SetOp::Union, self.or()?),
            "minus" => StageKind::Set(SetOp::Minus, self.or()?),
            "intersect" => StageKind::Set(SetOp::Intersect, self.or()?),
            "sort" => {
                let mut keys = vec![];
                loop {
                    let e = self.or()?;
                    keys.push((e, self.eat("desc")));
                    // `sort a, b` inside a record: a comma before `name:` starts the next field
                    let field = self.peek(1).kind == Kind::Ident && self.peek(2).is(":");
                    if !self.at(",") || field {
                        break;
                    }
                    self.next();
                }
                StageKind::Sort(keys)
            }
            "take" => StageKind::Take(self.or()?),
            "skip" => StageKind::Skip(self.or()?),
            "first" => StageKind::First,
            "distinct" => StageKind::Distinct,
            "expand" => {
                let e = self.or()?;
                let depth = if self.eat("as") { Some(self.ident()?) } else { None };
                let to = if self.eat("to") { Some(self.or()?) } else { None };
                StageKind::Expand(e, depth, to)
            }
            "scan" => {
                let x = self.ident()?;
                self.need("=")?;
                let start = self.or()?;
                self.need("then")?;
                StageKind::Scan(x, start, self.or()?)
            }
            "lag" => {
                self.need("as")?;
                StageKind::Lag(self.ident()?)
            }
            "number" | "rank" => {
                self.need("as")?;
                StageKind::Number(self.ident()?, n == "rank")
            }
            "count" => agg(Agg::Count)?,
            "empty" => agg(Agg::Empty)?,
            "sum" | "min" | "max" | "avg" | "any" | "all" => {
                self.need("(")?;
                let e = self.pipe()?;
                self.need(")")?;
                let a = match n.as_str() {
                    "sum" => Agg::Sum,
                    "min" => Agg::Min,
                    "max" => Agg::Max,
                    "avg" => Agg::Avg,
                    "any" => Agg::Any,
                    _ => Agg::All,
                };
                StageKind::Agg(a, Some(e))
            }
            _ => {
                let next = self.tok();
                let value = matches!(next.kind, Kind::Ident | Kind::Num | Kind::Str | Kind::Date | Kind::Instant)
                    || next.is("{");
                let joins = ["as", "then", "else", "in", "is", "desc", "to"].iter().any(|w| next.is(w));
                if value && !joins && next.pos.line == pos.line {
                    return Err(Error::Parse(pos, format!("unknown stage `{n}`")));
                }
                StageKind::Call(n, if self.calls() { self.args()? } else { vec![] })
            }
        };
        Ok(Stage { pos, kind, dedent: false })
    }

    fn args(&mut self) -> Result<Vec<Expr>> {
        self.need("(")?;
        let mut a = vec![];
        while !self.eat(")") {
            a.push(self.pipe()?);
            if !self.at(")") {
                self.need(",")?;
            }
        }
        Ok(a)
    }

    fn left(&mut self, ops: &[Op], sub: fn(&mut Self) -> Result<Expr>) -> Result<Expr> {
        let mut e = sub(self)?;
        while let Some(op) = ops.iter().find(|o| self.at(o.text())) {
            self.next();
            let r = sub(self)?;
            e = Expr { pos: e.pos, kind: ExprKind::Bin(*op, e.into(), r.into()) };
        }
        Ok(e)
    }
    fn or(&mut self) -> Result<Expr> {
        self.left(&[Op::Or], |p| p.left(&[Op::And], Self::compare))
    }
    fn compare(&mut self) -> Result<Expr> {
        let e = self.default()?;
        let pos = e.pos;
        for op in [Op::Eq, Op::Ne, Op::Lt, Op::Gt, Op::Le, Op::Ge] {
            if self.eat(op.text()) {
                let r = self.default()?;
                return Ok(Expr { pos, kind: ExprKind::Bin(op, e.into(), r.into()) });
            }
        }
        if self.eat("in") {
            let r = self.default()?;
            return Ok(Expr { pos, kind: ExprKind::In(e.into(), r.into()) });
        }
        if self.eat("is") {
            let some = self.at("some");
            if !some && !self.at("none") {
                return self.fail("expected `some` or `none` after `is`");
            }
            self.next();
            return Ok(Expr { pos, kind: ExprKind::Is(e.into(), some) });
        }
        Ok(e)
    }
    fn default(&mut self) -> Result<Expr> {
        self.left(&[Op::Default], |p| p.left(&[Op::Add, Op::Sub], |p| p.left(&[Op::Mul, Op::Div], Self::unary)))
    }
    /// Reads a part that can hold others like it, which takes room on the stack for each level.
    fn inside<T>(&mut self, part: fn(&mut Self) -> Result<T>) -> Result<T> {
        if self.deep >= DEEPEST * BRACKETS {
            return self.fail(format!("more than {DEEPEST} brackets or signs inside each other"));
        }
        let level = if self.at("(") && self.peek(1).is("(") { 1 } else { BRACKETS };
        self.deep += level;
        let r = part(self);
        self.deep -= level;
        r
    }

    fn unary(&mut self) -> Result<Expr> {
        self.inside(Self::signed)
    }

    fn signed(&mut self) -> Result<Expr> {
        let pos = self.pos();
        if self.eat("!") {
            return Ok(Expr { pos, kind: ExprKind::Not(self.unary()?.into()) });
        }
        if self.eat("-") {
            // The smallest Int has no positive counterpart, so it has to be read with its sign.
            if self.tok().text == "9223372036854775808" {
                self.next();
                return Ok(Expr { pos, kind: ExprKind::Lit(Lit::Int(i64::MIN)) });
            }
            return Ok(Expr { pos, kind: ExprKind::Neg(self.unary()?.into()) });
        }
        let mut e = self.atom()?;
        while self.at(".") || self.at("?.") {
            let opt = self.next().text == "?.";
            let at = self.pos();
            let f = self.ident()?;
            let kind = if self.calls() && !opt {
                ExprKind::Method(e.into(), f, self.args()?, at)
            } else {
                ExprKind::Get(e.into(), f, opt, at)
            };
            e = Expr { pos, kind };
        }
        Ok(e)
    }
    fn atom(&mut self) -> Result<Expr> {
        let pos = self.pos();
        if self.over() {
            return Ok(Expr { pos, kind: ExprKind::Name("?".into()) });
        }
        if self.eat("(") {
            let e = self.pipe()?;
            self.need(")")?;
            return Ok(e);
        }
        if self.at("{") {
            return Ok(Expr { pos, kind: ExprKind::Record(self.fields()?) });
        }
        let bad = |m: &str| Err(Error::Parse(pos, m.into()));
        let found = self.found();
        let t = self.next();
        let kind = match t.kind {
            Kind::Num if t.text.contains('.') => match parse_decimal(&t.text) {
                Some((n, s)) => ExprKind::Lit(Lit::Decimal(n, s)),
                None => return bad("this decimal has more than 38 digits"),
            },
            Kind::Num => match t.text.parse() {
                Ok(n) => ExprKind::Lit(Lit::Int(n)),
                Err(_) => return bad("this whole number is too large for an Int"),
            },
            Kind::Str => ExprKind::Lit(Lit::Text(t.text[1..t.text.len() - 1].to_string())),
            Kind::Date => match parse_date(&t.text[1..]) {
                Some(d) => ExprKind::Lit(Lit::Date(d)),
                None => return bad("this isn't a date; write one like `@2026-01-31`"),
            },
            Kind::Instant => match parse_instant(&t.text[1..]) {
                Some(d) => ExprKind::Lit(Lit::Instant(d)),
                None => return bad("this isn't an instant; write one like `@2026-01-31T09:30:00Z`"),
            },
            Kind::Ident => match t.text.as_str() {
                "true" | "false" => ExprKind::Lit(Lit::Bool(t.text == "true")),
                "none" => ExprKind::None,
                "some" if self.at("(") => {
                    let mut a = self.args()?;
                    if a.len() != 1 {
                        return bad("`some` takes one value");
                    }
                    ExprKind::Some(a.remove(0).into())
                }
                "if" => {
                    let c = self.or()?;
                    self.need("then")?;
                    let a = self.or()?;
                    self.need("else")?;
                    ExprKind::If(c.into(), a.into(), self.or()?.into())
                }
                "every" if self.tok().kind == Kind::Num => {
                    let n = self.next();
                    let Some(count) = n.text.parse().ok().filter(|n| *n > 0) else {
                        return Err(Error::Parse(
                            n.pos,
                            "`every` needs a whole number above zero, as in `7.days`".into(),
                        ));
                    };
                    self.need(".")?;
                    if self.hole() {
                        let units = ["minutes", "hours", "days", "weeks", "months", "years"].map(String::from);
                        self.open.as_ref().unwrap().borrow_mut().words.extend(units);
                    }
                    let (at, unit) = (self.pos(), self.ident()?);
                    let unit = match unit.strip_suffix('s').unwrap_or(&unit) {
                        "minute" => Unit::Minute,
                        "hour" => Unit::Hour,
                        "day" => Unit::Day,
                        "week" => Unit::Week,
                        "month" => Unit::Month,
                        "year" => Unit::Year,
                        _ => {
                            let m =
                                format!("`every` counts minutes, hours, days, weeks, months or years, not `{unit}`");
                            return Err(Error::Parse(at, m));
                        }
                    };
                    self.need("from")?;
                    let from = self.or()?;
                    self.need("to")?;
                    ExprKind::Every(count, unit, from.into(), self.or()?.into())
                }
                "match" => {
                    let e = self.or()?;
                    self.need("{")?;
                    let mut arms = vec![];
                    while !self.eat("}") {
                        let mut cases = vec![];
                        loop {
                            let n = self.ident()?;
                            let mut bind = None;
                            if self.eat("(") {
                                bind = Some(self.ident()?);
                                self.need(")")?;
                            }
                            cases.push((n, bind));
                            if !self.eat(",") {
                                break;
                            }
                        }
                        self.need("=>")?;
                        arms.push(Arm { cases, body: self.pipe()? });
                        if !self.at("}") {
                            self.need(",")?;
                        }
                    }
                    ExprKind::Match(e.into(), arms)
                }
                _ if self.calls() => ExprKind::Call(t.text, self.args()?),
                _ => ExprKind::Name(t.text),
            },
            _ => return Err(Error::Parse(pos, format!("expected a value, found {found}"))),
        };
        Ok(Expr { pos, kind })
    }
}
