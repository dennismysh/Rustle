//! Help for whoever writes a query: what is wrong, what a name stands for, and what could come next.
//!
//! Everything works on text that is still being written. Places are counted in bytes. `lsp` offers this to editors.
mod words;

use crate::check::{Look, Offer, Schema, Spot, Table, Ty, What, look};
use crate::error::{Error, Pos};
use crate::problem::{self, Problem, Program};
use crate::syntax::ast::{self, TypeExpr};
use crate::syntax::{self, Kind, Names, Token};
use std::ops::Range;
use words::{FUNCTIONS, JSON, Needs, OTHERS, STAGES, TYPES, VALUES, Word};

/// A file that is being written, and the schema it is written against.
pub struct Draft {
    /// The schema, then the file.
    whole: String,
    /// Where the file starts.
    start: usize,
}

/// Replaces a part of the text.
#[derive(Clone, Debug, PartialEq)]
pub struct Edit {
    pub range: Range<usize>,
    pub new: String,
}

#[derive(Clone, Debug)]
pub struct Mistake {
    pub range: Range<usize>,
    pub message: String,
    /// Edits that repair it, each with what it does.
    pub repairs: Vec<(String, Edit)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sort {
    Field,
    Name,
    Case,
    Param,
    Metric,
    Function,
    Table,
    Stage,
    Word,
    Type,
}

/// Something that can be written next.
#[derive(Clone, Debug)]
pub struct Item {
    pub name: String,
    pub sort: Sort,
    /// The type of a value.
    pub ty: Option<String>,
    pub about: Option<String>,
    /// What to write. The cursor goes where `$0` is.
    pub edit: Edit,
}

/// What a part of the text is, to give it a colour.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Colour {
    Word,
    Type,
    Text,
    Number,
    Comment,
    Function,
    Field,
    Param,
    Name,
    Case,
    Table,
}

fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// Definitions of its own mean that a file needs no other schema.
pub fn stands_alone(text: &str) -> bool {
    !syntax::most(text).tables.is_empty()
}

impl Draft {
    pub fn new(schema: &str, text: &str) -> Draft {
        let gap = if schema.is_empty() || schema.ends_with('\n') { "" } else { "\n" };
        Draft { whole: format!("{schema}{gap}{text}"), start: schema.len() + gap.len() }
    }

    fn text(&self) -> &str {
        &self.whole[self.start..]
    }

    /// The first mistake.
    pub fn mistake(&self) -> Option<Mistake> {
        let (schema, text) = self.whole.split_at(self.start);
        let mut p = Program::new(schema, text).compile().err()?;
        // A file with definitions only is a schema, or a query that isn't there yet.
        if let Ok(d) = syntax::parse(text)
            && d.main.is_none()
        {
            if !d.tests.is_empty() && !p.in_schema {
                return Some(self.explain(&p));
            }
            p = Program::new(schema, &format!("{text}\n0")).compile().err()?;
        } else if p.fix.is_none() && stands_alone(text) {
            // Without a query, no repair of a schema would leave a program that checks.
            let with = Program::new(schema, &format!("{text}\n0")).compile().err();
            p = with.filter(|p| p.fix.is_some()).unwrap_or(p);
        }
        if let Some(q) = &p.corrected
            && let Some(own) = q.strip_suffix("\n0")
            && !text.ends_with("\n0")
        {
            p.corrected = Some(own.into());
        }
        Some(self.explain(&p))
    }

    fn explain(&self, p: &Problem) -> Mistake {
        let text = self.text();
        let mut message = problem::message(&p.error).to_string();
        if let Error::Unsupported(m) = &p.error {
            message = format!("not supported yet: {m}");
        }
        if let Some(h) = &p.help {
            message += &format!("\n{h}");
        }
        let pos = problem::position(&p.error);
        let begin = text.len() - text.trim_start().len();
        let line = |at: usize| at..at + text[at..].lines().next().unwrap_or("").len();
        if p.in_schema {
            let at = pos.map_or(String::new(), |p| format!(" at {}:{}", p.line, p.col));
            return Mistake { range: line(begin), message: format!("in the schema{at}: {message}"), repairs: vec![] };
        }
        let Some(pos) = pos else { return Mistake { range: line(begin), message, repairs: vec![] } };
        let at = problem::offset(text, pos);
        let rest = &text[at..];
        let len = match syntax::lex_most(&rest[..line(at).len()]).first() {
            Some(t) if t.pos.col == 1 => t.text.len(),
            _ => rest.chars().next().filter(|c| *c != '\n').map_or(0, char::len_utf8),
        };
        let mut repairs = vec![];
        if let Some(f) = &p.fix {
            let from = problem::offset(text, f.pos);
            if text[from..].starts_with(&f.old) {
                let edit = Edit { range: from..from + f.old.len(), new: f.new.clone() };
                let once = format!("{}{}{}", &text[..from], f.new, &text[edit.range.end..]);
                let (old, new) = (f.old.trim(), f.new.trim());
                let title = match (old.is_empty(), new.is_empty()) {
                    (true, _) => format!("Add `{new}`"),
                    (_, true) => format!("Remove `{old}`"),
                    _ => format!("Write `{new}` instead of `{old}`"),
                };
                repairs.push((title, edit));
                if let Some(q) = p.corrected.as_ref().filter(|q| **q != once) {
                    let edit = Edit { range: 0..text.len(), new: q.clone() };
                    repairs.push(("Repair every mistake".into(), edit));
                }
            }
        }
        Mistake { range: at..at + len, message, repairs }
    }

    /// What can be written at a place, best first.
    pub fn complete(&self, at: usize) -> Vec<Item> {
        let text = self.text();
        let typed = text[..at].len() - text[..at].trim_end_matches(is_word).len();
        let from = at - typed;
        if text[from..].starts_with(|c: char| c.is_ascii_digit()) && typed > 0 || text[..from].ends_with('@') {
            return vec![];
        }
        let Some((mut d, wanted)) = syntax::before(&self.whole[..self.start + from]) else { return vec![] };
        // What comes later can be used here as well.
        let later = text[at..].find('\n').map_or("", |i| &text[at + i + 1..]);
        syntax::definitions(later).into_iter().for_each(|p| add(&mut d, p));

        let seen = look(&d);
        let mut out = Listing { from, at, text, items: vec![] };
        out.wanted(&wanted.names, &seen.schema, &d);
        out.offers(&seen);
        for w in &wanted.words {
            match OTHERS.iter().chain(&VALUES).find(|x| x.name == w) {
                Some(w) => out.word(Sort::Word, w),
                // These arrive with writes.
                None if ["unique", "check"].contains(&w.as_str()) => {}
                None => out.push(w, Sort::Word, None, None, ""),
            }
        }
        out.items
    }

    /// What the name at a place stands for, as Markdown, and where that name is.
    pub fn hover(&self, at: usize) -> Option<(Range<usize>, String)> {
        let toks = syntax::lex_most(&self.whole);
        let starts = lines(&self.whole);
        let place = |t: &Token| starts[t.pos.line as usize - 1] + t.pos.col as usize - 1;
        let at = at + self.start;
        let i =
            toks.iter().position(|t| (place(t)..=place(t) + t.text.len()).contains(&at) && t.kind == Kind::Ident)?;
        let from = place(&toks[i]).checked_sub(self.start)?;
        let d = syntax::most(&self.whole);
        let seen = look(&d);
        let text = Named { toks: &toks, i, seen: &seen, d: &d, whole: &self.whole, place: &place }.about()?;
        Some((from..from + toks[i].text.len(), text))
    }

    /// The parts of the text that have a colour, in order.
    pub fn colours(&self) -> Vec<(Range<usize>, Colour)> {
        let toks = syntax::lex_most(&self.whole);
        let starts = lines(&self.whole);
        let notes = look(&syntax::most(&self.whole)).notes;
        let mut names = std::collections::HashMap::new();
        for n in &notes {
            let colour = match n.what {
                What::Name | What::Let | What::Metric => Colour::Name,
                What::Field => Colour::Field,
                What::Param => Colour::Param,
                What::Function => Colour::Function,
                What::Table => Colour::Table,
                What::Case => Colour::Case,
                What::Stage | What::Defined | What::Row => continue,
            };
            names.entry((n.pos.line, n.pos.col)).or_insert(colour);
        }
        let mut out = vec![];
        for (i, t) in toks.iter().enumerate() {
            let from = starts[t.pos.line as usize - 1] + t.pos.col as usize - 1;
            let last = toks.get(i + 1).is_none_or(|n| n.pos.line != t.pos.line);
            if from >= self.start {
                let from = from - self.start;
                if let Some(c) = colour(&toks, i, &names) {
                    out.push((from..from + t.text.len(), c));
                }
            }
            if last && let Some(r) = comment(&self.whole, from + t.text.len()) {
                out.push((r, Colour::Comment));
            }
        }
        // Lines with a comment alone have no tokens.
        for s in &starts {
            out.extend(comment(&self.whole, *s).map(|r| (r, Colour::Comment)));
        }
        out.retain(|(r, c)| *c != Colour::Comment || r.start >= self.start);
        for (r, _) in out.iter_mut().filter(|x| x.1 == Colour::Comment) {
            *r = r.start - self.start..r.end - self.start;
        }
        out.sort_by_key(|x| x.0.start);
        out
    }
}

/// Where each line starts.
fn lines(text: &str) -> Vec<usize> {
    std::iter::once(0).chain(text.match_indices('\n').map(|m| m.0 + 1)).collect()
}

/// The comment that is all there is on a line from this place on.
fn comment(text: &str, from: usize) -> Option<Range<usize>> {
    let line = text[from..].lines().next()?;
    let gap = line.len() - line.trim_start().len();
    line[gap..].starts_with("//").then(|| from + gap..from + line.trim_end().len())
}

fn colour(toks: &[Token], i: usize, names: &std::collections::HashMap<(u32, u32), Colour>) -> Option<Colour> {
    let t = &toks[i];
    match t.kind {
        Kind::Str => return Some(Colour::Text),
        Kind::Num | Kind::Date | Kind::Instant => return Some(Colour::Number),
        Kind::Ident => {}
        _ => return None,
    }
    let is = |k: usize, w: &str| toks.get(k).is_some_and(|t| t.is(w));
    let before = |w: &str| i > 0 && is(i - 1, w);
    if let Some(c) = names.get(&(t.pos.line, t.pos.col)) {
        return Some(if t.is("this") { Colour::Word } else { *c });
    }
    if before(".") || before("?.") || is(i + 1, ":") {
        return Some(Colour::Field);
    }
    let named = |w: &&Word| t.is(w.name);
    if before("|") && STAGES.iter().any(|s| t.is(s.1.name)) || VALUES.iter().chain(&OTHERS).any(|w| named(&w)) {
        return Some(Colour::Word);
    }
    if TYPES.iter().any(|w| named(&w)) {
        return Some(Colour::Type);
    }
    if before("table") || before("many") {
        return Some(Colour::Table);
    }
    Some(if is(i + 1, "(") { Colour::Function } else { Colour::Name })
}

/// Adds the definitions of `p` that `d` doesn't have.
fn add(d: &mut ast::Program, p: ast::Program) {
    macro_rules! new {
        ($field:ident, $name:expr) => {
            for x in p.$field {
                if !d.$field.iter().any(|y| $name(y) == $name(&x)) {
                    d.$field.push(x);
                }
            }
        };
    }
    new!(enums, |x: &(String, Vec<String>)| x.0.clone());
    new!(types, |x: &(String, String, Pos)| x.0.clone());
    new!(tables, |x: &ast::Table| x.name.clone());
    new!(params, |x: &ast::Param| x.name.clone());
    new!(functions, |x: &ast::Function| x.name.clone());
    new!(lets, |x: &(String, ast::Expr)| x.0.clone());
    new!(metrics, |x: &ast::Metric| x.name.clone());
    d.asking = d.asking.take().or(p.asking);
}

/// The items of a completion, as they are found.
struct Listing<'a> {
    text: &'a str,
    /// Where the word that is being typed starts, and the cursor.
    from: usize,
    at: usize,
    items: Vec<Item>,
}

impl Listing<'_> {
    fn push(&mut self, name: &str, sort: Sort, ty: Option<&Ty>, about: Option<&str>, rest: &str) {
        if self.items.iter().any(|i| i.name == name) {
            return;
        }
        // What is there already isn't written again.
        let next = self.text[self.at..].chars().next();
        let there = if rest.starts_with('(') { "(" } else { " ({" };
        let rest = if next.is_some_and(|c| there.contains(c)) { "" } else { rest };
        let edit = Edit { range: self.from..self.at, new: format!("{name}{rest}") };
        let about = about.filter(|a| !a.is_empty()).map(String::from);
        self.items.push(Item { name: name.into(), sort, ty: ty.map(Ty::to_string), about, edit });
    }

    fn word(&mut self, sort: Sort, w: &Word) {
        self.push(w.name, sort, None, Some(w.about), w.rest);
    }

    fn wanted(&mut self, names: &Names, s: &Schema, d: &ast::Program) {
        match names {
            Names::None => {}
            Names::Types | Names::Columns => {
                let all = *names == Names::Columns;
                TYPES
                    .iter()
                    .filter(|w| all || !["Id", "Auto"].contains(&w.name))
                    .for_each(|w| self.word(Sort::Type, w));
                s.enums.iter().for_each(|e| self.push(&e.0, Sort::Type, None, Some(&cases(e)), ""));
                s.types.iter().for_each(|t| self.push(&t.0, Sort::Type, None, Some(&made(t)), ""));
                self.tables(d);
            }
            Names::Tables => self.tables(d),
            Names::Via(of, to) => {
                let refers = |t: &TypeExpr| {
                    let t = if let TypeExpr::Option(t) = t { t } else { t };
                    matches!(t, TypeExpr::Name(_, n) | TypeExpr::Loose(_, n) if n == to)
                };
                let fields = d.tables.iter().filter(|t| t.name == *of).flat_map(|t| &t.fields);
                fields.filter(|f| refers(&f.1)).for_each(|f| self.push(&f.0, Sort::Field, None, None, ""));
            }
            Names::Given => {
                s.tables.iter().for_each(|t| self.push(&t.name, Sort::Table, None, None, " = [$0]"));
                d.params.iter().for_each(|p| self.push(&p.name, Sort::Param, None, None, " = $0"));
                if let Some(a) = &d.asking {
                    a.fields.iter().for_each(|f| {
                        self.push(&format!("{}.{}", a.name, f.0), Sort::Param, None, None, " = $0");
                    });
                }
            }
        }
    }

    fn tables(&mut self, d: &ast::Program) {
        d.tables.iter().filter(|t| !t.name.is_empty()).for_each(|t| self.push(&t.name, Sort::Table, None, None, ""));
    }

    fn offers(&mut self, seen: &Look) {
        let Some(spot) = &seen.spot else { return };
        // `.` or `?.`, as it was written, and as the type needs it.
        let written = ["?.", "."].into_iter().find(|l| self.text[..self.from].ends_with(l)).unwrap_or("");
        let needed = match spot {
            Spot::Member(Ty::Option(_) | Ty::Loose(_)) => "?.",
            Spot::Member(_) => ".",
            _ => written,
        };
        if needed != written {
            self.from -= written.len();
        }
        let link = if needed != written { needed } else { "" };
        for Offer { name, what, ty } in &seen.offers {
            let sort = match what {
                What::Field => Sort::Field,
                What::Param => Sort::Param,
                What::Metric => Sort::Metric,
                What::Function => Sort::Function,
                What::Table => Sort::Table,
                What::Case => Sort::Case,
                _ => Sort::Name,
            };
            let rest = match (spot, what) {
                (Spot::Stage(_), What::Function) => "",
                (_, What::Function) => "($0)",
                (Spot::Arm, _) if name == "some" => "($0) => ",
                (Spot::Arm, _) => " => $0",
                (Spot::Named, _) => ": $0",
                _ => "",
            };
            let about = matches!(what, What::Table).then(|| seen.schema.table(name)).flatten().map(table);
            self.push(name, sort, ty.as_ref(), about.map(|t| code(&t)).as_deref(), rest);
            let new = &mut self.items.last_mut().unwrap().edit.new;
            if !link.is_empty() && !new.starts_with(link) {
                new.insert_str(0, link);
            }
        }
        match spot {
            Spot::Value => {
                FUNCTIONS.iter().for_each(|f| self.word(Sort::Function, &f.1));
                VALUES.iter().for_each(|w| self.word(Sort::Word, w));
                OTHERS.iter().filter(|w| w.name == "db").for_each(|w| self.word(Sort::Word, w));
            }
            Spot::Member(t) => self.methods(t, written),
            Spot::Stage(t) => self.stages(t, &seen.schema),
            Spot::Arm | Spot::Named | Spot::Written => {}
        }
    }

    /// Functions written after their first value.
    fn methods(&mut self, t: &Ty, written: &str) {
        // Those take an option as it is.
        self.from = self.text[..self.at].trim_end_matches(is_word).len();
        let from = self.items.len();
        let there = if let Ty::Option(t) = t { t } else { t };
        if *there == Ty::Json {
            JSON.iter().for_each(|w| self.word(Sort::Function, w));
        }
        let name = t.to_string();
        FUNCTIONS.iter().filter(|f| f.0 == name).for_each(|f| self.word(Sort::Function, &f.1));
        if written == "?." {
            for i in &mut self.items[from..] {
                i.edit.range.start -= 2;
                i.edit.new.insert(0, '.');
            }
        }
    }

    fn stages(&mut self, t: &Ty, s: &Schema) {
        let Ty::Coll(k) = t else { return };
        let records = s.record(&k.elem).is_some();
        for (needs, w) in &STAGES {
            let fits = match needs {
                Needs::Rows => w.name != "count" || !k.keys.is_empty(),
                Needs::Records => records,
                Needs::Set => !k.list,
                Needs::SetOfRecords => !k.list && records,
                Needs::Stored => !k.list && matches!(k.elem, Ty::Row(_)),
                Needs::List => k.list,
                Needs::Keyed => !k.keys.is_empty(),
                Needs::KeyedList => k.list && !k.keys.is_empty(),
            };
            if fits {
                self.word(Sort::Stage, w);
            }
        }
    }
}

/// A name in a program, for what to say about it.
struct Named<'a> {
    toks: &'a [Token],
    i: usize,
    seen: &'a Look,
    d: &'a ast::Program,
    whole: &'a str,
    place: &'a dyn Fn(&Token) -> usize,
}

impl Named<'_> {
    fn is(&self, k: Option<usize>, w: &str) -> bool {
        k.and_then(|k| self.toks.get(k)).is_some_and(|t| t.is(w))
    }

    fn note(&self, pos: Pos, what: impl Fn(What) -> bool) -> Option<(What, &Ty)> {
        self.seen.notes.iter().find(|n| n.pos == pos && what(n.what)).map(|n| (n.what, &n.ty))
    }

    /// The type of the name that is defined here.
    fn defined(&self) -> Option<&Ty> {
        let (i, back) = (self.i, self.i.checked_sub(1));
        let of = |k: usize, what: What| self.note(self.toks.get(k)?.pos, |w| w == what).map(|n| n.1);
        if self.is(Some(i + 1), ":") {
            let first = (i + 2..self.toks.len()).find(|k| !self.toks[*k].is("("))?;
            return (i + 2..=first).find_map(|k| of(k, What::Defined));
        }
        if self.is(back, "let") {
            return of(i + 2, What::Defined);
        }
        if self.is(back, "with") || self.is(back, "scan") {
            return of(i - 1, What::Defined);
        }
        if !self.is(back, "as") {
            return None;
        }
        if self.is(Some(i + 1), "|")
            && let Some(t) = of(i + 2, What::Row)
        {
            return Some(t);
        }
        // The stage that this ends.
        let mut depth = 0;
        for k in (0..i - 1).rev() {
            match self.toks[k].text.as_str() {
                ")" | "}" | "]" => depth += 1,
                "(" | "{" | "[" => depth -= 1,
                "|" if depth == 0 => return of(k + 1, What::Defined),
                _ => {}
            }
            if depth < 0 {
                break;
            }
        }
        None
    }

    /// The type of the value that is written here, to put after its name.
    fn value(&self, pos: Pos) -> String {
        self.note(pos, |w| w == What::Defined).map_or(String::new(), |n| format!(": {}", shown(n.1)))
    }

    fn about(&self) -> Option<String> {
        let t = &self.toks[self.i];
        let name = &t.text;
        let gives = || self.note(t.pos, |w| w == What::Stage).map(|n| format!("Gives:\n\n{}", code(&shown(n.1))));
        let join = |parts: [Option<String>; 2]| {
            let all: Vec<_> = parts.into_iter().flatten().collect();
            (!all.is_empty()).then(|| all.join("\n\n"))
        };
        if self.is(self.i.checked_sub(1), "|") {
            let stage = STAGES.iter().find(|s| s.1.name == name).map(|s| s.1.about.to_string());
            return join([stage.or_else(|| self.definition()), gives()]);
        }
        let used = self.note(t.pos, |w| !matches!(w, What::Stage | What::Defined | What::Row));
        if let Some((what, ty)) = used {
            let typed = || code(&format!("{name}: {}", shown(ty)));
            let kind = match what {
                What::Function => {
                    let own = self.definition().or_else(|| words::about(name).map(String::from));
                    let json = || JSON.iter().find(|w| w.name == name).map(|w| w.about.to_string());
                    return join([own.or_else(json), Some(format!("Gives:\n\n{}", code(&shown(ty))))]);
                }
                What::Table | What::Metric => return self.definition().or_else(|| Some(typed())),
                What::Case => return self.enumeration(ty).or_else(|| Some(code(&ty.to_string()))),
                What::Param if name != "this" => "A parameter.",
                What::Let => "A `let`.",
                _ => "",
            };
            return join([Some(typed()), (!kind.is_empty()).then(|| kind.to_string())]);
        }
        if let Some(ty) = self.defined() {
            return Some(code(&format!("{name}: {}", shown(ty))));
        }
        let field = self.is(Some(self.i + 1), ":");
        if field {
            return None;
        }
        self.definition().or_else(|| words::about(name).map(String::from))
    }

    fn enumeration(&self, ty: &Ty) -> Option<String> {
        let Ty::Enum(n) = ty else { return None };
        self.seen.schema.enums.iter().find(|e| e.0 == *n).map(|e| code(&cases(e)))
    }

    /// What the program defines under this name.
    fn definition(&self) -> Option<String> {
        let name = &self.toks[self.i].text;
        if let Some(t) = self.seen.schema.table(name) {
            return Some(code(&table(t)));
        }
        if let Some(e) = self.seen.schema.enums.iter().find(|e| e.0 == *name) {
            return Some(code(&cases(e)));
        }
        if let Some(t) = self.seen.schema.types.iter().find(|t| t.0 == *name) {
            return Some(code(&made(t)));
        }
        if let Some(m) = self.d.metrics.iter().find(|m| m.name == *name) {
            return Some(format!(
                "{}\n\n{}",
                code(&format!("metric {name}{}", self.value(m.body.pos))),
                m.about.as_deref().unwrap_or("A metric.")
            ));
        }
        if self.d.functions.iter().any(|f| f.name == *name) {
            // As it was written, up to the body.
            let k = (1..self.toks.len()).find(|k| self.toks[*k].is(name) && self.toks[k - 1].is("fn"))?;
            let end = (k..self.toks.len()).find(|k| self.toks[*k].is("="))?;
            let text = &self.whole[(self.place)(&self.toks[k - 1])..(self.place)(&self.toks[end])];
            return Some(code(text.trim_end()));
        }
        None
    }
}

fn code(text: &str) -> String {
    format!("```rustle\n{text}\n```")
}

fn made(t: &(String, Ty)) -> String {
    format!("type {} = {}", t.0, t.1)
}

fn cases(e: &(String, Vec<String>)) -> String {
    format!("enum {} {{ {} }}", e.0, e.1.join(", "))
}

/// A type on one line, or with a line for each field if that would be long.
fn shown(t: &Ty) -> String {
    let text = t.to_string();
    if text.len() <= 72 {
        return text;
    }
    let (open, r, close) = match t {
        Ty::Record(r) => ("{", r, "}".to_string()),
        Ty::Option(t) => return format!("{}?", shown(t)),
        Ty::Coll(k) => match &k.elem {
            Ty::Record(r) if k.list => ("[ {", r, "} ]".to_string()),
            Ty::Record(r) => ("{ {", r, "} }".to_string()),
            _ => return text,
        },
        _ => return text,
    };
    let fields = r.fields.iter().filter(|f| !r.virt.contains(&f.0));
    let fields: String = fields.map(|(n, t)| format!("  {n}: {}\n", shown(t).replace('\n', "\n  "))).collect();
    format!("{open}\n{fields}{close}")
}

/// A table as a schema declares it.
fn table(t: &Table) -> String {
    let ty = |n: &String, ty: &Ty| -> String {
        fn plain(t: &Ty) -> String {
            match t {
                Ty::Id(n) => n.clone(),
                Ty::Option(t) => format!("{}?", plain(t)),
                t => t.to_string(),
            }
        }
        if t.key == [n.clone()] && *ty == Ty::Id(t.name.clone()) { "Id".into() } else { plain(ty) }
    };
    let mut out = format!("table {} {{\n", t.name);
    if t.key.len() > 1 {
        out += &format!("  key ({})\n", t.key.join(", "));
    }
    for (n, f) in &t.fields {
        let key = if t.key == [n.clone()] { "key " } else { "" };
        out += &format!("  {key}{n}: {}\n", ty(n, f));
    }
    for (n, of, via) in &t.many {
        out += &format!("  {n}: many {of} via {via}\n");
    }
    out + "}"
}
