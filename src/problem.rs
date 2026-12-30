//! Mistakes as data: where one is, what it is, and an edit that repairs it.
//!
//! A repair starts as a guess from the text around the mistake. It is offered only if the program then checks, or gets
//! further than it did, so a guess that doesn't fit the schema is never shown. It can still differ from what was meant.
use crate::check::Checked;
use crate::error::{Error, Pos};
use crate::syntax::STAGES;
use crate::syntax::ast::Expr;
use crate::{compile, syntax};
use serde_json::{Map, Value, json};
use std::fmt;

/// A query and the schema it is written against.
#[derive(Clone, Debug, Default)]
pub struct Program {
    schema: String,
    query: String,
}

/// Replaces `old` with `new`. Either can be empty.
#[derive(Clone, Debug, PartialEq)]
pub struct Fix {
    pub pos: Pos,
    pub old: String,
    pub new: String,
}

#[derive(Clone, Debug)]
pub struct Problem {
    pub error: Error,
    /// The mistake is in the schema, and so is its position.
    pub in_schema: bool,
    /// What to write instead, where one edit can't say it.
    pub help: Option<String>,
    pub fix: Option<Fix>,
    /// The whole query after repairing every mistake, if that could be done.
    pub corrected: Option<String>,
}

#[derive(Clone, Debug)]
struct Edit {
    at: usize,
    len: usize,
    new: String,
}

/// Enough for a long query full of mistakes, without making anyone wait.
const TRIES: usize = 400;

/// Far more than anyone writes. Long sums already take seconds to plan at this depth.
const DEEPEST: usize = 300;

impl Program {
    pub fn new(schema: &str, query: &str) -> Program {
        let mut schema = schema.to_string();
        if !schema.is_empty() && !schema.ends_with('\n') {
            schema.push('\n');
        }
        Program { schema, query: query.into() }
    }

    pub fn compile(&self) -> Result<Checked, Box<Problem>> {
        let text = format!("{}{}", self.schema, self.query);
        compile(&text).map_err(|e| self.explain(text, e).into())
    }

    /// Compiles a query from someone who may not be trusted with more than these tables. A table says which file it
    /// reads, so whoever can declare one can read any file. A query nested without end would use up the stack.
    pub fn compile_guarded(&self) -> Result<Checked, Box<Problem>> {
        // Alone, so that the query can't finish the last line of the schema either.
        if let Ok(own) = syntax::parse(&self.query) {
            if let Some(t) = own.tables.first() {
                let m = "a query can't declare tables here; use the ones in the schema";
                return Err(Error::Type(t.pos, m.into()).into());
            }
            if let Some(pos) = own.asking.iter().map(|a| a.pos).chain(own.rules.iter().map(|r| r.pos)).next() {
                let m = "a query can't say who is asking or which rows are visible; the schema does";
                return Err(Error::Type(pos, m.into()).into());
            }
            if let Some(a) = own.asks.first() {
                let m =
                    "a query can't have a model asked about rows; the schema says what to ask, and `rustle ask` asks";
                return Err(Error::Type(a.pos, m.into()).into());
            }
            // Nor may it become the end of a rule.
            let rules = |text: &str| syntax::parse(text).map(|p| format!("{:?}", p.rules));
            let whole = rules(&format!("{}{}", self.schema, self.query));
            if whole.is_ok_and(|w| rules(&self.schema).is_ok_and(|r| r != w)) {
                let m = "the last rule of the schema would go on into this query; end the schema with another line";
                return Err(Error::Data(m.into()).into());
            }
            let parts = own
                .main
                .iter()
                .chain(own.lets.iter().map(|l| &l.1))
                .chain(own.functions.iter().map(|f| &f.body))
                .chain(own.metrics.iter().map(|m| &m.body));
            if parts.map(Expr::depth).max() > Some(DEEPEST) {
                return Err(Error::Unsupported(format!("more than {DEEPEST} expressions inside each other")).into());
            }
            return self.compile();
        }
        self.compile()?;
        // It only makes sense as part of the schema.
        syntax::parse(&self.query)?;
        unreachable!("the query was just refused")
    }

    fn explain(&self, text: String, error: Error) -> Problem {
        let Some(pos) = position(&error) else { return error.into() };
        let before = self.schema.lines().count() as u32;
        let in_schema = pos.line <= before && before > 0;
        let local = |p: Pos| if in_schema { p } else { Pos { line: p.line.saturating_sub(before), ..p } };
        let start = self.schema.len();
        // Edits stay in the file that has the mistake.
        let mine = |e: &Edit| if in_schema { e.at + e.len <= start } else { e.at >= start };

        let help = help(&text, offset(&text, pos), start, message(&error));
        let (mut fix, mut corrected, mut tries) = (None, None, TRIES);
        // Nobody wrote such a query by hand, and each try would take long.
        if message(&error).contains("inside each other") {
            tries = 0;
        }
        let (mut now, mut why) = (text, error.clone());
        while let Some((edit, next, rest)) = repair(&now, &why, &mine, &mut tries) {
            fix.get_or_insert_with(|| Fix {
                pos: local(place(&now, edit.at)),
                old: now[edit.at..edit.at + edit.len].into(),
                new: edit.new.clone(),
            });
            now = next;
            match rest {
                Some(e) => why = e,
                None => {
                    corrected = (!in_schema).then(|| now[start..].to_string());
                    break;
                }
            }
        }
        // Text that was only added is a guess at what is missing, so it needs the rest of the query to agree.
        fix = fix.filter(|f| corrected.is_some() || in_schema || !f.old.is_empty());
        let error = match error {
            Error::Parse(p, m) => Error::Parse(local(p), m),
            Error::Type(p, m) => Error::Type(local(p), m),
            e => e,
        };
        Problem { error, in_schema, help, fix, corrected }
    }
}

impl From<Error> for Problem {
    fn from(error: Error) -> Problem {
        Problem { error, in_schema: false, help: None, fix: None, corrected: None }
    }
}

impl From<Error> for Box<Problem> {
    fn from(error: Error) -> Self {
        Box::new(error.into())
    }
}

impl Problem {
    pub fn json(&self) -> Value {
        let mut o = Map::new();
        let kind = match &self.error {
            Error::Parse(..) => "syntax",
            Error::Type(..) => "type",
            Error::Unsupported(_) => "unsupported",
            Error::Data(_) => "data",
            Error::Usage(_) => "usage",
            Error::Overflow(_) => "overflow",
            Error::Limit(_) => "limit",
            Error::Engine(_) => "engine",
        };
        o.insert("kind".into(), kind.into());
        if let Some(p) = position(&self.error) {
            o.insert("in".into(), if self.in_schema { "schema" } else { "query" }.into());
            o.insert("line".into(), p.line.into());
            o.insert("column".into(), p.col.into());
        }
        o.insert("message".into(), message(&self.error).into());
        if let Some(h) = &self.help {
            o.insert("help".into(), h.as_str().into());
        }
        if let Some(f) = &self.fix {
            let fix = json!({ "line": f.pos.line, "column": f.pos.col, "old": f.old, "new": f.new });
            o.insert("fix".into(), fix);
        }
        if let Some(q) = &self.corrected {
            o.insert("corrected".into(), q.as_str().into());
        }
        Value::Object(o)
    }
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}{}", if self.in_schema { "in the schema: " } else { "" }, self.error)?;
        if let Some(h) = &self.help {
            write!(f, "\n  help: {h}")?;
        }
        if let Some(Fix { pos, old, new }) = &self.fix {
            write!(f, "\n  fix: at {}:{}, ", pos.line, pos.col)?;
            let (old, new) = (old.trim(), new.trim());
            match (old.is_empty(), new.is_empty()) {
                (true, _) => write!(f, "add `{new}`")?,
                (_, true) => write!(f, "remove `{old}`")?,
                _ => write!(f, "write `{new}` instead of `{old}`")?,
            }
        }
        Ok(())
    }
}

pub(crate) fn position(e: &Error) -> Option<Pos> {
    match e {
        Error::Parse(p, _) | Error::Type(p, _) if p.line > 0 => Some(*p),
        _ => None,
    }
}

pub(crate) fn message(e: &Error) -> &str {
    match e {
        Error::Parse(_, m) | Error::Type(_, m) => m,
        Error::Unsupported(m)
        | Error::Data(m)
        | Error::Usage(m)
        | Error::Overflow(m)
        | Error::Limit(m)
        | Error::Engine(m) => m,
    }
}

/// A message without the names in it.
fn shape(e: &Error) -> String {
    message(e).split('`').step_by(2).collect()
}

pub(crate) fn offset(text: &str, p: Pos) -> usize {
    let line: usize = text.split_inclusive('\n').take(p.line as usize - 1).map(str::len).sum();
    (line + p.col as usize - 1).min(text.len())
}

fn place(text: &str, at: usize) -> Pos {
    let start = text[..at].rfind('\n').map_or(0, |i| i + 1);
    Pos { line: text[..at].matches('\n').count() as u32 + 1, col: (at - start) as u32 + 1 }
}

/// The first edit after which the program checks, or else the first that gets it further.
fn repair(
    text: &str,
    why: &Error,
    mine: &dyn Fn(&Edit) -> bool,
    tries: &mut usize,
) -> Option<(Edit, String, Option<Error>)> {
    let at = offset(text, position(why)?);
    let reached = syntax::reach(text);
    let mut best = None;
    // Both readings of such a name can check and mean different things, so only one that is alone is a repair.
    let either = message(why).contains("is both a field");
    let mut whole = vec![];
    for e in candidates(text, at, message(why)) {
        if !mine(&e) || *tries == 0 {
            continue;
        }
        *tries -= 1;
        let next = format!("{}{}{}", &text[..e.at], e.new, &text[e.at + e.len..]);
        match compile(&next) {
            Ok(_) if either => whole.push((e, next, None)),
            Ok(_) => return Some((e, next, None)),
            Err(_) if either => {}
            Err(left) => {
                let Some(p) = position(&left) else { continue };
                // Where the old mistake would be now if the edit had done nothing.
                let same = if e.at <= at { (at + e.new.len()).saturating_sub(e.len).max(e.at) } else { at };
                let p = offset(&next, p);
                let further = p > same || p == same && shape(&left) != shape(why);
                let r = syntax::reach(&next);
                if best.is_none() && (r > reached || r == reached && further) {
                    best = Some((e, next, Some(left)));
                }
            }
        }
    }
    if whole.len() == 1 { whole.pop() } else { best }
}

const AGGREGATES: [&str; 9] = ["count", "empty", "sum", "min", "max", "avg", "any", "all", "first"];
const FUNCTIONS: [&str; 20] = [
    "date",
    "instant",
    "int",
    "decimal",
    "text",
    "length",
    "substring",
    "like",
    "near",
    "mentions",
    "divide",
    "repeated",
    "month",
    "year",
    "lower",
    "upper",
    "trim",
    "contains",
    "starts_with",
    "ends_with",
];
const TYPES: [&str; 9] = ["Vector", "Json", "Id", "Int", "Decimal", "Text", "Bool", "Date", "Instant"];

/// Words from SQL and other languages, and what Rustle calls them.
const WORDS: [(&str, &str); 32] = [
    ("generate_series", "every"),
    ("cosine_distance", "near"),
    ("embedding", "Vector"),
    ("jsonb", "Json"),
    ("and", "&&"),
    ("or", "||"),
    ("not", "!"),
    ("null", "none"),
    ("nil", "none"),
    ("order by", "sort"),
    ("orderby", "sort"),
    ("order_by", "sort"),
    ("group by", "group"),
    ("groupby", "group"),
    ("group_by", "group"),
    ("having", "where"),
    ("filter", "where"),
    ("limit", "take"),
    ("top", "take"),
    ("head", "take"),
    ("map", "select"),
    ("project", "select"),
    ("mean", "avg"),
    ("average", "avg"),
    ("unnest", "flatten"),
    ("unique", "distinct"),
    ("except", "minus"),
    ("string", "Text"),
    ("integer", "Int"),
    ("numeric", "Decimal"),
    ("boolean", "Bool"),
    ("timestamp", "Instant"),
];

fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

fn word_at(text: &str, at: usize) -> &str {
    let rest = &text[at..];
    &rest[..rest.find(|c| !is_word(c)).unwrap_or(rest.len())]
}

/// The word that ends just before `at`, skipping spaces, and where it starts.
fn word_before(text: &str, at: usize) -> (usize, &str) {
    let t = text[..at].trim_end();
    let from = t.rfind(|c| !is_word(c)).map_or(0, |i| i + t[i..].chars().next().unwrap().len_utf8());
    (from, &t[from..])
}

/// Every place from `at` on where `w` stands as a whole word.
fn finds<'a>(text: &'a str, at: usize, w: &'a str) -> impl Iterator<Item = usize> + 'a {
    let whole = move |i: &usize| {
        !w.is_empty()
            && !text[..*i].chars().next_back().is_some_and(is_word)
            && !text[i + w.len()..].chars().next().is_some_and(is_word)
    };
    text[at..].match_indices(w).map(move |m| m.0 + at).filter(whole)
}

/// Where the part of a condition that starts at `at` ends.
fn condition_end(text: &str, at: usize) -> usize {
    let (mut depth, mut quoted) = (0, false);
    for (i, c) in text[at..].char_indices() {
        let rest = &text[at + i..];
        match c {
            '"' | '\'' => quoted = !quoted,
            _ if quoted => {}
            '(' | '{' => depth += 1,
            ')' | '}' if depth == 0 => return at + i,
            ')' | '}' => depth -= 1,
            '\n' | ',' | '|' | '&' if depth == 0 => return at + i,
            ' ' if depth == 0 && [" and ", " or ", " then ", " else "].iter().any(|w| rest.starts_with(w)) => {
                return at + i;
            }
            _ => {}
        }
    }
    text.len()
}

/// Where the part of a condition that ends at `at` starts.
fn condition_start(text: &str, at: usize) -> usize {
    let mut depth = 0;
    for (i, c) in text[..at].char_indices().rev() {
        match c {
            ')' => depth += 1,
            '(' if depth > 0 => depth -= 1,
            '(' | '{' | ',' | '\n' | '|' | '&' | ':' | '!' if depth == 0 => {
                return skip(text, i + 1, at);
            }
            _ if depth == 0 && is_word(c) => {
                let w = word_at(text, i);
                let starts = !text[..i].chars().next_back().is_some_and(is_word);
                if starts && ["where", "and", "or", "not", "if", "then", "else"].contains(&w) {
                    return skip(text, i + w.len(), at);
                }
            }
            _ => {}
        }
    }
    skip(text, 0, at)
}

fn skip(text: &str, from: usize, to: usize) -> usize {
    from + text[from..to].len() - text[from..to].trim_start().len()
}

fn distance(a: &str, b: &str) -> usize {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.iter().enumerate() {
        let mut corner = i;
        row[0] = i + 1;
        for (j, y) in b.iter().enumerate() {
            let next = (corner + usize::from(x != y)).min(row[j] + 1).min(row[j + 1] + 1);
            corner = std::mem::replace(&mut row[j + 1], next);
        }
    }
    row[b.len()]
}

/// Words of the program and the language that look like `w`, closest first.
fn near<'a>(text: &'a str, w: &str) -> Vec<&'a str> {
    let plain = |s: &str| s.replace('_', "").to_ascii_lowercase();
    let own = text.split(|c| !is_word(c)).filter(|x| x.starts_with(|c: char| !c.is_ascii_digit()));
    let mut found: Vec<_> = own
        .chain(STAGES)
        .chain(["as", "end"])
        .chain(FUNCTIONS)
        .chain(TYPES)
        .filter(|x| *x != w)
        .map(|x| (distance(&plain(x), &plain(w)), distance(x, w), x))
        .filter(|(d, _, x)| *d <= (w.len().max(x.len()) / 3).max(1) && *d < w.len())
        .collect();
    found.sort();
    found.dedup();
    found.into_iter().map(|x| x.2).take(8).collect()
}

/// The names in backticks in a message.
fn quoted(m: &str) -> impl Iterator<Item = &str> {
    m.split('`').skip(1).step_by(2)
}

/// Text in quotes, from `at` to the end of the line, as (start, length, contents).
fn texts(text: &str, at: usize) -> Vec<(usize, usize, &str)> {
    let end = text[at..].find('\n').map_or(text.len(), |i| at + i);
    let marks: Vec<_> = text[at..end].match_indices('"').map(|m| m.0 + at).collect();
    marks.as_chunks::<2>().0.iter().map(|[a, b]| (*a, b + 1 - a, &text[a + 1..*b])).collect()
}

fn candidates(text: &str, at: usize, m: &str) -> Vec<Edit> {
    let mut out = vec![];
    // Whether a value really is a `Weight` is for whoever wrote it to say.
    if m.contains("(…)` needs a") {
        return out;
    }
    let mut edit = |at: usize, len: usize, new: &str| out.push(Edit { at, len, new: new.into() });
    let rest = &text[at..];
    let word = word_at(text, at);
    let line = text[..at].rfind('\n').map_or(0, |i| i + 1);
    let line_end = rest.find('\n').map_or(text.len(), |i| at + i);
    let (before_at, before) = word_before(text, at);
    let gap = text[..at].trim_end().len();
    let named = quoted(m).next().unwrap_or("");

    // Comments and quotes from elsewhere.
    if let Some(i) = text[line..line_end].find("--") {
        edit(line + i, 2, "//");
    }
    for (open, close) in [('\'', '\''), ('“', '”'), ('‘', '’')] {
        if let Some(inner) = rest.strip_prefix(open)
            && let Some(n) = inner.find(close).filter(|n| !inner[..*n].contains(['"', '\n']))
        {
            edit(at, open.len_utf8() + n + close.len_utf8(), &format!("\"{}\"", &inner[..n]));
        }
    }

    // Signs.
    match rest.chars().next() {
        Some('$' | ';') => edit(at, 1, ""),
        Some('#') => edit(at, 1, "//"),
        Some('&') if !rest.starts_with("&&") => edit(at, 1, "&&"),
        Some('=') if !rest.starts_with("==") => {
            edit(at, 1, "==");
            edit(gap, at + 1 - gap, ":");
        }
        Some('=') if rest.starts_with("===") => edit(at, 3, "=="),
        Some('=') if text[..at].ends_with("==") => edit(at, 1, ""),
        Some('>') if text[..at].ends_with('<') => edit(at - 1, 2, "!="),
        Some('(') if ["count", "empty", "first", "distinct"].contains(&before) => {
            if let Some(n) = rest.find(')') {
                edit(at, n + 1, "");
            }
        }
        _ => {}
    }

    // Conditions as SQL writes them.
    let lower = rest[..line_end - at].to_ascii_lowercase();
    if before.eq_ignore_ascii_case("not") {
        let end = condition_end(text, at);
        edit(before_at, at - before_at, "!");
        edit(before_at, end - before_at, &format!("!({})", text[at..end].trim_end()));
    }
    if before.eq_ignore_ascii_case("is") {
        for (sql, ours) in [("not null", "some"), ("not none", "some"), ("not some", "none"), ("null", "none")] {
            if lower.starts_with(sql) {
                edit(at, sql.len(), ours);
            }
        }
    }
    if lower.starts_with("not in ") {
        let (from, end) = (condition_start(text, at), condition_end(text, at));
        let set = skip(text, at + "not in ".len(), text.len());
        match text[set..].starts_with('(').then(|| arguments(text, set)).flatten() {
            Some((values, end)) => edit(from, end - from, &format!("!{}", one_of(text[from..at].trim_end(), &values))),
            None => edit(from, end - from, &format!("!({}{})", &text[from..at], text[at + 4..end].trim_end())),
        }
    }
    if let Some(range) = lower.strip_prefix("between ") {
        let (from, value) = (condition_start(text, at), at + "between ".len());
        let left = text[from..at].trim_end();
        if let Some(n) = range.find(" and ") {
            let high = value + n + " and ".len();
            let end = condition_end(text, high);
            let (a, b) = (text[value..value + n].trim(), text[high..end].trim_end());
            edit(from, end - from, &format!("({left} >= {a} && {left} <= {b})"));
        }
    }
    if m.starts_with("expected `)`")
        && let Some(open) = text[line..at].rfind('(').map(|i| line + i)
        && let (is_in, "in") = word_before(text, open)
        && let Some((values, end)) = arguments(text, open)
    {
        let from = condition_start(text, is_in);
        edit(from, end - from, &one_of(text[from..is_in].trim_end(), &values));
    }

    // Words from elsewhere, here or where the message says.
    let places = [Some(at), Some(named).filter(|n| *n != word).and_then(|n| finds(text, at, n).next())];
    for p in places.into_iter().flatten() {
        let w = word_at(text, p);
        if w.is_empty() {
            continue;
        }
        if w.eq_ignore_ascii_case("asc") {
            edit(text[..p].trim_end().len(), p + 3 - text[..p].trim_end().len(), "");
        }
        for (theirs, ours) in WORDS {
            if text.get(p..p + theirs.len()).is_some_and(|t| t.eq_ignore_ascii_case(theirs))
                && !text[p + theirs.len()..].starts_with(is_word)
            {
                edit(p, theirs.len(), ours);
            }
        }
        if w != w.to_ascii_lowercase() {
            edit(p, w.len(), &w.to_ascii_lowercase());
        }
        if ["coalesce", "ifnull"].contains(&w.to_ascii_lowercase().as_str())
            && let Some((args, end)) = arguments(text, p + w.len())
        {
            edit(p, end - p, &format!("({})", args.join(" ?? ")));
        }
        if AGGREGATES.contains(&w) && !text[..p].trim_end().ends_with('|') {
            edit(p, 0, "rows | ");
        }
    }
    // `sum(price)` in a `select` after `group`, where `price` is the unknown name.
    if let Some(open) = text[line..at].rfind('(').map(|i| line + i)
        && let (p, w) = word_before(text, open)
        && AGGREGATES.contains(&w)
        && !text[..p].trim_end().ends_with('|')
    {
        edit(p, 0, "rows | ");
    }

    // Something left out.
    if m.contains("needs the rows to measure") {
        edit(at, 0, &format!("{word}: rows | "));
        edit(at, 0, "rows | ");
    }
    if STAGES.contains(&word) && m.contains(&format!("`{word}`")) {
        edit(at, 0, "| ");
    }
    if let Some(s) = m.strip_prefix("expected `").and_then(|m| m.split('`').next()) {
        if m.ends_with("the end of the program") {
            edit(text.trim_end().len(), 0, s);
        }
        edit(gap, 0, if s == "=>" { " =>" } else { s });
    }
    if m.starts_with("a computed field needs a name") {
        let end = condition_end(text, at).max(at);
        let last = text[at..line_end].rfind("| ").map(|i| word_at(text, at + i + 2));
        let first = text[at..end].split(|c| !is_word(c)).find(|w| w.starts_with(|c: char| c.is_ascii_alphabetic()));
        for n in last.into_iter().chain(first).chain(["value"]) {
            edit(at, 0, &format!("{n}: "));
        }
    }

    // Layout.
    if m.contains("not tabs") {
        let tabs = text[line..at].to_string();
        edit(line, tabs.len(), &tabs.replace('\t', "  "));
    }
    let indent = &text[line..skip(text, line, at)];
    for n in quoted(m).filter(|n| n.starts_with("end ")) {
        edit(line, 0, &format!("{indent}{n}\n"));
    }
    if m.starts_with("no block ends here") {
        edit(line, (line_end + 1).min(text.len()) - line, "");
    }
    if m.starts_with("this `end` does not match")
        && let Some(w) = quoted(m).nth(1)
        && let Some(p) = text[at + 3..line_end].find(is_word).map(|i| at + 3 + i)
    {
        edit(p, word_at(text, p).len(), w);
    }

    // Values that may be missing.
    if let Some(f) = quoted(m).find_map(|n| n.strip_prefix("?.")) {
        let only = m.contains("only for options");
        for p in finds(text, at, f).take(8) {
            if only && text[..p].ends_with("?.") {
                edit(p - 2, 2, ".");
            } else if !only && text[..p].ends_with('.') && !text[..p].ends_with("?.") {
                edit(p - 1, 1, "?.");
            }
        }
    }
    if m.contains("some(...)")
        && let Some((op, _)) =
            text[at..line_end].match_indices("==").chain(text[at..line_end].match_indices("!=")).min()
    {
        let (left_end, right) = (text[..at + op].trim_end().len(), skip(text, at + op + 2, text.len()));
        let end = right + text[right..condition_end(text, right)].trim_end().len();
        edit(right, end - right, &format!("some({})", &text[right..end]));
        edit(at, left_end.saturating_sub(at), &format!("some({})", &text[at..left_end.max(at)]));
    }

    // Dates, cases and numbers written as text.
    if m.starts_with("cannot compare") || m.contains("must be") || m.starts_with("the default is") {
        for (p, len, t) in texts(text, at) {
            if t.starts_with(|c: char| c.is_ascii_digit()) {
                edit(p, len, t);
                edit(p, len, &format!("@{t}"));
                edit(p, len, &format!("@{}Z", t.replace(' ', "T")));
            } else if t.chars().all(is_word) && !t.is_empty() {
                for case in std::iter::once(t).chain(near(text, t)) {
                    edit(p, len, case);
                }
            }
        }
    }

    if m.contains("is both a field") {
        edit(at, 0, "this.");
        edit(at, 0, "db.");
    }

    // Misspelled names.
    let unknown = ["unknown ", "no field", "no table", "no function", "is not a case"];
    if unknown.iter().any(|u| m.contains(u)) || m.contains("has no field") {
        let names = if m.contains("has no field") { quoted(m).nth(1) } else { Some(named) };
        for n in names.into_iter().chain(m.contains(" in `").then(|| quoted(m).nth(1)).flatten()) {
            // A case in a `match` is reported where its result starts.
            let from = if m.contains("is not a case") { line } else { at };
            for p in finds(text, from, n).take(3) {
                near(text, n).into_iter().for_each(|w| edit(p, n.len(), w));
            }
        }
    }
    if m.contains("after the query") && !word.is_empty() {
        near(text, before).into_iter().for_each(|w| edit(before_at, before.len(), w));
    }
    out
}

fn one_of(left: &str, values: &[&str]) -> String {
    let any: Vec<_> = values.iter().map(|v| format!("{left} == {v}")).collect();
    format!("({})", any.join(" || "))
}

/// The arguments of a call whose `(` is at `at`, and where it ends.
fn arguments(text: &str, at: usize) -> Option<(Vec<&str>, usize)> {
    let (mut depth, mut from, mut out) = (0, at + 1, vec![]);
    for (i, c) in text[at..].char_indices() {
        match c {
            '(' | '{' => depth += 1,
            ')' | '}' if depth > 1 => depth -= 1,
            ')' => {
                out.push(text[from..at + i].trim());
                return Some((out, at + i + 1));
            }
            ',' if depth == 1 => {
                out.push(text[from..at + i].trim());
                from = at + i + 1;
            }
            _ if depth == 0 => return None,
            _ => {}
        }
    }
    None
}

/// Advice for habits from SQL that no small edit can turn into Rustle.
fn help(text: &str, at: usize, start: usize, m: &str) -> Option<String> {
    let word = word_at(text, at).to_ascii_lowercase();
    let first = text[start..].lines().map(str::trim).find(|l| !l.is_empty() && !l.starts_with("//")).unwrap_or("");
    let first = word_at(first, 0).to_ascii_lowercase();
    if ["select", "with", "insert", "update", "delete", "create"].contains(&first.as_str()) && at >= start {
        let read = "this looks like SQL; a Rustle query starts from a table, as in `orders | where … | select { … }`";
        let write = "Rustle only reads; it can't change data";
        return Some(if ["select", "with"].contains(&first.as_str()) { read } else { write }.into());
    }
    let named = quoted(m).next().unwrap_or("").to_ascii_lowercase();
    for w in [&word, &named] {
        let h = match w.as_str() {
            "join" | "inner" | "left" | "outer" | "on" => {
                "there is no join; follow a reference, as in `customer.name`, or a `many` field, as in `this.items`"
            }
            "case" | "when" => "write `if a then b else c`, or `match status { Paid => …, Placed => … }`",
            "like" | "ilike" => "use `like(text, \"a%b\")`, or `contains`, `starts_with` or `ends_with`",
            "exists" => "ask if a set has rows with `!(items | empty)`, or `items | any(qty > 1)`",
            "over" | "partition" | "row_number" | "rank" => {
                "nest the rows instead: `group k | select { k, top: rows | sort x desc | take 3 }`; \
                 `rank as r` and `number as n` add places to a sorted list, `scan` keeps a running total and `lag as prev` reaches the row before"
            }
            "cast" => {
                "an Int works wherever a Decimal is expected; `int(text)` and `decimal(text, 2)` read a number, `text(number)` writes one"
            }
            "offset" => "write `sort id | skip 20 | take 10`; `where id > last` is faster for far pages",
            _ => continue,
        };
        return Some(h.into());
    }
    if let Some(t) = m.starts_with("cannot compare").then(|| quoted(m).find_map(|n| n.strip_prefix("Id<"))).flatten() {
        let t = t.trim_end_matches(['?', '>']);
        return Some(format!("an id never mixes with other values; take it as a parameter, `param wanted: {t}`"));
    }
    if m.starts_with("cannot look for") {
        let h =
            "`in` looks for a record in a set of records, as in `{ c: city } in (db.customers | select { c: city })`";
        return Some(h.into());
    }
    if m.starts_with("no function") {
        return Some(format!("the functions are {}", FUNCTIONS.join(", ")));
    }
    if m.contains("first") && m.contains("sorted list") {
        return Some("a set has no order, so say which row comes first with `sort`".into());
    }
    None
}
