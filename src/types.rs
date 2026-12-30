//! `rustle types`: the results and parameters of queries as types in TypeScript, Python and Rust.
//!
//! What `rustle run` prints decides everything here: one JSON object per row, with dates as text and every digit of a
//! decimal. The types say what a query always gives, so a wrong field name is found before the program runs.
use crate::check::{Checked, Record, Schema, Ty};
use std::collections::{HashMap, HashSet};
use std::fmt::Write;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Language {
    TypeScript,
    Python,
    Rust,
}

impl Language {
    pub fn named(s: &str) -> Option<Language> {
        Some(match s.to_ascii_lowercase().as_str() {
            "typescript" | "ts" => Language::TypeScript,
            "python" | "py" => Language::Python,
            "rust" | "rs" => Language::Rust,
            _ => return None,
        })
    }
}

/// A type as JSON has it. Names are those of the types to write.
#[derive(Clone, Debug, PartialEq)]
enum Kind {
    Bool,
    Int,
    Decimal,
    Text,
    Date,
    Instant,
    Duration,
    Json,
    Vector,
    /// An id of which the schema only says that it is one, so it can be a number or a text.
    Id,
    /// Always missing.
    Null,
    Named(String),
    Maybe(Box<Kind>),
    Many(Box<Kind>),
}

enum Body {
    /// One of these words.
    Cases(Vec<String>),
    Fields(Vec<(String, Kind)>),
    /// The same for a query's parameters. Those that are `Maybe` can be left out.
    Params(Vec<(String, Kind)>),
}

struct Type {
    name: String,
    about: String,
    body: Body,
}

/// Names that mean something else in one of the languages. All avoid the same ones, so that a type has one name.
const TAKEN: &str = "Any Array Boolean Date Debug Decimal Default Deserialize Err Error False Function Id Instant Json \
    Literal Map None Null Number Object Ok Option Promise Record Result Self Serialize Set Some String Symbol True Union \
    Vec Vector";

struct Writer {
    types: Vec<Type>,
    names: HashSet<String>,
    /// The name of an enum or a table's row by all it holds, because two queries can each declare their own.
    known: HashMap<String, String>,
}

/// `top sellers` as `TopSellers`.
fn pascal(s: &str) -> String {
    let mut out = String::new();
    for word in s.split(|c: char| !c.is_ascii_alphanumeric()).filter(|w| !w.is_empty()) {
        out.push(word.as_bytes()[0].to_ascii_uppercase() as char);
        out += &word[1..];
    }
    if out.starts_with(|c: char| !c.is_ascii_alphabetic()) || out.is_empty() {
        out.insert(0, 'Q');
    }
    out
}

/// `name`, or with something after it that makes it new.
fn fresh(names: &mut HashSet<String>, name: String, otherwise: &str) -> String {
    let more = (2..).map(|n| format!("{name}{n}"));
    let all = [name.clone(), format!("{name}{otherwise}")].into_iter().chain(more);
    let new = all.into_iter().find(|n| !names.contains(n)).unwrap();
    names.insert(new.clone());
    new
}

/// The fields that a row is printed with.
fn printed(r: Record) -> Vec<(String, Ty)> {
    r.fields.into_iter().filter(|f| !r.virt.contains(&f.0)).collect()
}

impl Writer {
    fn cases(&mut self, schema: &Schema, e: &str) -> String {
        let cases = schema.cases(e).to_vec();
        let key = format!("{e} {cases:?}");
        if let Some(n) = self.known.get(&key) {
            return n.clone();
        }
        let name = fresh(&mut self.names, pascal(e), "Kind");
        self.known.insert(key, name.clone());
        self.types.push(Type { name: name.clone(), about: String::new(), body: Body::Cases(cases) });
        name
    }

    fn fields(&mut self, schema: &Schema, name: &str, fields: Vec<(String, Ty)>) -> Vec<(String, Kind)> {
        fields.into_iter().map(|(n, t)| (n.clone(), self.kind(schema, &t, &format!("{name}{}", pascal(&n))))).collect()
    }

    /// `name` is for a record without a name of its own.
    fn kind(&mut self, schema: &Schema, ty: &Ty, name: &str) -> Kind {
        match ty {
            Ty::Bool => Kind::Bool,
            Ty::Int | Ty::Auto => Kind::Int,
            Ty::Decimal => Kind::Decimal,
            Ty::Text => Kind::Text,
            Ty::Date => Kind::Date,
            Ty::Instant => Kind::Instant,
            Ty::Duration => Kind::Duration,
            Ty::Json => Kind::Json,
            Ty::Vector => Kind::Vector,
            Ty::Never => Kind::Null,
            Ty::Named(_, t) => self.kind(schema, t, name),
            Ty::Enum(e) => Kind::Named(self.cases(schema, e)),
            Ty::Id(t) | Ty::Loose(t) => {
                let key = schema.table(t).and_then(|t| match &t.key[..] {
                    [k] => t.fields.iter().find(|f| f.0 == *k),
                    _ => None,
                });
                match key {
                    // A key can point at another table, whose key says what it is.
                    Some((_, k)) if !matches!(k, Ty::Id(own) if own == t) => self.kind(schema, k, name),
                    _ => Kind::Id,
                }
            }
            Ty::Option(t) => match self.kind(schema, t, name) {
                // JSON has one `null`, whatever is missing.
                k @ (Kind::Maybe(_) | Kind::Null) => k,
                k => Kind::Maybe(k.into()),
            },
            Ty::Coll(c) => Kind::Many(self.kind(schema, &c.elem, name).into()),
            Ty::Row(t) => {
                let fields = printed(schema.record(ty).unwrap());
                let key = format!("{t} {fields:?} {:?}", schema.enums);
                if let Some(n) = self.known.get(&key) {
                    return Kind::Named(n.clone());
                }
                let name = fresh(&mut self.names, pascal(t), "Row");
                self.known.insert(key, name.clone());
                self.record(schema, name, format!("A row of the table `{t}`."), fields)
            }
            Ty::Record(r) => {
                let name = fresh(&mut self.names, name.into(), "Row");
                self.record(schema, name, String::new(), printed(r.clone()))
            }
        }
    }

    fn record(&mut self, schema: &Schema, name: String, about: String, fields: Vec<(String, Ty)>) -> Kind {
        let fields = self.fields(schema, &name, fields);
        self.types.push(Type { name: name.clone(), about, body: Body::Fields(fields) });
        Kind::Named(name)
    }
}

/// Types for these queries, each with the name of its file, as one file to save beside the program that uses them.
pub fn write(language: Language, queries: &[(String, Checked)]) -> String {
    let mut w = Writer { types: vec![], names: TAKEN.split(' ').map(String::from).collect(), known: HashMap::new() };
    // Enums keep their name, and queries come next, so that what is nested in one can't change what another is called.
    for (_, q) in queries {
        for (e, _) in &q.schema.enums {
            w.cases(&q.schema, e);
        }
    }
    let stem = |file: &str| file.strip_suffix(".rustle").unwrap_or(file).to_string();
    let named: Vec<_> = queries
        .iter()
        .map(|(file, _)| {
            let name = fresh(&mut w.names, pascal(&stem(file)), "Row");
            let params = fresh(&mut w.names, format!("{name}Params"), "Given");
            (name, params)
        })
        .collect();
    let mut tops = vec![];
    for ((file, q), (name, params)) in queries.iter().zip(named) {
        let file: String =
            file.chars().map(|c| if c.is_alphanumeric() || " ._-".contains(c) { c } else { '_' }).collect();
        // `rustle run` prints a line for each element, and calls it `value` if it has no fields itself.
        let (rows, ty) = if let Ty::Coll(c) = &q.ty { ("A row", &c.elem) } else { ("The result", &q.ty) };
        let fields = q.schema.record(ty).map_or_else(|| vec![("value".into(), ty.clone())], printed);
        w.record(&q.schema, name.clone(), format!("{rows} of `{file}`."), fields);
        tops.push((name.clone(), stem(&file)));
        if !q.params.is_empty() {
            let given = q
                .params
                .iter()
                .map(|(n, t, default)| (n.clone(), if default.is_some() { t.clone().opt() } else { t.clone() }));
            let given = given.collect();
            let given = w.fields(&q.schema, &params, given);
            w.types.push(Type {
                name: params,
                about: format!("The parameters of `{file}`."),
                body: Body::Params(given),
            });
        }
    }
    // An enum nobody uses would only be noise.
    let used: HashSet<String> = w.types.iter().flat_map(kinds).filter_map(|k| name(k).cloned()).collect();
    w.types.retain(|t| !matches!(t.body, Body::Cases(_)) || used.contains(&t.name));
    match language {
        Language::TypeScript => typescript(&w.types),
        Language::Python => python(&w.types, &tops),
        Language::Rust => rust(&w.types),
    }
}

fn kinds(t: &Type) -> Vec<&Kind> {
    match &t.body {
        Body::Cases(_) => vec![],
        Body::Fields(f) | Body::Params(f) => f.iter().map(|f| f.1.core()).collect(),
    }
}

fn name(k: &Kind) -> Option<&String> {
    if let Kind::Named(n) = k { Some(n) } else { None }
}

impl Kind {
    /// Without what it is wrapped in.
    fn core(&self) -> &Kind {
        match self {
            Kind::Maybe(k) | Kind::Many(k) => k.core(),
            k => k,
        }
    }
}

const WARNING: &str = "Written by `rustle types`. Run it again after changing a query, instead of editing this file.";

fn typescript(types: &[Type]) -> String {
    fn of(k: &Kind) -> String {
        match k {
            Kind::Bool => "boolean".into(),
            Kind::Int | Kind::Decimal => "number".into(),
            Kind::Text | Kind::Date | Kind::Instant | Kind::Duration => "string".into(),
            Kind::Json => "unknown".into(),
            Kind::Vector => "number[]".into(),
            Kind::Id => "number | string".into(),
            Kind::Null => "null".into(),
            Kind::Named(n) => n.clone(),
            // `unknown` already includes it.
            Kind::Maybe(k) if **k == Kind::Json => of(k),
            Kind::Maybe(k) => format!("{} | null", of(k)),
            Kind::Many(k) if matches!(**k, Kind::Maybe(_) | Kind::Id) => format!("({})[]", of(k)),
            Kind::Many(k) => format!("{}[]", of(k)),
        }
    }
    // What a plain string or number stands for.
    let note = |k: &Kind| match k.core() {
        Kind::Date => " // a date, such as 2026-01-31",
        Kind::Instant => " // a time, such as 2026-01-31T09:30:00Z",
        Kind::Duration => " // a duration, such as PT86400S",
        Kind::Decimal => " // a decimal",
        _ => "",
    };
    let mut out = format!("// {WARNING}\n");
    let all: Vec<&Kind> = types.iter().flat_map(kinds).collect();
    if all.iter().any(|k| matches!(k, Kind::Decimal | Kind::Int)) {
        out += "// `JSON.parse` keeps about 15 digits of a number. Where that isn't enough, use a parser that keeps them all.\n";
    }
    for t in types {
        out.push('\n');
        if !t.about.is_empty() {
            writeln!(out, "/** {} */", t.about).unwrap();
        }
        match &t.body {
            Body::Cases(c) => {
                let c: Vec<_> = c.iter().map(|c| format!("\"{c}\"")).collect();
                writeln!(out, "export type {} = {};", t.name, c.join(" | ")).unwrap();
            }
            Body::Fields(fields) => {
                writeln!(out, "export interface {} {{", t.name).unwrap();
                for (n, k) in fields {
                    writeln!(out, "  {n}: {};{}", of(k), note(k)).unwrap();
                }
                out += "}\n";
            }
            Body::Params(fields) => {
                writeln!(out, "export interface {} {{", t.name).unwrap();
                for (n, k) in fields {
                    let (mark, k) = if let Kind::Maybe(k) = k { ("?", &**k) } else { ("", k) };
                    writeln!(out, "  {n}{mark}: {};{}", of(k), note(k)).unwrap();
                }
                out += "}\n";
            }
        }
    }
    out
}

/// A field's name where some names are taken, by the language or by other fields.
fn field(names: &mut HashSet<String>, name: &str, taken: impl Fn(&str) -> bool) -> String {
    let mut new = name.to_string();
    while taken(&new) || names.contains(&new) {
        new.push('_');
    }
    names.insert(new.clone());
    new
}

fn python(types: &[Type], tops: &[(String, String)]) -> String {
    const WORDS: &str = "and as assert async await break class continue def del elif else except finally for from \
        global if import in is lambda nonlocal not or pass raise return try while with yield bool float int list str";
    fn of(k: &Kind) -> String {
        match k {
            Kind::Bool => "bool".into(),
            Kind::Int => "int".into(),
            Kind::Decimal => "Decimal".into(),
            Kind::Text | Kind::Duration => "str".into(),
            Kind::Date => "Date".into(),
            Kind::Instant => "Instant".into(),
            Kind::Json => "Any".into(),
            Kind::Vector => "list[float]".into(),
            Kind::Id => "Id".into(),
            Kind::Null => "None".into(),
            Kind::Named(n) => n.clone(),
            Kind::Maybe(k) if **k == Kind::Json => of(k),
            Kind::Maybe(k) => format!("{} | None", of(k)),
            Kind::Many(k) => format!("list[{}]", of(k)),
        }
    }
    let records: HashSet<&str> =
        types.iter().filter(|t| matches!(t.body, Body::Fields(_))).map(|t| t.name.as_str()).collect();
    // Makes a value from what `json` read, or gives nothing if that is the value.
    fn make(k: &Kind, x: &str, deep: usize, records: &HashSet<&str>) -> Option<String> {
        Some(match k {
            Kind::Decimal => format!("Decimal({x})"),
            Kind::Date => format!("Date.fromisoformat({x})"),
            Kind::Instant => format!("_instant({x})"),
            Kind::Vector => format!("[float(v) for v in {x}]"),
            Kind::Named(n) if records.contains(n.as_str()) => format!("_{n}({x})"),
            Kind::Maybe(k) => format!("None if {x} is None else {}", make(k, x, deep, records)?),
            Kind::Many(k) => {
                let v = format!("v{deep}");
                format!("[{} for {v} in {x}]", make(k, &v, deep + 1, records)?)
            }
            _ => return None,
        })
    }
    let all: Vec<&Kind> = types.iter().flat_map(kinds).collect();
    let has = |k: Kind| all.contains(&&k);
    let cases = types.iter().any(|t| matches!(t.body, Body::Cases(_)));
    let typing = [("Any", true), ("Literal", cases), ("Union", has(Kind::Id))];
    let typing: Vec<_> = typing.iter().filter(|t| t.1).map(|t| t.0).collect();
    let mut out = format!("\"\"\"{WARNING}\"\"\"\nfrom __future__ import annotations\n\n");
    if has(Kind::Date) || has(Kind::Instant) {
        out += "import datetime\n";
    }
    write!(out, "import json\nfrom dataclasses import dataclass\nfrom decimal import Decimal\n").unwrap();
    writeln!(out, "from typing import {}\n", typing.join(", ")).unwrap();
    for (kind, line) in [
        (Kind::Date, "Date = datetime.date"),
        (Kind::Instant, "Instant = datetime.datetime"),
        (Kind::Id, "Id = Union[int, str]"),
    ] {
        if has(kind) {
            writeln!(out, "{line}").unwrap();
        }
    }
    // A field called `str` would change what `str` means for the fields after it.
    let taken = |n: &str| {
        WORDS.split(' ').any(|w| w == n) || TAKEN.split(' ').any(|w| w == n) || types.iter().any(|t| t.name == n)
    };
    let mut makers = String::new();
    for t in types {
        let (fields, params) = match &t.body {
            Body::Cases(c) => {
                let c: Vec<_> = c.iter().map(|c| format!("\"{c}\"")).collect();
                writeln!(out, "{} = Literal[{}]", t.name, c.join(", ")).unwrap();
                continue;
            }
            Body::Fields(f) => (f, false),
            Body::Params(f) => (f, true),
        };
        write!(out, "\n\n@dataclass(frozen=True)\nclass {}:\n", t.name).unwrap();
        if !t.about.is_empty() {
            writeln!(out, "    \"\"\"{}\"\"\"\n", t.about).unwrap();
        }
        let mut names = HashSet::new();
        // Python would rename one that starts with two underscores.
        let fields: Vec<_> = fields
            .iter()
            .map(|(n, k)| {
                let own = if n.starts_with("__") { format!("x{n}") } else { n.clone() };
                (n, field(&mut names, &own, taken), k)
            })
            .collect();
        // Those with a default come last.
        let (last, first): (Vec<_>, Vec<_>) = fields.iter().partition(|f| params && matches!(f.2, Kind::Maybe(_)));
        for (_, own, k) in first {
            writeln!(out, "    {own}: {}", of(k)).unwrap();
        }
        for (_, own, k) in last {
            writeln!(out, "    {own}: {} = None", of(k)).unwrap();
        }
        if fields.is_empty() {
            out += "    pass\n";
        }
        if !params {
            write!(makers, "\n\ndef _{}(x: Any) -> {}:\n    return {}(\n", t.name, t.name, t.name).unwrap();
            for (n, own, k) in fields {
                let x = format!("x[\"{n}\"]");
                writeln!(makers, "        {own}={},", make(k, &x, 0, &records).unwrap_or(x)).unwrap();
            }
            makers += "    )\n";
        }
    }
    out += &makers;
    if has(Kind::Instant) {
        out += "\n\ndef _instant(x: str) -> Instant:\n    \
            return Instant.fromisoformat(x.replace(\"Z\", \"+00:00\"))\n";
    }
    let mut names = HashSet::new();
    for (name, file) in tops {
        let words: String =
            file.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '_' }).collect();
        let read = fresh(&mut names, format!("read_{}", words.trim_matches('_')), "_row");
        write!(
            out,
            "\n\ndef {read}(line: str | bytes) -> {name}:\n    \"\"\"Reads one line that `rustle run` printed.\"\"\"\n    \
             return _{name}(json.loads(line, parse_float=Decimal))\n"
        )
        .unwrap();
    }
    out
}

fn rust(types: &[Type]) -> String {
    const WORDS: &str = "abstract as async await become box break const continue do dyn else enum extern false final fn \
        for gen if impl in let loop macro match mod move mut override priv pub ref return static struct trait true try \
        type typeof unsafe unsized use virtual where while yield";
    fn of(k: &Kind) -> String {
        match k {
            Kind::Bool => "bool".into(),
            Kind::Int => "i64".into(),
            Kind::Decimal => "Decimal".into(),
            Kind::Text | Kind::Duration => "String".into(),
            Kind::Date => "Date".into(),
            Kind::Instant => "Instant".into(),
            Kind::Json => "Json".into(),
            Kind::Vector => "Vec<f64>".into(),
            Kind::Id => "Id".into(),
            Kind::Null => "()".into(),
            Kind::Named(n) => n.clone(),
            Kind::Maybe(k) => format!("Option<{}>", of(k)),
            Kind::Many(k) => format!("Vec<{}>", of(k)),
        }
    }
    // As the language wants a name, and whether JSON has another one.
    let own = |names: &mut HashSet<String>, n: &str| {
        let new = field(names, n, |n| matches!(n, "self" | "Self" | "super" | "crate" | "_"));
        let raw = if WORDS.split(' ').any(|w| w == new) { format!("r#{new}") } else { new.clone() };
        (raw, new != n)
    };
    let all: Vec<&Kind> = types.iter().flat_map(kinds).collect();
    let has = |k: Kind| all.contains(&&k);
    let mut out = format!("//! {WARNING}\n//!\n//! It needs these in `Cargo.toml`:\n//!\n//! ```toml\n");
    out += "//! serde = { version = \"1\", features = [\"derive\"] }\n";
    out += if has(Kind::Decimal) {
        "//! serde_json = { version = \"1\", features = [\"arbitrary_precision\"] }\n\
         //! rust_decimal = { version = \"1\", features = [\"serde-arbitrary-precision\", \"serde-float\"] }\n"
    } else {
        "//! serde_json = \"1\"\n"
    };
    if has(Kind::Date) || has(Kind::Instant) {
        out += "//! chrono = { version = \"0.4\", features = [\"serde\"] }\n";
    }
    out += "//! ```\n";
    if has(Kind::Decimal) {
        out += "//!\n//! `Decimal` holds 28 digits. Reading a number with more fails.\n";
    }
    out += "#![allow(dead_code, non_camel_case_types, non_snake_case)]\nuse serde::{Deserialize, Serialize};\n\n";
    for (kind, line) in [
        (Kind::Decimal, "pub type Decimal = rust_decimal::Decimal;"),
        (Kind::Date, "pub type Date = chrono::NaiveDate;"),
        (Kind::Instant, "pub type Instant = chrono::DateTime<chrono::Utc>;"),
        (Kind::Json, "pub type Json = serde_json::Value;"),
    ] {
        if has(kind) {
            writeln!(out, "{line}").unwrap();
        }
    }
    let derive = "#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]";
    let small = "#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]";
    if has(Kind::Id) {
        out += ID;
    }
    for t in types {
        out.push('\n');
        if !t.about.is_empty() {
            writeln!(out, "/// {}", t.about).unwrap();
        }
        let mut names = HashSet::new();
        let (fields, params) = match &t.body {
            Body::Cases(cases) => {
                writeln!(out, "{small}\npub enum {} {{", t.name).unwrap();
                for c in cases {
                    let (new, renamed) = own(&mut names, c);
                    if renamed {
                        writeln!(out, "    #[serde(rename = \"{c}\")]").unwrap();
                    }
                    writeln!(out, "    {new},").unwrap();
                }
                out += "}\n";
                continue;
            }
            Body::Fields(f) => (f, false),
            Body::Params(f) => (f, true),
        };
        writeln!(out, "{derive}\npub struct {} {{", t.name).unwrap();
        for (n, k) in fields {
            let (new, renamed) = own(&mut names, n);
            if renamed {
                writeln!(out, "    #[serde(rename = \"{n}\")]").unwrap();
            }
            if params && matches!(k, Kind::Maybe(_)) {
                out += "    #[serde(skip_serializing_if = \"Option::is_none\")]\n";
            }
            writeln!(out, "    pub {new}: {},", of(k)).unwrap();
        }
        out += "}\n";
    }
    out
}

const ID: &str = r#"
/// An id, which is a number or a text. A schema that says `key id: Int` or `key id: Text` settles which.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged, try_from = "serde_json::Value")]
pub enum Id {
    Number(i64),
    Text(String),
}

impl TryFrom<serde_json::Value> for Id {
    type Error = String;
    fn try_from(v: serde_json::Value) -> Result<Id, String> {
        match v {
            serde_json::Value::String(s) => Ok(Id::Text(s)),
            v => v.as_i64().map(Id::Number).ok_or_else(|| format!("{v} is not an id")),
        }
    }
}
"#;
