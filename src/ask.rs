//! Asks a model about rows, and saves its answers as a table.
//!
//! Every answer goes into a log beside the table, `moods.asked.jsonl`, as soon as it arrives, under a fingerprint of
//! exactly what the model was sent. So nothing is asked twice, a run that stops halfway loses nothing, and going back to
//! an earlier question costs nothing. The table is written from the log: the answers for the rows there are now.
use crate::check::{Ask, Checked, Rules, Schema, Ty};
use crate::error::{Error, Result};
use crate::store::{Store, remote};
use crate::syntax::literal::parse_date;
use crate::{Database, pipe, short, write_json};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

/// More questions than this need a yes.
const MANY: usize = 1000;
/// So many failures in a row mean that the command doesn't work.
const HOPELESS: usize = 10;

/// How to reach a model. This comes from whoever runs Rustle, never from the schema.
#[derive(Clone, Debug)]
pub struct Model {
    /// It gets one question as JSON on standard input, and prints the answers as a JSON object.
    pub command: String,
    /// Ask at most this often. Without it, more than 1,000 questions are refused.
    pub at_most: Option<usize>,
    /// How many commands run at the same time.
    pub at_once: usize,
}

/// How a table of answers stands.
#[derive(Clone, Debug, Default)]
pub struct Asked {
    pub table: String,
    pub file: PathBuf,
    /// Whether the table was written.
    pub saved: bool,
    pub rows: usize,
    /// Rows with an answer now.
    pub answered: usize,
    /// Questions asked in this run, and those among them without a usable answer.
    pub asked: usize,
    pub failed: usize,
    /// Questions still open. Rows that look the same to the model share one.
    pub open: usize,
    /// What the first failure was.
    pub failure: Option<String>,
    /// The next question, just as the command gets it.
    pub example: Option<String>,
}

impl fmt::Display for Asked {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let n = |n: usize, one: &str| format!("{n} {one}{}", if n == 1 { "" } else { "s" });
        write!(f, "{}: {} of {} answered", self.table, self.answered, n(self.rows, "row"))?;
        if self.asked > 0 {
            write!(f, ", {} asked now", n(self.asked, "question"))?;
        }
        if self.failed > 0 {
            write!(f, ", {} without a usable answer", self.failed)?;
        }
        if self.open > 0 {
            write!(f, ", {} still to ask", n(self.open, "question"))?;
        }
        if self.saved { write!(f, "; saved in {}", self.file.display()) } else { Ok(()) }
    }
}

struct Row {
    key: Vec<String>,
    /// What the model is sent, and its fingerprint.
    question: String,
    print: String,
}

impl Database {
    /// Finds the rows that a model should answer something about, asks about the ones without an answer, and saves the
    /// table. With no model it only counts them.
    pub async fn ask(&self, q: &Checked, a: &Ask, model: Option<&Model>) -> Result<Asked> {
        let schema = &q.schema;
        let t = schema.table(&a.table).unwrap();
        let file = self.file(t)?;
        let log = file.with_extension("asked.jsonl");
        if file.exists() && !log.exists() {
            let m = "wasn't made by `rustle ask`, which would write over it; move it away, or name another file";
            return Err(Error::Data(format!("{} {m}", file.display())));
        }
        let rows = self.rows(q, a).await?;
        let (mut known, failed) = read(&log, schema, a)?;
        let mut done = Asked { table: a.table.clone(), file, rows: rows.len(), ..Asked::default() };

        let mut seen = HashSet::new();
        let mut open: Vec<&Row> =
            rows.iter().filter(|r| !known.contains_key(&r.print) && seen.insert(&r.print)).collect();
        // Those that failed before come last, or a few hopeless ones would keep every run from getting to the others.
        open.sort_by_key(|r| failed.get(&r.print));
        done.example = open.first().map(|r| r.question.clone());
        let total = open.len();
        if let Some(model) = model {
            if model.at_most.is_none() && total > MANY {
                return Err(Error::Usage(format!(
                    "`{}` has {total} questions to ask, which may cost a lot; allow it with `--at-most {total}`, or give \
                     a smaller number to try some first",
                    a.table
                )));
            }
            open.truncate(model.at_most.unwrap_or(MANY));
            if !open.is_empty() {
                put(&log, schema, a, model, &open, &mut known, &mut done)?;
            }
        }
        done.open = total - (done.asked - done.failed);
        done.answered = rows.iter().filter(|r| known.contains_key(&r.print)).count();
        // With no answer at all there is nothing better than what stood there.
        if model.is_some() && (done.answered > 0 || rows.is_empty()) {
            // The log marks the table as ours.
            File::options().append(true).create(true).open(&log).map_err(|e| bad(&log, e))?;
            save(&done.file, t, a, &rows, &known)?;
            done.saved = true;
        }
        Ok(done)
    }

    /// Where the answers are saved.
    fn file(&self, t: &crate::check::Table) -> Result<PathBuf> {
        let mut folders =
            self.places.iter().filter(|p| !p.to_str().is_some_and(remote::is_database)).collect::<Vec<_>>();
        let found: Vec<_> = folders.iter().filter_map(|d| Store::find(d, t)).collect();
        folders.truncate(1);
        let file = match (&found[..], &folders[..]) {
            ([f], _) => f.clone(),
            ([], [d]) => d.join(t.from.clone().unwrap_or(format!("{}.csv", t.name))),
            ([], _) => {
                let m = "the answers are saved as a file, so give a folder for them as well, as in `--data .`";
                return Err(Error::Usage(m.into()));
            }
            _ => return Err(Error::Data(format!("table `{}` is in several places", t.name))),
        };
        if file.extension().is_none_or(|x| x != "csv") {
            return Err(Error::Unsupported(format!("saving answers in {}; use a .csv file", file.display())));
        }
        Ok(file)
    }

    /// The rows to ask about, in the order of their keys.
    async fn rows(&self, q: &Checked, a: &Ask) -> Result<Vec<Row>> {
        let schema = &q.schema;
        let t = schema.table(&a.table).unwrap();
        let every = Checked {
            schema: schema.clone(),
            params: vec![],
            ty: a.ty.clone(),
            shown: a.ty.clone(),
            main: a.rows.clone(),
            metrics: vec![],
            asking: vec![],
            // The answers are for everyone, and hidden along with the rows they are about.
            rules: Rules::default(),
            asks: vec![],
            tests: vec![],
        };
        let given = HashMap::new();
        self.anew();
        let plan = self.planned(&every, &given, (&every.main, &every.ty, &[]), self.check, Some(&a.table));
        let plan = self.engine.budget.keep(plan).await?;
        let mut lines = vec![];
        self.run(plan, |b| write_json(&b, &mut lines)).await?;
        let lines = String::from_utf8(lines).expect("JSON is valid text");

        let head = format!("{{\"question\":{},\"row\":{{", quoted(&a.question));
        let tail = format!("}},\"answer\":{}}}", form(schema, &a.answers));
        let (mut rows, mut keys) = (vec![], HashSet::new());
        for line in lines.lines() {
            let parts: HashMap<String, &str> = parts(line).map(|(n, v)| (text(n), v)).collect();
            let key: Vec<String> = t.key.iter().map(|k| text(parts[k])).collect();
            if key.iter().any(|k| k.contains(['\n', '\r']) || k.is_empty()) {
                let m = format!("`{}`: the key {:?} is empty or has a line break in it", a.table, key.join(", "));
                return Err(Error::Data(m));
            }
            if !keys.insert(key.clone()) {
                let m = format!("`{}`: there are two rows to ask about with the key {}", a.table, key.join(", "));
                return Err(Error::Data(m));
            }
            let shown = a.shown.iter().map(|(n, ty)| format!("{}:{}", quoted(n), settled(schema, ty, parts[n])));
            let question = format!("{head}{}{tail}", shown.collect::<Vec<_>>().join(","));
            let print = Sha256::digest(&question).iter().map(|b| format!("{b:02x}")).collect();
            rows.push(Row { key, question, print });
        }
        rows.sort_by_cached_key(|r| r.key.iter().map(|k| (k.parse::<i64>().ok(), k.clone())).collect::<Vec<_>>());
        Ok(rows)
    }
}

fn bad(p: &Path, e: std::io::Error) -> Error {
    Error::Data(format!("can't use {}: {e}", p.display()))
}
fn quoted(s: &str) -> String {
    Value::from(s).to_string()
}
/// A JSON value as plain text: the text itself, or a number the way it was written.
fn text(json: &str) -> String {
    serde_json::from_str::<String>(json).unwrap_or(json.into())
}

/// The parts of a JSON list or object that is written without spaces, with their names. They stay text, because reading
/// a long decimal would round it.
fn parts(json: &str) -> impl Iterator<Item = (&str, &str)> {
    let mut rest = &json[1..json.len() - 1];
    let object = json.starts_with('{');
    std::iter::from_fn(move || {
        let mut next = |end: u8| {
            let (mut depth, mut inside, mut skip) = (0, false, false);
            let at = rest.bytes().position(|c| {
                match c {
                    _ if skip => skip = false,
                    b'\\' if inside => skip = true,
                    b'"' => inside = !inside,
                    _ if inside => {}
                    b'[' | b'{' => depth += 1,
                    b']' | b'}' => depth -= 1,
                    c => return c == end && depth == 0,
                }
                false
            });
            let (part, after) = at.map_or((rest, ""), |i| (&rest[..i], &rest[i + 1..]));
            rest = after;
            part
        };
        let name = if object { next(b':') } else { "" };
        let value = next(b',');
        (!value.is_empty()).then_some((name, value))
    })
}

/// The same text for the same value: the elements of a set can come in any order.
fn settled(schema: &Schema, ty: &Ty, json: &str) -> String {
    if json == "null" {
        return json.into();
    }
    match ty {
        Ty::Option(t) => settled(schema, t, json),
        Ty::Coll(c) => {
            let mut all: Vec<_> = parts(json).map(|(_, v)| settled(schema, &c.elem, v)).collect();
            if !c.list {
                all.sort();
            }
            format!("[{}]", all.join(","))
        }
        Ty::Row(_) | Ty::Record(_) => {
            let r = schema.record(ty).unwrap();
            let one = |(n, v): (&str, &str)| {
                let of = r.fields.iter().find(|f| f.0 == text(n));
                format!("{n}:{}", of.map_or(v.into(), |f| settled(schema, &f.1, v)))
            };
            format!("{{{}}}", parts(json).map(one).collect::<Vec<_>>().join(","))
        }
        _ => json.into(),
    }
}

/// The JSON Schema of an answer. It is part of the fingerprint, so its text has to stay as it is.
fn form(schema: &Schema, answers: &[(String, Ty)]) -> String {
    fn of(schema: &Schema, ty: &Ty) -> String {
        match ty {
            Ty::Option(t) => format!("{{\"anyOf\":[{},{{\"type\":\"null\"}}]}}", of(schema, t)),
            Ty::Bool => "{\"type\":\"boolean\"}".into(),
            Ty::Int => "{\"type\":\"integer\"}".into(),
            Ty::Decimal => "{\"type\":\"number\"}".into(),
            Ty::Date => "{\"type\":\"string\",\"format\":\"date\"}".into(),
            Ty::Enum(e) => {
                let cases: Vec<_> = schema.cases(e).iter().map(|c| quoted(c)).collect();
                format!("{{\"type\":\"string\",\"enum\":[{}]}}", cases.join(","))
            }
            _ => "{\"type\":\"string\"}".into(),
        }
    }
    let names: Vec<_> = answers.iter().map(|(n, _)| quoted(n)).collect();
    let fields: Vec<_> = answers.iter().map(|(n, t)| format!("{}:{}", quoted(n), of(schema, t))).collect();
    format!(
        "{{\"type\":\"object\",\"properties\":{{{}}},\"required\":[{}],\"additionalProperties\":false}}",
        fields.join(","),
        names.join(",")
    )
}

/// The answers as the table stores them, or what is wrong with them. `None` is a missing value.
fn fit(schema: &Schema, answers: &[(String, Ty)], said: &Value) -> std::result::Result<Vec<Option<String>>, String> {
    let Value::Object(said) = said else {
        return Err(format!("has to print a JSON object, not `{}`", short(&said.to_string())));
    };
    if let Some(n) = said.keys().find(|n| !answers.iter().any(|a| a.0 == **n)) {
        return Err(format!("answered `{n}`, which isn't a field to answer"));
    }
    let one = |(n, ty): &(String, Ty)| {
        let v = said.get(n).ok_or_else(|| format!("left out `{n}`"))?;
        let (plain, optional) = if let Ty::Option(t) = ty { (&**t, true) } else { (ty, false) };
        if optional && v.is_null() {
            return Ok(None);
        }
        let text = match (plain, v) {
            (Ty::Bool, Value::Bool(b)) => Some(b.to_string()),
            // JSON makes no difference between 3 and 3.0.
            (Ty::Int, Value::Number(x)) => {
                let whole = |x: &f64| x.fract() == 0.0 && x.abs() < 9e15;
                x.as_i64().or(x.as_f64().filter(whole).map(|x| x as i64)).map(|x| x.to_string())
            }
            (Ty::Decimal, Value::Number(x)) => {
                // Without an exponent. All answers share the 38 digits of their column, so each half gets 19.
                let x = if x.is_f64() { x.as_f64().unwrap().to_string() } else { x.to_string() };
                let (whole, rest) = x.split_once('.').unwrap_or((&x, ""));
                Some(x.clone()).filter(|_| whole.trim_start_matches('-').len() <= 19 && rest.len() <= 19)
            }
            (Ty::Date, Value::String(s)) => parse_date(s).map(|_| s.clone()),
            (Ty::Enum(e), Value::String(s)) => schema.cases(e).contains(s).then(|| s.clone()),
            // On one line, as every reader of CSV files can take it.
            (Ty::Text, Value::String(s)) => Some(s.split(['\n', '\r']).map(str::trim).collect::<Vec<_>>().join(" ")),
            _ => None,
        };
        let text = text.ok_or_else(|| format!("answered `{n}` with `{}`, not a `{ty}`", short(&v.to_string())))?;
        Ok(Some(text.trim().to_string()))
    };
    answers.iter().map(one).collect()
}

type Known = HashMap<String, Vec<Option<String>>>;

/// The answers in the log, and how often a question had no usable one. A line that was cut off, or that no longer fits,
/// is no answer.
fn read(log: &Path, schema: &Schema, a: &Ask) -> Result<(Known, HashMap<String, usize>)> {
    let mut all = vec![];
    match File::open(log) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Default::default()),
        f => f.and_then(|mut f| f.read_to_end(&mut all)).map_err(|e| bad(log, e))?,
    };
    let (mut known, mut failed) = (Known::new(), HashMap::new());
    for l in all.split(|c| *c == b'\n') {
        let Ok(v) = serde_json::from_slice::<Value>(l) else { continue };
        let Some(print) = v.get("asked").and_then(Value::as_str) else { continue };
        match v.get("answer").map(|x| fit(schema, &a.answers, x)) {
            Some(Ok(x)) => _ = known.insert(print.into(), x),
            _ => *failed.entry(print.into()).or_default() += 1,
        }
    }
    Ok((known, failed))
}

/// Asks the questions, several at once, and keeps each answer as it comes.
fn put(
    log: &Path,
    schema: &Schema,
    a: &Ask,
    model: &Model,
    open: &[&Row],
    known: &mut Known,
    done: &mut Asked,
) -> Result<()> {
    let mut to = File::options().read(true).append(true).create(true).open(log).map_err(|e| bad(log, e))?;
    if to.try_lock().is_err() {
        return Err(Error::Usage(format!("another run is asking about `{}` right now", a.table)));
    }
    // A run that was cut off may have left half a line.
    let mut before = vec![];
    to.read_to_end(&mut before).map_err(|e| bad(log, e))?;
    if before.last().is_some_and(|c| *c != b'\n') {
        to.write_all(b"\n").map_err(|e| bad(log, e))?;
    }
    let ask = |r: &Row| {
        let said = pipe(&model.command, &r.question, None)?;
        let v = serde_json::from_str(&said).map_err(|_| format!("has to print JSON, not `{}`", short(&said)))?;
        fit(schema, &a.answers, &v).map(|fits| (v, fits))
    };
    let next = AtomicUsize::new(0);
    let (send, get) = mpsc::channel();
    let get = Mutex::new(get);
    std::thread::scope(|s| {
        for _ in 0..model.at_once.clamp(1, open.len()) {
            let (send, next, ask) = (send.clone(), &next, &ask);
            s.spawn(move || {
                while let Some(r) = open.get(next.fetch_add(1, Ordering::Relaxed)) {
                    // Models slip up now and then, so each question gets a second try.
                    if send.send((*r, ask(r).or_else(|_| ask(r)))).is_err() {
                        break;
                    }
                }
            });
        }
        drop(send);
        let mut row = 0;
        // Whatever ends this loop early, the threads stop after the question they are at.
        let stop = || next.store(open.len(), Ordering::Relaxed);
        for (r, said) in get.into_inner().unwrap() {
            done.asked += 1;
            let line = match &said {
                Ok((v, _)) => format!("{{\"asked\":\"{}\",\"answer\":{v}}}\n", r.print),
                Err(m) => format!("{{\"asked\":\"{}\",\"failed\":{}}}\n", r.print, quoted(m)),
            };
            if let Err(e) = to.write_all(line.as_bytes()) {
                stop();
                return Err(bad(log, e));
            }
            match said {
                Ok((_, fits)) => {
                    row = 0;
                    known.insert(r.print.clone(), fits);
                }
                Err(m) => {
                    done.failed += 1;
                    row += 1;
                    let about = r.key.join(", ");
                    done.failure.get_or_insert(format!("the `--model` command {m} (asked about {about})"));
                    if row >= HOPELESS {
                        stop();
                    }
                }
            }
        }
        Ok(())
    })
}

/// Writes the table in one step, so that a query sees either the old one or the new one.
fn save(file: &Path, t: &crate::check::Table, a: &Ask, rows: &[Row], known: &Known) -> Result<()> {
    let cell = |s: &str| match s.contains([',', '"']) || s.starts_with(char::is_whitespace) {
        true => format!("\"{}\"", s.replace('"', "\"\"")),
        false => s.to_string(),
    };
    let names = t.key.iter().chain(a.answers.iter().map(|x| &x.0)).map(|n| cell(t.column(n)));
    let mut out = names.collect::<Vec<_>>().join(",") + "\n";
    for r in rows {
        let Some(said) = known.get(&r.print) else { continue };
        let cells = r.key.iter().map(|k| cell(k)).chain(said.iter().map(|x| cell(x.as_deref().unwrap_or(""))));
        out += &cells.collect::<Vec<_>>().join(",");
        out.push('\n');
    }
    let new = file.with_extension("csv.new");
    std::fs::write(&new, out).and_then(|_| std::fs::rename(&new, file)).map_err(|e| bad(file, e))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_json_without_reading_it() {
        let all = |s| parts(s).map(|(n, v)| (n.to_string(), v.to_string())).collect::<Vec<_>>();
        let two = |a: &str, b: &str| (a.to_string(), b.to_string());
        assert_eq!(
            all(r#"{"a":1.50,"b\"}":"x,\"]","c":[1,{"d":2}],"e":{}}"#),
            [two("\"a\"", "1.50"), two(r#""b\"}""#, r#""x,\"]""#), two("\"c\"", "[1,{\"d\":2}]"), two("\"e\"", "{}")]
        );
        assert_eq!(all("[[1,2],3]"), [two("", "[1,2]"), two("", "3")]);
        assert_eq!(all("[]"), []);
        assert_eq!(all("{}"), []);
    }
}
