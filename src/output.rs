//! Results in other forms than JSON: CSV, Parquet, and a table to read.
//!
//! A value is written the same way in all of them, except that a decimal loses the zeros at its end. CSV has no place for
//! a set inside a row, so a query that gives one is refused before it runs. In a table, the rows of such a set take a line
//! each, next to the row they belong to.
use crate::check::{Schema, Ty};
use crate::error::{Error, Result};
use crate::write_json;
use datafusion::arrow::array::*;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, Field, Float32Type, Schema as ArrowSchema, SchemaRef,
};
use datafusion::arrow::util::display::{ArrayFormatter, DurationFormat, FormatOptions};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::file::properties::WriterProperties;
use std::fmt::Write as _;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    /// One object per row.
    Json,
    Csv,
    Parquet,
    /// For people to read.
    Table,
}

impl Format {
    pub fn named(s: &str) -> Option<Format> {
        Some(match s {
            "json" => Format::Json,
            "csv" => Format::Csv,
            "parquet" => Format::Parquet,
            "table" => Format::Table,
            _ => return None,
        })
    }

    /// The format a file's name asks for.
    pub fn of(file: &Path) -> Option<Format> {
        Some(match file.extension()?.to_str()?.to_ascii_lowercase().as_str() {
            "json" | "jsonl" | "ndjson" => Format::Json,
            "csv" => Format::Csv,
            "parquet" => Format::Parquet,
            "txt" => Format::Table,
            _ => return None,
        })
    }

    /// Whether this format can hold what a query gives, by its type.
    pub fn holds(self, schema: &Schema, ty: &Ty) -> Result<()> {
        let row = match ty {
            Ty::Coll(c) => &c.elem,
            t => t,
        };
        match nested(schema, row, "") {
            Some(n) if self == Format::Csv => Err(Error::Usage(format!(
                "CSV has no place for a set inside a row, and `{n}` is one: `flatten` it to give each of its rows a line, \
                 leave it out, or choose json or parquet"
            ))),
            _ => Ok(()),
        }
    }
}

/// The path of the first set inside a row.
fn nested(schema: &Schema, row: &Ty, at: &str) -> Option<String> {
    match row {
        Ty::Option(t) => nested(schema, t, at),
        Ty::Coll(_) => Some(at.to_string()),
        t => {
            let r = schema.record(t)?;
            let shown = r.fields.iter().filter(|f| !r.virt.contains(&f.0));
            shown.into_iter().find_map(|(n, t)| nested(schema, t, &path(at, n)))
        }
    }
}

fn path(at: &str, n: &str) -> String {
    if at.is_empty() { n.to_string() } else { format!("{at}.{n}") }
}

fn engine(e: impl std::fmt::Display) -> Error {
    Error::Engine(e.to_string())
}

/// How a table fits where it is shown.
#[derive(Clone, Copy, Debug, Default)]
pub struct Room {
    /// How many rows to show.
    pub rows: Option<usize>,
    /// How many characters fit on a line. Longer text is cut then, but never a number.
    pub width: Option<usize>,
    /// The bytes that the query may use. A table is put together in memory, so a quarter of this is the most it takes.
    pub memory: Option<usize>,
}

/// Writes the rows of a result as they come.
pub struct Writer<W: Write + Send> {
    to: To<W>,
}

enum To<W: Write + Send> {
    Json(W),
    Csv(W),
    Parquet(Box<ArrowWriter<W>>, SchemaRef),
    Table(W, Table),
}

impl<W: Write + Send> Writer<W> {
    /// `schema` is the one of the plan, for results without rows.
    pub fn new(format: Format, schema: &ArrowSchema, mut out: W, room: Room) -> Result<Writer<W>> {
        let to = match format {
            Format::Json => To::Json(out),
            Format::Csv => {
                let mut names = vec![];
                schema.fields().iter().for_each(|f| flat(f, "", &mut names));
                writeln!(out, "{}", names.join(",")).map_err(said)?;
                To::Csv(out)
            }
            Format::Parquet => {
                let fields: Vec<_> = schema.fields().iter().map(|f| Arc::new(stored(f))).collect();
                let props = WriterProperties::builder().set_compression(Compression::SNAPPY).build();
                let schema = Arc::new(ArrowSchema::new(fields));
                let w = ArrowWriter::try_new(out, schema.clone(), Some(props)).map_err(engine)?;
                To::Parquet(w.into(), schema)
            }
            Format::Table => To::Table(out, Table::new(schema, room)),
        };
        Ok(Writer { to })
    }

    pub fn write(&mut self, b: &RecordBatch) -> Result<()> {
        match &mut self.to {
            To::Json(out) => write_json(b, out),
            To::Csv(out) => csv(b, out),
            To::Parquet(w, schema) => {
                let cols = b.columns().iter().zip(schema.fields()).map(|(c, f)| cast_all(c, f.data_type()));
                let b = RecordBatch::try_new(schema.clone(), cols.collect::<Result<_>>()?).map_err(engine)?;
                w.write(&b).map_err(engine)
            }
            To::Table(_, t) => t.add(b),
        }
    }

    /// Ends the output, and gives back where it went.
    pub fn finish(self) -> Result<W> {
        let mut out = match self.to {
            To::Json(out) | To::Csv(out) => out,
            To::Parquet(w, _) => w.into_inner().map_err(engine)?,
            To::Table(mut out, t) => {
                out.write_all(t.show().as_bytes()).map_err(said)?;
                out
            }
        };
        out.flush().map_err(said)?;
        Ok(out)
    }
}

fn said(e: std::io::Error) -> Error {
    Error::Engine(e.to_string())
}

/// A column as Parquet holds it: JSON is text there.
fn stored(f: &Field) -> Field {
    Field::new(f.name(), stored_type(f.data_type()), true)
}

fn stored_type(t: &DataType) -> DataType {
    match t {
        DataType::Binary => DataType::Utf8,
        DataType::List(f) => DataType::List(Arc::new(stored(f))),
        DataType::Struct(fs) => DataType::Struct(fs.iter().map(|f| Arc::new(stored(f))).collect()),
        t => t.clone(),
    }
}

fn cast_all(a: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    Ok(match to {
        _ if a.data_type() == to => a.clone(),
        DataType::Struct(fs) => {
            let s = a.as_struct();
            let cols = s.columns().iter().zip(fs).map(|(c, f)| cast_all(c, f.data_type())).collect::<Result<_>>()?;
            Arc::new(StructArray::try_new(fs.clone(), cols, s.nulls().cloned()).map_err(engine)?)
        }
        DataType::List(f) => {
            let l = a.as_list::<i32>();
            let values = cast_all(l.values(), f.data_type())?;
            Arc::new(ListArray::try_new(f.clone(), l.offsets().clone(), values, l.nulls().cloned()).map_err(engine)?)
        }
        _ => cast(a, to).map_err(engine)?,
    })
}

/// A list of numbers is a vector, and one value. Any other list is a set.
fn is_vector(t: &DataType) -> bool {
    matches!(t, DataType::List(f) if f.data_type().is_floating())
}

/// The columns a field takes when records inside it are spread out.
fn flat(f: &Field, at: &str, out: &mut Vec<String>) {
    let at = path(at, f.name());
    match f.data_type() {
        DataType::Struct(fs) => fs.iter().for_each(|f| flat(f, &at, out)),
        _ => out.push(at),
    }
}

/// Reads the values of a column as text.
enum Text<'a> {
    Plain(&'a dyn Array, ArrayFormatter<'a>),
    /// With the zeros at its end left out.
    Decimal(&'a dyn Array, ArrayFormatter<'a>),
    Json(&'a BinaryArray),
    Vector(&'a ListArray),
}

impl<'a> Text<'a> {
    fn new(a: &'a dyn Array) -> Result<Text<'a>> {
        const HOW: FormatOptions<'static> = FormatOptions::new().with_duration_format(DurationFormat::ISO8601);
        let plain = || ArrayFormatter::try_new(a, &HOW).map_err(engine);
        Ok(match a.data_type() {
            DataType::Binary => Text::Json(a.as_binary()),
            t if is_vector(t) => Text::Vector(a.as_list()),
            t if t.is_decimal() => Text::Decimal(a, plain()?),
            _ => Text::Plain(a, plain()?),
        })
    }

    /// Adds the value to the text, unless there is none.
    fn put(&self, i: usize, out: &mut String) -> Result<bool> {
        match self {
            Text::Plain(a, _) | Text::Decimal(a, _) if a.is_null(i) => return Ok(false),
            Text::Json(a) if a.is_null(i) => return Ok(false),
            Text::Vector(a) if a.is_null(i) => return Ok(false),
            Text::Plain(_, f) => f.value(i).write(out).map_err(engine)?,
            Text::Decimal(_, f) => {
                let from = out.len();
                f.value(i).write(out).map_err(engine)?;
                if out[from..].contains('.') {
                    out.truncate(from + out[from..].trim_end_matches('0').trim_end_matches('.').len());
                }
            }
            Text::Json(a) => out.push_str(&crate::exec::json::compact(a.value(i))),
            Text::Vector(a) => {
                let v = cast(&a.value(i), &DataType::Float32).map_err(engine)?;
                let v: Vec<Option<f32>> = v.as_primitive::<Float32Type>().iter().collect();
                out.push_str(&serde_json::to_string(&v).map_err(engine)?);
            }
        }
        Ok(true)
    }
}

/// The columns of a batch with the records in it spread out. Where a record is missing, so are its fields.
fn spread(a: &ArrayRef, out: &mut Vec<ArrayRef>) {
    match a.as_struct_opt() {
        Some(s) => s.clone().flatten().1.iter().for_each(|c| spread(c, out)),
        None => out.push(a.clone()),
    }
}

fn csv(b: &RecordBatch, out: &mut impl Write) -> Result<()> {
    let mut cols = vec![];
    b.columns().iter().for_each(|c| spread(c, &mut cols));
    let cols: Vec<_> = cols.iter().map(|c| Text::new(c)).collect::<Result<_>>()?;
    let (mut line, mut cell) = (String::new(), String::new());
    for i in 0..b.num_rows() {
        line.clear();
        for (j, c) in cols.iter().enumerate() {
            if j > 0 {
                line.push(',');
            }
            cell.clear();
            let there = c.put(i, &mut cell)?;
            // Nothing at all is `none`, and quotes with nothing in them are an empty text. A line can't be empty, though:
            // readers skip those.
            let quoted = there && cell.is_empty() || !there && cols.len() == 1;
            if quoted || cell.contains(['"', ',', '\n', '\r']) || cell.starts_with(' ') || cell.ends_with(' ') {
                line.push('"');
                line.push_str(&cell.replace('"', "\"\""));
                line.push('"');
            } else {
                line.push_str(&cell);
            }
        }
        line.push('\n');
        out.write_all(line.as_bytes()).map_err(said)?;
    }
    Ok(())
}

struct Column {
    name: String,
    /// Numbers go to the right, with their points below each other.
    number: bool,
}

/// Rows kept until all are there, to know how wide each column is.
struct Table {
    columns: Vec<Column>,
    /// Each line, with a text per column. An empty one has nothing there.
    lines: Vec<Vec<String>>,
    /// The line each row starts at.
    rows: Vec<usize>,
    more: bool,
    room: Room,
    /// About how much memory the lines take.
    bytes: usize,
}

fn leaves(f: &Field, at: &str, out: &mut Vec<Column>) {
    let at = path(at, f.name());
    match f.data_type() {
        DataType::Struct(fs) => fs.iter().for_each(|f| leaves(f, &at, out)),
        t if is_vector(t) => out.push(Column { name: at, number: false }),
        DataType::List(f) => match f.data_type() {
            DataType::Struct(fs) => fs.iter().for_each(|f| leaves(f, &at, out)),
            t => out.push(Column { name: at, number: t.is_numeric() }),
        },
        t => out.push(Column { name: at, number: t.is_numeric() }),
    }
}

/// How many columns a field takes.
fn width(t: &DataType) -> usize {
    match t {
        DataType::Struct(fs) => fs.iter().map(|f| width(f.data_type())).sum(),
        DataType::List(f) if !is_vector(t) => width(f.data_type()),
        _ => 1,
    }
}

const NONE: &str = "none";

/// Text on one line, that can't be taken for something else or do anything to a terminal.
fn tame(s: String) -> String {
    if s.is_empty() || s == NONE {
        return format!("\"{s}\"");
    }
    let odd = |c: char| {
        c.is_control() || matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    };
    if !s.contains(odd) {
        return s;
    }
    let mut out = String::new();
    for c in s.chars() {
        if odd(c) {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    out
}

/// A duration in days, hours, minutes and seconds.
fn span(micros: i64) -> String {
    let all = micros.unsigned_abs();
    let (days, rest) = (all / 86_400_000_000, all % 86_400_000_000);
    let (seconds, part) = (rest / 1_000_000 % 60, rest % 1_000_000);
    let mut out = vec![];
    for (n, unit) in [(days, "d"), (rest / 3_600_000_000, "h"), (rest / 60_000_000 % 60, "m")] {
        if n > 0 {
            out.push(format!("{n}{unit}"));
        }
    }
    if seconds > 0 || part > 0 || out.is_empty() {
        let part = format!("{part:06}");
        let part = part.trim_end_matches('0');
        out.push(format!("{seconds}{}{part}s", if part.is_empty() { "" } else { "." }));
    }
    format!("{}{}", if micros < 0 { "-" } else { "" }, out.join(" "))
}

impl Table {
    fn new(schema: &ArrowSchema, room: Room) -> Table {
        let mut columns = vec![];
        for f in schema.fields() {
            leaves(f, "", &mut columns);
        }
        Table { columns, lines: vec![], rows: vec![], more: false, room, bytes: 0 }
    }

    fn add(&mut self, b: &RecordBatch) -> Result<()> {
        for i in 0..b.num_rows() {
            if self.room.rows.is_some_and(|n| self.rows.len() >= n) {
                self.more = true;
                return Ok(());
            }
            let top = self.lines.len();
            self.rows.push(top);
            self.line();
            let mut col = 0;
            for c in b.columns() {
                self.put(c, i, top, col)?;
                col += width(c.data_type());
            }
        }
        Ok(())
    }

    fn line(&mut self) {
        self.lines.push(vec![String::new(); self.columns.len()]);
        self.bytes += (self.columns.len() + 1) * size_of::<String>();
    }

    /// Writes a value at a line and column, and returns how many lines it takes.
    fn put(&mut self, a: &ArrayRef, i: usize, line: usize, col: usize) -> Result<usize> {
        while self.lines.len() <= line {
            self.line();
        }
        if let Some(m) = self.room.memory
            && self.bytes > m / 4
        {
            let (m, lines) = (m >> 20, self.lines.len());
            return Err(Error::Engine(format!(
                "a table with more than {lines} lines doesn't fit in the {m} MB this query was given; `--format json` \
                 writes it a piece at a time"
            )));
        }
        let t = a.data_type();
        if a.is_null(i) {
            self.lines[line][col] = NONE.into();
            return Ok(1);
        }
        match t {
            DataType::Struct(_) => {
                let (mut tall, mut col) = (1, col);
                for c in a.as_struct().columns() {
                    tall = tall.max(self.put(c, i, line, col)?);
                    col += width(c.data_type());
                }
                Ok(tall)
            }
            DataType::List(_) if !is_vector(t) => {
                let rows = a.as_list::<i32>().value(i);
                let mut tall = 0;
                for j in 0..rows.len() {
                    tall += self.put(&rows, j, line + tall, col)?;
                }
                Ok(tall)
            }
            _ => {
                let mut s = String::new();
                match a.as_primitive_opt::<DurationMicrosecondType>() {
                    Some(d) => s = span(d.value(i)),
                    None => _ = Text::new(a)?.put(i, &mut s)?,
                }
                let s = tame(s);
                self.bytes += s.capacity();
                self.lines[line][col] = s;
                Ok(1)
            }
        }
    }

    fn show(mut self) -> String {
        for (j, c) in self.columns.iter().enumerate().filter(|c| c.1.number) {
            // Room after the point for the longest fraction.
            let after = |s: &str| s.split_once('.').map_or(0, |(_, x)| x.len() + 1);
            let digits = |s: &str| s != NONE && !s.is_empty();
            let most = self.lines.iter().map(|l| after(&l[j])).max().unwrap_or(0);
            debug_assert!(c.number);
            for l in self.lines.iter_mut().filter(|l| digits(&l[j])) {
                let pad = most - after(&l[j]);
                l[j].extend(std::iter::repeat_n(' ', pad));
            }
        }
        let wide = |j: usize| self.lines.iter().map(|l| l[j].width()).max().unwrap_or(0);
        let heads: Vec<usize> = self.columns.iter().map(|c| c.name.width()).collect();
        let mut widths: Vec<usize> = (0..heads.len()).map(|j| wide(j).max(heads[j])).collect();
        if let Some(room) = self.room.width {
            const LEAST: usize = 12;
            let mut over = (widths.iter().sum::<usize>() + 2 * widths.len().saturating_sub(1)).saturating_sub(room);
            while over > 0 {
                let long = |j: &usize| !self.columns[*j].number && widths[*j] > LEAST.max(heads[*j]);
                let Some(j) = (0..widths.len()).filter(long).max_by_key(|j| widths[*j]) else { break };
                widths[j] -= 1;
                over -= 1;
            }
        }
        let mut out = String::new();
        let line = |cells: &mut dyn Iterator<Item = &str>, out: &mut String| {
            let from = out.len();
            for (j, s) in cells.enumerate() {
                let s = cut(s, widths[j]);
                let pad = widths[j].saturating_sub(s.width());
                let (left, right) = if self.columns[j].number { (pad, 0) } else { (0, pad) };
                let gap = if j > 0 { "  " } else { "" };
                write!(out, "{gap}{:left$}{s}{:right$}", "", "").unwrap();
            }
            out.truncate(from + out[from..].trim_end().len());
            out.push('\n');
        };
        let rule = widths.iter().map(|w| "─".repeat(*w)).collect::<Vec<_>>().join("  ") + "\n";
        line(&mut self.columns.iter().map(|c| c.name.as_str()), &mut out);
        out += &rule;
        // Lines between the rows help once a row can take several.
        let apart = self.lines.len() > self.rows.len();
        let mut starts = self.rows.iter().skip(1).peekable();
        for (i, l) in self.lines.iter().enumerate() {
            if starts.next_if(|s| **s == i).is_some() && apart {
                out += &rule;
            }
            line(&mut l.iter().map(|s| s.as_str()), &mut out);
        }
        let (n, s) = (self.rows.len(), if self.rows.len() == 1 { "" } else { "s" });
        if self.more {
            writeln!(out, "\nThese are the first {n} row{s}, and there are more: `--show all`, or `--out FILE`.")
                .unwrap();
        } else {
            writeln!(out, "\n{n} row{s}").unwrap();
        }
        out
    }
}

/// The start of a text, in this much room.
fn cut(s: &str, room: usize) -> String {
    if s.width() <= room {
        return s.to_string();
    }
    let (mut out, mut used) = (String::new(), 1);
    for c in s.chars() {
        used += c.width().unwrap_or(0);
        if used > room {
            break;
        }
        out.push(c);
    }
    out + "…"
}
