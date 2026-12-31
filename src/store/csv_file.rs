//! Checks the quotes of CSV files. A quote that nothing closes makes the rows after it part of its value, and the reader
//! doesn't mind: up to the end of the file, or up to the next value in quotes, those rows would be gone without a word.
//!
//! What is left can be proper CSV, if that next value starts with a comma: `"` closes the first one there. But each quote
//! of a proper file opens a value, closes one or is half of a pair, so their number is even. With one missing, either the
//! file ends inside of a value, or a later quote stands in a value without quotes, where proper files have none.

use crate::error::{Error, Result};
use crate::exec::{Budget, Engine};
use datafusion::arrow::csv::reader::Format;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

/// Where the check stands in a file.
#[derive(Clone, Copy, PartialEq)]
enum At {
    /// Before the first byte of a value.
    Start,
    /// In a value without quotes. A quote in it is text.
    Plain,
    Quoted,
    /// Right after a quote inside of a value in quotes: it closes the value, or is the first of two.
    Quote,
    /// After the closing quote and spaces.
    Closed,
}

/// Stops at a value in quotes that isn't closed, or that has text behind its closing quote. Says whether a value has a
/// line break in it, since such a file can't be read in parts.
pub async fn check(e: &Engine, p: &Path) -> Result<bool> {
    if let Some(files) = e.given()
        && let Some(bytes) = files.read(p).await?
    {
        return quotes(&e.budget, p, || Ok(&bytes[..]));
    }
    if p.exists() { on_disk(&e.budget, p) } else { Ok(false) }
}

/// A table can also be a folder of files.
fn on_disk(budget: &Budget, p: &Path) -> Result<bool> {
    if !p.is_dir() {
        // The query will need all of it, so there is no point in starting on a file that is larger than it may read.
        let size = std::fs::metadata(p).map_or(0, |m| m.len());
        if budget.limits.read.is_some_and(|most| size > most) {
            return Err(budget.too_much());
        }
        return quotes(budget, p, || Ok(BufReader::with_capacity(1 << 20, File::open(p)?)));
    }
    let mut breaks = false;
    for f in super::folder::files(p, "csv")?.all {
        breaks |= on_disk(budget, &f)?;
    }
    Ok(breaks)
}

/// The files of a folder, which all need the same columns in the same order: the reader goes by their places, and would
/// take the values of one column for another's.
pub fn parts(dir: &Path) -> Result<Vec<String>> {
    let names = |p: &Path| -> Result<Vec<String>> {
        let odd = |e: &dyn std::fmt::Display| Error::Data(format!("can't read {}: {e}", p.display()));
        let file = File::open(p).map_err(|e| odd(&e))?;
        let (found, _) = Format::default().with_header(true).infer_schema(file, Some(0)).map_err(|e| odd(&e))?;
        Ok(found.fields().iter().map(|f| f.name().clone()).collect())
    };
    let all = super::folder::files(dir, "csv")?.all;
    let mut first: Option<(&Path, Vec<String>)> = None;
    let mut out = vec![];
    for p in &all {
        let has = names(p)?;
        // Tools that write in parts leave some of them empty.
        if has.is_empty() {
            continue;
        }
        match &first {
            Some((other, had)) if *had != has => {
                return Err(Error::Data(format!(
                    "{} starts with the columns {}, and {} with {}; the files of a folder need the same ones in the same order",
                    other.display(),
                    had.join(","),
                    p.display(),
                    has.join(",")
                )));
            }
            Some(_) => {}
            None => first = Some((p, has)),
        }
        out.push(super::folder::exact(p).ok_or_else(|| Error::Data("file names must be valid text".into()))?);
    }
    if out.is_empty() {
        return Err(Error::Data(format!("the .csv files in {} are empty", dir.display())));
    }
    Ok(out)
}

fn quotes<R: BufRead>(budget: &Budget, p: &Path, open: impl Fn() -> io::Result<R>) -> Result<bool> {
    let odd = |e: io::Error| Error::Data(format!("can't read {}: {e}", p.display()));
    let mut file = open().map_err(odd)?;
    let (mut at, mut breaks) = (At::Start, false);
    // Bytes before the buffer, and where the last value in quotes starts.
    let (mut before, mut start) = (0, 0);
    // Whether the value in quotes has a line break, and the last byte in it that isn't a quote.
    let (mut broken, mut last) = (false, 0);
    // The last value that may hold rows. If its closing quote was meant to open a value, a comma or a line is before it.
    let mut suspect = None;
    if file.fill_buf().map_err(odd)?.starts_with(b"\xef\xbb\xbf") {
        file.consume(3);
        before = 3;
    }
    let wrong = |start: u64, what: &str| {
        let line = open().and_then(|f| line(f, start)).map_err(odd)?;
        Err(Error::Data(format!("{}: the value in quotes that starts on line {line} {what}", p.display())))
    };
    loop {
        // Nothing here waits, so nothing else would notice that the time is up.
        if let Some(e) = budget.passed() {
            return Err(e);
        }
        let b = file.fill_buf().map_err(odd)?;
        if b.is_empty() {
            break;
        }
        let mut i = 0;
        while i < b.len() {
            match at {
                At::Start if b[i] == b'"' => {
                    start = before + i as u64;
                    (i, at) = (i + 1, At::Quoted);
                    (broken, last) = (false, 0);
                }
                At::Start | At::Plain => {
                    let end = memchr::memchr3(b',', b'\n', b'\r', &b[i..]).map(|n| i + n);
                    if let Some(value) = suspect
                        && let Some(n) = memchr::memchr(b'"', &b[i..end.unwrap_or(b.len())])
                    {
                        let stray = open().and_then(|f| line(f, before + (i + n) as u64)).map_err(odd)?;
                        return wrong(
                            value,
                            &format!(
                                "may have rows in it: the quote on line {stray} belongs to no value, so one is missing \
                                 before that. A value with a quote in it has to be in quotes, with that quote written twice"
                            ),
                        );
                    }
                    (i, at) = end.map_or((b.len(), At::Plain), |n| (n + 1, At::Start));
                }
                At::Quoted => {
                    let end = memchr::memchr(b'"', &b[i..]).map_or(b.len(), |n| i + n);
                    broken = broken || memchr::memchr2(b'\n', b'\r', &b[i..end]).is_some();
                    last = b[i..end].last().copied().unwrap_or(last);
                    if end < b.len() {
                        at = At::Quote;
                    }
                    i = end + 1;
                }
                At::Quote | At::Closed => {
                    if broken && b[i] != b'"' {
                        breaks = true;
                        if matches!(last, b',' | b'\n' | b'\r') {
                            suspect = Some(start);
                        }
                    }
                    at = match b[i] {
                        b'"' if at == At::Quote => At::Quoted,
                        b',' | b'\n' | b'\r' => At::Start,
                        b' ' | b'\t' => At::Closed,
                        _ => {
                            return wrong(
                                start,
                                "has text after its closing quote. Is a quote missing before that? A quote that is \
                                 part of a value is written twice",
                            );
                        }
                    };
                    i += 1;
                }
            }
        }
        let n = b.len();
        file.consume(n);
        before += n as u64;
    }
    if at == At::Quoted {
        return wrong(start, "is never closed, so everything after it would be part of it");
    }
    // The last value can end with the file.
    Ok(breaks || at == At::Quote && broken)
}

/// The line that a place in a file is on, from 1.
fn line(file: impl BufRead, place: u64) -> io::Result<usize> {
    let mut file = file.take(place);
    // Old files end their lines in `\r` alone.
    let (mut new, mut old) = (0, 0);
    loop {
        let b = file.fill_buf()?;
        if b.is_empty() {
            return Ok(1 + if new > 0 { new } else { old });
        }
        new += memchr::memchr_iter(b'\n', b).count();
        old += memchr::memchr_iter(b'\r', b).count();
        let n = b.len();
        file.consume(n);
    }
}
