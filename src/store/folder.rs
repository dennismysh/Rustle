//! Tables that are a folder of files, as Spark and other tools write them.
use super::ENDINGS;
use crate::error::{Error, Result};
use std::path::{Path, PathBuf};

/// The files of a folder, and whether they are just those that DataFusion finds in it by itself. It passes over folders
/// inside unless they are named like `year=2026`, and it doesn't pass over hidden files.
pub struct Files {
    pub all: Vec<PathBuf>,
    pub usual: bool,
}

fn ends(p: &Path, ending: &str) -> bool {
    p.extension().is_some_and(|x| x == ending)
}

fn name(p: &Path) -> String {
    p.file_name().map_or(String::new(), |n| n.to_string_lossy().into())
}

/// Files that tools keep for themselves, by the rule that Spark has for them.
fn hidden(p: &Path) -> bool {
    let n = name(p);
    n.starts_with('.') || n.starts_with('_') && !n.contains('=')
}

fn walk(dir: &Path, ending: &str, each: &mut impl FnMut(PathBuf, bool, bool), hides: bool, inside: bool) -> Result<()> {
    let odd = |e: std::io::Error| Error::Data(format!("can't read {}: {e}", dir.display()));
    for f in std::fs::read_dir(dir).map_err(odd)? {
        let p = f.map_err(odd)?.path();
        let hides = hides || hidden(&p);
        if p.is_dir() {
            let inside = inside || !name(&p).contains('=');
            walk(&p, ending, each, hides, inside)?;
        } else if ends(&p, ending) {
            each(p, hides, inside);
        }
    }
    Ok(())
}

pub fn files(dir: &Path, ending: &str) -> Result<Files> {
    let mut out = Files { all: vec![], usual: true };
    let mut each = |p, hides: bool, inside: bool| {
        out.usual &= hides == inside;
        if !hides {
            out.all.push(p);
        }
    };
    walk(dir, ending, &mut each, false, false)?;
    out.all.sort();
    if out.all.is_empty() {
        return Err(Error::Data(format!("there is no .{ending} file in the folder {}", dir.display())));
    }
    Ok(out)
}

/// Whether a folder is a table of such files. Folders inside it could each be something else, unless their names say
/// that they are its parts.
pub fn is(dir: &Path, ending: &str) -> bool {
    std::fs::read_dir(dir).is_ok_and(|d| {
        d.flatten()
            .map(|f| f.path())
            .filter(|p| !hidden(p))
            .any(|p| if p.is_dir() { name(&p).contains('=') && is(&p, ending) } else { ends(&p, ending) })
    })
}

/// What a folder's name says about the files in it, if it can be a table.
pub fn holds(dir: &Path) -> Option<&'static str> {
    match dir.extension() {
        None => Some("parquet"),
        Some(x) => ENDINGS.iter().find(|e| x == **e && matches!(**e, "parquet" | "csv")).copied(),
    }
}

/// A path as DataFusion should take it: `[`, `*` and `?` in it stand for themselves, and not for other names.
pub fn exact(p: &Path) -> Option<String> {
    let s = p.to_str()?;
    if !s.contains(['*', '?', '[']) {
        return Some(s.into());
    }
    let full = std::path::absolute(p).ok()?;
    let full = full.to_str()?.replace(std::path::MAIN_SEPARATOR, "/");
    let mut out = String::from(if full.starts_with('/') { "file://" } else { "file:///" });
    for b in full.bytes() {
        match b {
            b'/' | b':' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            b if b.is_ascii_alphanumeric() => out.push(b as char),
            b => out += &format!("%{b:02X}"),
        }
    }
    if p.is_dir() && !out.ends_with('/') {
        out.push('/');
    }
    Some(out)
}
