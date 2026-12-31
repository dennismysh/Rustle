//! Remembers which files have passed their checks, so that a file is read for them once and not before every query.
//!
//! What it remembers is a hash of the file, of what was checked, and of the program that did. The file stands for itself
//! by its path, size, place on the disk and times. If any of it changes, nobody knows the hash, and the checks run again.
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Where to remember it. `None` if the system has no such place.
pub fn place() -> Option<PathBuf> {
    let full = |n: &str| std::env::var_os(n).map(PathBuf::from).filter(|p| p.is_absolute());
    let caches = if cfg!(windows) { full("LOCALAPPDATA") } else { full("XDG_CACHE_HOME") };
    let caches = caches.or_else(|| full("HOME").map(|h| h.join(".cache")))?;
    Some(caches.join("rustle").join("checked"))
}

/// A file as it is now. `None` if it was changed so recently that another change could look the same.
pub fn print(p: &Path) -> Option<String> {
    let (now, changed) = look(p)?;
    let old = SystemTime::now().duration_since(changed).is_ok_and(|age| age > Duration::from_secs(2));
    old.then_some(now)
}

/// A file as it is now, or all files in a folder.
pub fn stamp(p: &Path) -> Option<String> {
    if !p.is_dir() {
        return look(p).map(|x| x.0);
    }
    let mut all: Vec<PathBuf> = std::fs::read_dir(p).ok()?.flatten().map(|f| f.path()).collect();
    all.sort();
    Some(all.iter().filter_map(|p| stamp(p)).collect::<Vec<_>>().join("\n"))
}

/// What stands for a file, and when it changed last.
fn look(p: &Path) -> Option<(String, SystemTime)> {
    let at = p.canonicalize().ok()?;
    let m = std::fs::metadata(&at).ok().filter(|m| m.is_file())?;
    let changed = m.modified().ok()?;
    #[cfg(unix)]
    let (changed, id) = {
        use std::os::unix::fs::MetadataExt;
        // Unlike the other time, this one can't be set back.
        let at = SystemTime::UNIX_EPOCH + Duration::new(m.ctime().try_into().ok()?, m.ctime_nsec() as u32);
        (changed.max(at), (m.dev(), m.ino(), at))
    };
    #[cfg(not(unix))]
    let id = ();
    Some((format!("{at:?} {} {:?} {id:?}", m.len(), m.modified()), changed))
}

/// The name of a check in the place where they are remembered.
pub fn name(what: &str) -> String {
    // Another version of the program may check more.
    let program = std::env::current_exe().ok().and_then(|p| std::fs::metadata(p).ok());
    let program = program.map(|m| (m.len(), m.modified().ok()));
    Sha256::digest(format!("{program:?} {what}")).iter().map(|b| format!("{b:02x}")).collect()
}

pub fn knows(place: &Path, name: &str) -> bool {
    place.join(name).exists()
}

/// Failing to remember only means checking again.
pub fn remember(place: &Path, name: &str) {
    // Files that change leave names behind that nobody asks for again.
    const MOST: usize = 10_000;
    if std::fs::read_dir(place).is_ok_and(|d| d.count() >= MOST) {
        std::fs::remove_dir_all(place).ok();
    }
    std::fs::create_dir_all(place).ok();
    std::fs::write(place.join(name), "").ok();
}
