//! What a run may use: time, rows to return, and data to read.
use crate::error::{Error, Result};
use datafusion::common::instant::Instant;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// Each one stops a run with an error when it is passed. Without one, a run may use what it likes.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Limits {
    pub time: Option<Duration>,
    /// Rows of the result, not counting rows inside rows.
    pub rows: Option<usize>,
    /// Bytes from files, and bytes that databases send.
    pub read: Option<u64>,
}

/// The limits of one run, and what it has used so far.
#[derive(Debug)]
pub struct Budget {
    pub limits: Limits,
    start: Instant,
    read: AtomicU64,
    /// Turns true when nobody waits for the answer any more. Long plans look at it between their steps.
    pub stop: OnceLock<Arc<AtomicBool>>,
}

impl Budget {
    pub fn new(limits: Limits) -> Arc<Budget> {
        Budget { limits, start: Instant::now(), read: AtomicU64::new(0), stop: OnceLock::new() }.into()
    }

    /// The time left, if there is a limit.
    pub fn left(&self) -> Option<Duration> {
        self.limits.time.map(|t| t.saturating_sub(self.start.elapsed()))
    }

    /// Notes that data is about to be read, or was. False if that is too much.
    pub fn read(&self, bytes: u64) -> bool {
        let before = self.read.fetch_add(bytes, Relaxed);
        self.limits.read.is_none_or(|max| before.saturating_add(bytes) <= max)
    }

    /// The limit that was passed.
    pub fn passed(&self) -> Option<Error> {
        if self.stop.get().is_some_and(|s| s.load(Relaxed)) {
            return Some(Error::Engine("the query was stopped".into()));
        }
        if self.limits.read.is_some_and(|max| self.read.load(Relaxed) > max) {
            return Some(self.too_much());
        }
        self.left().filter(Duration::is_zero).map(|_| self.too_long())
    }

    pub fn too_much(&self) -> Error {
        let max = size(self.limits.read.unwrap_or(0));
        Error::Limit(format!("this query needs to read more than {max}, the most it may"))
    }

    pub fn too_long(&self) -> Error {
        let max = self.limits.time.unwrap_or_default();
        Error::Limit(format!("this query ran for {max:?}, the longest it may"))
    }

    /// Runs one part of the work. If a limit was passed, that is the error, whatever else went wrong because of it.
    pub async fn keep<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let r = match self.left() {
            Some(left) => tokio::time::timeout(left, work).await.unwrap_or_else(|_| Err(self.too_long())),
            None => work.await,
        };
        r.map_err(|e| self.passed().unwrap_or(e))
    }
}

fn size(bytes: u64) -> String {
    let units = [(30, "GB"), (20, "MB"), (10, "KB")];
    match units.iter().find(|u| bytes >= 1 << u.0) {
        Some((shift, unit)) => format!("{} {unit}", (bytes as f64 / (1u64 << shift) as f64 * 10.0).round() / 10.0),
        None => format!("{bytes} bytes"),
    }
}
