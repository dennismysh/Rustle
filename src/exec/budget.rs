//! What a run may use: time, rows to return, and data to read.
use crate::error::{Error, Result};
use datafusion::object_store::local::LocalFileSystem;
use datafusion::object_store::path::Path;
use datafusion::object_store::{self as os, CopyOptions, GetOptions, GetResult, ListResult, ObjectMeta, ObjectStore};
use datafusion::object_store::{MultipartUpload, PutMultipartOptions, PutOptions, PutPayload, PutResult};
use futures::stream::BoxStream;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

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
}

impl Budget {
    pub fn new(limits: Limits) -> Arc<Budget> {
        Budget { limits, start: Instant::now(), read: AtomicU64::new(0) }.into()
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

/// The files on this machine, counting what is read of them. What a read asks for counts at once, so one that would go
/// past the limit never starts.
#[derive(Debug)]
pub struct Counted {
    files: LocalFileSystem,
    budget: Arc<Budget>,
}

impl Counted {
    pub fn new(budget: Arc<Budget>) -> Counted {
        Counted { files: LocalFileSystem::new(), budget }
    }

    fn count(&self, bytes: u64) -> os::Result<()> {
        if self.budget.read(bytes) {
            return Ok(());
        }
        Err(os::Error::Generic { store: "files", source: Box::new(self.budget.too_much()) })
    }
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.files.fmt(f)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Counted {
    async fn get_opts(&self, at: &Path, o: GetOptions) -> os::Result<GetResult> {
        let head = o.head;
        let r = self.files.get_opts(at, o).await?;
        if !head {
            self.count(r.range.end - r.range.start)?;
        }
        Ok(r)
    }
    async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> os::Result<Vec<bytes::Bytes>> {
        self.count(ranges.iter().map(|r| r.end - r.start).sum())?;
        self.files.get_ranges(at, ranges).await
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, os::Result<ObjectMeta>> {
        self.files.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> os::Result<ListResult> {
        self.files.list_with_delimiter(prefix).await
    }
    // Rustle writes nothing here.
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> os::Result<PutResult> {
        Err(os::Error::NotImplemented { operation: "put".into(), implementer: "Rustle".into() })
    }
    async fn put_multipart_opts(&self, _: &Path, _: PutMultipartOptions) -> os::Result<Box<dyn MultipartUpload>> {
        Err(os::Error::NotImplemented { operation: "put".into(), implementer: "Rustle".into() })
    }
    fn delete_stream(&self, _: BoxStream<'static, os::Result<Path>>) -> BoxStream<'static, os::Result<Path>> {
        let e = os::Error::NotImplemented { operation: "delete".into(), implementer: "Rustle".into() };
        Box::pin(futures::stream::once(async { Err(e) }))
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> os::Result<()> {
        Err(os::Error::NotImplemented { operation: "copy".into(), implementer: "Rustle".into() })
    }
}
