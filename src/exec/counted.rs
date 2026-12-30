//! Files, counted as they are read.
use super::Budget;
use datafusion::object_store::local::LocalFileSystem;
use datafusion::object_store::path::Path;
use datafusion::object_store::{self as os, CopyOptions, GetOptions, GetResult, ListResult, ObjectMeta, ObjectStore};
use datafusion::object_store::{MultipartUpload, PutMultipartOptions, PutOptions, PutPayload, PutResult};
use futures::stream::BoxStream;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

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
