//! Files, read where they are needed and counted as they are read.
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
///
/// DataFusion hands each read to another thread and waits for it, so that the thread can go on with something else
/// while the disk works. But what was read before is still in the system's memory, and then there is only a copy to
/// make, which takes less time than waking another thread. So a thread makes those copies itself.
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

/// Parts of a file, or nothing if one of them isn't in memory yet.
#[cfg(target_os = "linux")]
fn at_hand(path: &std::path::Path, ranges: &[Range<u64>]) -> Option<Vec<bytes::Bytes>> {
    use std::os::fd::AsRawFd;
    let file = std::fs::File::open(path).ok()?;
    let one = |r: &Range<u64>| {
        let size = usize::try_from(r.end.checked_sub(r.start)?).ok()?;
        let mut part: Vec<u8> = Vec::with_capacity(size);
        while part.len() < size {
            let done = part.len();
            let room = &mut part.spare_capacity_mut()[..size - done];
            let place = libc::iovec { iov_base: room.as_mut_ptr().cast(), iov_len: room.len() };
            let from = libc::off_t::try_from(r.start + done as u64).ok()?;
            // Safety: `place` is room that `part` owns and has no other use for.
            let n = unsafe { libc::preadv2(file.as_raw_fd(), &place, 1, from, libc::RWF_NOWAIT) };
            // Any trouble is left to the usual way to read, the end of the file and an interruption too.
            let n = usize::try_from(n).ok().filter(|n| *n > 0)?;
            // Safety: the system has written `n` more bytes.
            unsafe { part.set_len(done + n) };
        }
        Some(part.into())
    };
    ranges.iter().map(one).collect()
}

/// Other systems can't tell.
#[cfg(not(target_os = "linux"))]
fn at_hand(_: &std::path::Path, _: &[Range<u64>]) -> Option<Vec<bytes::Bytes>> {
    None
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
        match at_hand(&self.files.path_to_filesystem(at)?, ranges) {
            Some(parts) => {
                // Another task may be waiting for this very thread, which others can't take from it. So it goes first,
                // and a thread that has nothing to do can go on with this one.
                tokio::task::yield_now().await;
                Ok(parts)
            }
            None => self.files.get_ranges(at, ranges).await,
        }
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

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn parts_in_memory_are_read_as_they_are() {
        let path = std::env::temp_dir().join(format!("rustle-counted-{}", std::process::id()));
        let all: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&path, &all).unwrap();
        // A file system that can't tell what is in memory answers with nothing, which is right too.
        if let Some(parts) = at_hand(&path, &[5..9, 0..100_000, 70_000..70_000, 4_000..90_001]) {
            assert_eq!(parts, [&all[5..9], &all[..], &all[..0], &all[4_000..90_001]]);
        }
        // What the file doesn't have, and a file that isn't there, are left to the usual way, which has the errors.
        assert!(at_hand(&path, &[0..4, 99_000..100_001]).is_none());
        std::fs::remove_file(&path).unwrap();
        assert!(at_hand(&path, &[0..4, 5..9]).is_none());
    }
}
