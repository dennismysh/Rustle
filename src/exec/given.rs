//! Files that are only in memory, such as the ones someone opens in a web page.
use crate::error::{Error, Result};
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use std::path::PathBuf;
use std::sync::Arc;

/// Where the engine finds them.
pub const PLACE: &str = "given://files/";

#[derive(Clone, Debug)]
pub struct Files(pub(super) Arc<dyn ObjectStore>, Vec<String>);

/// The name as it is. The other way to make a path writes `漢` as `%E6%BC%A2`, where the engine doesn't look for it.
fn place(name: &str) -> Result<Path> {
    Path::parse(name).map_err(|e| Error::Data(e.to_string()))
}

impl Files {
    pub async fn new(files: impl IntoIterator<Item = (String, bytes::Bytes)>) -> Result<Files> {
        let (store, mut names) = (InMemory::new(), vec![]);
        for (name, bytes) in files {
            // The engine reads names as addresses, where some signs mean something.
            if name.starts_with('.') || name.contains(|c: char| c.is_control() || "/\\?*[]#%".contains(c)) {
                return Err(Error::Data(format!("rename the file {name:?}: Rustle can't open one with this name")));
            }
            let put = store.put(&place(&name)?, bytes.into()).await;
            put.map_err(|e| Error::Engine(e.to_string()))?;
            names.push(name);
        }
        names.sort();
        Ok(Files(Arc::new(store), names))
    }

    pub fn names(&self) -> &[String] {
        &self.1
    }

    /// The address of a file, if there is one with this name.
    pub fn find(&self, name: &str) -> Option<PathBuf> {
        self.1.iter().any(|n| n == name).then(|| format!("{PLACE}{name}").into())
    }

    /// The bytes of the file at such an address. Nothing if it's the address of something else.
    pub async fn read(&self, at: &std::path::Path) -> Result<Option<bytes::Bytes>> {
        let Some(name) = at.to_str().and_then(|p| p.strip_prefix(PLACE)) else { return Ok(None) };
        let fail = |e: datafusion::object_store::Error| Error::Engine(e.to_string());
        Ok(Some(self.0.get(&place(name)?).await.map_err(fail)?.bytes().await.map_err(fail)?))
    }
}
