use anyhow::Result;

use crate::index::loader::{IndexVersionSidecar, LoadedIndexBundle};

pub trait IndexSource: Send + Sync + Clone {
    fn read_version(&self) -> Result<u64>;

    fn read_version_with_sidecar(&self) -> Result<(u64, Option<IndexVersionSidecar>)> {
        Ok((self.read_version()?, None))
    }

    fn load_bundle(&self) -> Result<LoadedIndexBundle>;

    fn load_bundle_with_sidecar(
        &self,
        sidecar: Option<&IndexVersionSidecar>,
    ) -> Result<LoadedIndexBundle> {
        let _ = sidecar;
        self.load_bundle()
    }
}
