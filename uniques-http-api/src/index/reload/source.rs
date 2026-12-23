use anyhow::Result;

use crate::index::loader::sidecar::IndexVersionSidecar;
use crate::index::loader::LoadedIndexBundle;

/// Version token returned by [`IndexSource::read_version`] and passed back into
/// [`IndexSource::load_bundle`] so remote sources load the exact `version.json` sidecar they
/// inspected without a second fetch.
#[derive(Debug, Clone)]
pub enum IndexVersionToken {
    /// Local disk / archive source (version derived from `manifest.json`).
    Local(u64),
    /// Remote HTTP or object-store source backed by a `version.json` sidecar.
    Sidecar(IndexVersionSidecar),
}

impl IndexVersionToken {
    pub fn version(&self) -> u64 {
        match self {
            Self::Local(v) => *v,
            Self::Sidecar(s) => s.version,
        }
    }
}

pub trait IndexSource: Send + Sync + Clone {
    fn read_version(&self) -> Result<IndexVersionToken>;
    fn load_bundle(&self, version: &IndexVersionToken) -> Result<LoadedIndexBundle>;
}
