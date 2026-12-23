use anyhow::{bail, Result};

use crate::index::loader::object_store::load_bundle_from_object_store_for;
use crate::index::loader::{LoadedIndexBundle, ObjectStoreIndexClient};

use super::source::{IndexSource, IndexVersionToken};

#[derive(Clone)]
pub struct RemoteIndexSource {
    client: ObjectStoreIndexClient,
}

impl RemoteIndexSource {
    pub fn new(client: ObjectStoreIndexClient) -> Self {
        Self { client }
    }
}

impl IndexSource for RemoteIndexSource {
    fn read_version(&self) -> Result<IndexVersionToken> {
        Ok(IndexVersionToken::Sidecar(
            self.client.fetch_version_sync()?.sidecar,
        ))
    }

    fn load_bundle(&self, version: &IndexVersionToken) -> Result<LoadedIndexBundle> {
        let IndexVersionToken::Sidecar(sidecar) = version else {
            bail!("object store index source requires a version.json sidecar token");
        };
        load_bundle_from_object_store_for(&self.client, sidecar)
    }
}
