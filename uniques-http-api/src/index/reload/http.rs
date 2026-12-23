use anyhow::{bail, Result};

use crate::index::loader::{HttpIndexClient, LoadedIndexBundle};

use super::source::{IndexSource, IndexVersionToken};

#[derive(Clone)]
pub struct HttpIndexSource {
    client: HttpIndexClient,
}

impl HttpIndexSource {
    pub fn new(client: HttpIndexClient) -> Self {
        Self { client }
    }
}

impl IndexSource for HttpIndexSource {
    fn read_version(&self) -> Result<IndexVersionToken> {
        self.client
            .fetch_required_version()
            .map(IndexVersionToken::Sidecar)
    }

    fn load_bundle(&self, version: &IndexVersionToken) -> Result<LoadedIndexBundle> {
        let IndexVersionToken::Sidecar(sidecar) = version else {
            bail!("http index source requires a version.json sidecar token");
        };
        self.client.load_published_bundle_for(sidecar)
    }
}
