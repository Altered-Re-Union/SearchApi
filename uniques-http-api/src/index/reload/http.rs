use anyhow::Result;

use crate::index::loader::{
    load_bundle_from_http_for_reload, load_bundle_from_http_with_sidecar, HttpIndexClient,
    IndexVersionSidecar, LoadedIndexBundle,
};

use super::source::IndexSource;

#[derive(Clone)]
pub struct HttpIndexSource {
    client: HttpIndexClient,
}

impl HttpIndexSource {
    pub fn new(client: HttpIndexClient) -> Self {
        Self { client }
    }

    pub fn client(&self) -> &HttpIndexClient {
        &self.client
    }
}

impl IndexSource for HttpIndexSource {
    fn read_version(&self) -> Result<u64> {
        self.client.read_version_sync()
    }

    fn read_version_with_sidecar(&self) -> Result<(u64, Option<IndexVersionSidecar>)> {
        let sidecar = self.client.fetch_version_sync()?;
        let version = sidecar.as_ref().map_or(0, |s| s.version);
        Ok((version, sidecar))
    }

    fn load_bundle(&self) -> Result<LoadedIndexBundle> {
        load_bundle_from_http_for_reload(&self.client)
    }

    fn load_bundle_with_sidecar(
        &self,
        sidecar: Option<&IndexVersionSidecar>,
    ) -> Result<LoadedIndexBundle> {
        load_bundle_from_http_with_sidecar(&self.client, sidecar)
    }
}
