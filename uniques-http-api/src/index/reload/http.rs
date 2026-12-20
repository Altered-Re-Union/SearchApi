use anyhow::Result;

use crate::index::loader::{
    load_bundle_from_http_for_reload, HttpIndexClient, LoadedIndexBundle,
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

    fn load_bundle(&self) -> Result<LoadedIndexBundle> {
        load_bundle_from_http_for_reload(&self.client)
    }
}
