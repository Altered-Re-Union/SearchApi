use anyhow::Result;

use crate::index::loader::{HttpIndexClient, LoadedIndexBundle};

use super::source::IndexSource;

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
    fn read_version(&self) -> Result<u64> {
        self.client.read_version()
    }

    fn load_bundle(&self) -> Result<LoadedIndexBundle> {
        self.client.load_published_bundle()
    }
}
