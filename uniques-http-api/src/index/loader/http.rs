use std::path::PathBuf;

use anyhow::{Context, Result};

use super::http_archive::HttpArchiveClient;
use super::sidecar::VERSION_OBJECT;
use super::LoadedIndexBundle;

/// Fetches a `full_index.tar.zst` archive from a plain, unauthenticated URL (e.g. a public object
/// storage bucket): no cloud SDK, no credentials. Hot reload and cache reuse rely on the
/// `version.json` published next to the archive.
#[derive(Debug, Clone)]
pub struct HttpIndexClient {
    archive: HttpArchiveClient,
}

impl HttpIndexClient {
    /// `cache_dir` keeps the last archive that loaded cleanly across restarts.
    pub fn new(url: impl Into<String>, cache_dir: Option<PathBuf>) -> Self {
        Self {
            archive: HttpArchiveClient::new("full_index", url.into(), VERSION_OBJECT, cache_dir),
        }
    }

    pub(crate) fn read_version(&self) -> Result<u64> {
        let sidecar = self.archive.fetch_version()?.with_context(|| {
            format!("{} not found: hot reload needs it", self.archive.version_url())
        })?;
        Ok(sidecar.version)
    }

    /// Load the published archive, without falling back to an older cached one.
    pub(crate) fn load_published_bundle(&self) -> Result<LoadedIndexBundle> {
        let sidecar = self.archive.fetch_version()?;
        self.archive
            .load_version(sidecar.as_ref(), super::load_bundle_from_storage)
    }
}

pub fn load_index_from_http(client: &HttpIndexClient) -> Result<crate::index::AppState> {
    let index = client.archive.load_latest(super::load_uniques_index_from)?;
    Ok(crate::index::AppState::new_with_index(index))
}

pub fn load_app_state_from_http(
    client: &HttpIndexClient,
    settings: &crate::config::Settings,
) -> Result<crate::index::AppState> {
    let bundle = client.archive.load_latest(super::load_bundle_from_storage)?;
    super::build_app_state(bundle, settings)
}
