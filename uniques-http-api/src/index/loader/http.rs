use std::path::PathBuf;

use anyhow::{Context, Result};

use super::http_archive::HttpArchiveClient;
use super::sidecar::{IndexVersionSidecar, VERSION_OBJECT};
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

    /// Fetch the required `version.json` sidecar once for a hot-reload check.
    pub(crate) fn fetch_required_version(&self) -> Result<IndexVersionSidecar> {
        self.archive.fetch_version()?.with_context(|| {
            format!("{} not found: hot reload needs it", self.archive.version_url())
        })
    }

    /// Load the published archive for an already-fetched `sidecar`, without re-fetching
    /// `version.json` (eliminating TOCTOU) and without falling back to an older cached archive.
    pub(crate) fn load_published_bundle_for(
        &self,
        sidecar: &IndexVersionSidecar,
    ) -> Result<LoadedIndexBundle> {
        let mut bundle = self
            .archive
            .load_version(Some(sidecar), super::load_bundle_from_storage)?;
        bundle.published_base_version = Some(sidecar.version);
        Ok(bundle)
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
    let (published_version, mut bundle) = client
        .archive
        .load_latest_with_version(super::load_bundle_from_storage)?;
    bundle.published_base_version = published_version;
    super::build_app_state(bundle, settings)
}
