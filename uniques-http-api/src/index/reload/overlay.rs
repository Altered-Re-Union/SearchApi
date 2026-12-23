use anyhow::Result;

use crate::config::{IndexSourceKind, Settings};
use crate::index::loader::http_archive::{sibling_url, HttpArchiveClient};
use crate::index::overlay::IndexOverlay;

const ARCHIVE_OBJECT: &str = "nonunique.tar.zst";
const VERSION_OBJECT: &str = "nonunique_version.json";

/// Where the live overlay is published.
#[derive(Debug, Clone)]
pub struct OverlaySource {
    archive: HttpArchiveClient,
}

impl OverlaySource {
    /// `index.overlay.url` or, for an index served over HTTP, the overlay next to it.
    pub fn from_settings(settings: &Settings) -> Option<Self> {
        let index = &settings.index;
        let configured = index.overlay.url.trim();
        let url = if !configured.is_empty() {
            configured.to_string()
        } else if index.source == IndexSourceKind::Http {
            sibling_url(index.http.url.trim(), ARCHIVE_OBJECT)
        } else {
            return None;
        };
        Some(Self {
            archive: HttpArchiveClient::new(
                "nonunique",
                url,
                VERSION_OBJECT,
                index.http.cache_dir(),
            ),
        })
    }

    /// The published overlay and its version, when that version is above `current`.
    pub(crate) fn load_newer_than(&self, current: u64) -> Result<Option<(u64, IndexOverlay)>> {
        self.archive.load_newer_than(current, IndexOverlay::load)
    }
}
