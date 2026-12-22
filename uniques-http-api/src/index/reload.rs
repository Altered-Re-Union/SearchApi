mod disk;
mod http;
mod nonunique;
#[cfg(feature = "gcs")]
mod remote;
mod source;
mod tick;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::time::MissedTickBehavior;

use crate::config::{IndexSourceKind, Settings};
use crate::http::state::AppState;
use crate::index::loader::{
    load_bundle_from_http, load_bundle_from_local_path, HttpIndexClient, IndexVersionSidecar,
};
#[cfg(feature = "gcs")]
use crate::index::loader::{load_bundle_from_object_store, ObjectStoreIndexClient};
use crate::index::QuerySnapshot;

pub use disk::DiskIndexSource;
pub use http::HttpIndexSource;
pub use nonunique::{
    reload_nonunique_once, spawn_nonunique_hot_reload, HttpNonUniqueSource, NonUniqueOverlaySource,
};
pub(crate) use nonunique::{spawn_nonunique_hot_reload_task, LoadedNonUniqueOverlay};
#[cfg(feature = "gcs")]
pub use remote::RemoteIndexSource;
pub use source::IndexSource;

#[derive(Clone)]
pub enum AnyIndexSource {
    Disk(DiskIndexSource),
    Http(HttpIndexSource),
    #[cfg(feature = "gcs")]
    Remote(RemoteIndexSource),
}

impl IndexSource for AnyIndexSource {
    fn read_version(&self) -> Result<u64> {
        match self {
            Self::Disk(source) => source.read_version(),
            Self::Http(source) => source.read_version(),
            #[cfg(feature = "gcs")]
            Self::Remote(source) => source.read_version(),
        }
    }

    fn read_version_with_sidecar(&self) -> Result<(u64, Option<IndexVersionSidecar>)> {
        match self {
            Self::Disk(source) => source.read_version_with_sidecar(),
            Self::Http(source) => source.read_version_with_sidecar(),
            #[cfg(feature = "gcs")]
            Self::Remote(source) => source.read_version_with_sidecar(),
        }
    }

    fn load_bundle(&self) -> Result<crate::index::loader::LoadedIndexBundle> {
        match self {
            Self::Disk(source) => source.load_bundle(),
            Self::Http(source) => source.load_bundle(),
            #[cfg(feature = "gcs")]
            Self::Remote(source) => source.load_bundle(),
        }
    }

    fn load_bundle_with_sidecar(
        &self,
        sidecar: Option<&IndexVersionSidecar>,
    ) -> Result<crate::index::loader::LoadedIndexBundle> {
        match self {
            Self::Disk(source) => source.load_bundle_with_sidecar(sidecar),
            Self::Http(source) => source.load_bundle_with_sidecar(sidecar),
            #[cfg(feature = "gcs")]
            Self::Remote(source) => source.load_bundle_with_sidecar(sidecar),
        }
    }
}

/// Construct an [`AnyIndexSource`] matching `settings.index.source` (including `index.http.cache_dir`).
pub fn build_index_source(settings: &Settings) -> Result<AnyIndexSource> {
    match settings.index.source {
        IndexSourceKind::Disk | IndexSourceKind::Archive => {
            let path = settings.index_path()?;
            Ok(AnyIndexSource::Disk(DiskIndexSource::new(path)))
        }
        IndexSourceKind::Http => {
            let url = settings.http_index_url()?.to_string();
            let cache_dir = settings.http_cache_dir().map(std::path::Path::to_path_buf);
            let client = HttpIndexClient::with_cache_dir(url, cache_dir);
            Ok(AnyIndexSource::Http(HttpIndexSource::new(client)))
        }
        IndexSourceKind::ObjectStore => {
            #[cfg(feature = "gcs")]
            {
                use anyhow::Context;
                let url = settings.object_store_url()?.to_string();
                let client = ObjectStoreIndexClient::new(&url)
                    .with_context(|| format!("connect to object store at {url}"))?;
                Ok(AnyIndexSource::Remote(RemoteIndexSource::new(client)))
            }
            #[cfg(not(feature = "gcs"))]
            {
                anyhow::bail!(
                    "index.source = object_store requires the 'gcs' feature on uniques-http-api"
                )
            }
        }
    }
}

/// Build the optional [`AnyIndexSource`] for hot-reload / `POST /internal/reload` when either
/// `index.reload.enabled` or `index.reload.api_key` is configured.
pub fn build_reload_source(settings: &Settings) -> Result<Option<AnyIndexSource>> {
    let enable = settings.index.reload.enabled || settings.reload_api_key().is_some();
    if enable {
        Ok(Some(build_index_source(settings)?))
    } else {
        Ok(None)
    }
}

/// Load and assemble the initial [`QuerySnapshot`] for `settings`.
///
/// Pass `reload_source` (from [`build_reload_source`]) when available so HTTP sources share the
/// same [`HttpIndexClient`] (preserving primed ETag caches between startup and hot-reload) while
/// still using startup disk-cache fallback semantics.
pub fn load_initial_snapshot(
    settings: &Settings,
    reload_source: Option<&AnyIndexSource>,
) -> Result<QuerySnapshot> {
    let bundle = match settings.index.source {
        IndexSourceKind::Disk | IndexSourceKind::Archive => {
            let path = settings.index_path()?;
            load_bundle_from_local_path(&path)?
        }
        IndexSourceKind::Http => {
            if let Some(AnyIndexSource::Http(src)) = reload_source {
                load_bundle_from_http(src.client())?
            } else {
                let url = settings.http_index_url()?.to_string();
                let cache_dir = settings.http_cache_dir().map(std::path::Path::to_path_buf);
                let client = HttpIndexClient::with_cache_dir(url, cache_dir);
                load_bundle_from_http(&client)?
            }
        }
        IndexSourceKind::ObjectStore => {
            #[cfg(feature = "gcs")]
            {
                if let Some(AnyIndexSource::Remote(src)) = reload_source {
                    src.load_bundle()?
                } else {
                    use anyhow::Context;
                    let url = settings.object_store_url()?.to_string();
                    let client = ObjectStoreIndexClient::new(&url)
                        .with_context(|| format!("connect to object store at {url}"))?;
                    load_bundle_from_object_store(&client)?
                }
            }
            #[cfg(not(feature = "gcs"))]
            {
                let _ = reload_source;
                anyhow::bail!(
                    "index.source = object_store requires the 'gcs' feature on uniques-http-api"
                )
            }
        }
    };
    QuerySnapshot::assemble(
        bundle,
        &settings.artists,
        settings.formats.as_ref(),
        &settings.collections,
    )
}

/// Load and assemble a [`QuerySnapshot`] directly from `settings` (convenience wrapper over
/// [`load_initial_snapshot`]).
pub fn load_snapshot_from_settings(settings: &Settings) -> Result<QuerySnapshot> {
    load_initial_snapshot(settings, None)
}

pub async fn reload_full_once(
    state: &AppState,
    settings: &Settings,
    source: &(impl IndexSource + 'static),
    nonunique_source: Option<&NonUniqueOverlaySource>,
) -> Result<()> {
    tick::reload_tick(state, settings, source, nonunique_source).await
}

pub(crate) async fn reload_full_locked(
    state: &AppState,
    settings: &Settings,
    source: &(impl IndexSource + 'static),
    nonunique_source: Option<&NonUniqueOverlaySource>,
    reload_guard: &tokio::sync::MutexGuard<'_, ()>,
) -> Result<()> {
    tick::reload_tick_locked(state, settings, source, nonunique_source, reload_guard).await
}

pub fn spawn_hot_reload(
    state: Arc<AppState>,
    settings: Arc<Settings>,
    source: impl IndexSource + 'static,
    nonunique_source: Option<NonUniqueOverlaySource>,
    interval_secs: u64,
) {
    drop(spawn_hot_reload_task(
        state,
        settings,
        source,
        nonunique_source,
        interval_secs,
    ));
}

pub(crate) fn spawn_hot_reload_task(
    state: Arc<AppState>,
    settings: Arc<Settings>,
    source: impl IndexSource + 'static,
    nonunique_source: Option<NonUniqueOverlaySource>,
    interval_secs: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        interval.tick().await;

        loop {
            interval.tick().await;
            if let Err(e) =
                tick::reload_tick(&state, &settings, &source, nonunique_source.as_ref()).await
            {
                tracing::error!("index hot-reload tick failed: {e:#}");
            }
        }
    })
}
