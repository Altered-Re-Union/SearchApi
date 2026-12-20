use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use index_core::artist_credits::ArtistCreditsFile;
use index_core::family_catalog::FamilyCatalogEntry;
#[cfg(feature = "gcs")]
use object_store::path::Path as ObjectPath;
#[cfg(feature = "gcs")]
use object_store::ObjectStore;
use reqwest::StatusCode;
use tokio::time::MissedTickBehavior;

use crate::config::{IndexSourceKind, Settings};
use crate::http::state::AppState;
use crate::index::loader::sidecar::{
    blocking_http_client, safe_archive_name, sibling_base_url, verify_sha256, IndexVersionSidecar,
};
use crate::index::loader::{
    load_artist_credits_file, load_family_catalog, load_nonunique_index, NonUniqueQueryIndex,
    TarZstIndexStorage,
};

pub const NONUNIQUE_VERSION_OBJECT: &str = "nonunique_version.json";
pub const NONUNIQUE_ARCHIVE_OBJECT: &str = "nonunique.tar.zst";

const HTTP_TIMEOUT_SECS: u64 = 60;

pub(crate) struct LoadedNonUniqueOverlay {
    pub version: u64,
    pub nonunique: NonUniqueQueryIndex,
    pub families: BTreeMap<i64, FamilyCatalogEntry>,
    pub artist_credits: Option<ArtistCreditsFile>,
}

#[derive(Clone)]
pub enum NonUniqueOverlaySource {
    Disk {
        dir: PathBuf,
    },
    Http {
        base_url: String,
    },
    #[cfg(feature = "gcs")]
    ObjectStore {
        store: Arc<dyn ObjectStore>,
        prefix: ObjectPath,
        source_url: String,
    },
}

impl NonUniqueOverlaySource {
    pub fn from_settings(settings: &Settings) -> Result<Option<Self>> {
        if let Some(dir) = settings
            .index
            .nonunique
            .dir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Ok(Some(Self::Disk {
                dir: PathBuf::from(dir),
            }));
        }

        if let Some(url) = settings
            .index
            .nonunique
            .url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Ok(Some(Self::from_url(url)?));
        }

        match settings.index.source {
            IndexSourceKind::Http => {
                let full_url = settings.http_index_url()?;
                let base_url = sibling_base_url(full_url);
                Ok(Some(Self::Http { base_url }))
            }
            IndexSourceKind::ObjectStore => {
                let url = settings.object_store_url()?;
                Ok(Some(Self::from_object_store_url(url)?))
            }
            IndexSourceKind::Disk | IndexSourceKind::Archive => Ok(None),
        }
    }

    fn from_url(url: &str) -> Result<Self> {
        if url.starts_with("http://") || url.starts_with("https://") {
            let trimmed = url.trim_end_matches('/');
            let base = if trimmed.ends_with(".tar.zst") || trimmed.ends_with(".json") {
                sibling_base_url(trimmed)
            } else {
                trimmed.to_string()
            };
            Ok(Self::Http { base_url: base })
        } else {
            Self::from_object_store_url(url)
        }
    }

    #[cfg(feature = "gcs")]
    fn from_object_store_url(url: &str) -> Result<Self> {
        let parsed = url::Url::parse(url).with_context(|| format!("parse nonunique url {url}"))?;
        let (store, prefix) = object_store::parse_url(&parsed)
            .with_context(|| format!("parse nonunique object store url {url}"))?;
        Ok(Self::ObjectStore {
            store: Arc::from(store),
            prefix,
            source_url: url.to_string(),
        })
    }

    #[cfg(not(feature = "gcs"))]
    fn from_object_store_url(url: &str) -> Result<Self> {
        anyhow::bail!(
            "object_store nonunique overlay ({url}) requires the 'gcs' feature on uniques-http-api"
        )
    }

    pub(crate) fn label(&self) -> String {
        match self {
            Self::Disk { dir } => dir.join(NONUNIQUE_ARCHIVE_OBJECT).display().to_string(),
            Self::Http { base_url } => format!("{base_url}/{NONUNIQUE_ARCHIVE_OBJECT}"),
            #[cfg(feature = "gcs")]
            Self::ObjectStore { source_url, .. } => {
                format!(
                    "{}/{}",
                    source_url.trim_end_matches('/'),
                    NONUNIQUE_ARCHIVE_OBJECT
                )
            }
        }
    }

    fn fetch_version_sync(&self) -> Result<Option<IndexVersionSidecar>> {
        match self {
            Self::Disk { dir } => {
                let path = dir.join(NONUNIQUE_VERSION_OBJECT);
                if !path.is_file() {
                    return Ok(None);
                }
                let bytes =
                    fs::read(&path).with_context(|| format!("read {}", path.display()))?;
                let sidecar: IndexVersionSidecar = serde_json::from_slice(&bytes)
                    .with_context(|| format!("parse {}", path.display()))?;
                Ok(Some(sidecar))
            }
            Self::Http { base_url } => {
                let url = format!("{base_url}/{NONUNIQUE_VERSION_OBJECT}");
                let client = blocking_http_client(HTTP_TIMEOUT_SECS)?;
                let resp = client
                    .get(&url)
                    .send()
                    .with_context(|| format!("fetch {url}"))?;
                let status = resp.status();
                // Public S3 buckets without ListBucket return 403 for absent keys alongside 404.
                if status == StatusCode::NOT_FOUND || status == StatusCode::FORBIDDEN {
                    return Ok(None);
                }
                let resp = resp
                    .error_for_status()
                    .with_context(|| format!("fetch {url}"))?;
                let bytes = resp.bytes().with_context(|| format!("read {url}"))?;
                let sidecar: IndexVersionSidecar =
                    serde_json::from_slice(&bytes).with_context(|| format!("parse {url}"))?;
                Ok(Some(sidecar))
            }
            #[cfg(feature = "gcs")]
            Self::ObjectStore { store, prefix, .. } => {
                let store = Arc::clone(store);
                let path = prefix.child(NONUNIQUE_VERSION_OBJECT);
                block_on(async move {
                    match store.get(&path).await {
                        Ok(result) => {
                            let bytes = result
                                .bytes()
                                .await
                                .context("read nonunique_version.json body")?;
                            let sidecar: IndexVersionSidecar = serde_json::from_slice(&bytes)
                                .context("parse nonunique_version.json")?;
                            Ok(Some(sidecar))
                        }
                        Err(object_store::Error::NotFound { .. }) => Ok(None),
                        Err(err) => Err(err.into()),
                    }
                })
            }
        }
    }

    fn fetch_archive_bytes_sync(&self, sidecar: &IndexVersionSidecar) -> Result<Vec<u8>> {
        let archive_name =
            safe_archive_name(&sidecar.archive_object).unwrap_or(NONUNIQUE_ARCHIVE_OBJECT);
        let bytes = match self {
            Self::Disk { dir } => {
                let path = dir.join(archive_name);
                fs::read(&path).with_context(|| format!("read {}", path.display()))?
            }
            Self::Http { base_url } => {
                let url = format!("{base_url}/{archive_name}");
                let client = blocking_http_client(HTTP_TIMEOUT_SECS)?;
                let resp = client
                    .get(&url)
                    .send()
                    .with_context(|| format!("fetch {url}"))?
                    .error_for_status()
                    .with_context(|| format!("fetch {url}"))?;
                resp.bytes()
                    .with_context(|| format!("read {url}"))?
                    .to_vec()
            }
            #[cfg(feature = "gcs")]
            Self::ObjectStore { store, prefix, .. } => {
                let store = Arc::clone(store);
                let path = prefix.child(archive_name);
                block_on(async move {
                    let result = store
                        .get(&path)
                        .await
                        .with_context(|| format!("get {path}"))?;
                    Ok::<Vec<u8>, anyhow::Error>(
                        result.bytes().await.context("read archive body")?.to_vec(),
                    )
                })?
            }
        };

        if let Some(expected) = sidecar.sha256.as_deref() {
            verify_sha256(&bytes, expected, "nonunique archive")?;
        }

        Ok(bytes)
    }

    pub(crate) fn load_overlay_if_newer_sync(
        &self,
        current_version: u64,
    ) -> Result<Option<LoadedNonUniqueOverlay>> {
        let Some(sidecar) = self.fetch_version_sync()? else {
            return Ok(None);
        };
        if sidecar.version <= current_version {
            return Ok(None);
        }
        let version = sidecar.version;
        let bytes = self.fetch_archive_bytes_sync(&sidecar)?;
        let storage = TarZstIndexStorage::from_bytes(&bytes, self.label())?;
        let nonunique = load_nonunique_index(&storage)?
            .context("nonunique archive does not contain nonunique/ index files")?;
        let families = load_family_catalog(&storage)?;
        let artist_credits = load_artist_credits_file(&storage)?;
        Ok(Some(LoadedNonUniqueOverlay {
            version,
            nonunique,
            families,
            artist_credits,
        }))
    }
}

#[cfg(feature = "gcs")]
fn block_on<F, T>(fut: F) -> T
where
    F: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        std::thread::spawn(move || handle.block_on(fut))
            .join()
            .expect("nonunique object-store helper thread panicked")
    } else {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build current-thread runtime")
            .block_on(fut)
    }
}

pub(crate) async fn reload_nonunique_inner(
    state: &AppState,
    settings: &Settings,
    source: &NonUniqueOverlaySource,
) -> Result<Option<(u64, u64)>> {
    if !state.is_ready() {
        return Ok(None);
    }
    let current = state.current_nonunique_version();
    let started = std::time::Instant::now();
    let src = source.clone();
    let Some(overlay) =
        tokio::task::spawn_blocking(move || src.load_overlay_if_newer_sync(current)).await??
    else {
        return Ok(None);
    };

    tracing::info!(
        "nonunique hot-reload applying: version {current} -> {} ({})",
        overlay.version,
        source.label()
    );

    let result = state.commit_nonunique_if_newer(
        overlay.version,
        overlay.nonunique,
        (!overlay.families.is_empty()).then_some(overlay.families),
        overlay.artist_credits,
        settings,
    )?;

    if let Some((old_v, new_v)) = result {
        tracing::info!(
            "nonunique hot-reloaded: version {old_v} -> {new_v} (loaded in {:.2}s)",
            started.elapsed().as_secs_f64()
        );
    }
    Ok(result)
}

/// Check `source` for a newer `nonunique_version.json` and atomically hot-swap the non-unique
/// index (plus families & artist credits) into `state` without touching the uniques index.
pub async fn reload_nonunique_once(
    state: &Arc<AppState>,
    settings: &Arc<Settings>,
    source: &NonUniqueOverlaySource,
) -> Result<Option<(u64, u64)>> {
    reload_nonunique_inner(state, settings, source).await
}

pub fn spawn_nonunique_hot_reload(
    state: Arc<AppState>,
    settings: Arc<Settings>,
    source: NonUniqueOverlaySource,
    interval_secs: u64,
) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        interval.tick().await;

        loop {
            interval.tick().await;
            if let Err(e) = reload_nonunique_once(&state, &settings, &source).await {
                tracing::error!("nonunique hot-reload tick failed: {e:#}");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_source_returns_none_when_version_file_absent() {
        let dir = std::env::temp_dir().join("nonunique-missing-dir-test");
        let src = NonUniqueOverlaySource::Disk { dir };
        assert!(src.fetch_version_sync().unwrap().is_none());
    }

    #[test]
    fn disk_source_reads_valid_version_sidecar() {
        let dir =
            std::env::temp_dir().join(format!("nonunique_sidecar_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join(NONUNIQUE_VERSION_OBJECT),
            r#"{"version":42,"archive_object":"nonunique.tar.zst"}"#,
        )
        .unwrap();

        let src = NonUniqueOverlaySource::Disk { dir: dir.clone() };
        let sidecar = src.fetch_version_sync().unwrap().expect("sidecar present");
        assert_eq!(sidecar.version, 42);
        assert_eq!(sidecar.archive_object, "nonunique.tar.zst");
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn http_source_treats_403_as_missing_sidecar() {
        let app = axum::Router::new().route(
            "/search/nonunique_version.json",
            axum::routing::get(|| async { StatusCode::FORBIDDEN }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let src = NonUniqueOverlaySource::Http {
            base_url: format!("http://{addr}/search"),
        };
        let res = tokio::task::spawn_blocking(move || src.fetch_version_sync())
            .await
            .unwrap()
            .unwrap();
        assert!(res.is_none());

        server.abort();
    }
}
