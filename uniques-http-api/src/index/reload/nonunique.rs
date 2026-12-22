use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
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
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

use crate::config::{IndexSourceKind, Settings};
use crate::http::state::AppState;
use crate::index::loader::cache::{
    commit_content_hashed_archive, prune_superseded_archives, remove_file_if_exists,
    stream_get_to_temp, write_file_atomic, ConditionalStream, StreamedFile,
};
#[cfg(feature = "gcs")]
use crate::index::loader::sidecar::verify_sha256;
use crate::index::loader::sidecar::{
    safe_archive_name, sibling_base_url, verify_digest_hex, verify_file_sha256,
    BlockingHttpClient, IndexVersionSidecar,
};
use crate::index::loader::{
    load_artist_credits_file, load_family_catalog, load_nonunique_index, MetadataOverlays,
    NonUniqueQueryIndex, TarZstIndexStorage,
};

pub const NONUNIQUE_VERSION_OBJECT: &str = "nonunique_version.json";
pub const NONUNIQUE_ARCHIVE_OBJECT: &str = "nonunique.tar.zst";
const NONUNIQUE_CACHE_META_FILE: &str = "nonunique_cache_meta.json";
const NONUNIQUE_ARCHIVE_STEM: &str = "nonunique";

const HTTP_TIMEOUT_SECS: u64 = 60;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct NonUniqueDiskCacheMeta {
    base_url: String,
    archive_file: String,
    sidecar: IndexVersionSidecar,
    sha256: String,
}

/// Reusable HTTP source for `nonunique_version.json` and `nonunique.tar.zst`, holding a lazy
/// [`BlockingHttpClient`] across ticks and an optional local `cache_dir` fallback so restarts
/// during S3 outages preserve live post-release card edits.
#[derive(Debug, Clone)]
pub struct HttpNonUniqueSource {
    base_url: String,
    cache_dir: Option<PathBuf>,
    client: BlockingHttpClient,
}

impl HttpNonUniqueSource {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            cache_dir: None,
            client: BlockingHttpClient::new(HTTP_TIMEOUT_SECS),
        }
    }

    pub fn with_cache_dir(base_url: impl Into<String>, cache_dir: Option<PathBuf>) -> Self {
        let cache_dir = cache_dir.filter(|p| !p.as_os_str().is_empty());
        Self {
            base_url: base_url.into(),
            cache_dir,
            client: BlockingHttpClient::new(HTTP_TIMEOUT_SECS),
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn cache_dir(&self) -> Option<&Path> {
        self.cache_dir.as_deref()
    }

    fn temp_dest_dir(&self) -> PathBuf {
        self.cache_dir
            .clone()
            .unwrap_or_else(std::env::temp_dir)
    }

    fn fetch_version_sync(&self) -> Result<Option<IndexVersionSidecar>> {
        let url = format!("{}/{NONUNIQUE_VERSION_OBJECT}", self.base_url);
        let client = self.client.get()?;
        let resp = client
            .get(&url)
            .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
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

    fn read_disk_cache_meta(&self, dir: &Path) -> Option<(PathBuf, NonUniqueDiskCacheMeta)> {
        let meta_path = dir.join(NONUNIQUE_CACHE_META_FILE);
        if !meta_path.is_file() {
            return None;
        }
        let bytes = match fs::read(&meta_path) {
            Ok(b) => b,
            Err(err) => {
                tracing::warn!(
                    path = %meta_path.display(),
                    "failed to read nonunique disk cache metadata: {err}"
                );
                return None;
            }
        };
        let meta: NonUniqueDiskCacheMeta = match serde_json::from_slice(&bytes) {
            Ok(m) => m,
            Err(err) => {
                tracing::warn!(
                    path = %meta_path.display(),
                    "ignoring corrupted nonunique disk cache metadata: {err}"
                );
                return None;
            }
        };
        if meta.base_url != self.base_url {
            return None;
        }
        let Some(archive_name) = safe_archive_name(&meta.archive_file) else {
            tracing::warn!(
                path = %meta_path.display(),
                archive_file = %meta.archive_file,
                "ignoring nonunique disk cache metadata with unsafe archive_file"
            );
            return None;
        };
        let archive_path = dir.join(archive_name);
        if !archive_path.is_file() {
            return None;
        }
        Some((archive_path, meta))
    }

    fn commit_disk_cache(&self, dir: &Path, streamed: StreamedFile, sidecar: &IndexVersionSidecar) {
        if let Err(err) = self.commit_disk_cache_inner(dir, streamed, sidecar) {
            tracing::warn!(
                cache_dir = %dir.display(),
                "failed to persist nonunique disk cache: {err:#}"
            );
        }
    }

    fn commit_disk_cache_inner(
        &self,
        dir: &Path,
        streamed: StreamedFile,
        sidecar: &IndexVersionSidecar,
    ) -> Result<()> {
        fs::create_dir_all(dir).with_context(|| format!("create cache dir {}", dir.display()))?;
        let sha256 = streamed.sha256;
        let bytes_written = streamed.bytes_written;
        let archive_file =
            commit_content_hashed_archive(dir, streamed.temp, NONUNIQUE_ARCHIVE_STEM, &sha256)?;

        let sidecar_bytes =
            serde_json::to_vec_pretty(sidecar).context("serialize cached nonunique_version.json")?;
        write_file_atomic(dir, NONUNIQUE_VERSION_OBJECT, &sidecar_bytes)?;

        let meta = NonUniqueDiskCacheMeta {
            base_url: self.base_url.clone(),
            archive_file: archive_file.clone(),
            sidecar: sidecar.clone(),
            sha256,
        };
        let meta_bytes =
            serde_json::to_vec_pretty(&meta).context("serialize nonunique_cache_meta.json")?;
        write_file_atomic(dir, NONUNIQUE_CACHE_META_FILE, &meta_bytes)?;

        prune_superseded_archives(dir, NONUNIQUE_ARCHIVE_STEM, NONUNIQUE_ARCHIVE_OBJECT, &archive_file);

        tracing::info!(
            cache_dir = %dir.display(),
            archive_file = %archive_file,
            version = sidecar.version,
            bytes = bytes_written,
            "updated nonunique disk cache"
        );
        Ok(())
    }

    fn load_from_cached_archive(
        &self,
        archive_path: &Path,
        meta: &NonUniqueDiskCacheMeta,
    ) -> Result<LoadedNonUniqueOverlay> {
        verify_file_sha256(archive_path, &meta.sha256, "cached nonunique archive")?;
        let storage = TarZstIndexStorage::open(archive_path)?;
        overlay_from_storage(meta.sidecar.version, &storage)
    }

    fn load_overlay_if_newer_sync(
        &self,
        current_version: u64,
        label: &str,
    ) -> Result<Option<LoadedNonUniqueOverlay>> {
        let disk_cache = self
            .cache_dir
            .as_deref()
            .and_then(|dir| self.read_disk_cache_meta(dir));

        let remote_sidecar = match self.fetch_version_sync() {
            Ok(Some(sidecar)) => sidecar,
            Ok(None) => {
                if let Some(ref dir) = self.cache_dir {
                    remove_file_if_exists(&dir.join(NONUNIQUE_VERSION_OBJECT));
                }
                return Ok(None);
            }
            Err(version_err) => {
                if let Some((ref archive_path, ref meta)) = disk_cache
                    && meta.sidecar.version > current_version
                {
                    match self.load_from_cached_archive(archive_path, meta) {
                        Ok(overlay) => {
                            tracing::warn!(
                                path = %archive_path.display(),
                                version = meta.sidecar.version,
                                "remote nonunique version check failed ({version_err:#}); falling back to local disk cache"
                            );
                            return Ok(Some(overlay));
                        }
                        Err(cache_err) => {
                            tracing::warn!(
                                path = %archive_path.display(),
                                "cached nonunique archive unusable during outage: {cache_err:#}"
                            );
                        }
                    }
                }
                return Err(version_err);
            }
        };

        if remote_sidecar.version <= current_version {
            return Ok(None);
        }

        if let Some((ref archive_path, ref meta)) = disk_cache {
            let version_matches = meta.sidecar.version == remote_sidecar.version;
            let sha_matches = remote_sidecar
                .sha256
                .as_deref()
                .is_none_or(|expected| meta.sha256.eq_ignore_ascii_case(expected.trim()));
            if version_matches && sha_matches {
                match self.load_from_cached_archive(archive_path, meta) {
                    Ok(overlay) => {
                        tracing::info!(
                            version = remote_sidecar.version,
                            path = %archive_path.display(),
                            "nonunique disk cache hit (version matches remote)"
                        );
                        return Ok(Some(overlay));
                    }
                    Err(err) => {
                        tracing::warn!(
                            path = %archive_path.display(),
                            "cached nonunique archive failed integrity check ({err:#}); re-downloading"
                        );
                    }
                }
            }
        }

        let archive_name =
            safe_archive_name(&remote_sidecar.archive_object).unwrap_or(NONUNIQUE_ARCHIVE_OBJECT);
        let url = format!("{}/{archive_name}", self.base_url);
        let stream_res = (|| -> Result<StreamedFile> {
            let client = self.client.get()?;
            let dest_dir = self.temp_dest_dir();
            let ConditionalStream::Downloaded(streamed) = stream_get_to_temp(
                &client,
                &url,
                HTTP_TIMEOUT_SECS,
                None,
                &dest_dir,
                NONUNIQUE_ARCHIVE_OBJECT,
            )?
            else {
                anyhow::bail!("unexpected 304 Not Modified for unconditional GET {url}");
            };
            if let Some(expected) = remote_sidecar.sha256.as_deref() {
                verify_digest_hex(&streamed.sha256, expected, "nonunique archive")?;
            }
            Ok(streamed)
        })();

        let streamed = match stream_res {
            Ok(streamed) => streamed,
            Err(fetch_err) => {
                if let Some((ref archive_path, ref meta)) = disk_cache
                    && meta.sidecar.version > current_version
                {
                    match self.load_from_cached_archive(archive_path, meta) {
                        Ok(overlay) => {
                            tracing::warn!(
                                path = %archive_path.display(),
                                version = meta.sidecar.version,
                                "remote nonunique archive download failed ({fetch_err:#}); falling back to local disk cache"
                            );
                            return Ok(Some(overlay));
                        }
                        Err(cache_err) => {
                            tracing::warn!(
                                path = %archive_path.display(),
                                "cached nonunique archive unusable during outage: {cache_err:#}"
                            );
                        }
                    }
                }
                return Err(fetch_err);
            }
        };

        let storage = TarZstIndexStorage::open(streamed.temp.path())
            .with_context(|| format!("open streamed {label}"))?;
        let overlay = overlay_from_storage(remote_sidecar.version, &storage)?;
        if let Some(ref dir) = self.cache_dir {
            self.commit_disk_cache(dir, streamed, &remote_sidecar);
        }
        Ok(Some(overlay))
    }
}

pub(crate) struct LoadedNonUniqueOverlay {
    pub version: u64,
    pub nonunique: NonUniqueQueryIndex,
    pub families: BTreeMap<i64, FamilyCatalogEntry>,
    pub artist_credits: Option<ArtistCreditsFile>,
    pub overlays: MetadataOverlays,
}

#[derive(Clone)]
pub enum NonUniqueOverlaySource {
    Disk {
        dir: PathBuf,
    },
    Http(HttpNonUniqueSource),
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

        let cache_dir = settings.http_cache_dir().map(Path::to_path_buf);

        if let Some(url) = settings
            .index
            .nonunique
            .url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Ok(Some(Self::from_url(url, cache_dir)?));
        }

        match settings.index.source {
            IndexSourceKind::Http => {
                let full_url = settings.http_index_url()?;
                let base_url = sibling_base_url(full_url);
                Ok(Some(Self::Http(HttpNonUniqueSource::with_cache_dir(
                    base_url, cache_dir,
                ))))
            }
            IndexSourceKind::ObjectStore => {
                let url = settings.object_store_url()?;
                Ok(Some(Self::from_object_store_url(url)?))
            }
            IndexSourceKind::Disk | IndexSourceKind::Archive => Ok(None),
        }
    }

    fn from_url(url: &str, cache_dir: Option<PathBuf>) -> Result<Self> {
        if url.starts_with("http://") || url.starts_with("https://") {
            let trimmed = url.trim_end_matches('/');
            let base = if trimmed.ends_with(".tar.zst") || trimmed.ends_with(".json") {
                sibling_base_url(trimmed)
            } else {
                trimmed.to_string()
            };
            Ok(Self::Http(HttpNonUniqueSource::with_cache_dir(
                base, cache_dir,
            )))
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
            Self::Http(http) => format!("{}/{NONUNIQUE_ARCHIVE_OBJECT}", http.base_url()),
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
            Self::Http(http) => http.fetch_version_sync(),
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

    pub(crate) fn load_overlay_if_newer_sync(
        &self,
        current_version: u64,
    ) -> Result<Option<LoadedNonUniqueOverlay>> {
        match self {
            Self::Http(http) => http.load_overlay_if_newer_sync(current_version, &self.label()),
            Self::Disk { dir } => {
                let Some(sidecar) = self.fetch_version_sync()? else {
                    return Ok(None);
                };
                if sidecar.version <= current_version {
                    return Ok(None);
                }
                let archive_name = safe_archive_name(&sidecar.archive_object)
                    .unwrap_or(NONUNIQUE_ARCHIVE_OBJECT);
                let path = dir.join(archive_name);
                if let Some(expected) = sidecar.sha256.as_deref() {
                    verify_file_sha256(&path, expected, "nonunique archive")?;
                }
                let storage = TarZstIndexStorage::open(&path)?;
                Ok(Some(overlay_from_storage(sidecar.version, &storage)?))
            }
            #[cfg(feature = "gcs")]
            Self::ObjectStore { store, prefix, .. } => {
                let Some(sidecar) = self.fetch_version_sync()? else {
                    return Ok(None);
                };
                if sidecar.version <= current_version {
                    return Ok(None);
                }
                let archive_name = safe_archive_name(&sidecar.archive_object)
                    .unwrap_or(NONUNIQUE_ARCHIVE_OBJECT);
                let store = Arc::clone(store);
                let path = prefix.child(archive_name);
                let bytes = block_on(async move {
                    let result = store
                        .get(&path)
                        .await
                        .with_context(|| format!("get {path}"))?;
                    Ok::<Vec<u8>, anyhow::Error>(
                        result.bytes().await.context("read archive body")?.to_vec(),
                    )
                })?;
                if let Some(expected) = sidecar.sha256.as_deref() {
                    verify_sha256(&bytes, expected, "nonunique archive")?;
                }
                let storage = TarZstIndexStorage::from_bytes(&bytes, self.label())?;
                Ok(Some(overlay_from_storage(sidecar.version, &storage)?))
            }
        }
    }
}

fn overlay_from_storage(version: u64, storage: &TarZstIndexStorage) -> Result<LoadedNonUniqueOverlay> {
    let nonunique = load_nonunique_index(storage)?
        .context("nonunique archive does not contain nonunique/ index files")?;
    let families = load_family_catalog(storage)?;
    let artist_credits = load_artist_credits_file(storage)?;
    let overlays = MetadataOverlays::load_from(storage)?;
    Ok(LoadedNonUniqueOverlay {
        version,
        nonunique,
        families,
        artist_credits,
        overlays,
    })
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

    let result = state.commit_nonunique_if_newer(overlay, settings).await?;

    if let Some((old_v, new_v)) = result {
        tracing::info!(
            "nonunique hot-reloaded: version {old_v} -> {new_v} (loaded in {:.2}s)",
            started.elapsed().as_secs_f64()
        );
    }
    Ok(result)
}

/// Check `source` for a newer `nonunique_version.json` and atomically apply the non-unique index
/// plus lightweight metadata overlays (`families`, `artist_credits`, `idgd_texts`, `sets`,
/// `unique_overlay`) without rebuilding [`crate::index::UniquesCore`].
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
    drop(spawn_nonunique_hot_reload_task(
        state,
        settings,
        source,
        interval_secs,
    ));
}

pub(crate) fn spawn_nonunique_hot_reload_task(
    state: Arc<AppState>,
    settings: Arc<Settings>,
    source: NonUniqueOverlaySource,
    interval_secs: u64,
) -> JoinHandle<()> {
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
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::loader::cache::content_hashed_archive_name;
    use crate::index::loader::sidecar::sha256_hex;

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

        let src = NonUniqueOverlaySource::Http(HttpNonUniqueSource::new(format!(
            "http://{addr}/search"
        )));
        let res = tokio::task::spawn_blocking(move || src.fetch_version_sync())
            .await
            .unwrap()
            .unwrap();
        assert!(res.is_none());

        server.abort();
    }

    fn build_minimal_nonunique_tar_zst(built_at_secs: u64) -> Vec<u8> {
        let mut compressed = Vec::new();
        {
            let enc = zstd::stream::Encoder::new(&mut compressed, 1).unwrap();
            let mut tar = tar::Builder::new(enc);
            let manifest = format!(
                r#"{{"version":1,"set":"TEST","built_at_secs":{built_at_secs},"card_count":0,"source_sets":[]}}"#
            );
            let entries: &[(&str, &[u8])] = &[
                ("nonunique/manifest.json", manifest.as_bytes()),
                (
                    "nonunique/catalog.json",
                    br#"{"set":"TEST","references":[]}"#,
                ),
                ("nonunique/prints.json", b"[]"),
                ("nonunique/cards.bin", b""),
            ];
            for (name, payload) in entries {
                let mut header = tar::Header::new_gnu();
                header.set_size(payload.len() as u64);
                header.set_mode(0o644);
                header.set_cksum();
                tar.append_data(&mut header, *name, *payload).unwrap();
            }
            let enc = tar.into_inner().unwrap();
            enc.finish().unwrap();
        }
        compressed
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_nonunique_reload_with_http_formats_runs_blocking_work_off_async_worker() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use crate::config::{FormatsSettings, FormatsSourceConfig};
        use crate::http::ServerState;
        use crate::index::UniquesIndex;
        use index_core::catalog::Catalog;

        let archive = Arc::new(build_minimal_nonunique_tar_zst(25));
        let manifest_hits = Arc::new(AtomicUsize::new(0));
        let manifest_hits_route = Arc::clone(&manifest_hits);

        let app = axum::Router::new()
            .route(
                "/search/nonunique_version.json",
                axum::routing::get(|| async {
                    r#"{"version":2,"archive_object":"nonunique.tar.zst"}"#
                }),
            )
            .route(
                "/search/nonunique.tar.zst",
                axum::routing::get({
                    let archive = Arc::clone(&archive);
                    move || {
                        let archive = Arc::clone(&archive);
                        async move { (*archive).clone() }
                    }
                }),
            )
            .route(
                "/formats/manifest.json",
                axum::routing::get(move || {
                    manifest_hits_route.fetch_add(1, Ordering::SeqCst);
                    async { "[]" }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let index = UniquesIndex::minimal_for_test(
            Catalog {
                set: "TEST".to_string(),
                faction_order: vec![],
                families: vec![],
                total_bit_span: 0,
            },
            1,
        );
        let server = ServerState::for_test(AppState::new_with_index(index));
        let mut settings = (*server.settings).clone();
        settings.formats = Some(FormatsSettings {
            source: FormatsSourceConfig::Http {
                manifest_url: format!("http://{addr}/formats/manifest.json"),
            },
            reload_interval_secs: 60,
        });
        let source = NonUniqueOverlaySource::Http(HttpNonUniqueSource::new(format!(
            "http://{addr}/search"
        )));

        let result = reload_nonunique_inner(&server.app, &settings, &source)
            .await
            .expect("http nonunique reload with http formats must not panic or error");
        assert_eq!(result, Some((0, 2)));
        assert_eq!(server.app.current_nonunique_version(), 2);
        assert!(
            manifest_hits.load(Ordering::SeqCst) >= 1,
            "load_format_index_from_http should have fetched formats manifest"
        );

        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_nonunique_reload_applies_unique_metadata_overlay_zero_copy() {
        use crate::http::ServerState;
        use crate::index::UniquesIndex;
        use index_core::card::LocaleText;
        use index_core::catalog::{Catalog, FamilyEntry, FamilySet};
        use index_core::idgd_catalog::{IdGdCatalog, IdGdCatalogEntry};
        use roaring::RoaringBitmap;

        let mut compressed = Vec::new();
        {
            let enc = zstd::stream::Encoder::new(&mut compressed, 1).unwrap();
            let mut tar = tar::Builder::new(enc);
            let idgd_texts = serde_json::json!({
                "entries": [{
                    "id_gd": 10,
                    "element_type": "OUTPUT",
                    "translations": {
                        "en_US": { "locale": "en_US", "text": "Updated overlay text." }
                    }
                }]
            });
            let sets_overlay = serde_json::json!({
                "sets": { "CORE": "Beyond the Gates" }
            });
            let unique_overlay = serde_json::json!({
                "banned_entries": ["AX_01"],
                "suspended_entries": [],
                "errated_refs": ["ALT_CORE_B_AX_01_U_1"],
                "family_artists": { "42": "Overlay Artist" }
            });
            let families = serde_json::json!({
                "families": [{
                    "id": 42,
                    "name": { "en_US": "Overlay Name" },
                    "card_type": "CHARACTER",
                    "subtypes": []
                }]
            });
            let manifest = r#"{"version":1,"set":"TEST","built_at_secs":30,"card_count":0,"source_sets":[]}"#;
            let entries: Vec<(&str, Vec<u8>)> = vec![
                ("nonunique/manifest.json", manifest.as_bytes().to_vec()),
                ("nonunique/catalog.json", br#"{"set":"TEST","references":[]}"#.to_vec()),
                ("nonunique/prints.json", b"[]".to_vec()),
                ("nonunique/cards.bin", b"".to_vec()),
                ("families.json", serde_json::to_vec(&families).unwrap()),
                ("idgd_texts.json", serde_json::to_vec(&idgd_texts).unwrap()),
                ("sets.json", serde_json::to_vec(&sets_overlay).unwrap()),
                ("unique_overlay.json", serde_json::to_vec(&unique_overlay).unwrap()),
            ];
            for (name, payload) in entries {
                let mut header = tar::Header::new_gnu();
                header.set_size(payload.len() as u64);
                header.set_mode(0o644);
                header.set_cksum();
                tar.append_data(&mut header, name, payload.as_slice()).unwrap();
            }
            let enc = tar.into_inner().unwrap();
            enc.finish().unwrap();
        }
        let archive = Arc::new(compressed);
        let app = axum::Router::new()
            .route(
                "/search/nonunique_version.json",
                axum::routing::get(|| async {
                    r#"{"version":5,"archive_object":"nonunique.tar.zst"}"#
                }),
            )
            .route(
                "/search/nonunique.tar.zst",
                axum::routing::get({
                    let archive = Arc::clone(&archive);
                    move || {
                        let archive = Arc::clone(&archive);
                        async move { (*archive).clone() }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let catalog = Catalog {
            set: "ALL_SETS".to_string(),
            faction_order: vec!["AX".to_string()],
            families: vec![FamilyEntry {
                start_bit: 0,
                faction: "AX".to_string(),
                family_number: "01".to_string(),
                family_id: "AX_01".to_string(),
                source_set: Some("CORE".to_string()),
                max_unique_id: 2,
                card_count: 1,
                first_reference: "ALT_CORE_B_AX_01_U_1".to_string(),
                name: BTreeMap::from([("en_US".to_string(), "Original Name".to_string())]),
                artist: "Original Artist".to_string(),
                card_sub_types: vec![],
                set: FamilySet {
                    reference: "CORE".to_string(),
                    name: "CORE".to_string(),
                    code: Some("BTG".to_string()),
                },
                card_family_id: Some(42),
                collector_family_number: Some("001".to_string()),
            }],
            total_bit_span: 2,
        };
        let mut index = UniquesIndex::minimal_for_test(catalog, 10);
        index.idgd_catalog = IdGdCatalog {
            set: "ALL_SETS".to_string(),
            entries: vec![IdGdCatalogEntry {
                id_gd: 10,
                card_count: 1,
                bitmap_bytes: 1,
                bitmap_file: "10.roar".to_string(),
                element_type: "OUTPUT".to_string(),
                translations: BTreeMap::from([(
                    "en_US".to_string(),
                    LocaleText {
                        locale: "en_US".to_string(),
                        text: "Original text.".to_string(),
                    },
                )]),
                m1: None,
                m2: None,
                m3: None,
                m4: None,
                ec: None,
                is_main: true,
                is_echo: false,
                duplicated_id_gd: vec![],
            }],
        };
        index.idgd_by_id = std::collections::HashMap::from([(10, 0)]);
        Arc::get_mut(&mut index.core).unwrap().present_cards = RoaringBitmap::from_iter([0]);

        let server = ServerState::for_test(AppState::new_with_index(index));
        let before = server.app.snapshot().unwrap();
        let source = NonUniqueOverlaySource::Http(HttpNonUniqueSource::new(format!(
            "http://{addr}/search"
        )));

        let result = reload_nonunique_inner(&server.app, &server.settings, &source)
            .await
            .unwrap();
        assert_eq!(result, Some((0, 5)));
        let after = server.app.snapshot().unwrap();
        assert!(Arc::ptr_eq(&before.index.core, &after.index.core));
        assert_eq!(
            after.index.idgd_entry(10).unwrap().translations["en_US"].text,
            "Updated overlay text."
        );
        assert_eq!(after.index.catalog.families[0].name["en_US"], "Overlay Name");
        assert_eq!(after.index.catalog.families[0].artist, "Overlay Artist");
        assert_eq!(after.index.catalog.families[0].set.name, "Beyond the Gates");
        assert_eq!(*after.index.banned(), RoaringBitmap::from_iter([0]));
        assert_eq!(*after.index.errated(), RoaringBitmap::from_iter([0]));

        server_task.abort();
    }

    #[tokio::test]
    async fn http_nonunique_disk_cache_hits_falls_back_on_outage_and_prunes_old_archives() {
        use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

        use axum::response::IntoResponse;

        let a_v10 = Arc::new(build_minimal_nonunique_tar_zst(10));
        let sha_v10 = sha256_hex(&a_v10);
        let file_v10 = content_hashed_archive_name(NONUNIQUE_ARCHIVE_STEM, &sha_v10);
        let a_v20 = Arc::new(build_minimal_nonunique_tar_zst(20));
        let sha_v20 = sha256_hex(&a_v20);
        let file_v20 = content_hashed_archive_name(NONUNIQUE_ARCHIVE_STEM, &sha_v20);

        let version = Arc::new(AtomicU64::new(10));
        let fail_remote = Arc::new(AtomicBool::new(false));
        let downloads = Arc::new(AtomicUsize::new(0));

        let ver_v = Arc::clone(&version);
        let fail_v = Arc::clone(&fail_remote);
        let sha10_v = sha_v10.clone();
        let sha20_v = sha_v20.clone();

        let ver_a = Arc::clone(&version);
        let fail_a = Arc::clone(&fail_remote);
        let dl_a = Arc::clone(&downloads);
        let a10 = Arc::clone(&a_v10);
        let a20 = Arc::clone(&a_v20);

        let app = axum::Router::new()
            .route(
                "/search/nonunique_version.json",
                axum::routing::get(move || {
                    let ver = Arc::clone(&ver_v);
                    let fail = Arc::clone(&fail_v);
                    let sha10 = sha10_v.clone();
                    let sha20 = sha20_v.clone();
                    async move {
                        if fail.load(Ordering::SeqCst) {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        let v = ver.load(Ordering::SeqCst);
                        let sha = if v == 20 { sha20 } else { sha10 };
                        format!(
                            r#"{{"version":{v},"archive_object":"nonunique.tar.zst","sha256":"{sha}"}}"#
                        )
                        .into_response()
                    }
                }),
            )
            .route(
                "/search/nonunique.tar.zst",
                axum::routing::get(move || {
                    let ver = Arc::clone(&ver_a);
                    let fail = Arc::clone(&fail_a);
                    let dl = Arc::clone(&dl_a);
                    let a10 = Arc::clone(&a10);
                    let a20 = Arc::clone(&a20);
                    async move {
                        if fail.load(Ordering::SeqCst) {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        dl.fetch_add(1, Ordering::SeqCst);
                        if ver.load(Ordering::SeqCst) == 20 {
                            (*a20).clone().into_response()
                        } else {
                            (*a10).clone().into_response()
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cache_dir =
            std::env::temp_dir().join(format!("nonunique_disk_cache_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&cache_dir).unwrap();
        let base_url = format!("http://{addr}/search");

        // 1. Cold fetch downloads v10 and commits content-hashed cache.
        let s1 = NonUniqueOverlaySource::Http(HttpNonUniqueSource::with_cache_dir(
            base_url.clone(),
            Some(cache_dir.clone()),
        ));
        let o1 = tokio::task::spawn_blocking(move || s1.load_overlay_if_newer_sync(0))
            .await
            .unwrap()
            .unwrap()
            .expect("v10 loaded");
        assert_eq!(o1.version, 10);
        assert_eq!(downloads.load(Ordering::SeqCst), 1);
        assert!(cache_dir.join(&file_v10).is_file());
        assert!(cache_dir.join(NONUNIQUE_CACHE_META_FILE).is_file());
        assert!(cache_dir.join(NONUNIQUE_VERSION_OBJECT).is_file());

        // 2. Restart with matching remote v10 hits cache without downloading.
        let s2 = NonUniqueOverlaySource::Http(HttpNonUniqueSource::with_cache_dir(
            base_url.clone(),
            Some(cache_dir.clone()),
        ));
        let o2 = tokio::task::spawn_blocking(move || s2.load_overlay_if_newer_sync(0))
            .await
            .unwrap()
            .unwrap()
            .expect("v10 from cache");
        assert_eq!(o2.version, 10);
        assert_eq!(downloads.load(Ordering::SeqCst), 1);

        // 3. Restart during remote outage falls back to cached v10 (preserving live post-release edits).
        fail_remote.store(true, Ordering::SeqCst);
        let s3 = NonUniqueOverlaySource::Http(HttpNonUniqueSource::with_cache_dir(
            base_url.clone(),
            Some(cache_dir.clone()),
        ));
        let o3 = tokio::task::spawn_blocking(move || s3.load_overlay_if_newer_sync(5))
            .await
            .unwrap()
            .unwrap()
            .expect("v10 fallback during outage");
        assert_eq!(o3.version, 10);
        assert_eq!(o3.nonunique.built_at_secs, 10);
        assert_eq!(downloads.load(Ordering::SeqCst), 1);

        // 4. Remote publishes v20 -> downloads v20, updates cache, prunes v10.
        fail_remote.store(false, Ordering::SeqCst);
        version.store(20, Ordering::SeqCst);
        let s4 = NonUniqueOverlaySource::Http(HttpNonUniqueSource::with_cache_dir(
            base_url,
            Some(cache_dir.clone()),
        ));
        let o4 = tokio::task::spawn_blocking(move || s4.load_overlay_if_newer_sync(10))
            .await
            .unwrap()
            .unwrap()
            .expect("v20 loaded");
        assert_eq!(o4.version, 20);
        assert_eq!(downloads.load(Ordering::SeqCst), 2);
        assert!(cache_dir.join(&file_v20).is_file());
        assert!(!cache_dir.join(&file_v10).exists());

        server.abort();
        let _ = fs::remove_dir_all(&cache_dir);
    }
}
