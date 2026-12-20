use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};

use super::archive::TarZstIndexStorage;
use super::cache::{
    commit_content_hashed_archive, prune_superseded_archives, remove_file_if_exists,
    stream_get_to_temp, write_file_atomic, ConditionalStream, StreamedFile,
};
use super::load_uniques_index_from;
use super::sidecar::{
    safe_archive_name, sibling_base_url, verify_digest_hex, verify_file_sha256, verify_sha256,
    BlockingHttpClient, IndexVersionSidecar, ARCHIVE_OBJECT, VERSION_OBJECT,
};
use crate::index::UniquesIndex;

const HTTP_TIMEOUT_SECS: u64 = 120;
const VERSION_TIMEOUT_SECS: u64 = 30;
const CACHE_META_FILE: &str = "cache_meta.json";
const ARCHIVE_STEM: &str = "full_index";

#[derive(Debug, Clone)]
struct CachedVersion {
    etag: Option<String>,
    sidecar: IndexVersionSidecar,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct HttpDiskCacheMeta {
    url: String,
    archive_url: String,
    #[serde(default)]
    archive_file: Option<String>,
    #[serde(default)]
    sidecar: Option<IndexVersionSidecar>,
    #[serde(default)]
    version_etag: Option<String>,
    #[serde(default)]
    archive_etag: Option<String>,
    sha256: String,
}

struct PendingCacheCommit {
    dir: PathBuf,
    archive_url: String,
    streamed: StreamedFile,
    sidecar: Option<IndexVersionSidecar>,
}

enum OpenedArchive {
    Cached {
        storage: TarZstIndexStorage,
    },
    Downloaded {
        storage: TarZstIndexStorage,
        pending_cache: Option<Box<PendingCacheCommit>>,
        /// Keeps the temp file alive until storage finishes loading when `cache_dir` is `None`.
        _ephemeral: Option<super::cache::TempFileGuard>,
    },
}

impl OpenedArchive {
    fn storage(&self) -> &TarZstIndexStorage {
        match self {
            Self::Cached { storage } | Self::Downloaded { storage, .. } => storage,
        }
    }

    fn into_pending_cache(self) -> Option<PendingCacheCommit> {
        match self {
            Self::Cached { .. } => None,
            Self::Downloaded { pending_cache, .. } => pending_cache.map(|b| *b),
        }
    }
}

/// Fetches a `full_index.tar.zst` archive from a plain, unauthenticated URL
/// (e.g. a public object storage bucket). No cloud SDK, no credentials --
/// just a GET, mirroring how `formats::source::HttpFormatsSource` fetches its
/// manifest. Hot-reload polls the sibling `version.json` sidecar (with ETag /
/// `If-None-Match`) and verifies `sha256` on the fly while streaming to disk.
///
/// Reuses a single lazy [`BlockingHttpClient`] across polls and archive downloads so TLS sessions
/// and pooled connections stay warm without constructing a client/runtime per tick.
///
/// When configured with a `cache_dir` (`index.http.cache_dir` / `INDEX__HTTP__CACHE_DIR`),
/// downloaded archives are stored under content-hashed filenames (`full_index.<sha256>.tar.zst`)
/// referenced by an atomically renamed `cache_meta.json` (pruning superseded archives and removing
/// stale `version.json` when absent). When `cache_dir` is `None`, downloads stream to a temporary
/// file in `std::env::temp_dir()` cleaned up on drop so peak RAM stays low.
#[derive(Debug, Clone)]
pub struct HttpIndexClient {
    url: String,
    cache_dir: Option<PathBuf>,
    cached_version: Arc<Mutex<Option<CachedVersion>>>,
    http_client: BlockingHttpClient,
}

impl HttpIndexClient {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            cache_dir: None,
            cached_version: Arc::new(Mutex::new(None)),
            http_client: BlockingHttpClient::new(HTTP_TIMEOUT_SECS),
        }
    }

    pub fn with_cache_dir(url: impl Into<String>, cache_dir: Option<PathBuf>) -> Self {
        let cache_dir = cache_dir.filter(|p| !p.as_os_str().is_empty());
        Self {
            url: url.into(),
            cache_dir,
            cached_version: Arc::new(Mutex::new(None)),
            http_client: BlockingHttpClient::new(HTTP_TIMEOUT_SECS),
        }
    }

    pub fn set_cache_dir(mut self, cache_dir: impl Into<PathBuf>) -> Self {
        let dir = cache_dir.into();
        self.cache_dir = (!dir.as_os_str().is_empty()).then_some(dir);
        self
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn cache_dir(&self) -> Option<&Path> {
        self.cache_dir.as_deref()
    }

    pub fn version_url(&self) -> String {
        format!("{}/{VERSION_OBJECT}", sibling_base_url(&self.url))
    }

    pub fn archive_url_for(&self, sidecar: &IndexVersionSidecar) -> String {
        match safe_archive_name(&sidecar.archive_object) {
            Some(name) => format!("{}/{name}", sibling_base_url(&self.url)),
            None => self.url.clone(),
        }
    }

    pub fn fetch_version_sync(&self) -> Result<Option<IndexVersionSidecar>> {
        let version_url = self.version_url();
        let client = self.http_client.get()?;
        let mut req = client
            .get(&version_url)
            .timeout(Duration::from_secs(VERSION_TIMEOUT_SECS));
        let cached_etag = self
            .cached_version
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|c| c.etag.clone());
        if let Some(etag) = cached_etag {
            req = req.header(reqwest::header::IF_NONE_MATCH, etag);
        }

        let response = req
            .send()
            .with_context(|| format!("fetch {version_url}"))?;
        let status = response.status();
        // Public S3 buckets without ListBucket return 403 for absent keys alongside 404.
        if status == StatusCode::NOT_FOUND || status == StatusCode::FORBIDDEN {
            *self
                .cached_version
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = None;
            return Ok(None);
        }
        if status == StatusCode::NOT_MODIFIED {
            let cached = self
                .cached_version
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .map(|c| c.sidecar.clone())
                .with_context(|| format!("{version_url} returned 304 without cached sidecar"))?;
            return Ok(Some(cached));
        }

        let response = response
            .error_for_status()
            .with_context(|| format!("fetch {version_url}"))?;
        let etag = response
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let bytes = response
            .bytes()
            .with_context(|| format!("read body {version_url}"))?;
        let sidecar: IndexVersionSidecar =
            serde_json::from_slice(&bytes).with_context(|| format!("parse {version_url}"))?;

        *self
            .cached_version
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(CachedVersion {
            etag,
            sidecar: sidecar.clone(),
        });

        Ok(Some(sidecar))
    }

    pub fn read_version_sync(&self) -> Result<u64> {
        Ok(self.fetch_version_sync()?.map_or(0, |s| s.version))
    }

    fn fetch_bytes_sync(&self, url: &str) -> Result<Vec<u8>> {
        let client = self.http_client.get()?;
        let response = client
            .get(url)
            .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
            .send()
            .with_context(|| format!("fetch {url}"))?
            .error_for_status()
            .with_context(|| format!("fetch {url}"))?;
        let bytes = response
            .bytes()
            .with_context(|| format!("read body {url}"))?;
        Ok(bytes.to_vec())
    }

    pub fn fetch_archive_bytes_sync(&self) -> Result<Vec<u8>> {
        self.fetch_bytes_sync(&self.url)
    }

    pub fn fetch_verified_archive_bytes_sync(
        &self,
        sidecar: Option<&IndexVersionSidecar>,
    ) -> Result<(String, Vec<u8>)> {
        let archive_url = sidecar
            .map(|s| self.archive_url_for(s))
            .unwrap_or_else(|| self.url.clone());
        let bytes = self.fetch_bytes_sync(&archive_url)?;
        if let Some(expected) = sidecar.and_then(|s| s.sha256.as_deref()) {
            verify_sha256(&bytes, expected, "http archive")?;
        }
        Ok((archive_url, bytes))
    }

    fn temp_dest_dir(&self) -> PathBuf {
        self.cache_dir
            .clone()
            .unwrap_or_else(std::env::temp_dir)
    }

    fn stream_archive_to_temp_sync(
        &self,
        archive_url: &str,
        if_none_match: Option<&str>,
        expected_sha256: Option<&str>,
    ) -> Result<ConditionalStream> {
        let client = self.http_client.get()?;
        let dest_dir = self.temp_dest_dir();
        let outcome = stream_get_to_temp(
            &client,
            archive_url,
            HTTP_TIMEOUT_SECS,
            if_none_match,
            &dest_dir,
            ARCHIVE_OBJECT,
        )?;
        if let ConditionalStream::Downloaded(ref streamed) = outcome
            && let Some(expected) = expected_sha256
        {
            verify_digest_hex(&streamed.sha256, expected, "http archive")?;
        }
        Ok(outcome)
    }

    fn open_downloaded(
        &self,
        archive_url: String,
        streamed: StreamedFile,
        sidecar: Option<IndexVersionSidecar>,
    ) -> Result<OpenedArchive> {
        let storage = TarZstIndexStorage::open(streamed.temp.path())?;
        if let Some(ref dir) = self.cache_dir {
            Ok(OpenedArchive::Downloaded {
                storage,
                pending_cache: Some(Box::new(PendingCacheCommit {
                    dir: dir.clone(),
                    archive_url,
                    streamed,
                    sidecar,
                })),
                _ephemeral: None,
            })
        } else {
            Ok(OpenedArchive::Downloaded {
                storage,
                pending_cache: None,
                _ephemeral: Some(streamed.temp),
            })
        }
    }

    fn read_disk_cache_meta(&self, dir: &Path) -> Option<(PathBuf, HttpDiskCacheMeta)> {
        let meta_path = dir.join(CACHE_META_FILE);
        if !meta_path.is_file() {
            return None;
        }
        let bytes = match fs::read(&meta_path) {
            Ok(b) => b,
            Err(err) => {
                tracing::warn!(
                    path = %meta_path.display(),
                    "failed to read http index disk cache metadata: {err}"
                );
                return None;
            }
        };
        let meta: HttpDiskCacheMeta = match serde_json::from_slice(&bytes) {
            Ok(m) => m,
            Err(err) => {
                tracing::warn!(
                    path = %meta_path.display(),
                    "ignoring corrupted http index disk cache metadata: {err}"
                );
                return None;
            }
        };
        if meta.url != self.url {
            tracing::info!(
                cached_url = %meta.url,
                configured_url = %self.url,
                "ignoring http index disk cache for different source URL"
            );
            return None;
        }
        let archive_name = match meta.archive_file.as_deref() {
            Some(raw) => match safe_archive_name(raw) {
                Some(name) => name,
                None => {
                    tracing::warn!(
                        path = %meta_path.display(),
                        archive_file = %raw,
                        "ignoring http index disk cache metadata with unsafe archive_file"
                    );
                    return None;
                }
            },
            None => ARCHIVE_OBJECT,
        };
        let archive_path = dir.join(archive_name);
        if !archive_path.is_file() {
            return None;
        }
        Some((archive_path, meta))
    }

    fn prime_cached_version_from_disk(&self, meta: &HttpDiskCacheMeta) {
        if let Some(ref sidecar) = meta.sidecar {
            let mut guard = self
                .cached_version
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if guard.is_none() {
                *guard = Some(CachedVersion {
                    etag: meta.version_etag.clone(),
                    sidecar: sidecar.clone(),
                });
            }
        }
    }

    fn commit_disk_cache(&self, pending: PendingCacheCommit) {
        if let Err(err) = self.commit_disk_cache_inner(pending) {
            tracing::warn!("failed to persist http index disk cache: {err:#}");
        }
    }

    fn commit_disk_cache_inner(&self, pending: PendingCacheCommit) -> Result<()> {
        fs::create_dir_all(&pending.dir)
            .with_context(|| format!("create cache dir {}", pending.dir.display()))?;

        let version_etag = self
            .cached_version
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|c| c.etag.clone());

        let sha256 = pending.streamed.sha256;
        let bytes_written = pending.streamed.bytes_written;
        let archive_etag = pending.streamed.etag;
        let archive_file =
            commit_content_hashed_archive(&pending.dir, pending.streamed.temp, ARCHIVE_STEM, &sha256)?;

        let meta = HttpDiskCacheMeta {
            url: self.url.clone(),
            archive_url: pending.archive_url,
            archive_file: Some(archive_file.clone()),
            sidecar: pending.sidecar.clone(),
            version_etag,
            archive_etag,
            sha256,
        };

        if let Some(ref sidecar) = pending.sidecar {
            let sidecar_bytes =
                serde_json::to_vec_pretty(sidecar).context("serialize cached version.json")?;
            write_file_atomic(&pending.dir, VERSION_OBJECT, &sidecar_bytes)?;
        } else {
            remove_file_if_exists(&pending.dir.join(VERSION_OBJECT));
        }

        let meta_bytes =
            serde_json::to_vec_pretty(&meta).context("serialize cached cache_meta.json")?;
        write_file_atomic(&pending.dir, CACHE_META_FILE, &meta_bytes)?;

        prune_superseded_archives(&pending.dir, ARCHIVE_STEM, ARCHIVE_OBJECT, &archive_file);

        tracing::info!(
            cache_dir = %pending.dir.display(),
            archive_file = %archive_file,
            version = pending.sidecar.as_ref().map(|s| s.version),
            bytes = bytes_written,
            "updated http index disk cache"
        );
        Ok(())
    }

    fn open_startup_storage(&self) -> Result<OpenedArchive> {
        let Some(cache_dir) = self.cache_dir.as_deref() else {
            let ConditionalStream::Downloaded(streamed) =
                self.stream_archive_to_temp_sync(&self.url, None, None)?
            else {
                anyhow::bail!(
                    "unexpected 304 Not Modified for unconditional GET {}",
                    self.url
                );
            };
            return self.open_downloaded(self.url.clone(), streamed, None);
        };

        let disk_cache = self.read_disk_cache_meta(cache_dir);
        if let Some((_, ref meta)) = disk_cache {
            self.prime_cached_version_from_disk(meta);
        }

        match self.fetch_version_sync() {
            Ok(Some(remote_sidecar)) => {
                if let Some((ref archive_path, ref meta)) = disk_cache {
                    let version_matches = meta
                        .sidecar
                        .as_ref()
                        .is_some_and(|c| c.version == remote_sidecar.version);
                    let remote_sha_matches = remote_sidecar
                        .sha256
                        .as_deref()
                        .is_none_or(|expected| meta.sha256.eq_ignore_ascii_case(expected.trim()));
                    if version_matches && remote_sha_matches {
                        match verify_file_sha256(archive_path, &meta.sha256, "cached http archive")
                        {
                            Ok(()) => {
                                tracing::info!(
                                    version = remote_sidecar.version,
                                    path = %archive_path.display(),
                                    "http index disk cache hit (version matches remote)"
                                );
                                return Ok(OpenedArchive::Cached {
                                    storage: TarZstIndexStorage::open(archive_path)?,
                                });
                            }
                            Err(err) => {
                                tracing::warn!(
                                    path = %archive_path.display(),
                                    "cached http archive failed integrity check ({err:#}); re-downloading"
                                );
                            }
                        }
                    }
                }

                let archive_url = self.archive_url_for(&remote_sidecar);
                match self.stream_archive_to_temp_sync(
                    &archive_url,
                    None,
                    remote_sidecar.sha256.as_deref(),
                ) {
                    Ok(ConditionalStream::Downloaded(streamed)) => {
                        self.open_downloaded(archive_url, streamed, Some(remote_sidecar))
                    }
                    Ok(ConditionalStream::NotModified) => {
                        anyhow::bail!(
                            "unexpected 304 Not Modified for unconditional GET {archive_url}"
                        )
                    }
                    Err(fetch_err) => {
                        if let Some((ref archive_path, ref meta)) = disk_cache
                            && verify_file_sha256(archive_path, &meta.sha256, "cached http archive")
                                .is_ok()
                        {
                            tracing::warn!(
                                path = %archive_path.display(),
                                "remote http archive download failed ({fetch_err:#}); falling back to local disk cache"
                            );
                            return Ok(OpenedArchive::Cached {
                                storage: TarZstIndexStorage::open(archive_path)?,
                            });
                        }
                        Err(fetch_err)
                    }
                }
            }
            Ok(None) => {
                let if_none_match = disk_cache
                    .as_ref()
                    .and_then(|(_, meta)| meta.archive_etag.as_deref());
                match self.stream_archive_to_temp_sync(&self.url, if_none_match, None) {
                    Ok(ConditionalStream::NotModified) => {
                        if let Some((ref archive_path, ref meta)) = disk_cache {
                            match verify_file_sha256(
                                archive_path,
                                &meta.sha256,
                                "cached http archive",
                            ) {
                                Ok(()) => {
                                    tracing::info!(
                                        path = %archive_path.display(),
                                        "http index disk cache hit (304 Not Modified)"
                                    );
                                    return Ok(OpenedArchive::Cached {
                                        storage: TarZstIndexStorage::open(archive_path)?,
                                    });
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        path = %archive_path.display(),
                                        "cached http archive failed integrity check after 304 ({err:#}); re-downloading"
                                    );
                                }
                            }
                        }
                        let ConditionalStream::Downloaded(streamed) =
                            self.stream_archive_to_temp_sync(&self.url, None, None)?
                        else {
                            anyhow::bail!(
                                "unexpected 304 Not Modified for unconditional GET {}",
                                self.url
                            );
                        };
                        self.open_downloaded(self.url.clone(), streamed, None)
                    }
                    Ok(ConditionalStream::Downloaded(streamed)) => {
                        self.open_downloaded(self.url.clone(), streamed, None)
                    }
                    Err(fetch_err) => {
                        if let Some((ref archive_path, ref meta)) = disk_cache
                            && verify_file_sha256(archive_path, &meta.sha256, "cached http archive")
                                .is_ok()
                        {
                            tracing::warn!(
                                path = %archive_path.display(),
                                "remote http archive fetch failed ({fetch_err:#}); falling back to local disk cache"
                            );
                            return Ok(OpenedArchive::Cached {
                                storage: TarZstIndexStorage::open(archive_path)?,
                            });
                        }
                        Err(fetch_err)
                    }
                }
            }
            Err(version_err) => {
                if let Some((ref archive_path, ref meta)) = disk_cache
                    && verify_file_sha256(archive_path, &meta.sha256, "cached http archive").is_ok()
                {
                    tracing::warn!(
                        path = %archive_path.display(),
                        "remote http version check failed ({version_err:#}); falling back to local disk cache"
                    );
                    return Ok(OpenedArchive::Cached {
                        storage: TarZstIndexStorage::open(archive_path)?,
                    });
                }
                Err(version_err)
            }
        }
    }
}

pub fn load_uniques_index_from_http(client: &HttpIndexClient) -> Result<UniquesIndex> {
    let opened = client.open_startup_storage()?;
    let index = load_uniques_index_from(opened.storage())?;
    if let Some(pending) = opened.into_pending_cache() {
        client.commit_disk_cache(pending);
    }
    Ok(index)
}

pub fn load_bundle_from_http(client: &HttpIndexClient) -> Result<super::LoadedIndexBundle> {
    let opened = client.open_startup_storage()?;
    let bundle = super::load_bundle_from_storage(opened.storage())?;
    if let Some(pending) = opened.into_pending_cache() {
        client.commit_disk_cache(pending);
    }
    Ok(bundle)
}

/// Reloads the HTTP index bundle using an already-fetched `sidecar` from `fetch_version_sync()`,
/// avoiding a redundant second `version.json` round-trip and TOCTOU mismatch between check and load.
pub fn load_bundle_from_http_with_sidecar(
    client: &HttpIndexClient,
    sidecar: Option<&IndexVersionSidecar>,
) -> Result<super::LoadedIndexBundle> {
    let archive_url = sidecar
        .map(|s| client.archive_url_for(s))
        .unwrap_or_else(|| client.url().to_string());
    let ConditionalStream::Downloaded(streamed) = client.stream_archive_to_temp_sync(
        &archive_url,
        None,
        sidecar.and_then(|s| s.sha256.as_deref()),
    )?
    else {
        anyhow::bail!("unexpected 304 Not Modified for unconditional GET {archive_url}");
    };
    let opened = client.open_downloaded(archive_url, streamed, sidecar.cloned())?;
    let bundle = super::load_bundle_from_storage(opened.storage())?;
    if let Some(pending) = opened.into_pending_cache() {
        client.commit_disk_cache(pending);
    }
    Ok(bundle)
}

pub fn load_bundle_from_http_for_reload(
    client: &HttpIndexClient,
) -> Result<super::LoadedIndexBundle> {
    let sidecar = client.fetch_version_sync()?;
    load_bundle_from_http_with_sidecar(client, sidecar.as_ref())
}

pub fn load_index_from_http(client: &HttpIndexClient) -> Result<crate::http::state::AppState> {
    Ok(crate::http::state::AppState::new_with_index(
        load_uniques_index_from_http(client)?,
    ))
}

pub fn load_app_state_from_http(
    client: &HttpIndexClient,
    settings: &crate::config::Settings,
) -> Result<crate::http::state::AppState> {
    use super::build_app_state;

    let bundle = load_bundle_from_http(client)?;
    build_app_state(bundle, settings)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

    use axum::{
        http::{header, HeaderMap, StatusCode},
        response::IntoResponse,
        routing::get,
        Router,
    };
    use tokio::net::TcpListener;

    use super::*;
    use crate::index::loader::cache::content_hashed_archive_name;
    use crate::index::loader::sidecar::sha256_hex;

    const FIXTURE_INDEX: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/minimal_index");

    fn pack_fixture_archive(built_at_secs: u64) -> Vec<u8> {
        let dir = Path::new(FIXTURE_INDEX);
        let mut tar_bytes = Vec::new();
        {
            let encoder = zstd::Encoder::new(&mut tar_bytes, 0).expect("create zstd encoder");
            let mut builder = tar::Builder::new(encoder);

            for entry in fs::read_dir(dir).expect("read fixture dir") {
                let entry = entry.expect("entry");
                let path = entry.path();
                if path.is_dir() {
                    continue;
                }
                let name = path.file_name().unwrap().to_string_lossy().to_string();
                let bytes = if name == "manifest.json" {
                    let mut val: serde_json::Value =
                        serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                    val["built_at_secs"] = serde_json::json!(built_at_secs);
                    serde_json::to_vec(&val).unwrap()
                } else {
                    fs::read(&path).unwrap()
                };
                let mut hdr = tar::Header::new_gnu();
                hdr.set_size(bytes.len() as u64);
                hdr.set_mode(0o644);
                hdr.set_cksum();
                builder.append_data(&mut hdr, name, &bytes[..]).unwrap();
            }

            let encoder = builder.into_inner().unwrap();
            encoder.finish().unwrap();
        }
        tar_bytes
    }

    #[test]
    fn archive_url_for_resolves_bare_name_and_falls_back_on_unsafe_or_nested_paths() {
        let client = HttpIndexClient::new("https://bucket.example/search/full_index.tar.zst");
        assert_eq!(
            client.version_url(),
            "https://bucket.example/search/version.json"
        );

        let bare = IndexVersionSidecar {
            version: 10,
            archive_object: "full_index-10.tar.zst".to_string(),
            sha256: None,
        };
        assert_eq!(
            client.archive_url_for(&bare),
            "https://bucket.example/search/full_index-10.tar.zst"
        );

        for fallback_name in [
            "../other.tar.zst",
            "search/full_index.tar.zst",
            "sub\\file.tar.zst",
            "full_index.tar.zst?x=1",
            "full_index%2Fother.tar.zst",
            "   ",
        ] {
            let sidecar = IndexVersionSidecar {
                version: 10,
                archive_object: fallback_name.to_string(),
                sha256: None,
            };
            assert_eq!(
                client.archive_url_for(&sidecar),
                "https://bucket.example/search/full_index.tar.zst",
                "expected fallback for archive_object={fallback_name:?}"
            );
        }
    }

    #[tokio::test]
    async fn read_version_returns_zero_when_sidecar_is_missing() {
        let app =
            Router::new().route("/search/version.json", get(|| async { StatusCode::NOT_FOUND }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = HttpIndexClient::new(format!("http://{addr}/search/full_index.tar.zst"));
        let c = client.clone();
        let version = tokio::task::spawn_blocking(move || c.read_version_sync())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(version, 0);
        assert!(client.http_client.is_initialized());

        server.abort();
    }

    #[tokio::test]
    async fn read_version_treats_403_as_missing_and_clears_cached_version() {
        let return_forbidden = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&return_forbidden);
        let saw_if_none_match = Arc::new(AtomicBool::new(false));
        let inm_flag = Arc::clone(&saw_if_none_match);

        let app = Router::new().route(
            "/search/version.json",
            get(move |headers: HeaderMap| {
                let flag = Arc::clone(&flag);
                let inm_flag = Arc::clone(&inm_flag);
                async move {
                    if headers.contains_key(header::IF_NONE_MATCH) {
                        inm_flag.store(true, Ordering::SeqCst);
                    }
                    if flag.load(Ordering::SeqCst) {
                        return StatusCode::FORBIDDEN.into_response();
                    }
                    (
                        StatusCode::OK,
                        [(header::ETAG, "\"v10\"")],
                        r#"{"version":10,"archive_object":"full_index.tar.zst"}"#,
                    )
                        .into_response()
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = HttpIndexClient::new(format!("http://{addr}/search/full_index.tar.zst"));
        let c1 = client.clone();
        assert_eq!(
            tokio::task::spawn_blocking(move || c1.read_version_sync())
                .await
                .unwrap()
                .unwrap(),
            10
        );

        return_forbidden.store(true, Ordering::SeqCst);
        let c2 = client.clone();
        assert_eq!(
            tokio::task::spawn_blocking(move || c2.read_version_sync())
                .await
                .unwrap()
                .unwrap(),
            0
        );
        assert!(saw_if_none_match.load(Ordering::SeqCst));
        assert!(client.cached_version.lock().unwrap().is_none());

        saw_if_none_match.store(false, Ordering::SeqCst);
        return_forbidden.store(false, Ordering::SeqCst);
        let c3 = client.clone();
        assert_eq!(
            tokio::task::spawn_blocking(move || c3.read_version_sync())
                .await
                .unwrap()
                .unwrap(),
            10
        );
        assert!(!saw_if_none_match.load(Ordering::SeqCst));

        server.abort();
    }

    #[tokio::test]
    async fn read_version_caches_etag_and_reuses_sidecar_on_304() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);
        let app = Router::new().route(
            "/search/version.json",
            get(move |headers: HeaderMap| {
                let hits = Arc::clone(&hits_clone);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    if headers
                        .get(header::IF_NONE_MATCH)
                        .and_then(|v| v.to_str().ok())
                        == Some("\"v42\"")
                    {
                        return StatusCode::NOT_MODIFIED.into_response();
                    }
                    (
                        StatusCode::OK,
                        [(header::ETAG, "\"v42\"")],
                        r#"{"version":42,"archive_object":"full_index.tar.zst"}"#,
                    )
                        .into_response()
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = HttpIndexClient::new(format!("http://{addr}/search/full_index.tar.zst"));
        let c1 = client.clone();
        let v1 = tokio::task::spawn_blocking(move || c1.read_version_sync())
            .await
            .unwrap()
            .unwrap();
        let c2 = client.clone();
        let v2 = tokio::task::spawn_blocking(move || c2.read_version_sync())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(v1, 42);
        assert_eq!(v2, 42);
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        server.abort();
    }

    #[tokio::test]
    async fn fetch_verified_archive_bytes_and_stream_check_sha256_and_cleanup_temp_on_mismatch() {
        let payload: &'static [u8] = b"fake archive bytes";
        let app = Router::new().route(
            "/search/full_index-42.tar.zst",
            get(move || async move { (StatusCode::OK, payload) }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cache_dir =
            std::env::temp_dir().join(format!("http_stream_sha_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&cache_dir).unwrap();
        let client = HttpIndexClient::with_cache_dir(
            format!("http://{addr}/search/full_index.tar.zst"),
            Some(cache_dir.clone()),
        );
        let ok_sidecar = IndexVersionSidecar {
            version: 42,
            archive_object: "full_index-42.tar.zst".to_string(),
            sha256: Some(sha256_hex(payload)),
        };
        let c1 = client.clone();
        let (url, bytes) = tokio::task::spawn_blocking(move || {
            c1.fetch_verified_archive_bytes_sync(Some(&ok_sidecar))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(url, format!("http://{addr}/search/full_index-42.tar.zst"));
        assert_eq!(bytes, payload);

        let bad_sidecar = IndexVersionSidecar {
            version: 42,
            archive_object: "full_index-42.tar.zst".to_string(),
            sha256: Some("0000".to_string()),
        };
        let c2 = client.clone();
        let err = tokio::task::spawn_blocking(move || {
            load_bundle_from_http_with_sidecar(&c2, Some(&bad_sidecar))
        })
        .await
        .unwrap()
        .err()
        .expect("expected sha256 mismatch error");
        assert!(
            err.to_string().contains("sha256 mismatch"),
            "unexpected err: {err}"
        );
        let leftover: Vec<_> = fs::read_dir(&cache_dir).unwrap().collect();
        assert!(
            leftover.is_empty(),
            "temp file must be removed after sha256 mismatch"
        );

        server.abort();
        let _ = fs::remove_dir_all(&cache_dir);
    }

    #[tokio::test]
    async fn disk_cache_uses_content_hash_prunes_old_archives_and_removes_stale_version_json() {
        let archive_v10 = Arc::new(pack_fixture_archive(10));
        let sha_v10 = sha256_hex(&archive_v10);
        let file_v10 = content_hashed_archive_name(ARCHIVE_STEM, &sha_v10);
        let archive_v20 = Arc::new(pack_fixture_archive(20));
        let sha_v20 = sha256_hex(&archive_v20);
        let file_v20 = content_hashed_archive_name(ARCHIVE_STEM, &sha_v20);
        let archive_v30 = Arc::new(pack_fixture_archive(30));
        let sha_v30 = sha256_hex(&archive_v30);
        let file_v30 = content_hashed_archive_name(ARCHIVE_STEM, &sha_v30);

        let active_version = Arc::new(AtomicU64::new(10));
        let fail_remote = Arc::new(AtomicBool::new(false));
        let missing_version = Arc::new(AtomicBool::new(false));
        let archive_downloads = Arc::new(AtomicUsize::new(0));
        let saw_inm = Arc::new(AtomicBool::new(false));

        let ver_for_v = Arc::clone(&active_version);
        let fail_for_v = Arc::clone(&fail_remote);
        let miss_for_v = Arc::clone(&missing_version);
        let inm_for_v = Arc::clone(&saw_inm);
        let sha10_v = sha_v10.clone();
        let sha20_v = sha_v20.clone();

        let ver_for_a = Arc::clone(&active_version);
        let fail_for_a = Arc::clone(&fail_remote);
        let dl_for_a = Arc::clone(&archive_downloads);
        let a10 = Arc::clone(&archive_v10);
        let a20 = Arc::clone(&archive_v20);
        let a30 = Arc::clone(&archive_v30);

        let app = Router::new()
            .route(
                "/search/version.json",
                get(move |headers: HeaderMap| {
                    let ver = Arc::clone(&ver_for_v);
                    let fail = Arc::clone(&fail_for_v);
                    let miss = Arc::clone(&miss_for_v);
                    let inm = Arc::clone(&inm_for_v);
                    let sha10 = sha10_v.clone();
                    let sha20 = sha20_v.clone();
                    async move {
                        if fail.load(Ordering::SeqCst) {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        if miss.load(Ordering::SeqCst) {
                            return StatusCode::NOT_FOUND.into_response();
                        }
                        let v = ver.load(Ordering::SeqCst);
                        let etag = format!("\"v{v}\"");
                        if headers
                            .get(header::IF_NONE_MATCH)
                            .and_then(|h| h.to_str().ok())
                            == Some(etag.as_str())
                        {
                            inm.store(true, Ordering::SeqCst);
                            return StatusCode::NOT_MODIFIED.into_response();
                        }
                        let sha = if v == 20 { sha20 } else { sha10 };
                        let body = format!(
                            r#"{{"version":{v},"archive_object":"full_index.tar.zst","sha256":"{sha}"}}"#
                        );
                        (StatusCode::OK, [(header::ETAG, etag)], body).into_response()
                    }
                }),
            )
            .route(
                "/search/full_index.tar.zst",
                get(move || {
                    let ver = Arc::clone(&ver_for_a);
                    let fail = Arc::clone(&fail_for_a);
                    let dl = Arc::clone(&dl_for_a);
                    let a10 = Arc::clone(&a10);
                    let a20 = Arc::clone(&a20);
                    let a30 = Arc::clone(&a30);
                    async move {
                        if fail.load(Ordering::SeqCst) {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        dl.fetch_add(1, Ordering::SeqCst);
                        let bytes = match ver.load(Ordering::SeqCst) {
                            20 => (*a20).clone(),
                            30 => (*a30).clone(),
                            _ => (*a10).clone(),
                        };
                        (StatusCode::OK, bytes).into_response()
                    }
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let cache_dir =
            std::env::temp_dir().join(format!("http_disk_cache_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&cache_dir).unwrap();
        // Seed a legacy unhashed archive and unrelated nonunique file to verify selective pruning.
        fs::write(cache_dir.join(ARCHIVE_OBJECT), b"legacy").unwrap();
        fs::write(cache_dir.join("nonunique.keep.tar.zst"), b"keep").unwrap();

        let url = format!("http://{addr}/search/full_index.tar.zst");

        // 1. Cold start downloads v10 into content-hashed file, writes meta/version, prunes legacy.
        let c1 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b1 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b1.index.manifest().built_at_secs, 10);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 1);
        assert!(cache_dir.join(&file_v10).is_file());
        assert!(!cache_dir.join(ARCHIVE_OBJECT).exists());
        assert!(cache_dir.join("nonunique.keep.tar.zst").is_file());
        assert!(cache_dir.join(VERSION_OBJECT).is_file());
        assert!(cache_dir.join(CACHE_META_FILE).is_file());

        // 2. Restart hits cached v10 via 304 and skips archive download.
        let c2 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b2 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b2.index.manifest().built_at_secs, 10);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 1);
        assert!(saw_inm.load(Ordering::SeqCst));

        // 3. Restart during remote outage falls back cleanly to local disk cache.
        fail_remote.store(true, Ordering::SeqCst);
        let c3 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b3 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c3))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b3.index.manifest().built_at_secs, 10);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 1);

        // 4. Remote publishes v20 -> hot-reload writes v20, updates cache_meta.json, prunes v10.
        fail_remote.store(false, Ordering::SeqCst);
        active_version.store(20, Ordering::SeqCst);
        let c4 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b4 = tokio::task::spawn_blocking(move || load_bundle_from_http_for_reload(&c4))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b4.index.manifest().built_at_secs, 20);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 2);
        assert!(cache_dir.join(&file_v20).is_file());
        assert!(!cache_dir.join(&file_v10).exists());

        // 5. Next restart hits cached v20 with zero additional archive download.
        let c5 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b5 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c5))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b5.index.manifest().built_at_secs, 20);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 2);

        // 6. Corrupted archive on disk triggers re-download and repairs cache.
        fs::write(cache_dir.join(&file_v20), b"corrupted bytes").unwrap();
        let c6 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b6 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c6))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b6.index.manifest().built_at_secs, 20);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 3);

        // 7. When remote version.json disappears (404), committing v30 removes stale version.json.
        missing_version.store(true, Ordering::SeqCst);
        active_version.store(30, Ordering::SeqCst);
        let c7 = HttpIndexClient::with_cache_dir(url, Some(cache_dir.clone()));
        let b7 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c7))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b7.index.manifest().built_at_secs, 30);
        assert!(cache_dir.join(&file_v30).is_file());
        assert!(!cache_dir.join(&file_v20).exists());
        assert!(!cache_dir.join(VERSION_OBJECT).exists());
        assert!(cache_dir.join("nonunique.keep.tar.zst").is_file());

        server.abort();
        let _ = fs::remove_dir_all(&cache_dir);
    }

    #[tokio::test]
    async fn reload_with_supplied_sidecar_fetches_archive_without_calling_version_json() {
        let archive = Arc::new(pack_fixture_archive(50));
        let sha = sha256_hex(&archive);
        let version_hits = Arc::new(AtomicUsize::new(0));
        let v_hits = Arc::clone(&version_hits);

        let app = Router::new()
            .route(
                "/search/version.json",
                get(move || {
                    v_hits.fetch_add(1, Ordering::SeqCst);
                    async { StatusCode::INTERNAL_SERVER_ERROR }
                }),
            )
            .route(
                "/search/full_index-50.tar.zst",
                get(move || {
                    let archive = Arc::clone(&archive);
                    async move { (StatusCode::OK, (*archive).clone()) }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = HttpIndexClient::new(format!("http://{addr}/search/full_index.tar.zst"));
        let sidecar = IndexVersionSidecar {
            version: 50,
            archive_object: "full_index-50.tar.zst".to_string(),
            sha256: Some(sha),
        };
        let bundle = tokio::task::spawn_blocking(move || {
            load_bundle_from_http_with_sidecar(&client, Some(&sidecar))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(bundle.index.manifest().built_at_secs, 50);
        assert_eq!(version_hits.load(Ordering::SeqCst), 0);

        server.abort();
    }
}
