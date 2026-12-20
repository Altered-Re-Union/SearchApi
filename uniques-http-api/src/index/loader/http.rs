use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};

use super::archive::TarZstIndexStorage;
use super::load_uniques_index_from;
use super::sidecar::{
    blocking_http_client, safe_archive_name, sha256_hex, sibling_base_url, verify_file_sha256,
    verify_sha256, IndexVersionSidecar, ARCHIVE_OBJECT, VERSION_OBJECT,
};
use crate::index::UniquesIndex;

const HTTP_TIMEOUT_SECS: u64 = 120;
const VERSION_TIMEOUT_SECS: u64 = 30;
const CACHE_META_FILE: &str = "cache_meta.json";

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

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
    sidecar: Option<IndexVersionSidecar>,
    #[serde(default)]
    version_etag: Option<String>,
    #[serde(default)]
    archive_etag: Option<String>,
    sha256: String,
}

enum ConditionalBytes {
    NotModified,
    Fetched {
        bytes: Vec<u8>,
        etag: Option<String>,
    },
}

struct PendingCacheWrite {
    dir: PathBuf,
    archive_url: String,
    bytes: Vec<u8>,
    sidecar: Option<IndexVersionSidecar>,
    archive_etag: Option<String>,
}

/// Fetches a `full_index.tar.zst` archive from a plain, unauthenticated URL
/// (e.g. a public object storage bucket). No cloud SDK, no credentials --
/// just a GET, mirroring how `formats::source::HttpFormatsSource` fetches its
/// manifest. Hot-reload polls the sibling `version.json` sidecar (with ETag /
/// `If-None-Match`) and verifies `sha256` before swapping in a new archive.
///
/// When configured with a `cache_dir` (`index.http.cache_dir` / `INDEX__HTTP__CACHE_DIR`),
/// downloaded archives and metadata (`version.json` / `cache_meta.json` with ETag & SHA-256)
/// are cached atomically on disk so restarts reuse the local archive when the remote version
/// matches (or fall back to the cache on transient remote errors), and hot-reloads keep the
/// cache up to date.
#[derive(Debug, Clone)]
pub struct HttpIndexClient {
    url: String,
    cache_dir: Option<PathBuf>,
    cached_version: Arc<Mutex<Option<CachedVersion>>>,
}

impl HttpIndexClient {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            cache_dir: None,
            cached_version: Arc::new(Mutex::new(None)),
        }
    }

    pub fn with_cache_dir(url: impl Into<String>, cache_dir: Option<PathBuf>) -> Self {
        let cache_dir = cache_dir.filter(|p| !p.as_os_str().is_empty());
        Self {
            url: url.into(),
            cache_dir,
            cached_version: Arc::new(Mutex::new(None)),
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
        let client = blocking_http_client(VERSION_TIMEOUT_SECS)?;
        let mut req = client.get(&version_url);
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

    fn fetch_bytes_with_etag_sync(
        &self,
        url: &str,
        if_none_match: Option<&str>,
    ) -> Result<ConditionalBytes> {
        let client = blocking_http_client(HTTP_TIMEOUT_SECS)?;
        let mut req = client.get(url);
        if let Some(etag) = if_none_match {
            req = req.header(reqwest::header::IF_NONE_MATCH, etag);
        }
        let response = req.send().with_context(|| format!("fetch {url}"))?;
        if response.status() == StatusCode::NOT_MODIFIED {
            return Ok(ConditionalBytes::NotModified);
        }
        let response = response
            .error_for_status()
            .with_context(|| format!("fetch {url}"))?;
        let etag = response
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let bytes = response
            .bytes()
            .with_context(|| format!("read body {url}"))?;
        Ok(ConditionalBytes::Fetched {
            bytes: bytes.to_vec(),
            etag,
        })
    }

    fn fetch_bytes_sync(&self, url: &str) -> Result<Vec<u8>> {
        match self.fetch_bytes_with_etag_sync(url, None)? {
            ConditionalBytes::Fetched { bytes, .. } => Ok(bytes),
            ConditionalBytes::NotModified => {
                anyhow::bail!("unexpected 304 Not Modified for unconditional GET {url}")
            }
        }
    }

    pub fn fetch_archive_bytes_sync(&self) -> Result<Vec<u8>> {
        self.fetch_bytes_sync(&self.url)
    }

    pub fn fetch_verified_archive_bytes_sync(
        &self,
        sidecar: Option<&IndexVersionSidecar>,
    ) -> Result<(String, Vec<u8>)> {
        let (archive_url, bytes, _) = self.fetch_verified_archive_with_etag_sync(sidecar)?;
        Ok((archive_url, bytes))
    }

    fn fetch_verified_archive_with_etag_sync(
        &self,
        sidecar: Option<&IndexVersionSidecar>,
    ) -> Result<(String, Vec<u8>, Option<String>)> {
        let archive_url = sidecar
            .map(|s| self.archive_url_for(s))
            .unwrap_or_else(|| self.url.clone());
        let (bytes, etag) = match self.fetch_bytes_with_etag_sync(&archive_url, None)? {
            ConditionalBytes::Fetched { bytes, etag } => (bytes, etag),
            ConditionalBytes::NotModified => {
                anyhow::bail!("unexpected 304 Not Modified for unconditional GET {archive_url}")
            }
        };

        if let Some(expected) = sidecar.and_then(|s| s.sha256.as_deref()) {
            verify_sha256(&bytes, expected, "http archive")?;
        }

        Ok((archive_url, bytes, etag))
    }

    fn read_disk_cache_meta(&self, dir: &Path) -> Option<(PathBuf, HttpDiskCacheMeta)> {
        let archive_path = dir.join(ARCHIVE_OBJECT);
        let meta_path = dir.join(CACHE_META_FILE);
        if !archive_path.is_file() || !meta_path.is_file() {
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

    fn write_disk_cache(&self, pending: &PendingCacheWrite) {
        if let Err(err) = self.write_disk_cache_inner(pending) {
            tracing::warn!(
                cache_dir = %pending.dir.display(),
                "failed to persist http index disk cache: {err:#}"
            );
        }
    }

    fn write_disk_cache_inner(&self, pending: &PendingCacheWrite) -> Result<()> {
        fs::create_dir_all(&pending.dir)
            .with_context(|| format!("create cache dir {}", pending.dir.display()))?;

        let version_etag = self
            .cached_version
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|c| c.etag.clone());

        let meta = HttpDiskCacheMeta {
            url: self.url.clone(),
            archive_url: pending.archive_url.clone(),
            sidecar: pending.sidecar.clone(),
            version_etag,
            archive_etag: pending.archive_etag.clone(),
            sha256: sha256_hex(&pending.bytes),
        };

        write_file_atomic(&pending.dir, ARCHIVE_OBJECT, &pending.bytes)?;
        if let Some(ref sidecar) = pending.sidecar {
            let sidecar_bytes =
                serde_json::to_vec_pretty(sidecar).context("serialize cached version.json")?;
            write_file_atomic(&pending.dir, VERSION_OBJECT, &sidecar_bytes)?;
        }
        let meta_bytes =
            serde_json::to_vec_pretty(&meta).context("serialize cached cache_meta.json")?;
        write_file_atomic(&pending.dir, CACHE_META_FILE, &meta_bytes)?;

        tracing::info!(
            cache_dir = %pending.dir.display(),
            version = pending.sidecar.as_ref().map(|s| s.version),
            bytes = pending.bytes.len(),
            "updated http index disk cache"
        );
        Ok(())
    }

    fn open_startup_storage(&self) -> Result<(TarZstIndexStorage, Option<PendingCacheWrite>)> {
        let Some(cache_dir) = self.cache_dir.as_deref() else {
            let bytes = self.fetch_archive_bytes_sync()?;
            let storage = TarZstIndexStorage::from_bytes(&bytes, self.url())?;
            return Ok((storage, None));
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
                                return Ok((TarZstIndexStorage::open(archive_path)?, None));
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

                match self.fetch_verified_archive_with_etag_sync(Some(&remote_sidecar)) {
                    Ok((archive_url, bytes, archive_etag)) => {
                        let storage = TarZstIndexStorage::from_bytes(&bytes, &archive_url)?;
                        let pending = PendingCacheWrite {
                            dir: cache_dir.to_path_buf(),
                            archive_url,
                            bytes,
                            sidecar: Some(remote_sidecar),
                            archive_etag,
                        };
                        Ok((storage, Some(pending)))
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
                                return Ok((TarZstIndexStorage::open(archive_path)?, None));
                            }
                        Err(fetch_err)
                    }
                }
            }
            Ok(None) => {
                let if_none_match = disk_cache
                    .as_ref()
                    .and_then(|(_, meta)| meta.archive_etag.as_deref());
                match self.fetch_bytes_with_etag_sync(&self.url, if_none_match) {
                    Ok(ConditionalBytes::NotModified) => {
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
                                    return Ok((TarZstIndexStorage::open(archive_path)?, None));
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        path = %archive_path.display(),
                                        "cached http archive failed integrity check after 304 ({err:#}); re-downloading"
                                    );
                                }
                            }
                        }
                        let (archive_url, bytes, archive_etag) =
                            self.fetch_verified_archive_with_etag_sync(None)?;
                        let storage = TarZstIndexStorage::from_bytes(&bytes, &archive_url)?;
                        let pending = PendingCacheWrite {
                            dir: cache_dir.to_path_buf(),
                            archive_url,
                            bytes,
                            sidecar: None,
                            archive_etag,
                        };
                        Ok((storage, Some(pending)))
                    }
                    Ok(ConditionalBytes::Fetched { bytes, etag }) => {
                        let storage = TarZstIndexStorage::from_bytes(&bytes, self.url())?;
                        let pending = PendingCacheWrite {
                            dir: cache_dir.to_path_buf(),
                            archive_url: self.url.clone(),
                            bytes,
                            sidecar: None,
                            archive_etag: etag,
                        };
                        Ok((storage, Some(pending)))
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
                                return Ok((TarZstIndexStorage::open(archive_path)?, None));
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
                        return Ok((TarZstIndexStorage::open(archive_path)?, None));
                    }
                Err(version_err)
            }
        }
    }
}

fn write_file_atomic(dir: &Path, filename: &str, bytes: &[u8]) -> Result<()> {
    let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".{filename}.tmp.{}.{seq}", std::process::id());
    let tmp_path = dir.join(tmp_name);
    let target_path = dir.join(filename);

    let write_res = (|| -> Result<()> {
        let mut file = fs::File::create(&tmp_path)
            .with_context(|| format!("create temp file {}", tmp_path.display()))?;
        file.write_all(bytes)
            .with_context(|| format!("write temp file {}", tmp_path.display()))?;
        file.sync_all()
            .with_context(|| format!("sync temp file {}", tmp_path.display()))?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if let Err(err) = fs::rename(&tmp_path, &target_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err).with_context(|| {
            format!(
                "rename {} -> {}",
                tmp_path.display(),
                target_path.display()
            )
        });
    }

    Ok(())
}

pub fn load_uniques_index_from_http(client: &HttpIndexClient) -> Result<UniquesIndex> {
    let (storage, pending_cache) = client.open_startup_storage()?;
    let index = load_uniques_index_from(&storage)?;
    if let Some(pending) = pending_cache {
        client.write_disk_cache(&pending);
    }
    Ok(index)
}

pub fn load_bundle_from_http(client: &HttpIndexClient) -> Result<super::LoadedIndexBundle> {
    let (storage, pending_cache) = client.open_startup_storage()?;
    let bundle = super::load_bundle_from_storage(&storage)?;
    if let Some(pending) = pending_cache {
        client.write_disk_cache(&pending);
    }
    Ok(bundle)
}

pub fn load_bundle_from_http_for_reload(
    client: &HttpIndexClient,
) -> Result<super::LoadedIndexBundle> {
    let sidecar = client.fetch_version_sync()?;
    let (archive_url, bytes, archive_etag) =
        client.fetch_verified_archive_with_etag_sync(sidecar.as_ref())?;
    let storage = TarZstIndexStorage::from_bytes(&bytes, &archive_url)?;
    let bundle = super::load_bundle_from_storage(&storage)?;
    if let Some(dir) = client.cache_dir() {
        client.write_disk_cache(&PendingCacheWrite {
            dir: dir.to_path_buf(),
            archive_url,
            bytes,
            sidecar,
            archive_etag,
        });
    }
    Ok(bundle)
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
        let version = tokio::task::spawn_blocking(move || client.read_version_sync())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(version, 0);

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

        // Next poll returns 403 -> treated as missing (0) and cache cleared.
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

        // Subsequent 200 OK must not send stale If-None-Match.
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
    async fn fetch_verified_archive_bytes_checks_sha256() {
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

        let client = HttpIndexClient::new(format!("http://{addr}/search/full_index.tar.zst"));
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
            c2.fetch_verified_archive_bytes_sync(Some(&bad_sidecar))
        })
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            err.to_string().contains("sha256 mismatch"),
            "unexpected err: {err}"
        );

        server.abort();
    }

    #[tokio::test]
    async fn disk_cache_hits_on_restart_falls_back_on_remote_error_and_updates_on_reload() {
        let archive_v10 = Arc::new(pack_fixture_archive(10));
        let sha_v10 = sha256_hex(&archive_v10);
        let archive_v20 = Arc::new(pack_fixture_archive(20));
        let sha_v20 = sha256_hex(&archive_v20);

        let active_version = Arc::new(AtomicU64::new(10));
        let fail_remote = Arc::new(AtomicBool::new(false));
        let archive_downloads = Arc::new(AtomicUsize::new(0));
        let saw_inm = Arc::new(AtomicBool::new(false));

        let ver_for_v = Arc::clone(&active_version);
        let fail_for_v = Arc::clone(&fail_remote);
        let inm_for_v = Arc::clone(&saw_inm);
        let sha10_v = sha_v10.clone();
        let sha20_v = sha_v20.clone();

        let ver_for_a = Arc::clone(&active_version);
        let fail_for_a = Arc::clone(&fail_remote);
        let dl_for_a = Arc::clone(&archive_downloads);
        let a10 = Arc::clone(&archive_v10);
        let a20 = Arc::clone(&archive_v20);

        let app = Router::new()
            .route(
                "/search/version.json",
                get(move |headers: HeaderMap| {
                    let ver = Arc::clone(&ver_for_v);
                    let fail = Arc::clone(&fail_for_v);
                    let inm = Arc::clone(&inm_for_v);
                    let sha10 = sha10_v.clone();
                    let sha20 = sha20_v.clone();
                    async move {
                        if fail.load(Ordering::SeqCst) {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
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
                    async move {
                        if fail.load(Ordering::SeqCst) {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        dl.fetch_add(1, Ordering::SeqCst);
                        let bytes = if ver.load(Ordering::SeqCst) == 20 {
                            (*a20).clone()
                        } else {
                            (*a10).clone()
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
        let url = format!("http://{addr}/search/full_index.tar.zst");

        // 1. Cold start downloads v10 and writes cache_dir/{full_index.tar.zst, version.json, cache_meta.json}.
        let c1 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b1 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b1.index.manifest().built_at_secs, 10);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 1);
        assert!(cache_dir.join(ARCHIVE_OBJECT).is_file());
        assert!(cache_dir.join(VERSION_OBJECT).is_file());
        assert!(cache_dir.join(CACHE_META_FILE).is_file());

        // 2. Restart (fresh client, empty in-memory state): matches remote v10 via 304 and skips archive download.
        let c2 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b2 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c2))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b2.index.manifest().built_at_secs, 10);
        assert_eq!(
            archive_downloads.load(Ordering::SeqCst),
            1,
            "cache hit must not re-download full_index.tar.zst"
        );
        assert!(
            saw_inm.load(Ordering::SeqCst),
            "restart should prime If-None-Match ETag from disk cache"
        );

        // 3. Restart during remote outage (503) falls back cleanly to local disk cache.
        fail_remote.store(true, Ordering::SeqCst);
        let c3 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b3 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c3))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b3.index.manifest().built_at_secs, 10);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 1);

        // 4. Remote publishes v20 -> hot-reload downloads v20 and updates disk cache.
        fail_remote.store(false, Ordering::SeqCst);
        active_version.store(20, Ordering::SeqCst);
        let c4 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b4 = tokio::task::spawn_blocking(move || load_bundle_from_http_for_reload(&c4))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b4.index.manifest().built_at_secs, 20);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 2);

        // 5. Next restart hits cached v20 with zero additional archive download.
        let c5 = HttpIndexClient::with_cache_dir(url.clone(), Some(cache_dir.clone()));
        let b5 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c5))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b5.index.manifest().built_at_secs, 20);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 2);

        // 6. Corrupted archive on disk triggers re-download and repairs cache.
        fs::write(cache_dir.join(ARCHIVE_OBJECT), b"corrupted bytes").unwrap();
        let c6 = HttpIndexClient::with_cache_dir(url, Some(cache_dir.clone()));
        let b6 = tokio::task::spawn_blocking(move || load_bundle_from_http(&c6))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b6.index.manifest().built_at_secs, 20);
        assert_eq!(archive_downloads.load(Ordering::SeqCst), 3);

        server.abort();
        let _ = fs::remove_dir_all(&cache_dir);
    }
}
