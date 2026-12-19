use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use reqwest::StatusCode;

use super::archive::TarZstIndexStorage;
use super::load_uniques_index_from;
use super::object_store::{IndexVersionSidecar, VERSION_OBJECT};
use super::sidecar::{blocking_http_client, safe_archive_name, sibling_base_url, verify_sha256};
use crate::index::UniquesIndex;

const HTTP_TIMEOUT_SECS: u64 = 120;
const VERSION_TIMEOUT_SECS: u64 = 30;

#[derive(Debug, Clone)]
struct CachedVersion {
    etag: Option<String>,
    sidecar: IndexVersionSidecar,
}

/// Fetches a `full_index.tar.zst` archive from a plain, unauthenticated URL
/// (e.g. a public object storage bucket). No cloud SDK, no credentials --
/// just a GET, mirroring how `formats::source::HttpFormatsSource` fetches its
/// manifest. Hot-reload polls the sibling `version.json` sidecar (with ETag /
/// `If-None-Match`) and verifies `sha256` before swapping in a new archive.
#[derive(Debug, Clone)]
pub struct HttpIndexClient {
    url: String,
    cached_version: Arc<Mutex<Option<CachedVersion>>>,
}

impl HttpIndexClient {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            cached_version: Arc::new(Mutex::new(None)),
        }
    }

    pub fn url(&self) -> &str {
        &self.url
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

    fn fetch_bytes_sync(&self, url: &str) -> Result<Vec<u8>> {
        let client = blocking_http_client(HTTP_TIMEOUT_SECS)?;
        let response = client
            .get(url)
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
}

pub fn load_uniques_index_from_http(client: &HttpIndexClient) -> Result<UniquesIndex> {
    let bytes = client.fetch_archive_bytes_sync()?;
    let storage = TarZstIndexStorage::from_bytes(&bytes, client.url())?;
    load_uniques_index_from(&storage)
}

pub fn load_bundle_from_http(client: &HttpIndexClient) -> Result<super::LoadedIndexBundle> {
    let bytes = client.fetch_archive_bytes_sync()?;
    let storage = TarZstIndexStorage::from_bytes(&bytes, client.url())?;
    super::load_bundle_from_storage(&storage)
}

pub fn load_bundle_from_http_for_reload(
    client: &HttpIndexClient,
) -> Result<super::LoadedIndexBundle> {
    let sidecar = client.fetch_version_sync()?;
    let (archive_url, bytes) = client.fetch_verified_archive_bytes_sync(sidecar.as_ref())?;
    let storage = TarZstIndexStorage::from_bytes(&bytes, &archive_url)?;
    super::load_bundle_from_storage(&storage)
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
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use axum::{
        http::{header, HeaderMap, StatusCode},
        response::IntoResponse,
        routing::get,
        Router,
    };
    use sha2::{Digest, Sha256};
    use tokio::net::TcpListener;

    use super::*;

    fn sha256_hex(bytes: &[u8]) -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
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
        let app = Router::new().route("/search/version.json", get(|| async { StatusCode::NOT_FOUND }));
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
}
