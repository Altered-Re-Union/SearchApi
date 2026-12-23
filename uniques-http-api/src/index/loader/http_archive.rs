//! Download of a published archive over plain HTTP(S), with an optional local cache.

use std::fs;
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use reqwest::blocking::{Client, Response};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use super::archive::TarZstIndexStorage;
use super::sidecar::{hex, IndexVersionSidecar};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const VERSION_TIMEOUT: Duration = Duration::from_secs(30);
const ARCHIVE_TIMEOUT: Duration = Duration::from_secs(600);
/// Upper bound on `version.json` / `nonunique_version.json` response bodies (1 MiB).
const MAX_VERSION_BODY_BYTES: usize = 1024 * 1024;
/// Total HTTP attempts for transient transport / 5xx / 429 / 408 errors.
const MAX_HTTP_ATTEMPTS: u32 = 3;
/// Consecutive SHA-256 mismatch downloads allowed for a single published sidecar before rejecting
/// it until a newer sidecar is published (absorbs brief propagation lag without retrying forever).
const MAX_SHA256_MISMATCH_RETRIES: u32 = 3;
const PARTIAL_SUFFIX: &str = ".part";
/// A partial download older than this was left by a process that was killed.
const STALE_PARTIAL_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// Process-wide blocking HTTP client. Keeping it in a `static OnceLock` reuses TCP/TLS pools
/// across calls while ensuring the blocking client is never dropped on an async Tokio worker.
static SHARED_HTTP_CLIENT: OnceLock<std::result::Result<Client, String>> = OnceLock::new();

fn shared_http_client() -> Result<&'static Client> {
    SHARED_HTTP_CLIENT
        .get_or_init(|| {
            Client::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                .build()
                .map_err(|e| format!("build http client: {e}"))
        })
        .as_ref()
        .map_err(|e| anyhow::anyhow!("{e}"))
}

fn retry_backoff(attempt: u32) -> Duration {
    #[cfg(test)]
    {
        Duration::from_millis(10 * u64::from(attempt))
    }
    #[cfg(not(test))]
    {
        Duration::from_millis(250 * u64::from(attempt))
    }
}

fn is_retryable_status(status: StatusCode) -> bool {
    status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
}

/// A `.tar.zst` archive and the version sidecar published next to it.
///
/// The archive is streamed to a file, never held compressed in memory. With a cache directory the
/// last archive that loaded cleanly is kept as `<name>.<sha256>.tar.zst`, described by
/// `<name>.cache.json`: a restart reuses it when the published version did not change, or when the
/// remote cannot serve a usable archive.
#[derive(Debug, Clone)]
pub(crate) struct HttpArchiveClient {
    name: &'static str,
    archive_url: String,
    version_url: String,
    cache_dir: Option<PathBuf>,
    /// Published version whose verified content does not load (or repeatedly failed SHA-256
    /// verification), so that polls do not download it again and again.
    rejected: Arc<Mutex<Option<IndexVersionSidecar>>>,
    /// Consecutive SHA-256 mismatch count for the latest failing sidecar.
    sha256_mismatches: Arc<Mutex<Option<(IndexVersionSidecar, u32)>>>,
}

#[derive(Debug, Serialize, Deserialize)]
struct CacheMeta {
    /// Configured archive URL, so that a cache never serves another source.
    archive_url: String,
    sha256: String,
    #[serde(default)]
    sidecar: Option<IndexVersionSidecar>,
}

struct Download {
    file: NamedTempFile,
    sha256: String,
}

impl HttpArchiveClient {
    pub(crate) fn new(
        name: &'static str,
        archive_url: String,
        version_object: &str,
        cache_dir: Option<PathBuf>,
    ) -> Self {
        Self {
            name,
            version_url: sibling_url(&archive_url, version_object),
            archive_url,
            cache_dir,
            rejected: Arc::default(),
            sha256_mismatches: Arc::default(),
        }
    }

    pub(crate) fn version_url(&self) -> &str {
        &self.version_url
    }

    /// The published sidecar, or `None` when the publisher does not write one.
    pub(crate) fn fetch_version(&self) -> Result<Option<IndexVersionSidecar>> {
        let url = &self.version_url;
        let response = get(url, VERSION_TIMEOUT)?;
        // Public buckets that forbid listing answer 403 for a missing object.
        if matches!(response.status(), StatusCode::NOT_FOUND | StatusCode::FORBIDDEN) {
            return Ok(None);
        }
        let response = response
            .error_for_status()
            .with_context(|| format!("fetch {url}"))?;
        if let Some(len) = response.content_length() {
            if len > MAX_VERSION_BODY_BYTES as u64 {
                bail!("version sidecar {url} exceeds {MAX_VERSION_BODY_BYTES} bytes ({len} bytes)");
            }
        }
        let mut body = Vec::new();
        response
            .take((MAX_VERSION_BODY_BYTES as u64) + 1)
            .read_to_end(&mut body)
            .with_context(|| format!("read {url}"))?;
        if body.len() > MAX_VERSION_BODY_BYTES {
            bail!("version sidecar {url} exceeds {MAX_VERSION_BODY_BYTES} bytes");
        }
        serde_json::from_slice(&body)
            .map(Some)
            .with_context(|| format!("parse {url}"))
    }

    /// Load the published archive, or the cached one when the remote cannot serve an archive that
    /// `load` accepts. Meant for a start, where an old index is better than none.
    pub(crate) fn load_latest<T>(
        &self,
        load: impl Fn(&TarZstIndexStorage) -> Result<T>,
    ) -> Result<T> {
        self.load_latest_with_version(load).map(|(_, value)| value)
    }

    /// Like [`Self::load_latest`], also returning the `version.json` version (live or cached) when
    /// one was present.
    pub(crate) fn load_latest_with_version<T>(
        &self,
        load: impl Fn(&TarZstIndexStorage) -> Result<T>,
    ) -> Result<(Option<u64>, T)> {
        let published = match self.fetch_version() {
            Ok(sidecar) => {
                let version = sidecar.as_ref().map(|s| s.version);
                self.load_version(sidecar.as_ref(), &load)
                    .map(|value| (version, value))
            }
            // Without a cache, the archive itself may still be reachable.
            Err(err) if self.cache_meta().is_none() => {
                tracing::warn!("{err:#}; fetching {} without a version", self.archive_url);
                self.load_version(None, &load).map(|value| (None, value))
            }
            Err(err) => Err(err),
        };
        published.or_else(|err| match self.load_cached_with_version(&load) {
            Some(cached) => {
                tracing::warn!("serving the cached {} archive: {err:#}", self.name);
                cached
            }
            None => Err(err),
        })
    }

    /// Load the published archive when its version is above `current`. When the remote cannot serve
    /// it, load the cached one if that is above `current`.
    pub(crate) fn load_newer_than<T>(
        &self,
        current: u64,
        load: impl Fn(&TarZstIndexStorage) -> Result<T>,
    ) -> Result<Option<(u64, T)>> {
        let published = self.fetch_version().and_then(|sidecar| {
            sidecar
                .filter(|s| s.version > current)
                .map(|s| Ok((s.version, self.load_version(Some(&s), &load)?)))
                .transpose()
        });
        published.or_else(|err| {
            let cached_version = self
                .cache_meta()
                .and_then(|meta| meta.sidecar)
                .map(|sidecar| sidecar.version)
                .filter(|&version| version > current);
            let Some(version) = cached_version else {
                return Err(err);
            };
            let Some(Ok(value)) = self.load_cached(&load) else {
                return Err(err);
            };
            tracing::warn!("using the cached {} archive: {err:#}", self.name);
            Ok(Some((version, value)))
        })
    }

    /// Load the archive described by `sidecar`, downloading it unless the cache already has it.
    pub(crate) fn load_version<T>(
        &self,
        sidecar: Option<&IndexVersionSidecar>,
        load: impl Fn(&TarZstIndexStorage) -> Result<T>,
    ) -> Result<T> {
        let is_cached = sidecar.is_some_and(|published| {
            self.cache_meta().is_some_and(|meta| {
                meta.sidecar.as_ref() == Some(published)
            })
        });
        if is_cached {
            match self.load_cached(&load) {
                Some(Ok(value)) => {
                    tracing::info!("{} archive unchanged, loaded from the cache", self.name);
                    return Ok(value);
                }
                Some(Err(err)) => {
                    tracing::warn!("cached {} archive is unusable: {err:#}", self.name);
                }
                None => {}
            }
        }

        if let Some(rejected) = self.lock_rejected().as_ref().filter(|r| Some(*r) == sidecar) {
            bail!(
                "{} version {} does not load; waiting for another version",
                self.name,
                rejected.version
            );
        }

        let download = self.download(sidecar)?;
        *self.lock_sha256_mismatches() = None;
        let value = TarZstIndexStorage::open(download.file.path())
            .and_then(|storage| load(&storage))
            .inspect_err(|_| {
                // Without a digest the archive may just be older than its sidecar: try it again.
                *self.lock_rejected() = sidecar.filter(|s| s.sha256.is_some()).cloned();
            })?;
        if let Some(dir) = &self.cache_dir {
            if let Err(err) = self.store(dir, download, sidecar) {
                tracing::warn!("cannot cache the {} archive: {err:#}", self.name);
            }
        }
        Ok(value)
    }

    fn lock_rejected(&self) -> std::sync::MutexGuard<'_, Option<IndexVersionSidecar>> {
        self.rejected.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn lock_sha256_mismatches(
        &self,
    ) -> std::sync::MutexGuard<'_, Option<(IndexVersionSidecar, u32)>> {
        self.sha256_mismatches
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn record_sha256_mismatch(&self, sidecar: &IndexVersionSidecar) {
        if sidecar.sha256.is_none() {
            return;
        }
        let mut guard = self.lock_sha256_mismatches();
        let count = match guard.as_mut() {
            Some((prev, count)) if prev == sidecar => {
                *count = count.saturating_add(1);
                *count
            }
            _ => {
                *guard = Some((sidecar.clone(), 1));
                1
            }
        };
        if count >= MAX_SHA256_MISMATCH_RETRIES {
            tracing::error!(
                "{} version {} failed sha256 verification {count} times; remembering as rejected until a newer version is published",
                self.name,
                sidecar.version
            );
            *self.lock_rejected() = Some(sidecar.clone());
        }
    }

    fn download(&self, sidecar: Option<&IndexVersionSidecar>) -> Result<Download> {
        let url = match sidecar.and_then(IndexVersionSidecar::archive_file_name) {
            Some(file_name) => sibling_url(&self.archive_url, file_name),
            None => self.archive_url.clone(),
        };
        let mut response = get(&url, ARCHIVE_TIMEOUT)?
            .error_for_status()
            .with_context(|| format!("fetch {url}"))?;

        // In the cache directory when there is one: `store` then only has to rename the file.
        let dir = self.cache_dir.clone().unwrap_or_else(std::env::temp_dir);
        fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        let file = tempfile::Builder::new()
            .prefix(&format!("{}.", self.name))
            .suffix(PARTIAL_SUFFIX)
            .tempfile_in(&dir)
            .with_context(|| format!("create a file in {}", dir.display()))?;

        let mut writer = HashingWriter {
            inner: BufWriter::new(file),
            hasher: Sha256::new(),
        };
        io::copy(&mut response, &mut writer).with_context(|| format!("download {url}"))?;
        let file = writer
            .inner
            .into_inner()
            .with_context(|| format!("write the download of {url}"))?;
        let sha256 = hex(&writer.hasher.finalize());
        if let Some(sidecar) = sidecar {
            if let Err(err) = sidecar.verify_sha256(&sha256) {
                self.record_sha256_mismatch(sidecar);
                return Err(err);
            }
        }
        Ok(Download { file, sha256 })
    }

    fn store(
        &self,
        dir: &Path,
        download: Download,
        sidecar: Option<&IndexVersionSidecar>,
    ) -> Result<()> {
        download.file.as_file().sync_all()?;
        download.file.persist(self.cached_archive_path(dir, &download.sha256))?;

        let meta = CacheMeta {
            archive_url: self.archive_url.clone(),
            sha256: download.sha256,
            sidecar: sidecar.cloned(),
        };
        let mut file = NamedTempFile::new_in(dir)?;
        serde_json::to_writer_pretty(&mut file, &meta)?;
        file.as_file().sync_all()?;
        file.persist(self.cache_meta_path(dir))?;

        self.prune(dir, &meta.sha256);
        Ok(())
    }

    /// Delete superseded archives and the partial downloads left by a killed process.
    fn prune(&self, dir: &Path, keep_sha256: &str) {
        let keep = self.cached_archive_path(dir, keep_sha256);
        let prefix = format!("{}.", self.name);
        for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str().filter(|n| n.starts_with(&prefix)) else {
                continue;
            };
            let superseded = name.ends_with(".tar.zst") && path != keep;
            let abandoned = name.ends_with(PARTIAL_SUFFIX)
                && entry
                    .metadata()
                    .and_then(|m| m.modified())
                    .is_ok_and(|t| t.elapsed().is_ok_and(|age| age > STALE_PARTIAL_AGE));
            if superseded || abandoned {
                if let Err(err) = fs::remove_file(&path) {
                    tracing::warn!("cannot delete {}: {err}", path.display());
                }
            }
        }
    }

    /// `None` when there is no usable cache for this source.
    fn load_cached<T>(&self, load: impl Fn(&TarZstIndexStorage) -> Result<T>) -> Option<Result<T>> {
        self.load_cached_with_version(load)
            .map(|res| res.map(|(_, value)| value))
    }

    /// Like [`Self::load_cached`], also returning the cached sidecar version when recorded.
    fn load_cached_with_version<T>(
        &self,
        load: impl Fn(&TarZstIndexStorage) -> Result<T>,
    ) -> Option<Result<(Option<u64>, T)>> {
        let meta = self.cache_meta()?;
        let path = self.cached_archive_path(self.cache_dir.as_deref()?, &meta.sha256);
        if !path.is_file() {
            return None;
        }
        let version = meta.sidecar.as_ref().map(|s| s.version);
        Some((|| {
            let (storage, actual) = TarZstIndexStorage::open_with_sha256(&path)?;
            anyhow::ensure!(actual == meta.sha256, "{} is corrupted", path.display());
            Ok((version, load(&storage)?))
        })())
    }

    fn cache_meta(&self) -> Option<CacheMeta> {
        let path = self.cache_meta_path(self.cache_dir.as_deref()?);
        let meta: CacheMeta = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .inspect_err(|err| tracing::warn!("ignoring {}: {err}", path.display()))
                .ok()?,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return None,
            Err(err) => {
                tracing::warn!("cannot read {}: {err}", path.display());
                return None;
            }
        };
        (meta.archive_url == self.archive_url).then_some(meta)
    }

    fn cache_meta_path(&self, dir: &Path) -> PathBuf {
        dir.join(format!("{}.cache.json", self.name))
    }

    fn cached_archive_path(&self, dir: &Path, sha256: &str) -> PathBuf {
        dir.join(format!("{}.{sha256}.tar.zst", self.name))
    }
}

fn get(url: &str, timeout: Duration) -> Result<Response> {
    let client = shared_http_client()?;
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 1..=MAX_HTTP_ATTEMPTS {
        match client.get(url).timeout(timeout).send() {
            Ok(response) => {
                if attempt < MAX_HTTP_ATTEMPTS && is_retryable_status(response.status()) {
                    tracing::warn!(
                        "transient HTTP {} fetching {url} (attempt {attempt}/{MAX_HTTP_ATTEMPTS}); retrying",
                        response.status()
                    );
                    std::thread::sleep(retry_backoff(attempt));
                    continue;
                }
                return Ok(response);
            }
            Err(err) => {
                if attempt < MAX_HTTP_ATTEMPTS {
                    tracing::warn!(
                        "transient error fetching {url} (attempt {attempt}/{MAX_HTTP_ATTEMPTS}): {err}; retrying"
                    );
                    std::thread::sleep(retry_backoff(attempt));
                }
                last_err = Some(anyhow::Error::new(err).context(format!("fetch {url}")));
            }
        }
    }
    Err(last_err.expect("at least one attempt ran"))
}

/// URL of `file_name` in the directory of `url`.
pub(crate) fn sibling_url(url: &str, file_name: &str) -> String {
    let path_end = url.find(['?', '#']).unwrap_or(url.len());
    let dir_end = url[..path_end].rfind('/').map_or(0, |slash| slash + 1);
    format!("{}{file_name}", &url[..dir_end])
}

struct HashingWriter<W> {
    inner: W,
    hasher: Sha256,
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.hasher.update(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
pub(crate) mod test_server {
    use std::collections::HashMap;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    /// Static file server whose content changes during a test. Unknown paths answer 404.
    #[derive(Clone)]
    pub(crate) struct TestServer {
        pub(crate) base_url: String,
        files: Arc<Mutex<HashMap<String, Vec<u8>>>>,
        requests: Arc<Mutex<Vec<String>>>,
        down: Arc<Mutex<bool>>,
        fail_next: Arc<Mutex<usize>>,
    }

    impl TestServer {
        pub(crate) fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let server = Self {
                base_url: format!("http://{}", listener.local_addr().unwrap()),
                files: Arc::default(),
                requests: Arc::default(),
                down: Arc::default(),
                fail_next: Arc::default(),
            };
            let handler = server.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    handler.answer(stream.unwrap());
                }
            });
            server
        }

        pub(crate) fn put(&self, path: &str, body: impl Into<Vec<u8>>) {
            self.files.lock().unwrap().insert(path.to_string(), body.into());
        }

        pub(crate) fn remove(&self, path: &str) {
            self.files.lock().unwrap().remove(path);
        }

        /// Answer 503 to everything.
        pub(crate) fn set_down(&self, down: bool) {
            *self.down.lock().unwrap() = down;
        }

        /// Answer 503 to the next `count` requests, then serve normally.
        pub(crate) fn fail_next_requests(&self, count: usize) {
            *self.fail_next.lock().unwrap() = count;
        }

        /// How many times `path` was requested.
        pub(crate) fn hits(&self, path: &str) -> usize {
            self.requests.lock().unwrap().iter().filter(|p| *p == path).count()
        }

        fn answer(&self, stream: std::net::TcpStream) {
            let mut reader = BufReader::new(stream);
            let mut request_line = String::new();
            reader.read_line(&mut request_line).unwrap();
            let mut header = String::new();
            while reader.read_line(&mut header).is_ok_and(|n| n > 2) {
                header.clear();
            }
            let path = request_line.split(' ').nth(1).unwrap_or_default().to_string();
            let file = self.files.lock().unwrap().get(&path).cloned();
            self.requests.lock().unwrap().push(path);
            let transient_fail = {
                let mut rem = self.fail_next.lock().unwrap();
                if *rem > 0 {
                    *rem -= 1;
                    true
                } else {
                    false
                }
            };
            let (status, body) = match file {
                _ if *self.down.lock().unwrap() || transient_fail => {
                    ("503 Service Unavailable", Vec::new())
                }
                Some(body) => ("200 OK", body),
                None => ("404 Not Found", Vec::new()),
            };
            let mut stream = reader.into_inner();
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(&body);
        }
    }

    /// A `.tar.zst` with these entries.
    pub(crate) fn pack(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut tar = tar::Builder::new(zstd::Encoder::new(Vec::new(), 1).unwrap());
        for (name, body) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(body.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append_data(&mut header, name, *body).unwrap();
        }
        tar.into_inner().unwrap().finish().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::test_server::{pack, TestServer};
    use super::*;
    use crate::index::loader::sidecar::sha256_hex;
    use crate::index::loader::IndexStorage;

    const ARCHIVE: &str = "/search/full_index.tar.zst";
    const VERSION: &str = "/search/version.json";

    /// Loads the `content` entry, refusing the value `broken`.
    fn load(storage: &TarZstIndexStorage) -> Result<String> {
        let content = String::from_utf8(storage.read_bytes("content")?)?;
        anyhow::ensure!(content != "broken", "broken archive");
        Ok(content)
    }

    fn publish(server: &TestServer, version: u64, content: &str) {
        let archive = pack(&[("content", content.as_bytes())]);
        let object = format!("full_index-{version}.tar.zst");
        server.put(
            VERSION,
            format!(
                r#"{{"version":{version},"archive_object":"search/{object}","sha256":"{}"}}"#,
                sha256_hex(&archive)
            ),
        );
        server.put(&format!("/search/{object}"), archive);
    }

    fn client(server: &TestServer, cache_dir: Option<&Path>) -> HttpArchiveClient {
        HttpArchiveClient::new(
            "full_index",
            format!("{}{ARCHIVE}", server.base_url),
            "version.json",
            cache_dir.map(Path::to_path_buf),
        )
    }

    fn file_names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn sibling_url_replaces_the_last_path_segment() {
        assert_eq!(
            sibling_url("https://b.example/search/full.tar.zst?token=a/b#c", "version.json"),
            "https://b.example/search/version.json"
        );
        assert_eq!(sibling_url("https://b.example/a", "b"), "https://b.example/b");
    }

    #[test]
    fn loads_without_a_sidecar_and_without_a_cache() {
        let server = TestServer::start();
        server.put(ARCHIVE, pack(&[("content", b"v1")]));
        let client = client(&server, None);
        assert_eq!(client.fetch_version().unwrap(), None);
        assert_eq!(client.load_latest(load).unwrap(), "v1");
        // An unreadable sidecar does not hide a reachable archive.
        server.put(VERSION, "<html>");
        assert_eq!(client.load_latest(load).unwrap(), "v1");
    }

    #[test]
    fn restart_reuses_the_cache_until_a_new_version_is_published() {
        let server = TestServer::start();
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("nonunique.keep.tar.zst"), b"other archive").unwrap();

        publish(&server, 10, "v10");
        assert_eq!(client(&server, Some(dir.path())).load_latest(load).unwrap(), "v10");
        assert_eq!(client(&server, Some(dir.path())).load_latest(load).unwrap(), "v10");
        assert_eq!(server.hits("/search/full_index-10.tar.zst"), 1);

        publish(&server, 20, "v20");
        assert_eq!(client(&server, Some(dir.path())).load_latest(load).unwrap(), "v20");
        let names = file_names(dir.path());
        assert_eq!(names.len(), 3, "archive, its description, unrelated file: {names:?}");
        assert!(names.contains(&"nonunique.keep.tar.zst".to_string()));
    }

    #[test]
    fn start_falls_back_to_the_cache_but_a_reload_reports_the_failure() {
        let server = TestServer::start();
        let dir = tempfile::tempdir().unwrap();
        publish(&server, 10, "v10");
        let client = client(&server, Some(dir.path()));
        client.load_latest(load).unwrap();

        server.set_down(true);
        assert_eq!(client.load_latest(load).unwrap(), "v10");
        server.set_down(false);

        // A published archive that does not load never replaces the good one, and is not
        // downloaded at each poll.
        publish(&server, 20, "broken");
        assert_eq!(client.load_latest(load).unwrap(), "v10");
        let sidecar = client.fetch_version().unwrap();
        assert!(client.load_version(sidecar.as_ref(), load).is_err());
        assert_eq!(server.hits("/search/full_index-20.tar.zst"), 1);

        // Nor does an archive that does not match its published digest.
        publish(&server, 30, "v30");
        let sidecar = client.fetch_version().unwrap();
        server.put("/search/full_index-30.tar.zst", pack(&[("content", b"tampered")]));
        let err = client.load_version(sidecar.as_ref(), load).unwrap_err();
        assert!(err.to_string().contains("sha256 mismatch"), "{err:#}");
        assert_eq!(client.load_latest(load).unwrap(), "v10");
        assert_eq!(file_names(dir.path()).len(), 2, "no partial download is left");

        publish(&server, 40, "v40");
        assert_eq!(client.load_latest(load).unwrap(), "v40");
    }

    #[test]
    fn load_newer_than_ignores_known_versions_even_from_the_cache() {
        let server = TestServer::start();
        let dir = tempfile::tempdir().unwrap();
        let client = client(&server, Some(dir.path()));
        assert_eq!(client.load_newer_than(0, load).unwrap(), None, "nothing published");

        publish(&server, 10, "v10");
        assert_eq!(client.load_newer_than(10, load).unwrap(), None);
        assert_eq!(server.hits("/search/full_index-10.tar.zst"), 0);
        assert_eq!(client.load_newer_than(9, load).unwrap(), Some((10, "v10".into())));

        server.set_down(true);
        assert_eq!(client.load_newer_than(9, load).unwrap(), Some((10, "v10".into())));
        assert!(client.load_newer_than(10, load).is_err());
    }

    #[test]
    fn corrupted_or_foreign_cache_is_not_served() {
        let server = TestServer::start();
        let dir = tempfile::tempdir().unwrap();
        publish(&server, 10, "v10");
        let first = client(&server, Some(dir.path()));
        first.load_latest(load).unwrap();

        let archive = file_names(dir.path())
            .into_iter()
            .find(|n| n.ends_with(".tar.zst"))
            .unwrap();
        fs::write(dir.path().join(archive), b"corrupted").unwrap();
        assert_eq!(first.load_latest(load).unwrap(), "v10");
        assert_eq!(server.hits("/search/full_index-10.tar.zst"), 2, "downloaded again");

        let other = TestServer::start();
        assert!(client(&other, Some(dir.path())).load_latest(load).is_err());
    }

    #[test]
    fn fetch_version_rejects_oversized_body() {
        let server = TestServer::start();
        server.put(VERSION, vec![b'a'; MAX_VERSION_BODY_BYTES + 1]);
        let client = client(&server, None);
        let err = client.fetch_version().unwrap_err();
        assert!(err.to_string().contains("exceeds"), "{err:#}");
    }

    #[test]
    fn transient_503_retries_and_succeeds() {
        let server = TestServer::start();
        publish(&server, 10, "v10");
        server.fail_next_requests(2);
        let client = client(&server, None);
        assert_eq!(client.fetch_version().unwrap().unwrap().version, 10);
        assert_eq!(server.hits(VERSION), 3);
    }

    #[test]
    fn repeated_sha256_mismatch_caps_retries_and_rejects_until_new_version() {
        let server = TestServer::start();
        publish(&server, 30, "v30");
        let sidecar = client(&server, None).fetch_version().unwrap().unwrap();
        server.put(
            "/search/full_index-30.tar.zst",
            pack(&[("content", b"tampered")]),
        );

        let c = client(&server, None);
        for _ in 0..MAX_SHA256_MISMATCH_RETRIES {
            let err = c.load_version(Some(&sidecar), load).unwrap_err();
            assert!(err.to_string().contains("sha256 mismatch"), "{err:#}");
        }
        assert_eq!(
            server.hits("/search/full_index-30.tar.zst"),
            MAX_SHA256_MISMATCH_RETRIES as usize
        );

        // Next attempt is immediately rejected without hitting the remote archive again.
        let err = c.load_version(Some(&sidecar), load).unwrap_err();
        assert!(
            err.to_string().contains("waiting for another version"),
            "{err:#}"
        );
        assert_eq!(
            server.hits("/search/full_index-30.tar.zst"),
            MAX_SHA256_MISMATCH_RETRIES as usize
        );

        // A newer version clears the block and downloads cleanly.
        publish(&server, 31, "v31");
        assert_eq!(c.load_latest(load).unwrap(), "v31");
    }
}
