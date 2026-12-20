use std::fs::{self, File};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use reqwest::StatusCode;
use sha2::{Digest, Sha256};

use super::sidecar::verify_file_sha256;

const STREAM_BUF_SIZE: usize = 64 * 1024;
static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Removes a staged temp file on drop unless disarmed after commit.
pub(crate) struct TempFileGuard {
    path: PathBuf,
    armed: bool,
}

impl TempFileGuard {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn disarm(mut self) -> PathBuf {
        self.armed = false;
        self.path.clone()
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// Wraps a `Write` sink to compute a lowercase hex SHA-256 digest and byte count on the fly.
pub(crate) struct HashingWriter<W> {
    inner: W,
    hasher: Sha256,
    bytes_written: u64,
}

impl<W> HashingWriter<W> {
    pub(crate) fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
            bytes_written: 0,
        }
    }

    pub(crate) fn finish(self) -> (W, String, u64) {
        let hex = self
            .hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        (self.inner, hex, self.bytes_written)
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        self.bytes_written = self.bytes_written.saturating_add(n as u64);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

pub(crate) struct StreamedFile {
    pub(crate) temp: TempFileGuard,
    pub(crate) sha256: String,
    pub(crate) bytes_written: u64,
    pub(crate) etag: Option<String>,
}

pub(crate) enum ConditionalStream {
    NotModified,
    Downloaded(StreamedFile),
}

pub(crate) fn next_temp_path(dir: &Path, prefix: &str) -> PathBuf {
    let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    dir.join(format!(".{prefix}.tmp.{}.{seq}", std::process::id()))
}

pub(crate) fn content_hashed_archive_name(stem: &str, sha256: &str) -> String {
    format!("{stem}.{sha256}.tar.zst")
}

/// Streams an HTTP GET directly into a temp file inside `dest_dir`, computing SHA-256 on the fly
/// without buffering the compressed archive in RAM.
pub(crate) fn stream_get_to_temp(
    client: &reqwest::blocking::Client,
    url: &str,
    timeout_secs: u64,
    if_none_match: Option<&str>,
    dest_dir: &Path,
    temp_prefix: &str,
) -> Result<ConditionalStream> {
    let mut req = client.get(url).timeout(Duration::from_secs(timeout_secs));
    if let Some(etag) = if_none_match {
        req = req.header(reqwest::header::IF_NONE_MATCH, etag);
    }

    let mut response = req.send().with_context(|| format!("fetch {url}"))?;
    if response.status() == StatusCode::NOT_MODIFIED {
        return Ok(ConditionalStream::NotModified);
    }
    response = response
        .error_for_status()
        .with_context(|| format!("fetch {url}"))?;
    let etag = response
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    fs::create_dir_all(dest_dir)
        .with_context(|| format!("create temp dir {}", dest_dir.display()))?;
    let temp = TempFileGuard::new(next_temp_path(dest_dir, temp_prefix));
    let file = File::create(temp.path())
        .with_context(|| format!("create temp file {}", temp.path().display()))?;
    let mut writer = HashingWriter::new(BufWriter::with_capacity(STREAM_BUF_SIZE, file));

    let mut buf = vec![0u8; STREAM_BUF_SIZE];
    loop {
        let n = response
            .read(&mut buf)
            .with_context(|| format!("stream body {url}"))?;
        if n == 0 {
            break;
        }
        writer
            .write_all(&buf[..n])
            .with_context(|| format!("write temp file {}", temp.path().display()))?;
    }
    writer
        .flush()
        .with_context(|| format!("flush temp file {}", temp.path().display()))?;
    let (buf_writer, sha256, bytes_written) = writer.finish();
    let file = buf_writer
        .into_inner()
        .with_context(|| format!("finish buffered write {}", temp.path().display()))?;
    file.sync_all()
        .with_context(|| format!("sync temp file {}", temp.path().display()))?;
    drop(file);

    Ok(ConditionalStream::Downloaded(StreamedFile {
        temp,
        sha256,
        bytes_written,
        etag,
    }))
}

pub(crate) fn write_file_atomic(dir: &Path, filename: &str, bytes: &[u8]) -> Result<()> {
    let temp = TempFileGuard::new(next_temp_path(dir, filename));
    let target_path = dir.join(filename);

    let mut file = File::create(temp.path())
        .with_context(|| format!("create temp file {}", temp.path().display()))?;
    file.write_all(bytes)
        .with_context(|| format!("write temp file {}", temp.path().display()))?;
    file.sync_all()
        .with_context(|| format!("sync temp file {}", temp.path().display()))?;
    drop(file);

    let tmp_path = temp.path().to_path_buf();
    fs::rename(&tmp_path, &target_path).with_context(|| {
        format!(
            "rename {} -> {}",
            tmp_path.display(),
            target_path.display()
        )
    })?;
    let _ = temp.disarm();
    Ok(())
}

/// Promotes a verified staged temp archive to its content-addressed filename `<stem>.<sha256>.tar.zst`.
/// When an identical valid file already exists at the destination, discards the temp file instead of
/// overwriting (avoiding unnecessary writes / Windows sharing violations).
pub(crate) fn commit_content_hashed_archive(
    dir: &Path,
    temp: TempFileGuard,
    stem: &str,
    sha256: &str,
) -> Result<String> {
    let target_name = content_hashed_archive_name(stem, sha256);
    let target_path = dir.join(&target_name);
    if target_path.is_file()
        && verify_file_sha256(&target_path, sha256, "existing cached archive").is_ok()
    {
        drop(temp);
        return Ok(target_name);
    }

    let tmp_path = temp.path().to_path_buf();
    fs::rename(&tmp_path, &target_path).with_context(|| {
        format!(
            "rename {} -> {}",
            tmp_path.display(),
            target_path.display()
        )
    })?;
    let _ = temp.disarm();
    Ok(target_name)
}

pub(crate) fn remove_file_if_exists(path: &Path) {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            tracing::warn!(
                path = %path.display(),
                "failed to remove stale cache file: {err}"
            );
        }
    }
}

/// Removes superseded `<stem>.*.tar.zst` and legacy `<legacy_name>` archives after metadata commit.
pub(crate) fn prune_superseded_archives(
    dir: &Path,
    stem: &str,
    legacy_name: &str,
    keep_filename: &str,
) {
    let prefix = format!("{stem}.");
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) => {
            tracing::warn!(
                cache_dir = %dir.display(),
                "failed to scan cache dir for pruning: {err}"
            );
            return;
        }
    };

    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str == keep_filename || name_str.starts_with('.') {
            continue;
        }
        let is_legacy = name_str == legacy_name;
        let is_hashed = name_str.starts_with(&prefix) && name_str.ends_with(".tar.zst");
        if (is_legacy || is_hashed) && entry.path().is_file() {
            remove_file_if_exists(&entry.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;
    use crate::index::loader::sidecar::sha256_hex;

    #[test]
    fn hashing_writer_computes_digest_and_byte_count() {
        let payload = b"streaming altered archive test payload";
        let mut sink = HashingWriter::new(Vec::new());
        std::io::copy(&mut Cursor::new(payload), &mut sink).unwrap();
        let (written, digest, count) = sink.finish();
        assert_eq!(written, payload);
        assert_eq!(count, payload.len() as u64);
        assert_eq!(digest, sha256_hex(payload));
    }

    #[test]
    fn temp_file_guard_deletes_unless_disarmed() {
        let dir = std::env::temp_dir().join(format!("temp_guard_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();

        let p1 = dir.join("armed.tmp");
        fs::write(&p1, b"x").unwrap();
        {
            let _guard = TempFileGuard::new(p1.clone());
        }
        assert!(!p1.exists());

        let p2 = dir.join("disarmed.tmp");
        fs::write(&p2, b"x").unwrap();
        {
            let guard = TempFileGuard::new(p2.clone());
            let _ = guard.disarm();
        }
        assert!(p2.exists());

        let _ = fs::remove_dir_all(&dir);
    }
}
