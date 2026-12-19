use std::time::Duration;

use anyhow::{bail, Context, Result};
use sha2::{Digest, Sha256};

/// Returns the parent directory URL of an archive or sidecar URL, stripping any `?query` or
/// `#fragment` and trailing slash before splitting at the final `/`.
pub(crate) fn sibling_base_url(url: &str) -> String {
    let without_query = url.split(['?', '#']).next().unwrap_or(url);
    let trimmed = without_query.trim_end_matches('/');
    match trimmed.rsplit_once('/') {
        Some((parent, _)) => parent.to_string(),
        None => trimmed.to_string(),
    }
}

/// Validates that a sidecar's `archive_object` is a bare single-segment filename with no path
/// separators, traversal segments, query/fragment delimiters, or percent-encoding.
pub(crate) fn safe_archive_name(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains(['/', '\\', '?', '#', '%'])
        || trimmed.contains("..")
    {
        None
    } else {
        Some(trimmed)
    }
}

/// Computes the lowercase hex SHA-256 of `bytes` and verifies it matches `expected_hex`
/// (trimmed, ASCII case-insensitive).
pub(crate) fn verify_sha256(bytes: &[u8], expected_hex: &str, label: &str) -> Result<()> {
    let actual: String = Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    if actual != expected_hex.trim().to_ascii_lowercase() {
        bail!("{label} sha256 mismatch: expected {expected_hex}, got {actual}");
    }
    Ok(())
}

/// Builds a blocking `reqwest` client with the given request timeout. Call only inside sync or
/// `spawn_blocking` contexts; never store on async-runtime structs (dropping it inside Tokio panics).
pub(crate) fn blocking_http_client(timeout_secs: u64) -> Result<reqwest::blocking::Client> {
    reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(timeout_secs))
        .build()
        .context("build http client")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sha256_hex(bytes: &[u8]) -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    #[test]
    fn sibling_base_url_strips_query_fragment_and_filename() {
        assert_eq!(
            sibling_base_url("https://bucket.example/search/full_index.tar.zst"),
            "https://bucket.example/search"
        );
        assert_eq!(
            sibling_base_url("https://bucket.example/search/full_index.tar.zst?token=abc#frag"),
            "https://bucket.example/search"
        );
        assert_eq!(
            sibling_base_url("https://bucket.example/search/"),
            "https://bucket.example"
        );
        assert_eq!(
            sibling_base_url("https://bucket.example/search/?v=1"),
            "https://bucket.example"
        );
    }

    #[test]
    fn safe_archive_name_accepts_bare_names_and_rejects_unsafe_values() {
        assert_eq!(
            safe_archive_name("  full_index-10.tar.zst  "),
            Some("full_index-10.tar.zst")
        );
        for bad in [
            "",
            "   ",
            ".",
            "..",
            "../other.tar.zst",
            "foo..bar.tar.zst",
            "search/full_index.tar.zst",
            "sub\\file.tar.zst",
            "file.tar.zst?x=1",
            "file.tar.zst#frag",
            "file%2Fother.tar.zst",
        ] {
            assert_eq!(safe_archive_name(bad), None, "expected None for {bad:?}");
        }
    }

    #[test]
    fn verify_sha256_trims_ignores_case_and_rejects_mismatch() {
        let data = b"hello altered";
        let digest = sha256_hex(data);
        verify_sha256(data, &digest, "test").unwrap();
        verify_sha256(data, &format!("  {} \n", digest.to_ascii_uppercase()), "test").unwrap();
        let err = verify_sha256(data, "0000", "http archive").unwrap_err();
        assert!(
            err.to_string().contains("http archive sha256 mismatch"),
            "unexpected error: {err}"
        );
    }
}
