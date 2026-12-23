//! `version.json`-style sidecar published next to an index archive.

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const VERSION_OBJECT: &str = "version.json";
pub const ARCHIVE_OBJECT: &str = "full_index.tar.zst";

/// What a publisher writes after each archive upload, so that readers can detect a new version
/// without downloading the archive.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct IndexVersionSidecar {
    pub version: u64,
    pub archive_object: String,
    #[serde(default)]
    pub sha256: Option<String>,
}

impl IndexVersionSidecar {
    /// File name of the archive, without the bucket prefix some publishers add. `None` when the
    /// value cannot be appended as is to a URL or to a directory.
    pub(crate) fn archive_file_name(&self) -> Option<&str> {
        let name = self.archive_object.trim().rsplit('/').next()?;
        let safe = name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'));
        (safe && !name.is_empty() && !name.starts_with('.')).then_some(name)
    }

    /// Check a computed digest against the published one, when there is one.
    pub(crate) fn verify_sha256(&self, actual_hex: &str) -> Result<()> {
        match self.sha256.as_deref().map(str::trim) {
            Some(expected) if !expected.eq_ignore_ascii_case(actual_hex) => bail!(
                "archive sha256 mismatch for version {}: expected {expected}, got {actual_hex}",
                self.version
            ),
            _ => Ok(()),
        }
    }
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sidecar(archive_object: &str, sha256: Option<String>) -> IndexVersionSidecar {
        IndexVersionSidecar {
            version: 1,
            archive_object: archive_object.to_string(),
            sha256,
        }
    }

    #[test]
    fn archive_file_name_drops_the_bucket_prefix_and_rejects_unsafe_names() {
        let name = |raw: &str| sidecar(raw, None).archive_file_name().map(str::to_string);
        assert_eq!(name("full_index-10.tar.zst").as_deref(), Some("full_index-10.tar.zst"));
        assert_eq!(name(" index/full_index.tar.zst ").as_deref(), Some("full_index.tar.zst"));
        for raw in ["", "index/", "..", "a/..", "x.tar.zst?v=1", "a%2Fb", "a\\b", ".hidden"] {
            assert_eq!(name(raw), None, "{raw:?} must be rejected");
        }
    }

    #[test]
    fn verify_sha256_ignores_case_and_accepts_an_absent_digest() {
        let digest = sha256_hex(b"altered");
        sidecar("a", None).verify_sha256(&digest).unwrap();
        sidecar("a", Some(format!(" {} ", digest.to_uppercase())))
            .verify_sha256(&digest)
            .unwrap();
        assert!(sidecar("a", Some("0000".into())).verify_sha256(&digest).is_err());
    }
}
