//! Lightweight overlay metadata schemas shared between `cli-indexer` / `CardApi` and
//! `uniques-http-api` so effect text updates, set renames, artist edits, and Unique status flags
//! hot-reload in milliseconds without rebuilding the 5.45M-card Unique index.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::card::LocaleText;

/// Filename inside the overlay archive (or index root) holding all `EffectFragments.csv` texts.
pub const IDGD_TEXTS_FILE: &str = "idgd_texts.json";
/// Filename inside the overlay archive (or index root) holding `set_reference -> en_US name`.
pub const SETS_OVERLAY_FILE: &str = "sets.json";
/// Filename inside the overlay archive (or index root) emitted by `CardApi` with Unique status
/// rules (`banned`, `suspended`), sparse Unique `errated` references, and per-family artists.
pub const UNIQUE_OVERLAY_FILE: &str = "unique_overlay.json";

/// One fragment's latest localized texts from `EffectFragments.csv`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IdGdTextEntry {
    pub id_gd: u32,
    #[serde(default)]
    pub element_type: String,
    #[serde(default)]
    pub translations: BTreeMap<String, LocaleText>,
}

/// Complete `EffectFragments.csv` text overlay (`idgd_texts.json`), including Unique-only IDs.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct IdGdTextsOverlay {
    #[serde(default)]
    pub entries: Vec<IdGdTextEntry>,
}

/// Set display-name overlay (`sets.json`): `set_reference -> en_US name`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SetsOverlay {
    #[serde(default)]
    pub sets: BTreeMap<String, String>,
}

/// CardApi-generated Unique metadata overlay (`unique_overlay.json`) that avoids scanning the
/// 5.45M-row `unique_prints` table or rebuilding `ALL_SETS/`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct UniqueOverlayMetadata {
    /// Banlist entries (exact Unique ref, `family_id`, or `family_id_U`).
    #[serde(default)]
    pub banned_entries: Vec<String>,
    /// Suspended entries (exact Unique ref, `family_id`, or `family_id_U`).
    #[serde(default)]
    pub suspended_entries: Vec<String>,
    /// Exact Unique references where `is_errated = true` (indexed via partial index).
    #[serde(default)]
    pub errated_refs: Vec<String>,
    /// `CardFamilyId -> artist credit NickName` for families that have Unique prints.
    #[serde(default)]
    pub family_artists: BTreeMap<i64, String>,
}
