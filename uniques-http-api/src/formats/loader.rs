use std::collections::BTreeMap;
use std::path::Path;

use reqwest::StatusCode;
use roaring::RoaringBitmap;
use sha2::{Digest, Sha256};

use crate::config::FormatsSettings;
use crate::index::loader::NonUniqueQueryIndex;
use crate::index::UniquesIndex;

use super::build::{
    load_single_format, load_single_format_from_text, rebuild_nonunique_bitmaps,
    BuiltFormatBitmaps, NonUniqueFormatRules,
};
use super::schema::{DeckFormatsFile, FormatsManifestEntry, MANIFEST_FILE, SIBLING_FORMAT_FILES};
use super::source::{FormatsSource, HttpFormatsSource};

#[derive(Debug, Clone)]
pub enum FormatLoadStatus {
    Ready {
        negated: bool,
        bitmap: RoaringBitmap,
        nonunique_bitmap: RoaringBitmap,
        /// When `true` on an Include format (`negated == false`), non-unique prints are allowed by
        /// default minus `nonunique_excluded` (forbidden sets, suspended/banned patterns, and
        /// non-deckable card types). Derived from optional `FormatDefinition::allow_all_nonuniques`,
        /// defaulting to `nonunique_bitmap.is_empty() && !bitmap.is_empty()`.
        allow_all_nonuniques: bool,
        /// Excluded non-unique prints when `negated == false && allow_all_nonuniques == true`.
        nonunique_excluded: RoaringBitmap,
    },
    Failed,
}

impl FormatLoadStatus {
    /// True when an Include format (`negated == false`) allows non-Unique prints by default
    /// (minus any `nonunique_excluded` sets/patterns/non-deckables; e.g. `frontier`).
    pub fn is_unique_only_include(&self) -> bool {
        matches!(
            self,
            FormatLoadStatus::Ready {
                negated: false,
                allow_all_nonuniques: true,
                ..
            }
        )
    }
}

#[derive(Debug, Clone)]
pub struct LoadedFormat {
    pub id: String,
    pub status: FormatLoadStatus,
}

#[derive(Debug, Clone, Default)]
pub struct FormatIndex {
    pub by_id: BTreeMap<String, LoadedFormat>,
    /// Manifest versions of the formats that loaded cleanly. A failed format is left out, so the
    /// snapshot stays different from the published one and hot reload tries it again.
    pub manifest_versions: BTreeMap<String, u64>,
    /// SHA-256 of the sibling `deck-formats.json` / `formats.json` file used to derive
    /// automatic non-unique exclusions, so rule/banlist updates hot-reload even when
    /// `manifest.json` pool versions do not change.
    pub rules_digest: Option<[u8; 32]>,
    /// Per-format retained non-unique rules so overlay-only reloads can rebuild non-unique bitmaps
    /// in memory without re-fetching format files or re-resolving Unique allowlists.
    pub(crate) nonunique_rules: BTreeMap<String, NonUniqueFormatRules>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FormatResolveError {
    Unknown(String),
    Failed,
}

impl FormatIndex {
    pub fn empty() -> Self {
        Self::default()
    }

    /// Keep serving the last good copy of every format that failed to load this time. Both
    /// indexes must come from the same card index, since the bitmaps hold its card positions.
    pub(crate) fn keep_last_good(&mut self, previous: &FormatIndex) {
        for (id, loaded) in &mut self.by_id {
            if !matches!(loaded.status, FormatLoadStatus::Failed) {
                continue;
            }
            if let Some(good) = previous
                .by_id
                .get(id)
                .filter(|f| matches!(f.status, FormatLoadStatus::Ready { .. }))
            {
                tracing::info!("formats: keeping the last good version of {id:?}");
                *loaded = good.clone();
                if let Some(rules) = previous.nonunique_rules.get(id) {
                    self.nonunique_rules.insert(id.clone(), rules.clone());
                }
            }
        }
    }

    /// Rebuild only the non-unique bitmaps for every ready format using its retained
    /// [`NonUniqueFormatRules`], leaving Unique bitmaps untouched. Returns `None` if no formats
    /// are loaded, any format is in `Failed` state, or an explicit non-unique ref cannot resolve.
    fn rebuild_nonunique_only(&self, nonunique: &NonUniqueQueryIndex) -> Option<FormatIndex> {
        if self.by_id.is_empty() {
            return None;
        }
        let mut by_id = BTreeMap::new();
        for (id, loaded) in &self.by_id {
            let FormatLoadStatus::Ready {
                negated,
                bitmap,
                allow_all_nonuniques,
                ..
            } = &loaded.status
            else {
                return None;
            };
            let rules = self.nonunique_rules.get(id)?;
            let (nonunique_bitmap, nonunique_excluded) =
                rebuild_nonunique_bitmaps(nonunique, *negated, rules).ok()?;
            by_id.insert(
                id.clone(),
                LoadedFormat {
                    id: id.clone(),
                    status: FormatLoadStatus::Ready {
                        negated: *negated,
                        bitmap: bitmap.clone(),
                        nonunique_bitmap,
                        allow_all_nonuniques: *allow_all_nonuniques,
                        nonunique_excluded,
                    },
                },
            );
        }
        Some(FormatIndex {
            by_id,
            manifest_versions: self.manifest_versions.clone(),
            rules_digest: self.rules_digest,
            nonunique_rules: self.nonunique_rules.clone(),
        })
    }

    /// The same formats for another non-unique index over the same Unique cards. The prints that
    /// `from` did not have are in no list, and the formats are due for a reload.
    fn carried_over(
        &self,
        from: Option<&NonUniqueQueryIndex>,
        to: &NonUniqueQueryIndex,
    ) -> FormatIndex {
        let remap = |prints: &mut RoaringBitmap| {
            *prints = prints
                .iter()
                .filter_map(|print| to.resolve_reference(from?.reference_for(print)?))
                .collect();
        };
        let mut formats = self.clone();
        for loaded in formats.by_id.values_mut() {
            if let FormatLoadStatus::Ready {
                nonunique_bitmap,
                nonunique_excluded,
                ..
            } = &mut loaded.status
            {
                remap(nonunique_bitmap);
                remap(nonunique_excluded);
            }
        }
        formats.manifest_versions.clear();
        formats
    }

    pub fn get(&self, id: &str) -> Option<&LoadedFormat> {
        self.by_id.get(id)
    }

    /// Validate that `id` is a loaded, ready format when formats are enabled.
    pub fn validate(&self, id: &str, enabled: bool) -> Result<(), FormatResolveError> {
        if !enabled {
            return Err(FormatResolveError::Unknown(id.to_string()));
        }
        let Some(loaded) = self.by_id.get(id) else {
            return Err(FormatResolveError::Unknown(id.to_string()));
        };
        match &loaded.status {
            FormatLoadStatus::Ready { .. } => Ok(()),
            FormatLoadStatus::Failed => Err(FormatResolveError::Failed),
        }
    }

    /// Apply format `id` in-place to a unique-branch result bitmap.
    pub fn apply_to_unique(&self, id: &str, bitmap: &mut RoaringBitmap) {
        let Some(loaded) = self.by_id.get(id) else {
            return;
        };
        match &loaded.status {
            FormatLoadStatus::Ready {
                negated: true,
                bitmap: excluded,
                ..
            } => *bitmap -= excluded,
            FormatLoadStatus::Ready {
                negated: false,
                bitmap: allowed,
                ..
            } => *bitmap &= allowed,
            FormatLoadStatus::Failed => {}
        }
    }

    /// Apply format `id` in-place to a non-unique-branch result bitmap. Include formats with
    /// `allow_all_nonuniques == true` (e.g. `frontier`) subtract `nonunique_excluded` (forbidden
    /// sets, suspended/banned patterns, non-deckables).
    pub fn apply_to_nonunique(&self, id: &str, bitmap: &mut RoaringBitmap) {
        let Some(loaded) = self.by_id.get(id) else {
            return;
        };
        match &loaded.status {
            FormatLoadStatus::Ready {
                negated: false,
                allow_all_nonuniques: true,
                nonunique_excluded,
                ..
            } => {
                if !nonunique_excluded.is_empty() {
                    *bitmap -= nonunique_excluded;
                }
            }
            FormatLoadStatus::Ready {
                negated: true,
                nonunique_bitmap,
                ..
            } => *bitmap -= nonunique_bitmap,
            FormatLoadStatus::Ready {
                negated: false,
                allow_all_nonuniques: false,
                nonunique_bitmap,
                ..
            } => *bitmap &= nonunique_bitmap,
            FormatLoadStatus::Failed => {}
        }
    }

    fn has_ready_format(&self) -> bool {
        self.by_id
            .values()
            .any(|f| matches!(f.status, FormatLoadStatus::Ready { .. }))
    }

    /// Legal format IDs for a unique card index, or `None` when no format loaded cleanly.
    pub fn unique_legal_formats(&self, card_index: u32) -> Option<Vec<String>> {
        if !self.has_ready_format() {
            return None;
        }
        let mut out = Vec::new();
        for (id, loaded) in &self.by_id {
            if let FormatLoadStatus::Ready {
                negated, bitmap, ..
            } = &loaded.status
            {
                let matches = bitmap.contains(card_index);
                if (*negated && !matches) || (!*negated && matches) {
                    out.push(id.clone());
                }
            }
        }
        Some(out)
    }

    /// Legal format IDs for a non-unique print index, or `None` when no format loaded cleanly.
    pub fn nonunique_legal_formats(&self, print_index: u32) -> Option<Vec<String>> {
        if !self.has_ready_format() {
            return None;
        }
        let mut out = Vec::new();
        for (id, loaded) in &self.by_id {
            match &loaded.status {
                FormatLoadStatus::Ready {
                    negated: false,
                    allow_all_nonuniques: true,
                    nonunique_excluded,
                    ..
                } => {
                    if !nonunique_excluded.contains(print_index) {
                        out.push(id.clone());
                    }
                }
                FormatLoadStatus::Ready {
                    negated,
                    nonunique_bitmap,
                    ..
                } => {
                    let matches = nonunique_bitmap.contains(print_index);
                    if (*negated && !matches) || (!*negated && matches) {
                        out.push(id.clone());
                    }
                }
                FormatLoadStatus::Failed => {}
            }
        }
        Some(out)
    }
}

struct LoadedEntryResult {
    id: String,
    version: u64,
    outcome: Result<BuiltFormatBitmaps, String>,
}

/// Load every format, or none when the manifest or the deck rules cannot be read: formats without
/// their banlist would show banned cards as legal.
pub fn load_format_index(
    index: &UniquesIndex,
    nonunique: Option<&NonUniqueQueryIndex>,
    settings: &FormatsSettings,
) -> FormatIndex {
    try_load_format_index(index, nonunique, settings).unwrap_or_else(|e| {
        tracing::warn!("formats: no format loaded: {e}");
        FormatIndex::empty()
    })
}

/// Load every format for a new non-unique index over the same Unique cards. When the published
/// manifest and deck rules have not changed, preserves Unique format bitmaps and rebuilds only the
/// non-unique bitmaps in memory (avoiding re-fetching format files over HTTP and re-resolving
/// Unique allowlists). A format that cannot be loaded keeps the content it has in `previous`.
pub(crate) fn rebuild_format_index(
    index: &UniquesIndex,
    nonunique: &NonUniqueQueryIndex,
    settings: &FormatsSettings,
    previous: &FormatIndex,
    previous_nonunique: Option<&NonUniqueQueryIndex>,
) -> FormatIndex {
    let source = FormatsSource::from_config(&settings.source);
    if !previous.by_id.is_empty()
        && previous
            .by_id
            .values()
            .all(|f| matches!(f.status, FormatLoadStatus::Ready { .. }))
    {
        if let Ok(key) = read_formats_snapshot_key(&source) {
            if key.manifest_versions == previous.manifest_versions
                && key.rules_digest == previous.rules_digest
            {
                if let Some(rebuilt) = previous.rebuild_nonunique_only(nonunique) {
                    tracing::debug!(
                        "formats: manifest and rules unchanged; rebuilt non-unique bitmaps only"
                    );
                    return rebuilt;
                }
            }
        }
    }
    let previous = previous.carried_over(previous_nonunique, nonunique);
    match try_load_format_index(index, Some(nonunique), settings) {
        Ok(mut formats) => {
            formats.keep_last_good(&previous);
            formats
        }
        Err(e) => {
            tracing::warn!("formats: keeping the formats already loaded: {e}");
            previous
        }
    }
}

/// Same as [`load_format_index`], but reports an unreadable manifest or deck rules file so that a
/// caller holding a good index can keep it.
pub(crate) fn try_load_format_index(
    index: &UniquesIndex,
    nonunique: Option<&NonUniqueQueryIndex>,
    settings: &FormatsSettings,
) -> Result<FormatIndex, String> {
    match &FormatsSource::from_config(&settings.source) {
        FormatsSource::Disk(disk) => load_format_index_from_root(index, nonunique, disk.root()),
        FormatsSource::Http(http) => load_format_index_from_http(index, nonunique, http),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FormatsSnapshotKey {
    pub manifest_versions: BTreeMap<String, u64>,
    pub rules_digest: Option<[u8; 32]>,
}

fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

type DeckRules = (Option<DeckFormatsFile>, Option<[u8; 32]>);

fn parse_sibling_rules(sibling: Option<SiblingRulesPayload>) -> Result<DeckRules, String> {
    let Some(sibling) = sibling else {
        return Ok((None, None));
    };
    let parsed = serde_json::from_str::<DeckFormatsFile>(&sibling.text)
        .map_err(|e| format!("parse {}: {e}", sibling.label))?;
    Ok((Some(parsed), Some(sibling.digest)))
}

struct SiblingRulesPayload {
    label: String,
    text: String,
    digest: [u8; 32],
}

fn read_sibling_rules_from_disk(root: &Path) -> Result<Option<SiblingRulesPayload>, String> {
    for filename in SIBLING_FORMAT_FILES {
        let path = root.join(filename);
        match std::fs::read_to_string(&path) {
            Ok(text) => {
                let digest = sha256_bytes(text.as_bytes());
                return Ok(Some(SiblingRulesPayload {
                    label: path.display().to_string(),
                    text,
                    digest,
                }));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("read {}: {e}", path.display())),
        }
    }
    Ok(None)
}

fn read_sibling_rules_from_http(
    client: &reqwest::blocking::Client,
    http: &HttpFormatsSource,
) -> Result<Option<SiblingRulesPayload>, String> {
    for filename in SIBLING_FORMAT_FILES {
        let url = http.file_url(filename);
        let response = client
            .get(&url)
            .send()
            .map_err(|e| format!("fetch {url}: {e}"))?;
        let status = response.status();
        // Public S3 buckets without ListBucket return 403 for absent keys alongside standard 404.
        if status == StatusCode::NOT_FOUND || status == StatusCode::FORBIDDEN {
            continue;
        }
        let response = response
            .error_for_status()
            .map_err(|e| format!("fetch {url}: {e}"))?;
        let text = response
            .text()
            .map_err(|e| format!("read body {url}: {e}"))?;
        let digest = sha256_bytes(text.as_bytes());
        return Ok(Some(SiblingRulesPayload {
            label: url,
            text,
            digest,
        }));
    }
    Ok(None)
}

/// Versions of the format files currently at `source`, to tell whether they need loading again.
pub(crate) fn read_formats_snapshot_key(
    source: &FormatsSource,
) -> Result<FormatsSnapshotKey, String> {
    let (entries, rules_digest) = match source {
        FormatsSource::Disk(disk) => {
            let entries = read_manifest_entries_from_disk(disk.root())?;
            let sibling = read_sibling_rules_from_disk(disk.root())?;
            (entries, sibling.map(|s| s.digest))
        }
        FormatsSource::Http(http) => {
            let client = http_client()?;
            let entries = fetch_manifest(&client, http.manifest_url())?;
            let sibling = read_sibling_rules_from_http(&client, http)?;
            (entries, sibling.map(|s| s.digest))
        }
    };
    Ok(FormatsSnapshotKey {
        manifest_versions: entries.into_iter().map(|e| (e.id, e.version)).collect(),
        rules_digest,
    })
}

fn read_manifest_entries_from_disk(root: &Path) -> Result<Vec<FormatsManifestEntry>, String> {
    let manifest_path = root.join(MANIFEST_FILE);
    let text = std::fs::read_to_string(&manifest_path)
        .map_err(|e| format!("read {}: {e}", manifest_path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("parse {}: {e}", manifest_path.display()))
}

fn load_format_index_from_root(
    index: &UniquesIndex,
    nonunique: Option<&NonUniqueQueryIndex>,
    root: &Path,
) -> Result<FormatIndex, String> {
    let manifest_path = root.join(MANIFEST_FILE);
    let text = std::fs::read_to_string(&manifest_path)
        .map_err(|e| format!("read {}: {e}", manifest_path.display()))?;
    let entries: Vec<FormatsManifestEntry> = serde_json::from_str(&text)
        .map_err(|e| format!("parse {}: {e}", manifest_path.display()))?;

    let (deck_formats, rules_digest) = parse_sibling_rules(read_sibling_rules_from_disk(root)?)?;
    let deck_formats_ref = deck_formats.as_ref();

    let results: Vec<LoadedEntryResult> = std::thread::scope(|s| {
        entries
            .iter()
            .map(|entry| {
                let entry = entry.clone();
                let root = root.to_path_buf();
                s.spawn(move || {
                    let outcome = super::schema::validate_relative_path(&entry.path).and_then(|()| {
                        let file_path = root.join(&entry.path);
                        load_single_format(index, nonunique, &entry, &file_path, deck_formats_ref)
                            .map_err(|e| e.to_string())
                    });
                    LoadedEntryResult {
                        id: entry.id,
                        version: entry.version,
                        outcome,
                    }
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().expect("format load thread panicked"))
            .collect()
    });

    Ok(merge_loaded_results(results, rules_digest))
}

const HTTP_TIMEOUT_SECS: u64 = 30;

fn http_client() -> Result<reqwest::blocking::Client, String> {
    reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(HTTP_TIMEOUT_SECS))
        .build()
        .map_err(|e| format!("build http client: {e}"))
}

fn fetch_text(client: &reqwest::blocking::Client, url: &str) -> Result<String, String> {
    let response = client
        .get(url)
        .send()
        .map_err(|e| format!("fetch {url}: {e}"))?
        .error_for_status()
        .map_err(|e| format!("fetch {url}: {e}"))?;
    response.text().map_err(|e| format!("read body {url}: {e}"))
}

fn fetch_manifest(
    client: &reqwest::blocking::Client,
    url: &str,
) -> Result<Vec<FormatsManifestEntry>, String> {
    let text = fetch_text(client, url)?;
    serde_json::from_str(&text).map_err(|e| format!("parse {url}: {e}"))
}

fn load_format_index_from_http(
    index: &UniquesIndex,
    nonunique: Option<&NonUniqueQueryIndex>,
    http: &HttpFormatsSource,
) -> Result<FormatIndex, String> {
    let client = http_client()?;
    let entries = fetch_manifest(&client, http.manifest_url())?;

    let (deck_formats, rules_digest) =
        parse_sibling_rules(read_sibling_rules_from_http(&client, http)?)?;
    let deck_formats_ref = deck_formats.as_ref();

    let results: Vec<LoadedEntryResult> = std::thread::scope(|s| {
        entries
            .iter()
            .map(|entry| {
                let entry = entry.clone();
                let client = client.clone();
                let url = http.file_url(&entry.path);
                s.spawn(move || {
                    let outcome = super::schema::validate_relative_path(&entry.path).and_then(|()| {
                        fetch_text(&client, &url).and_then(|text| {
                            load_single_format_from_text(
                                index,
                                nonunique,
                                &entry,
                                &text,
                                &url,
                                deck_formats_ref,
                            )
                            .map_err(|e| e.to_string())
                        })
                    });
                    LoadedEntryResult {
                        id: entry.id,
                        version: entry.version,
                        outcome,
                    }
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().expect("format load thread panicked"))
            .collect()
    });

    Ok(merge_loaded_results(results, rules_digest))
}

fn merge_loaded_results(
    results: Vec<LoadedEntryResult>,
    rules_digest: Option<[u8; 32]>,
) -> FormatIndex {
    let mut by_id = BTreeMap::new();
    let mut manifest_versions = BTreeMap::new();
    let mut nonunique_rules = BTreeMap::new();

    for result in results {
        if by_id.contains_key(&result.id) {
            tracing::warn!(
                "formats: duplicate manifest id {:?}; marking duplicate as failed",
                result.id
            );
            manifest_versions.remove(&result.id);
            nonunique_rules.remove(&result.id);
            by_id.insert(
                result.id.clone(),
                LoadedFormat {
                    id: result.id,
                    status: FormatLoadStatus::Failed,
                },
            );
            continue;
        }

        match result.outcome {
            Ok(built) => {
                manifest_versions.insert(result.id.clone(), result.version);
                nonunique_rules.insert(result.id.clone(), built.nonunique_rules);
                by_id.insert(
                    result.id.clone(),
                    LoadedFormat {
                        id: result.id,
                        status: FormatLoadStatus::Ready {
                            negated: built.negated,
                            bitmap: built.unique,
                            nonunique_bitmap: built.nonunique,
                            allow_all_nonuniques: built.allow_all_nonuniques,
                            nonunique_excluded: built.nonunique_excluded,
                        },
                    },
                );
            }
            Err(reason) => {
                tracing::warn!("formats: failed to load format {:?}: {reason}", result.id);
                by_id.insert(
                    result.id.clone(),
                    LoadedFormat {
                        id: result.id,
                        status: FormatLoadStatus::Failed,
                    },
                );
            }
        }
    }

    FormatIndex {
        by_id,
        manifest_versions,
        rules_digest,
        nonunique_rules,
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use index_core::catalog::{Catalog, FamilyEntry, FamilySet};

    use crate::config::{FormatsSettings, FormatsSourceConfig};
    use crate::index::loader::SET_CORE;
    use crate::index::UniquesIndex;

    use super::*;

    fn test_index() -> UniquesIndex {
        let catalog = Catalog {
            set: "TEST".to_string(),
            faction_order: vec![],
            families: vec![FamilyEntry {
                start_bit: 0,
                faction: "AX".to_string(),
                family_number: "01".to_string(),
                family_id: "AX_01".to_string(),
                source_set: Some(SET_CORE.to_string()),
                max_unique_id: 2,
                card_count: 2,
                first_reference: "ALT_CORE_B_AX_01_U_1".to_string(),
                name: Default::default(),
                artist: String::new(),
                card_sub_types: vec![],
                set: FamilySet {
                    reference: "CORE".to_string(),
                    name: String::new(),
                    code: None,
                },
                card_family_id: None,
                collector_family_number: None,
            }],
            total_bit_span: 2,
        };
        let mut idx = UniquesIndex::minimal_for_test(catalog, 0);
        let span = idx.catalog.total_bit_span;
        idx.core_mut().present_cards = RoaringBitmap::from_iter(0..span);
        idx
    }

    fn formats_settings(root: &std::path::Path) -> FormatsSettings {
        FormatsSettings {
            source: FormatsSourceConfig::Disk {
                path: root.display().to_string(),
            },
            reload_interval_secs: 0,
        }
    }

    #[test]
    fn loads_manifest_and_format_files() {
        let dir = std::env::temp_dir().join(format!("formats_load_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("manifest.json"),
            r#"[
  {"id":"std","path":"std.json","version":1},
  {"id":"other","path":"other.json","version":1}
]"#,
        )
        .unwrap();
        fs::write(
            dir.join("std.json"),
            r#"{"id":"std","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1"]}"#,
        )
        .unwrap();
        fs::write(
            dir.join("other.json"),
            r#"{"id":"other","version":1,"excluded_sets":["CORE"]}"#,
        )
        .unwrap();

        let index = test_index();
        let loaded = load_format_index(&index, None, &formats_settings(&dir));
        assert_eq!(loaded.by_id.len(), 2);
        assert!(matches!(
            loaded.get("std").unwrap().status,
            FormatLoadStatus::Ready { negated: false, .. }
        ));
        assert!(matches!(
            loaded.get("other").unwrap().status,
            FormatLoadStatus::Ready { negated: true, .. }
        ));
    }

    #[test]
    fn version_mismatch_marks_failed() {
        let dir = std::env::temp_dir().join(format!("formats_ver_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("manifest.json"),
            r#"[{"id":"std","path":"std.json","version":2}]"#,
        )
        .unwrap();
        fs::write(
            dir.join("std.json"),
            r#"{"id":"std","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1"]}"#,
        )
        .unwrap();

        let loaded = load_format_index(&test_index(), None, &formats_settings(&dir));
        assert!(matches!(
            loaded.get("std").unwrap().status,
            FormatLoadStatus::Failed
        ));
        assert!(
            loaded.manifest_versions.is_empty(),
            "a failed format must not count as up to date"
        );
    }

    #[test]
    fn broken_deck_rules_load_no_format() {
        let dir = std::env::temp_dir().join(format!("formats_rules_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("manifest.json"),
            r#"[{"id":"std","path":"std.json","version":1}]"#,
        )
        .unwrap();
        fs::write(
            dir.join("std.json"),
            r#"{"id":"std","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1"]}"#,
        )
        .unwrap();
        fs::write(dir.join("deck-formats.json"), "{ truncated").unwrap();

        let loaded = load_format_index(&test_index(), None, &formats_settings(&dir));
        assert!(loaded.by_id.is_empty(), "formats must not load without their banlist");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn bad_ref_marks_failed() {
        let dir = std::env::temp_dir().join(format!("formats_ref_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("manifest.json"),
            r#"[{"id":"std","path":"std.json","version":1}]"#,
        )
        .unwrap();
        fs::write(
            dir.join("std.json"),
            r#"{"id":"std","version":1,"included_refs":["NOT_A_REAL_REF"]}"#,
        )
        .unwrap();

        let loaded = load_format_index(&test_index(), None, &formats_settings(&dir));
        assert!(matches!(
            loaded.get("std").unwrap().status,
            FormatLoadStatus::Failed
        ));
    }

    #[test]
    fn duplicate_manifest_id_marks_failed() {
        let dir = std::env::temp_dir().join(format!("formats_dup_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("manifest.json"),
            r#"[
  {"id":"std","path":"a.json","version":1},
  {"id":"std","path":"b.json","version":1}
]"#,
        )
        .unwrap();
        fs::write(
            dir.join("a.json"),
            r#"{"id":"std","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1"]}"#,
        )
        .unwrap();
        fs::write(
            dir.join("b.json"),
            r#"{"id":"std","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1"]}"#,
        )
        .unwrap();

        let loaded = load_format_index(&test_index(), None, &formats_settings(&dir));
        assert!(matches!(
            loaded.get("std").unwrap().status,
            FormatLoadStatus::Failed
        ));
    }

    #[test]
    fn broken_manifest_yields_empty_index() {
        let dir = std::env::temp_dir().join(format!("formats_bad_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("manifest.json"), "not json").unwrap();

        let loaded = load_format_index(&test_index(), None, &formats_settings(&dir));
        assert!(loaded.by_id.is_empty());
    }

    #[test]
    fn manifest_path_traversal_marks_format_failed_and_name_is_accepted() {
        let dir = std::env::temp_dir().join(format!("formats_trav_{}", uuid::Uuid::new_v4()));
        let sub = dir.join("nested");
        fs::create_dir_all(&sub).unwrap();
        fs::write(
            dir.join("escape.json"),
            r#"{"id":"esc","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1"]}"#,
        )
        .unwrap();
        fs::write(
            sub.join("ok.json"),
            r#"{"id":"ok","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1"]}"#,
        )
        .unwrap();
        fs::write(
            sub.join("manifest.json"),
            r#"[
  {"id":"esc","name":"Escape","path":"../escape.json","version":1},
  {"id":"abs","path":"/etc/passwd","version":1},
  {"id":"ok","name":"Frontier","path":"ok.json","version":1}
]"#,
        )
        .unwrap();

        let loaded = load_format_index(&test_index(), None, &formats_settings(&sub));
        assert!(matches!(
            loaded.get("esc").unwrap().status,
            FormatLoadStatus::Failed
        ));
        assert!(matches!(
            loaded.get("abs").unwrap().status,
            FormatLoadStatus::Failed
        ));
        assert!(matches!(
            loaded.get("ok").unwrap().status,
            FormatLoadStatus::Ready { .. }
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn explicit_allow_all_nonuniques_controls_nonunique_filtering_and_legality() {
        let mut formats = FormatIndex::empty();
        let unique_bmp = RoaringBitmap::from_iter([0]);
        let mixed_nu_bmp = RoaringBitmap::from_iter([1]);

        formats.by_id.insert(
            "strict_uniques".into(),
            LoadedFormat {
                id: "strict_uniques".into(),
                status: FormatLoadStatus::Ready {
                    negated: false,
                    bitmap: unique_bmp.clone(),
                    nonunique_bitmap: RoaringBitmap::new(),
                    allow_all_nonuniques: false,
                    nonunique_excluded: RoaringBitmap::new(),
                },
            },
        );
        formats.by_id.insert(
            "open_nonuniques".into(),
            LoadedFormat {
                id: "open_nonuniques".into(),
                status: FormatLoadStatus::Ready {
                    negated: false,
                    bitmap: unique_bmp,
                    nonunique_bitmap: mixed_nu_bmp,
                    allow_all_nonuniques: true,
                    nonunique_excluded: RoaringBitmap::new(),
                },
            },
        );

        assert!(!formats.get("strict_uniques").unwrap().status.is_unique_only_include());
        assert!(formats.get("open_nonuniques").unwrap().status.is_unique_only_include());

        let mut nu_strict = RoaringBitmap::from_iter([0, 1, 2]);
        formats.apply_to_nonunique("strict_uniques", &mut nu_strict);
        assert!(nu_strict.is_empty());

        let mut nu_open = RoaringBitmap::from_iter([0, 1, 2]);
        formats.apply_to_nonunique("open_nonuniques", &mut nu_open);
        assert_eq!(nu_open, RoaringBitmap::from_iter([0, 1, 2]));

        assert_eq!(
            formats.nonunique_legal_formats(0).unwrap(),
            vec!["open_nonuniques".to_string()]
        );
        assert_eq!(
            formats.nonunique_legal_formats(1).unwrap(),
            vec!["open_nonuniques".to_string()]
        );
    }

    #[test]
    fn all_failed_formats_omit_legal_formats() {
        let mut formats = FormatIndex::empty();
        formats.by_id.insert(
            "broken".into(),
            LoadedFormat {
                id: "broken".into(),
                status: FormatLoadStatus::Failed,
            },
        );
        assert_eq!(formats.unique_legal_formats(0), None);
        assert_eq!(formats.nonunique_legal_formats(0), None);
    }

    #[test]
    fn deck_formats_json_takes_precedence_over_formats_json_and_tracks_digest() {
        let dir = std::env::temp_dir().join(format!("formats_deck_fmt_{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("manifest.json"),
            r#"[{"id":"frontier_s05","path":"frontier.s05.json","version":1}]"#,
        )
        .unwrap();
        fs::write(
            dir.join("frontier.s05.json"),
            r#"{"id":"frontier_s05","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1"]}"#,
        )
        .unwrap();
        // Legacy formats.json excludes nothing; deck-formats.json (CardApi shape) excludes FUGUE.
        fs::write(
            dir.join("formats.json"),
            r#"{"formats":[{"code":"frontier","forbiddenSets":[],"seasons":[{"uniqueAllowlist":"frontier.s05.json"}]}]}"#,
        )
        .unwrap();
        fs::write(
            dir.join("deck-formats.json"),
            r#"{"version":1,"publishedAt":"2026-12-10T00:00:00Z","publishedBy":"alice","formats":[{"code":"frontier","allowBanned":false,"allowSuspended":false,"forbiddenSets":["FUGUE"],"banned":[],"suspended":[],"seasons":[{"code":"S05","uniqueAllowlist":"frontier.s05.json","banned":[],"suspended":[]}]}]}"#,
        )
        .unwrap();

        let index = test_index();
        let mut nu_cat = index_core::nonunique::NonUniqueCatalogBuilder::new();
        nu_cat.push("ALT_FUGUE_B_AX_01_C".to_string());
        nu_cat.push("ALT_CORE_B_AX_01_C".to_string());
        let mut nu = NonUniqueQueryIndex::minimal_for_test(nu_cat.into_catalog("TEST"));
        nu.set = BTreeMap::from([
            ("FUGUE".to_string(), RoaringBitmap::from_iter([0])),
            ("CORE".to_string(), RoaringBitmap::from_iter([1])),
        ]);

        let loaded = load_format_index(&index, Some(&nu), &formats_settings(&dir));
        assert!(loaded.rules_digest.is_some());
        let mut bm = RoaringBitmap::from_iter([0, 1]);
        loaded.apply_to_nonunique("frontier_s05", &mut bm);
        assert_eq!(bm, RoaringBitmap::from_iter([1]), "deck-formats.json FUGUE exclusion must apply");

        let _ = fs::remove_dir_all(&dir);
    }
}
