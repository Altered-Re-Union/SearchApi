//! Live overlay: the non-unique index and the card metadata published between two full indexes.
//!
//! An overlay is complete, not a delta: applying the latest one is enough, whatever was applied
//! before. It never changes which Unique cards exist, so [`UniquesCore`] stays shared.
//!
//! [`UniquesCore`]: crate::index::uniques_index::UniquesCore

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use anyhow::{Context, Result};
use index_core::artist_credits::{ArtistCredits, ArtistCreditsFile};
use index_core::catalog::FamilyCardSubType;
use index_core::family_catalog::FamilyCatalogEntry;
use index_core::overlay::{
    IdGdTextsOverlay, SetsOverlay, UniqueOverlayMetadata, IDGD_TEXTS_FILE, SETS_OVERLAY_FILE,
    UNIQUE_OVERLAY_FILE,
};
use index_core::path::{parse_card_reference, ParsedCardPath};
use roaring::RoaringBitmap;

use super::effects_list::{build_effects_list, serialize_effects_list};
use super::loader::{
    build_family_sort_index, build_name_search_index, build_subtype_bitmaps,
    load_artist_credits_file, load_family_catalog, load_nonunique_index, load_optional_json,
    FamilyLookupIndex, FamilyResolveError, IndexStorage, NonUniqueQueryIndex,
};
use super::uniques_index::{
    build_effect_text_search_keys, build_unique_keyword_bitmaps, UniquesIndex,
};

/// Content of an overlay archive. Everything but the non-unique index is optional: what is absent
/// keeps its current value.
pub(crate) struct IndexOverlay {
    pub(crate) nonunique: NonUniqueQueryIndex,
    pub(crate) families: BTreeMap<i64, FamilyCatalogEntry>,
    pub(crate) artist_credits: Option<ArtistCreditsFile>,
    pub(crate) texts: Option<IdGdTextsOverlay>,
    pub(crate) sets: Option<SetsOverlay>,
    pub(crate) uniques: Option<UniqueOverlayMetadata>,
}

impl IndexOverlay {
    pub(crate) fn load(storage: &impl IndexStorage) -> Result<Self> {
        Ok(Self {
            nonunique: load_nonunique_index(storage)?
                .context("no nonunique/ index in the overlay")?,
            families: load_family_catalog(storage)?,
            artist_credits: load_artist_credits_file(storage)?,
            texts: load_optional_json(storage, IDGD_TEXTS_FILE)?,
            sets: load_optional_json(storage, SETS_OVERLAY_FILE)?,
            uniques: load_optional_json(storage, UNIQUE_OVERLAY_FILE)?,
        })
    }
}

/// Merge non-empty localized display names from `fresh` into `target`.
pub(crate) fn merge_non_empty_names(
    target: &mut BTreeMap<String, String>,
    fresh: &BTreeMap<String, String>,
) {
    for (loc, name) in fresh {
        if !name.is_empty() {
            target.insert(loc.clone(), name.clone());
        }
    }
}

struct UpdatedEffectTexts {
    idgd_catalog: index_core::idgd_catalog::IdGdCatalog,
    keyword_bitmaps: BTreeMap<String, RoaringBitmap>,
    effects_body: Arc<bytes::Bytes>,
    changed: bool,
}

impl UniquesIndex {
    /// Build a new [`UniquesIndex`] sharing [`UniquesCore`] with `self` and applying `overlay`
    /// without deep-cloning fields that the overlay immediately overwrites.
    pub(crate) fn with_overlay(
        &self,
        overlay: &IndexOverlay,
        artist_credits: Arc<ArtistCredits>,
    ) -> Result<Self> {
        let UpdatedEffectTexts {
            idgd_catalog,
            keyword_bitmaps,
            effects_body,
            changed: texts_changed,
        } = match &overlay.texts {
            Some(texts) => self.updated_effect_texts(texts)?,
            None => UpdatedEffectTexts {
                idgd_catalog: self.idgd_catalog.clone(),
                keyword_bitmaps: self.keyword_bitmaps.clone(),
                effects_body: Arc::clone(&self.effects_body),
                changed: false,
            },
        };

        let incoming_keywords = &overlay.nonunique.keywords_i18n;
        let (effect_keys_by_locale, effect_expanded_by_id_locale, keywords_i18n) =
            if !incoming_keywords.is_empty() {
                let (by_locale, expanded) =
                    build_effect_text_search_keys(&idgd_catalog, Some(incoming_keywords));
                (by_locale, expanded, Arc::new(incoming_keywords.clone()))
            } else if texts_changed {
                let prev = (!self.keywords_i18n.is_empty()).then_some(self.keywords_i18n.as_ref());
                let (by_locale, expanded) = build_effect_text_search_keys(&idgd_catalog, prev);
                (by_locale, expanded, Arc::clone(&self.keywords_i18n))
            } else {
                (
                    self.effect_keys_by_locale.clone(),
                    self.effect_expanded_by_id_locale.clone(),
                    Arc::clone(&self.keywords_i18n),
                )
            };

        let catalog = self.updated_catalog(overlay);
        let name_search_index = build_name_search_index(&catalog);
        let family_sort_index = build_family_sort_index(&catalog);
        let subtype_bitmaps = build_subtype_bitmaps(&catalog);

        let (banned, suspended, errated) = match &overlay.uniques {
            Some(uniques) => {
                let resolve = |entries: &[String]| {
                    resolve_status_entries(&self.core.family_lookup_index, entries)
                        & &self.core.present_cards
                };
                (
                    resolve(&uniques.banned_entries),
                    resolve(&uniques.suspended_entries),
                    resolve(&uniques.errated_refs),
                )
            }
            None => (
                self.banned.clone(),
                self.suspended.clone(),
                self.errated.clone(),
            ),
        };

        Ok(Self {
            core: Arc::clone(&self.core),
            catalog,
            idgd_catalog,
            idgd_by_id: Arc::clone(&self.idgd_by_id),
            subtype_bitmaps,
            banned,
            errated,
            suspended,
            name_search_index,
            family_sort_index,
            effects_body,
            effect_keys_by_locale,
            effect_expanded_by_id_locale,
            keyword_bitmaps,
            keywords_i18n,
            artist_credits,
        })
    }

    /// Apply updated effect texts without cloning `keyword_bitmaps` when texts change.
    fn updated_effect_texts(&self, texts: &IdGdTextsOverlay) -> Result<UpdatedEffectTexts> {
        let by_id: HashMap<u32, _> = texts.entries.iter().map(|e| (e.id_gd, e)).collect();
        let mut idgd_catalog = self.idgd_catalog.clone();
        let mut changed = false;
        for entry in &mut idgd_catalog.entries {
            // Collapsed duplicates have the same text: any of their ids will do.
            let published = std::iter::once(&entry.id_gd)
                .chain(&entry.duplicated_id_gd)
                .find_map(|id| by_id.get(id));
            if let Some(published) = published {
                if !published.translations.is_empty()
                    && published.translations != entry.translations
                {
                    entry.translations = published.translations.clone();
                    changed = true;
                }
            }
        }
        if changed {
            let keyword_bitmaps = build_unique_keyword_bitmaps(
                &idgd_catalog,
                &self.core.id_gd_whole,
                &self.core.id_gd_per_line,
            );
            let effects = build_effects_list(&idgd_catalog);
            let effects_body = Arc::new(serialize_effects_list(&effects)?);
            Ok(UpdatedEffectTexts {
                idgd_catalog,
                keyword_bitmaps,
                effects_body,
                changed: true,
            })
        } else {
            Ok(UpdatedEffectTexts {
                idgd_catalog,
                keyword_bitmaps: self.keyword_bitmaps.clone(),
                effects_body: Arc::clone(&self.effects_body),
                changed: false,
            })
        }
    }

    /// Return a catalog copy with updated family names, subtypes, artists, and set names.
    fn updated_catalog(&self, overlay: &IndexOverlay) -> index_core::catalog::Catalog {
        let mut catalog = self.catalog.clone();
        let subtype_names = &overlay.nonunique.subtypes_i18n;
        for entry in &mut catalog.families {
            if let Some(name) = overlay
                .sets
                .as_ref()
                .and_then(|s| s.sets.get(&entry.set.reference))
                .filter(|name| !name.is_empty())
            {
                entry.set.name = name.clone();
            }

            let mut replaced_subtypes = false;
            if let Some(family_id) = entry.card_family_id {
                if let Some(artist) = overlay
                    .uniques
                    .as_ref()
                    .and_then(|u| u.family_artists.get(&family_id))
                {
                    entry.artist = artist.clone();
                }
                if let Some(family) = overlay.families.get(&family_id) {
                    if !family.name.is_empty() {
                        entry.name = family.name.clone();
                    }
                    let previous = std::mem::take(&mut entry.card_sub_types);
                    entry.card_sub_types = family
                        .subtypes
                        .iter()
                        .map(|reference| {
                            let mut merged = previous
                                .iter()
                                .find(|p| p.reference.eq_ignore_ascii_case(reference))
                                .map(|p| p.name.clone())
                                .unwrap_or_default();
                            if let Some(fresh) = subtype_names
                                .get(reference)
                                .or_else(|| subtype_names.get(&reference.trim().to_ascii_uppercase()))
                            {
                                merge_non_empty_names(&mut merged, fresh);
                            }
                            if merged.is_empty() {
                                merged.insert("en_US".to_string(), reference.clone());
                            }
                            FamilyCardSubType {
                                reference: reference.clone(),
                                name: merged,
                            }
                        })
                        .collect();
                    replaced_subtypes = true;
                }
            }
            if !replaced_subtypes && !subtype_names.is_empty() {
                for sub in &mut entry.card_sub_types {
                    if let Some(fresh) = subtype_names
                        .get(&sub.reference)
                        .or_else(|| subtype_names.get(&sub.reference.trim().to_ascii_uppercase()))
                    {
                        merge_non_empty_names(&mut sub.name, fresh);
                    }
                }
            }
        }
        catalog
    }
}

/// Resolve an exact Unique reference via O(1) `FamilyLookupIndex`, normalizing leading zeros on
/// `family_number` (e.g. `AX_1` <-> `AX_01`) when an exact string lookup misses.
fn resolve_exact_unique_ref(lookup: &FamilyLookupIndex, parsed: &ParsedCardPath) -> Option<u32> {
    match lookup.resolve(parsed) {
        Ok(bit) => return Some(bit),
        Err(FamilyResolveError::Padding) => return None,
        Err(FamilyResolveError::NotFound) => {}
    }
    let num: u32 = parsed.family_number.parse().ok()?;
    let mut alt = parsed.clone();
    for candidate in [format!("{num:02}"), format!("{num}"), format!("{num:03}")] {
        if candidate == parsed.family_number {
            continue;
        }
        alt.family_number = candidate;
        if let Ok(bit) = lookup.resolve(&alt) {
            return Some(bit);
        }
    }
    None
}

/// Parse a normalized (uppercase) Unique family ban/suspension entry:
/// - `<FAC>_<NUM>` or `<FAC>_<NUM>_U` -> `("ALT", FAC, num)` (scoped to official `ALT_` cards so
///   official banlists never silently ban `FAN_` cards)
/// - `ALT_<FAC>_<NUM>` or `ALT_<FAC>_<NUM>_U` -> `("ALT", FAC, num)`
/// - `FAN_<FAC>_<NUM>` or `FAN_<FAC>_<NUM>_U` -> `("FAN", FAC, num)`
fn parse_unique_family_entry(norm: &str) -> Option<(&str, &str, u32)> {
    let (prefix, rest) = if let Some(rest) = norm.strip_prefix("ALT_") {
        ("ALT", rest)
    } else if let Some(rest) = norm.strip_prefix("FAN_") {
        ("FAN", rest)
    } else {
        ("ALT", norm)
    };
    let mut parts = rest.split('_');
    let (fac, num_str) = match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(fac), Some(num), None | Some("U"), None) => (fac, num),
        _ => return None,
    };
    if fac.len() != 2 || !fac.bytes().all(|b| b.is_ascii_alphabetic()) {
        return None;
    }
    if num_str.is_empty() || !num_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let num = num_str.parse::<u32>().ok()?;
    Some((prefix, fac, num))
}

/// Resolve status bitmap entries: either an exact Unique reference or every Unique of a family
/// (`AX_01`, `AX_01_U`, `ALT_AX_01`, `FAN_AX_01`, `FAN_AX_01_U`) across all sets printing it.
///
/// Unprefixed family entries apply only to `ALT_` families so official bans never match `FAN_`
/// cards. Returned bits represent raw family spans; callers intersect with `present_cards`.
/// Non-unique entries are ignored.
fn resolve_status_entries(lookup: &FamilyLookupIndex, entries: &[String]) -> RoaringBitmap {
    let mut bitmap = RoaringBitmap::new();
    for raw in entries {
        let norm = raw.trim().to_ascii_uppercase();
        if norm.is_empty() {
            continue;
        }
        if let Ok(parsed) = parse_card_reference(&norm) {
            if let Some(bit) = resolve_exact_unique_ref(lookup, &parsed) {
                bitmap.insert(bit);
            }
            continue;
        }
        if let Some((prefix, fac, num)) = parse_unique_family_entry(&norm) {
            if let Some(spans) = lookup.spans_for_family(prefix, fac, num) {
                for span in spans {
                    let end = span.start_bit.saturating_add(span.max_unique_id);
                    bitmap.insert_range(span.start_bit..end);
                }
            }
        }
    }
    bitmap
}

#[cfg(test)]
mod tests {
    use index_core::card::LocaleText;
    use index_core::catalog::{Catalog, FamilyEntry, FamilySet};
    use index_core::idgd_catalog::IdGdCatalogEntry;
    use index_core::overlay::IdGdTextEntry;

    use super::*;
    use crate::index::loader::build_family_lookup_index;

    fn test_catalog_with_alt_and_fan() -> Catalog {
        Catalog {
            set: "ALL_SETS".into(),
            faction_order: vec!["AX".into()],
            families: vec![
                FamilyEntry {
                    start_bit: 0,
                    faction: "AX".into(),
                    family_number: "01".into(),
                    family_id: "AX_01".into(),
                    source_set: Some("CORE".into()),
                    max_unique_id: 2,
                    card_count: 2,
                    first_reference: "ALT_CORE_B_AX_01_U_1".into(),
                    name: BTreeMap::from([("en_US".into(), "Official".into())]),
                    artist: String::new(),
                    card_sub_types: vec![FamilyCardSubType {
                        reference: "ROBOT".into(),
                        name: BTreeMap::from([("en_US".into(), "Old Robot".into())]),
                    }],
                    set: FamilySet {
                        reference: "CORE".into(),
                        name: "Core".into(),
                        code: None,
                    },
                    card_family_id: Some(1),
                    collector_family_number: None,
                },
                FamilyEntry {
                    start_bit: 2,
                    faction: "AX".into(),
                    family_number: "01".into(),
                    family_id: "AX_01".into(),
                    source_set: Some("RUA1".into()),
                    max_unique_id: 2,
                    card_count: 2,
                    first_reference: "FAN_RUA1_B_AX_01_U_1".into(),
                    name: BTreeMap::from([("en_US".into(), "Fan Card".into())]),
                    artist: String::new(),
                    card_sub_types: vec![],
                    set: FamilySet {
                        reference: "RUA1".into(),
                        name: "Fan Set".into(),
                        code: None,
                    },
                    card_family_id: Some(2),
                    collector_family_number: None,
                },
            ],
            total_bit_span: 4,
        }
    }

    #[test]
    fn resolve_status_entries_isolates_alt_and_fan_and_normalizes_case_and_zeros() {
        let catalog = test_catalog_with_alt_and_fan();
        let lookup = build_family_lookup_index(&catalog);

        // Unprefixed family entries apply ONLY to ALT_ (bits 0..2), never FAN_ (bits 2..4).
        assert_eq!(
            resolve_status_entries(&lookup, &["AX_01".into()]),
            RoaringBitmap::from_iter([0, 1])
        );
        assert_eq!(
            resolve_status_entries(&lookup, &["ax_1_u".into()]),
            RoaringBitmap::from_iter([0, 1])
        );
        assert_eq!(
            resolve_status_entries(&lookup, &["ALT_AX_001_U".into()]),
            RoaringBitmap::from_iter([0, 1])
        );

        // Explicit FAN_ family entry targets ONLY FAN_ (bits 2..4).
        assert_eq!(
            resolve_status_entries(&lookup, &["FAN_AX_01".into()]),
            RoaringBitmap::from_iter([2, 3])
        );
        assert_eq!(
            resolve_status_entries(&lookup, &["fan_ax_1_u".into()]),
            RoaringBitmap::from_iter([2, 3])
        );

        // Exact Unique references normalize case and leading zeros and respect prefix.
        assert_eq!(
            resolve_status_entries(&lookup, &["alt_core_b_ax_1_u_2".into()]),
            RoaringBitmap::from_iter([1])
        );
        assert_eq!(
            resolve_status_entries(&lookup, &["FAN_RUA1_B_AX_01_U_1".into()]),
            RoaringBitmap::from_iter([2])
        );

        // Non-unique and malformed entries are ignored.
        assert!(resolve_status_entries(
            &lookup,
            &[
                "AX_01_C".into(),
                "ALT_CORE_B_AX_01_C".into(),
                "FAN_RUA1_B_AX_01_C".into(),
                "ALT_".into(),
                "ALT_ALT_01".into(),
                "AX_01_".into(),
                "AX_01_U_".into(),
                "AX_01_U_1".into(),
            ]
        )
        .is_empty());
    }

    #[test]
    fn overlay_preserves_keywords_when_incoming_empty_and_overrides_stale_subtypes() {
        let mut index = UniquesIndex::minimal_for_test(test_catalog_with_alt_and_fan(), 10);
        index.core_mut().present_cards = RoaringBitmap::from_iter([0, 1, 2, 3]);
        index.core_mut().id_gd_whole = BTreeMap::from([(10, RoaringBitmap::from_iter([0]))]);
        index.idgd_catalog.entries = vec![IdGdCatalogEntry {
            id_gd: 10,
            card_count: 1,
            bitmap_bytes: 1,
            bitmap_file: "10.roar".into(),
            element_type: "OUTPUT".into(),
            translations: BTreeMap::from([(
                "fr_FR".into(),
                LocaleText {
                    locale: "fr_FR".into(),
                    text: "[RESUPPLY].".into(),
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
        }];
        index.idgd_by_id = Arc::new(HashMap::from([(10, 0)]));
        let kw_map = BTreeMap::from([(
            "RESUPPLY".to_string(),
            BTreeMap::from([("fr_FR".to_string(), "Ravitaillez".to_string())]),
        )]);
        index.bind_effect_text_keywords(&kw_map);
        assert_eq!(index.bitmap_for_effect_text("ravitaillez").len(), 1);

        // Overlay updates effect text AND subtypes, but has empty keywords_i18n.
        let mut nu = NonUniqueQueryIndex::minimal_for_test(
            index_core::nonunique::NonUniqueCatalogBuilder::new().into_catalog("X"),
        );
        nu.subtypes_i18n.insert(
            "ROBOT".into(),
            BTreeMap::from([
                ("en_US".into(), "Fresh Robot".into()),
                ("fr_FR".into(), "Robot Neuf".into()),
            ]),
        );
        let overlay = IndexOverlay {
            nonunique: nu,
            families: BTreeMap::new(),
            artist_credits: None,
            texts: Some(IdGdTextsOverlay {
                entries: vec![IdGdTextEntry {
                    id_gd: 10,
                    element_type: "OUTPUT".into(),
                    translations: BTreeMap::from([(
                        "fr_FR".into(),
                        LocaleText {
                            locale: "fr_FR".into(),
                            text: "Ensuite [RESUPPLY].".into(),
                        },
                    )]),
                }],
            }),
            sets: None,
            uniques: None,
        };

        let next = index
            .with_overlay(&overlay, Arc::clone(&index.artist_credits))
            .unwrap();
        // Keyword expansion for [RESUPPLY] -> Ravitaillez must survive!
        assert_eq!(next.bitmap_for_effect_text("ravitaillez").len(), 1);
        assert_eq!(next.bitmap_for_effect_text("ensuite ravitaillez").len(), 1);
        // Stale Unique subtype name "Old Robot" must be overridden by fresh "Fresh Robot".
        let sub = &next.catalog.families[0].card_sub_types[0];
        assert_eq!(sub.name.get("en_US").map(String::as_str), Some("Fresh Robot"));
        assert_eq!(sub.name.get("fr_FR").map(String::as_str), Some("Robot Neuf"));
    }
}
