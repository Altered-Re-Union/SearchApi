//! Live overlay: the non-unique index and the card metadata published between two full indexes.
//!
//! An overlay is complete, not a delta: applying the latest one is enough, whatever was applied
//! before. It never changes which Unique cards exist, so [`UniquesCore`] stays shared.
//!
//! [`UniquesCore`]: crate::index::uniques_index::UniquesCore

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use anyhow::{Context, Result};
use index_core::artist_credits::ArtistCreditsFile;
use index_core::catalog::{Catalog, FamilyCardSubType};
use index_core::family_catalog::FamilyCatalogEntry;
use index_core::overlay::{
    IdGdTextsOverlay, SetsOverlay, UniqueOverlayMetadata, IDGD_TEXTS_FILE, SETS_OVERLAY_FILE,
    UNIQUE_OVERLAY_FILE,
};
use roaring::RoaringBitmap;

use super::effects_list::{build_effects_list, serialize_effects_list};
use super::loader::{
    build_family_sort_index, build_name_search_index, build_subtype_bitmaps,
    load_artist_credits_file, load_family_catalog, load_nonunique_index, load_optional_json,
    IndexStorage, NonUniqueQueryIndex,
};
use super::uniques_index::{build_unique_keyword_bitmaps, UniquesIndex};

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
            nonunique: load_nonunique_index(storage)?.context("no nonunique/ index in the overlay")?,
            families: load_family_catalog(storage)?,
            artist_credits: load_artist_credits_file(storage)?,
            texts: load_optional_json(storage, IDGD_TEXTS_FILE)?,
            sets: load_optional_json(storage, SETS_OVERLAY_FILE)?,
            uniques: load_optional_json(storage, UNIQUE_OVERLAY_FILE)?,
        })
    }
}

impl UniquesIndex {
    /// Update the metadata of the Unique cards.
    pub(crate) fn apply_overlay(&mut self, overlay: &IndexOverlay) -> Result<()> {
        let texts_changed = match &overlay.texts {
            Some(texts) => self.update_effect_texts(texts)?,
            None => false,
        };
        let keywords = &overlay.nonunique.keywords_i18n;
        if texts_changed || !keywords.is_empty() {
            self.bind_effect_text_keywords(keywords);
        }
        self.update_catalog(overlay);
        if let Some(uniques) = &overlay.uniques {
            self.update_status(uniques);
        }
        Ok(())
    }

    /// Returns whether a text changed.
    fn update_effect_texts(&mut self, texts: &IdGdTextsOverlay) -> Result<bool> {
        let by_id: HashMap<u32, _> = texts.entries.iter().map(|e| (e.id_gd, e)).collect();
        let mut changed = false;
        for entry in &mut self.idgd_catalog.entries {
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
            self.keyword_bitmaps = build_unique_keyword_bitmaps(
                &self.idgd_catalog,
                &self.core.id_gd_whole,
                &self.core.id_gd_per_line,
            );
            let effects = build_effects_list(&self.idgd_catalog);
            self.effects_body = Arc::new(serialize_effects_list(&effects)?);
        }
        Ok(changed)
    }

    /// Update family names, subtypes and artists, and set names.
    fn update_catalog(&mut self, overlay: &IndexOverlay) {
        let subtype_names = &overlay.nonunique.subtypes_i18n;
        for entry in &mut self.catalog.families {
            if let Some(name) = overlay
                .sets
                .as_ref()
                .and_then(|s| s.sets.get(&entry.set.reference))
                .filter(|name| !name.is_empty())
            {
                entry.set.name = name.clone();
            }

            let Some(family_id) = entry.card_family_id else {
                continue;
            };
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
                    .map(|reference| FamilyCardSubType {
                        reference: reference.clone(),
                        name: subtype_names
                            .get(reference)
                            .or_else(|| {
                                previous
                                    .iter()
                                    .find(|p| p.reference.eq_ignore_ascii_case(reference))
                                    .map(|p| &p.name)
                            })
                            .cloned()
                            .unwrap_or_else(|| {
                                BTreeMap::from([("en_US".to_string(), reference.clone())])
                            }),
                    })
                    .collect();
            }
        }
        self.name_search_index = build_name_search_index(&self.catalog);
        self.family_sort_index = build_family_sort_index(&self.catalog);
        self.subtype_bitmaps = build_subtype_bitmaps(&self.catalog);
    }

    fn update_status(&mut self, uniques: &UniqueOverlayMetadata) {
        let resolve = |entries: &[String]| {
            resolve_status_entries(&self.catalog, entries) & &self.core.present_cards
        };
        self.banned = resolve(&uniques.banned_entries);
        self.suspended = resolve(&uniques.suspended_entries);
        self.errated = resolve(&uniques.errated_refs);
    }
}

/// Cards designated by banlist entries: a Unique reference, or every Unique of a family
/// (`AX_01` or `AX_01_U`), in all the sets that print it. Other entries (non-unique cards) are
/// ignored.
fn resolve_status_entries(catalog: &Catalog, entries: &[String]) -> RoaringBitmap {
    let mut bitmap = RoaringBitmap::new();
    let mut references = Vec::new();
    for entry in entries.iter().map(|e| e.trim()) {
        let family_id = entry.strip_suffix("_U").unwrap_or(entry);
        let mut is_family = false;
        for family in catalog.families.iter().filter(|f| f.family_id == family_id) {
            let end = family.start_bit.saturating_add(family.max_unique_id);
            bitmap.insert_range(family.start_bit..end);
            is_family = true;
        }
        if !is_family {
            references.push(entry);
        }
    }
    bitmap | index_core::build_bitmap_from_ref_strs_lenient(catalog, &references)
}
