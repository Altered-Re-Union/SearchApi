use anyhow::{anyhow, Context, Result};
use index_core::path::parse_card_reference;
use roaring::RoaringBitmap;

use crate::index::loader::NonUniqueQueryIndex;
use crate::index::UniquesIndex;

use super::schema::{DeckFormatsFile, FormatDefinition, FormatMode, FormatsManifestEntry};

const NON_DECKABLE_CARD_TYPES: &[&str] = &[
    "TOKEN",
    "TOKEN_MANA",
    "TOKEN_LANDMARK_PERMANENT",
    "FOILER",
];

/// Non-unique rules retained on a loaded format so overlay-only reloads can rebuild non-unique
/// bitmaps in memory without re-fetching format files or re-resolving Unique allowlists.
#[derive(Debug, Clone, Default)]
pub struct NonUniqueFormatRules {
    pub excluded_sets: Vec<String>,
    /// Explicit non-unique references from `included_refs` (Include) or `excluded_refs` (Exclude).
    pub explicit_nonunique_refs: Vec<String>,
    pub allow_all_nonuniques: bool,
    pub exclude_non_deckables: bool,
    pub excluded_nonunique_sets: Vec<String>,
    pub excluded_nonunique_refs: Vec<String>,
    pub excluded_nonunique_patterns: Vec<String>,
}

pub struct BuiltFormatBitmaps {
    pub negated: bool,
    pub unique: RoaringBitmap,
    pub nonunique: RoaringBitmap,
    pub allow_all_nonuniques: bool,
    /// Excluded non-unique prints for Include formats with `allow_all_nonuniques == true`
    /// (forbidden sets, suspended/banned family/rarity/ref patterns, non-deckable card types).
    pub nonunique_excluded: RoaringBitmap,
    pub nonunique_rules: NonUniqueFormatRules,
}

/// Match a non-unique print reference against a format ban/suspension entry using the same rules
/// as `CardsData/data/formats/formats.json` and `alteredcore-website` `format-rules.ts::listed`:
///
/// - Full `ALT_...` / `FAN_...` reference: matches exact reference or canonical booster reference
///   (`<PREFIX>_<SET>_B_<FAC>_<NUM>_<RAR>`, so alt-arts/promos of a suspended card are also
///   excluded; leading zeros on `<NUM>` are normalized).
/// - Unprefixed family `<FAC>_<NUM>` (e.g. `LY_29`) or family+rarity `<FAC>_<NUM>_<RAR>`
///   (e.g. `AX_17_R1`, `OR_27_R2`, `AX_53_C`; `R` aliases `R1`): scoped to official `ALT_`
///   prints only so official banlists never silently ban `FAN_` cards.
/// - Explicitly prefixed family (`ALT_<FAC>_<NUM>[_<RAR>]` or `FAN_<FAC>_<NUM>[_<RAR>]`):
///   matches only prints with that prefix.
pub(crate) fn nonunique_ref_matches_pattern(reference: &str, pattern: &str) -> bool {
    let full = reference.trim().to_ascii_uppercase();
    let e = pattern.trim().to_ascii_uppercase();
    if full.is_empty() || e.is_empty() {
        return false;
    }

    let parts: Vec<&str> = full.split('_').collect();
    let valid_prefixed = parts.len() >= 6
        && matches!(parts[0], "ALT" | "FAN")
        && !parts[4].is_empty()
        && parts[4].bytes().all(|b| b.is_ascii_digit());

    let ep: Vec<&str> = e.split('_').collect();

    // Full prefixed reference (`<ALT|FAN>_<SET>_<PROD>_<FAC>_<NUM>_<RAR>[...]`).
    if matches!(ep.first().copied(), Some("ALT" | "FAN")) && ep.len() >= 6 {
        if e == full {
            return true;
        }
        if valid_prefixed && ep.len() == parts.len() {
            let (Ok(ref_num), Ok(pat_num)) = (parts[4].parse::<u32>(), ep[4].parse::<u32>()) else {
                return false;
            };
            let same_product_or_booster = ep[2] == parts[2] || ep[2] == "B";
            return ep[0] == parts[0]
                && ep[1] == parts[1]
                && same_product_or_booster
                && ep[3] == parts[3]
                && pat_num == ref_num
                && ep[5..] == parts[5..];
        }
        return false;
    }

    if !valid_prefixed {
        return false;
    }
    let Ok(ref_num) = parts[4].parse::<u32>() else {
        return false;
    };
    let ref_prefix = parts[0];
    let ref_fac = parts[3];
    let ref_rarity = if parts[5] == "R" { "R1" } else { parts[5] };

    // Family or family+rarity pattern, optionally prefixed with `ALT_` or `FAN_`.
    // Unprefixed entries default to `ALT` so official bans never match `FAN_` cards.
    let (pat_prefix, rest) = match ep.first().copied() {
        Some("ALT") => ("ALT", &ep[1..]),
        Some("FAN") => ("FAN", &ep[1..]),
        _ => ("ALT", &ep[..]),
    };
    if pat_prefix != ref_prefix {
        return false;
    }
    if rest.len() < 2
        || rest.len() > 3
        || rest[1].is_empty()
        || !rest[1].bytes().all(|b| b.is_ascii_digit())
    {
        return false;
    }
    let Ok(pat_num) = rest[1].parse::<u32>() else {
        return false;
    };
    if rest[0] != ref_fac || pat_num != ref_num {
        return false;
    }
    if rest.len() == 2 {
        return true;
    }
    let pat_rarity = if rest[2] == "R" { "R1" } else { rest[2] };
    pat_rarity == ref_rarity
}

fn build_nonunique_exclusions_from_rules(
    nonunique: Option<&NonUniqueQueryIndex>,
    excluded_sets: &[String],
    excluded_refs: &[String],
    excluded_patterns: &[String],
    exclude_non_deckables: bool,
) -> RoaringBitmap {
    let Some(nu) = nonunique else {
        return RoaringBitmap::new();
    };
    let mut excluded = RoaringBitmap::new();

    for set in excluded_sets {
        let upper = set.trim().to_ascii_uppercase();
        if !upper.is_empty() {
            excluded |= nu.set_bitmap_for_code(&upper);
        }
    }

    if exclude_non_deckables {
        for ct in NON_DECKABLE_CARD_TYPES {
            if let Some(bmp) = nu.card_type.get(*ct) {
                excluded |= bmp;
            }
        }
    }

    let patterns: Vec<&str> = excluded_refs
        .iter()
        .chain(excluded_patterns.iter())
        .map(String::as_str)
        .filter(|s| !s.trim().is_empty())
        .collect();

    if !patterns.is_empty() {
        for print_idx in 0..nu.total() {
            if excluded.contains(print_idx) {
                continue;
            }
            if let Some(reference) = nu.reference_for(print_idx) {
                if patterns
                    .iter()
                    .any(|pat| nonunique_ref_matches_pattern(reference, pat))
                {
                    excluded.insert(print_idx);
                }
            }
        }
    }

    excluded
}

/// Rebuild only the non-unique bitmaps `(nonunique_bitmap, nonunique_excluded)` against a new
/// [`NonUniqueQueryIndex`] using the retained [`NonUniqueFormatRules`], preserving Unique bitmaps
/// untouched during overlay-only reloads.
pub(crate) fn rebuild_nonunique_bitmaps(
    nonunique: &NonUniqueQueryIndex,
    negated: bool,
    rules: &NonUniqueFormatRules,
) -> Result<(RoaringBitmap, RoaringBitmap)> {
    let mut nonunique_bmp = RoaringBitmap::new();
    for reference in &rules.explicit_nonunique_refs {
        let print_idx = nonunique
            .resolve_reference(reference)
            .filter(|&idx| nonunique.reference_for(idx) == Some(reference.as_str()))
            .with_context(|| format!("non-unique reference {reference:?} not in overlay"))?;
        nonunique_bmp.insert(print_idx);
    }

    if negated {
        for code in &rules.excluded_sets {
            if let Some(b) = nonunique.set.get(code) {
                nonunique_bmp |= b;
            }
        }
        return Ok((nonunique_bmp, RoaringBitmap::new()));
    }

    let exclusions = build_nonunique_exclusions_from_rules(
        Some(nonunique),
        &rules.excluded_nonunique_sets,
        &rules.excluded_nonunique_refs,
        &rules.excluded_nonunique_patterns,
        rules.exclude_non_deckables,
    );
    if rules.allow_all_nonuniques {
        Ok((nonunique_bmp, exclusions))
    } else {
        if !exclusions.is_empty() {
            nonunique_bmp -= &exclusions;
        }
        Ok((nonunique_bmp, RoaringBitmap::new()))
    }
}

fn apply_sibling_formats_defaults(
    def: &mut FormatDefinition,
    entry: &FormatsManifestEntry,
    deck_formats: Option<&DeckFormatsFile>,
) {
    let Some(deck_formats) = deck_formats else {
        return;
    };
    if def.mode() != Ok(FormatMode::Include) || def.allow_all_nonuniques == Some(false) {
        return;
    }
    if !def.excluded_nonunique_sets.is_empty()
        || !def.excluded_nonunique_refs.is_empty()
        || !def.excluded_nonunique_patterns.is_empty()
    {
        return;
    }
    if let Some((sets, patterns)) = deck_formats.nonunique_exclusions_for(&entry.id, &entry.path) {
        def.excluded_nonunique_sets = sets;
        def.excluded_nonunique_patterns = patterns;
    }
}

/// Resolve mixed unique and non-unique references strictly in O(1) per reference using the
/// loaded hash lookup indexes (matching `index_core::refs_bitmap::build_bitmaps_from_mixed_ref_strs`
/// semantics, including verbatim case-sensitive non-unique matching). Also returns the list of
/// non-unique references so overlay-only reloads can remap them without re-resolving Uniques.
fn resolve_mixed_refs(
    index: &UniquesIndex,
    nonunique: Option<&NonUniqueQueryIndex>,
    refs: &[String],
) -> Result<(RoaringBitmap, RoaringBitmap, Vec<String>)> {
    let mut unique = RoaringBitmap::new();
    let mut nonunique_bmp = RoaringBitmap::new();
    let mut nonunique_refs = Vec::new();
    for reference in refs {
        if let Ok(parsed) = parse_card_reference(reference) {
            let bit = index
                .family_lookup_index()
                .resolve(&parsed)
                .map_err(|_| anyhow!("reference not in catalog: {reference}"))?;
            unique.insert(bit);
            continue;
        }
        let print_idx = nonunique
            .and_then(|nu| {
                nu.resolve_reference(reference)
                    .filter(|&idx| nu.reference_for(idx) == Some(reference.as_str()))
            })
            .with_context(|| format!("invalid reference {reference:?}"))?;
        nonunique_bmp.insert(print_idx);
        nonunique_refs.push(reference.clone());
    }
    Ok((unique, nonunique_bmp, nonunique_refs))
}

/// Build format bitmaps for both catalogs.
pub fn build_format_bitmap(
    index: &UniquesIndex,
    nonunique: Option<&NonUniqueQueryIndex>,
    def: &FormatDefinition,
) -> Result<BuiltFormatBitmaps> {
    match def.mode().map_err(|e| anyhow!(e))? {
        FormatMode::Include => {
            let (unique, mut nonunique_bmp, explicit_nonunique_refs) =
                resolve_mixed_refs(index, nonunique, &def.included_refs)?;
            let allow_all_nonuniques = def
                .allow_all_nonuniques
                .unwrap_or_else(|| nonunique_bmp.is_empty() && !unique.is_empty());
            let exclude_non_deckables = def
                .exclude_non_deckable_types
                .unwrap_or(allow_all_nonuniques);
            let nonunique_excluded = if allow_all_nonuniques {
                build_nonunique_exclusions_from_rules(
                    nonunique,
                    &def.excluded_nonunique_sets,
                    &def.excluded_nonunique_refs,
                    &def.excluded_nonunique_patterns,
                    exclude_non_deckables,
                )
            } else {
                let extra_excl = build_nonunique_exclusions_from_rules(
                    nonunique,
                    &def.excluded_nonunique_sets,
                    &def.excluded_nonunique_refs,
                    &def.excluded_nonunique_patterns,
                    exclude_non_deckables,
                );
                if !extra_excl.is_empty() {
                    nonunique_bmp -= &extra_excl;
                }
                RoaringBitmap::new()
            };
            Ok(BuiltFormatBitmaps {
                negated: false,
                unique,
                nonunique: nonunique_bmp,
                allow_all_nonuniques,
                nonunique_excluded,
                nonunique_rules: NonUniqueFormatRules {
                    excluded_sets: Vec::new(),
                    explicit_nonunique_refs,
                    allow_all_nonuniques,
                    exclude_non_deckables,
                    excluded_nonunique_sets: def.excluded_nonunique_sets.clone(),
                    excluded_nonunique_refs: def.excluded_nonunique_refs.clone(),
                    excluded_nonunique_patterns: def.excluded_nonunique_patterns.clone(),
                },
            })
        }
        FormatMode::Exclude => {
            if def.allow_all_nonuniques.is_some()
                || !def.excluded_nonunique_sets.is_empty()
                || !def.excluded_nonunique_refs.is_empty()
                || !def.excluded_nonunique_patterns.is_empty()
                || def.exclude_non_deckable_types.is_some()
            {
                return Err(anyhow!(
                    "allow_all_nonuniques and excluded_nonunique_* are only supported for include-mode formats"
                ));
            }
            let mut unique = RoaringBitmap::new();
            let mut nonunique_bmp = RoaringBitmap::new();
            let mut explicit_nonunique_refs = Vec::new();
            if !def.excluded_sets.is_empty() {
                for code in &def.excluded_sets {
                    let in_unique = index.set_bitmaps().by_set.contains_key(code);
                    let in_nonunique = nonunique.is_some_and(|nu| nu.set.contains_key(code));
                    if !in_unique && !in_nonunique {
                        return Err(anyhow!("unknown set code '{code}'"));
                    }
                    if let Some(nu) = nonunique {
                        if let Some(b) = nu.set.get(code) {
                            nonunique_bmp |= b;
                        }
                    }
                }
                unique |= index.set_bitmaps().union_requested(&def.excluded_sets);
            }
            if !def.excluded_refs.is_empty() {
                let (u_refs, nu_refs, nu_ref_strs) =
                    resolve_mixed_refs(index, nonunique, &def.excluded_refs)?;
                unique |= u_refs;
                nonunique_bmp |= nu_refs;
                explicit_nonunique_refs = nu_ref_strs;
            }
            Ok(BuiltFormatBitmaps {
                negated: true,
                unique,
                nonunique: nonunique_bmp,
                allow_all_nonuniques: false,
                nonunique_excluded: RoaringBitmap::new(),
                nonunique_rules: NonUniqueFormatRules {
                    excluded_sets: def.excluded_sets.clone(),
                    explicit_nonunique_refs,
                    ..NonUniqueFormatRules::default()
                },
            })
        }
    }
}

pub fn load_single_format(
    index: &UniquesIndex,
    nonunique: Option<&NonUniqueQueryIndex>,
    entry: &FormatsManifestEntry,
    file_path: &std::path::Path,
    deck_formats: Option<&DeckFormatsFile>,
) -> Result<BuiltFormatBitmaps> {
    let text = std::fs::read_to_string(file_path)
        .map_err(|e| anyhow!("read {}: {e}", file_path.display()))?;
    load_single_format_from_text(
        index,
        nonunique,
        entry,
        &text,
        &file_path.display().to_string(),
        deck_formats,
    )
}

/// Same as [`load_single_format`], but for a format already fetched into memory
/// (e.g. downloaded over HTTP). `label` is used in error messages in place of a file path.
pub fn load_single_format_from_text(
    index: &UniquesIndex,
    nonunique: Option<&NonUniqueQueryIndex>,
    entry: &FormatsManifestEntry,
    text: &str,
    label: &str,
    deck_formats: Option<&DeckFormatsFile>,
) -> Result<BuiltFormatBitmaps> {
    let mut def: FormatDefinition =
        serde_json::from_str(text).map_err(|e| anyhow!("parse {label}: {e}"))?;
    def.cross_check_manifest(entry).map_err(|e| anyhow!(e))?;
    def.mode().map_err(|e| anyhow!(e))?;
    apply_sibling_formats_defaults(&mut def, entry, deck_formats);
    build_format_bitmap(index, nonunique, &def)
}

#[cfg(test)]
mod tests {
    use index_core::catalog::{Catalog, FamilyEntry, FamilySet};

    use crate::index::loader::{SET_CORE, SET_COREKS};
    use crate::index::UniquesIndex;

    use super::*;

    fn test_index() -> UniquesIndex {
        let catalog = Catalog {
            set: "TEST".to_string(),
            faction_order: vec![],
            families: vec![
                FamilyEntry {
                    start_bit: 0,
                    faction: "AX".to_string(),
                    family_number: "01".to_string(),
                    family_id: "AX_01".to_string(),
                    source_set: Some(SET_CORE.to_string()),
                    max_unique_id: 5,
                    card_count: 5,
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
                },
                FamilyEntry {
                    start_bit: 5,
                    faction: "BR".to_string(),
                    family_number: "02".to_string(),
                    family_id: "BR_02".to_string(),
                    source_set: Some(SET_COREKS.to_string()),
                    max_unique_id: 3,
                    card_count: 3,
                    first_reference: "ALT_COREKS_B_BR_02_U_1".to_string(),
                    name: Default::default(),
                    artist: String::new(),
                    card_sub_types: vec![],
                    set: FamilySet {
                        reference: "COREKS".to_string(),
                        name: String::new(),
                        code: None,
                    },
                    card_family_id: None,
                    collector_family_number: None,
                },
            ],
            total_bit_span: 8,
        };
        let mut idx = UniquesIndex::minimal_for_test(catalog, 0);
        let span = idx.catalog.total_bit_span;
        idx.core_mut().present_cards = RoaringBitmap::from_iter(0..span);
        idx
    }

    #[test]
    fn include_refs_builds_bitmap() {
        let index = test_index();
        let def = FormatDefinition {
            id: "std".into(),
            version: 1,
            included_refs: vec!["ALT_CORE_B_AX_01_U_1".into()],
            ..Default::default()
        };
        let built = build_format_bitmap(&index, None, &def).unwrap();
        assert!(!built.negated);
        assert!(built.unique.contains(0));
        assert_eq!(built.unique.len(), 1);
        assert!(built.nonunique.is_empty());
    }

    #[test]
    fn exclude_set_unions_spans() {
        let index = test_index();
        let def = FormatDefinition {
            id: "no-core".into(),
            version: 1,
            excluded_sets: vec![SET_CORE.into()],
            ..Default::default()
        };
        let built = build_format_bitmap(&index, None, &def).unwrap();
        assert!(built.negated);
        assert_eq!(built.unique.len(), 5);
        assert!(built.nonunique.is_empty());
        assert!(!built.allow_all_nonuniques);
    }

    #[test]
    fn allow_all_nonuniques_overrides_include_heuristic_and_rejects_exclude() {
        let index = test_index();

        let default_unique_only = FormatDefinition {
            id: "frontier".into(),
            version: 1,
            included_refs: vec!["ALT_CORE_B_AX_01_U_1".into()],
            ..Default::default()
        };
        assert!(build_format_bitmap(&index, None, &default_unique_only)
            .unwrap()
            .allow_all_nonuniques);

        let strict_unique_only = FormatDefinition {
            id: "strict-uniques".into(),
            version: 1,
            included_refs: vec!["ALT_CORE_B_AX_01_U_1".into()],
            allow_all_nonuniques: Some(false),
            ..Default::default()
        };
        assert!(!build_format_bitmap(&index, None, &strict_unique_only)
            .unwrap()
            .allow_all_nonuniques);

        let exclude_with_flag = FormatDefinition {
            id: "bad-exclude".into(),
            version: 1,
            excluded_sets: vec![SET_CORE.into()],
            allow_all_nonuniques: Some(true),
            ..Default::default()
        };
        assert!(build_format_bitmap(&index, None, &exclude_with_flag).is_err());
    }

    #[test]
    fn nonunique_ref_matches_pattern_handles_exact_booster_family_and_rarity() {
        assert!(nonunique_ref_matches_pattern("ALT_CORE_B_AX_17_R1", "AX_17_R1"));
        assert!(nonunique_ref_matches_pattern("ALT_CORE_A_AX_17_R1", "AX_17_R1"));
        assert!(nonunique_ref_matches_pattern("ALT_COREKS_B_AX_17_R1", "AX_17_R"));
        assert!(!nonunique_ref_matches_pattern("ALT_CORE_B_AX_17_C", "AX_17_R1"));
        assert!(!nonunique_ref_matches_pattern("ALT_CORE_B_AX_17_R2", "AX_17_R1"));

        // Family-only pattern matches all rarities and prints (leading zeros & case normalized).
        assert!(nonunique_ref_matches_pattern("ALT_CORE_B_LY_29_C", "LY_29"));
        assert!(nonunique_ref_matches_pattern("ALT_CORE_B_LY_29_R1", "ly_029"));
        assert!(nonunique_ref_matches_pattern("ALT_CORE_B_LY_02_C", "LY_2"));
        assert!(nonunique_ref_matches_pattern("ALT_TCS3_P_LY_29_R2", "ALT_LY_29"));
        assert!(!nonunique_ref_matches_pattern("ALT_CORE_B_LY_28_C", "LY_29"));
        assert!(!nonunique_ref_matches_pattern("ALT_CORE_B_LY_29_C", "FAN_LY_29"));

        // Unprefixed official bans must never silently match `FAN_` prints; explicit `FAN_`
        // family, family+rarity, exact, and booster patterns match `FAN_` prints.
        assert!(!nonunique_ref_matches_pattern("FAN_RUA1_A_LY_102_C", "LY_102"));
        assert!(!nonunique_ref_matches_pattern("FAN_RUA1_A_LY_102_C", "LY_102_C"));
        assert!(nonunique_ref_matches_pattern("FAN_RUA1_A_LY_102_C", "FAN_LY_102"));
        assert!(nonunique_ref_matches_pattern("FAN_RUA1_A_LY_02_C", "fan_ly_2_c"));
        assert!(nonunique_ref_matches_pattern("FAN_RUA1_A_LY_102_C", "FAN_RUA1_B_LY_102_C"));
        assert!(nonunique_ref_matches_pattern("FAN_RUA1_A_LY_102_C", "FAN_RUA1_A_LY_102_C"));
        assert!(!nonunique_ref_matches_pattern("FAN_RUA1_A_LY_102_C", "ALT_RUA1_B_LY_102_C"));
        assert!(!nonunique_ref_matches_pattern("FAN_RUA1_A_LY_102_C", "FAN_LY_102_R1"));

        // Full reference matches exact or canonical booster print of an alt-art (normalizing leading zeros).
        assert!(nonunique_ref_matches_pattern(
            "ALT_CORE_A_AX_17_R1",
            "ALT_CORE_B_AX_17_R1"
        ));
        assert!(nonunique_ref_matches_pattern(
            "ALT_CORE_A_AX_01_R1",
            "alt_core_b_ax_1_r1"
        ));
        assert!(!nonunique_ref_matches_pattern(
            "ALT_ALIZE_B_AX_17_R1",
            "ALT_CORE_B_AX_17_R1"
        ));
    }
}
