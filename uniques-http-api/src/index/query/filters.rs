use std::collections::HashSet;

use crate::formats::{FormatIndex, FormatResolveError};
use crate::index::text_search::SearchQuery;

use super::error::QueryError;

pub(crate) const MAX_TEXT_QUERY_CHARS: usize = 512;
pub(crate) const MAX_TEXT_QUERY_TERMS: usize = 32;

/// Validates length and parsed term count for free-text query parameters (`q`, `name`, `effectText`).
pub(crate) fn validate_text_query(field: &str, trimmed: &str) -> Result<(), QueryError> {
    let char_len = trimmed.chars().count();
    if char_len > MAX_TEXT_QUERY_CHARS {
        return Err(QueryError::invalid(format!(
            "parameter '{field}' exceeds maximum length of {MAX_TEXT_QUERY_CHARS} characters"
        )));
    }
    if let Some(parsed) = SearchQuery::parse(trimmed)
        && parsed.terms().len() > MAX_TEXT_QUERY_TERMS
    {
        return Err(QueryError::invalid(format!(
            "parameter '{field}' exceeds maximum of {MAX_TEXT_QUERY_TERMS} search terms"
        )));
    }
    Ok(())
}

/// Trims an optional text query parameter, discards empty strings, and enforces [`validate_text_query`].
pub(crate) fn normalize_opt_text_query(
    field: &str,
    raw: Option<&str>,
) -> Result<Option<String>, QueryError> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    validate_text_query(field, trimmed)?;
    Ok(Some(trimmed.to_string()))
}

/// Trims, drops empties, optionally ASCII-uppercases, and deduplicates in `O(n)` while preserving
/// first-seen order.
pub(crate) fn dedupe_trimmed(values: &[String], uppercase: bool) -> Vec<String> {
    let mut out = Vec::with_capacity(values.len());
    if uppercase {
        let mut seen = HashSet::with_capacity(values.len());
        for raw in values {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let val = trimmed.to_ascii_uppercase();
            if seen.insert(val.clone()) {
                out.push(val);
            }
        }
    } else {
        let mut seen = HashSet::with_capacity(values.len());
        for raw in values {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if seen.insert(trimmed) {
                out.push(trimmed.to_string());
            }
        }
    }
    out
}

/// Normalizes and validates faction codes (`AX`, `BR`, `LY`, `MU`, `OR`, `YZ`, `NE`) in `O(n)`.
pub(crate) fn normalize_factions<I, S>(values: I) -> Result<Vec<String>, QueryError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in values {
        let raw = raw.as_ref();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let upper = trimmed.to_ascii_uppercase();
        if !matches!(upper.as_str(), "AX" | "BR" | "LY" | "MU" | "OR" | "YZ" | "NE") {
            return Err(QueryError::invalid(format!("unknown faction '{raw}'")));
        }
        if seen.insert(upper.clone()) {
            out.push(upper);
        }
    }
    Ok(out)
}

/// Normalizes and validates rarity values (`C`/`COMMON`, `R`/`RARE`, `E`/`EXALTED`, `U`/`UNIQUE`) in `O(n)`.
pub(crate) fn normalize_rarities<I, S>(values: I) -> Result<Vec<String>, QueryError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in values {
        let raw = raw.as_ref();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let code = match trimmed.to_ascii_uppercase().as_str() {
            "C" | "COMMON" => "C",
            "R" | "RARE" => "R",
            "E" | "EXALTED" => "E",
            "U" | "UNIQUE" => "U",
            _ => return Err(QueryError::invalid(format!("unknown rarity '{raw}'"))),
        };
        if seen.insert(code) {
            out.push(code.to_string());
        }
    }
    Ok(out)
}

/// Normalizes card types into canonical uppercase codes in `O(n)`.
///
/// Legacy `PERMANENT` maps strictly to `LANDMARK_PERMANENT`; callers wanting Expedition Permanents
/// pass `EXPEDITION_PERMANENT` explicitly.
pub(crate) fn normalize_card_types<I, S>(values: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in values {
        let trimmed = raw.as_ref().trim();
        if trimmed.is_empty() {
            continue;
        }
        let upper = match trimmed.to_ascii_uppercase().as_str() {
            "PERMANENT" => "LANDMARK_PERMANENT".to_string(),
            other => other.to_string(),
        };
        if seen.insert(upper.clone()) {
            out.push(upper);
        }
    }
    out
}

/// Trims and validates an optional format ID against `format_index` and `formats_enabled`.
pub(crate) fn validate_format_filter(
    format_id: Option<&str>,
    formats_enabled: bool,
    format_index: &FormatIndex,
) -> Result<Option<String>, FormatResolveError> {
    let Some(id) = format_id.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    format_index.validate(id, formats_enabled)?;
    Ok(Some(id.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formats::{FormatLoadStatus, LoadedFormat};
    use roaring::RoaringBitmap;

    #[test]
    fn dedupe_trimmed_preserves_order_and_scales_linearly() {
        let mut input: Vec<String> = (0..5_000).map(|i| format!("  REF_{i} ")).collect();
        input.push("REF_42".to_string());
        input.push("   ".to_string());
        input.push("REF_0".to_string());

        let deduped = dedupe_trimmed(&input, false);
        assert_eq!(deduped.len(), 5_000);
        assert_eq!(deduped[0], "REF_0");
        assert_eq!(deduped[4999], "REF_4999");

        let upper = dedupe_trimmed(
            &[
                " ax ".to_string(),
                "AX".to_string(),
                "".to_string(),
                "br".to_string(),
            ],
            true,
        );
        assert_eq!(upper, vec!["AX".to_string(), "BR".to_string()]);
    }

    #[test]
    fn normalize_helpers_validate_and_dedupe_identically() {
        assert_eq!(
            normalize_factions([" ax ", "AX", "ne", ""]).unwrap(),
            vec!["AX".to_string(), "NE".to_string()]
        );
        assert!(normalize_factions(["ZZ"]).is_err());

        assert_eq!(
            normalize_rarities(["common", " C ", "rare", "U", "unique"]).unwrap(),
            vec!["C".to_string(), "R".to_string(), "U".to_string()]
        );
        assert!(normalize_rarities(["MYTHIC"]).is_err());

        assert_eq!(
            normalize_card_types(["permanent", "LANDMARK_PERMANENT", "EXPEDITION_PERMANENT"]),
            vec![
                "LANDMARK_PERMANENT".to_string(),
                "EXPEDITION_PERMANENT".to_string()
            ]
        );
    }

    #[test]
    fn text_query_and_format_validation_enforce_bounds_and_enabled_flag() {
        let too_long = "a".repeat(MAX_TEXT_QUERY_CHARS + 1);
        assert!(normalize_opt_text_query("name", Some(&too_long)).is_err());

        let too_many_terms = (0..=MAX_TEXT_QUERY_TERMS)
            .map(|i| format!("w{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        assert!(normalize_opt_text_query("q", Some(&too_many_terms)).is_err());
        assert_eq!(normalize_opt_text_query("q", Some("   ")).unwrap(), None);

        let mut formats = FormatIndex::empty();
        formats.by_id.insert(
            "frontier".to_string(),
            LoadedFormat {
                id: "frontier".to_string(),
                status: FormatLoadStatus::Ready {
                    negated: false,
                    bitmap: RoaringBitmap::new(),
                    nonunique_bitmap: RoaringBitmap::new(),
                    allow_all_nonuniques: true,
                    nonunique_excluded: RoaringBitmap::new(),
                },
            },
        );
        assert_eq!(
            validate_format_filter(Some(" frontier "), true, &formats),
            Ok(Some("frontier".to_string()))
        );
        assert_eq!(
            validate_format_filter(Some("frontier"), false, &formats),
            Err(FormatResolveError::Unknown("frontier".to_string()))
        );
    }
}
