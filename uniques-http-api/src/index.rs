pub mod loader;
mod query;
mod reload;
pub mod snapshot;
pub mod text_search;
pub mod unified_effects;
pub mod uniques_index;

#[cfg(feature = "gcs")]
pub use loader::{
    load_app_state_from_object_store, load_index_from_object_store, ObjectStoreIndexClient,
};
pub use loader::{
    load_app_state, load_app_state_from_http, load_bundle_from_http, load_index,
    load_index_from_http, HttpIndexClient, IndexVersionSidecar, NonUniqueQueryIndex,
};
#[cfg(feature = "gcs")]
pub use reload::RemoteIndexSource;
pub use reload::{
    build_index_source, build_reload_source, load_initial_snapshot, load_snapshot_from_settings,
    reload_full_once, reload_nonunique_once, spawn_hot_reload, spawn_nonunique_hot_reload,
    AnyIndexSource, DiskIndexSource, HttpIndexSource, HttpNonUniqueSource, NonUniqueOverlaySource,
};
pub(crate) use reload::{
    reload_full_locked, spawn_hot_reload_task, spawn_nonunique_hot_reload_task,
    LoadedNonUniqueOverlay,
};
pub use query::{KindFilter, QueryError};
pub use snapshot::{CardLookupError, CardSearchFilter, CardSearchResult, QuerySnapshot};
pub use unified_effects::UnifiedEffectIndex;
pub use uniques_index::{CardResolveError, UniquesIndex};
pub(crate) use query::filters;
pub(crate) use query::{
    build_bitmap, card_v2_from_index, cards_from_indices, combine_effect_bitmaps,
    enrich_unique_card_v2, evaluate_cost_predicate, families_from_bitmap, nonunique_card_v2,
    page_cards_v2_sorted, search_bitmaps, subtype_names_from_index, KeywordMode, SearchRequest,
    VariationKind,
};
