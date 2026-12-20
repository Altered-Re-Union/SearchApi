mod collections;
pub mod config;
mod env;
mod formats;
pub mod http;
mod index;
pub mod runtime;

pub use collections::CollectionStore;
pub use config::{
    load_settings, load_settings_from_env, ArtistsSettings, CardsSettings, CollectionsSettings,
    FormatsSettings, FormatsSourceConfig, HttpIndexSettings, HttpSettings, IndexSettings,
    IndexSourceKind, NonUniqueOverlaySettings, ObjectStoreSettings, ReloadSettings, ServerSettings,
    Settings,
};
pub use env::load_env;
pub use formats::{load_format_index, spawn_formats_hot_reload, FormatIndex, FormatLoadStatus};
pub use http::api::cards::models::{
    CardAbilityElementV2, CardAbilityKind, CardAbilityV2, CardFaction, CardRarityV2, CardSetV2,
    CardSubTypeV2, CardTypeV2, CardV2, CardsSort, CompareOp, CostPredicate, CostRelation, SortDir,
    SortField,
};
pub use http::{
    api_router, app, cors_layer, internal_reload_router, AppState, QuerySnapshot, ServerState,
};
#[cfg(feature = "gcs")]
pub use index::{
    load_app_state_from_object_store, load_index_from_object_store, ObjectStoreIndexClient,
    RemoteIndexSource,
};
pub use index::{
    build_index_source, build_reload_source, load_app_state, load_app_state_from_http,
    load_bundle_from_http, load_index, load_index_from_http, load_initial_snapshot,
    load_snapshot_from_settings, reload_full_once, reload_nonunique_once, spawn_hot_reload,
    spawn_nonunique_hot_reload, AnyIndexSource, CardLookupError, CardResolveError,
    CardSearchFilter, CardSearchResult, DiskIndexSource, HttpIndexClient, HttpIndexSource,
    HttpNonUniqueSource, IndexVersionSidecar, KindFilter, NonUniqueOverlaySource, QueryError,
};
pub use runtime::SearchRuntime;
