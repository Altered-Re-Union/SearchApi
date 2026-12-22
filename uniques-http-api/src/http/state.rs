use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use crate::collections::CollectionStore;
use crate::config::{CollectionsSettings, FormatsSourceConfig, Settings};
use crate::formats::{
    load_format_index_from_source, FormatIndex, FormatsSource, FORMATS_HTTP_TIMEOUT_SECS,
};
use crate::index::loader::sidecar::BlockingHttpClient;
use crate::index::{
    AnyIndexSource, LoadedNonUniqueOverlay, NonUniqueOverlaySource, NonUniqueQueryIndex,
    UniquesIndex,
};

pub use crate::index::QuerySnapshot;

#[derive(Clone)]
pub struct ServerState {
    pub app: Arc<AppState>,
    pub settings: Arc<Settings>,
    pub nonunique_source: Option<NonUniqueOverlaySource>,
    pub reload_source: Option<AnyIndexSource>,
}

/// Axum shared state; holds the loaded index, format filters, and collections.
///
/// Supports both immediate initialization ([`AppState::new`]) and non-blocking background warmup
/// ([`AppState::new_warming`] followed by [`AppState::install_initial_snapshot`]).
pub struct AppState {
    query: RwLock<Option<Arc<QuerySnapshot>>>,
    base_built_at_secs: AtomicU64,
    nonunique_version: AtomicU64,
    full_reload_lock: tokio::sync::Mutex<()>,
    full_reload_waiting: AtomicBool,
    formats_http_client: BlockingHttpClient,
}

impl AppState {
    pub fn new(snapshot: QuerySnapshot) -> Self {
        let base_built_at_secs = snapshot.effective_built_at_secs();
        let initial_nu_version = snapshot
            .nonunique
            .as_ref()
            .map_or(0, |nu| nu.built_at_secs);
        Self {
            query: RwLock::new(Some(Arc::new(snapshot))),
            base_built_at_secs: AtomicU64::new(base_built_at_secs),
            nonunique_version: AtomicU64::new(initial_nu_version),
            full_reload_lock: tokio::sync::Mutex::new(()),
            full_reload_waiting: AtomicBool::new(false),
            formats_http_client: BlockingHttpClient::new(FORMATS_HTTP_TIMEOUT_SECS),
        }
    }

    /// Create an empty state in warming-up mode so an embedding server can bind HTTP immediately
    /// while loading the search index in a background task. `/api/v2/*` handlers return
    /// `503 Service Unavailable` (`Retry-After: 2`, `{"error":"index_warming_up"}`) until
    /// [`AppState::install_initial_snapshot`] is called.
    pub fn new_warming() -> Self {
        Self {
            query: RwLock::new(None),
            base_built_at_secs: AtomicU64::new(0),
            nonunique_version: AtomicU64::new(0),
            full_reload_lock: tokio::sync::Mutex::new(()),
            full_reload_waiting: AtomicBool::new(false),
            formats_http_client: BlockingHttpClient::new(FORMATS_HTTP_TIMEOUT_SECS),
        }
    }

    pub(crate) fn formats_source_for(&self, cfg: &FormatsSourceConfig) -> FormatsSource {
        FormatsSource::from_config_with_client(cfg, &self.formats_http_client)
    }

    /// Populate a warming [`AppState`] with its initial [`QuerySnapshot`].
    ///
    /// Returns `true` if installed, or `false` if a snapshot was already present (leaving the
    /// active snapshot untouched).
    pub fn install_initial_snapshot(&self, snapshot: QuerySnapshot) -> bool {
        let mut guard = self.query.write().expect("query lock poisoned");
        if guard.is_some() {
            return false;
        }
        let base_built_at_secs = snapshot.effective_built_at_secs();
        let initial_nu_version = snapshot
            .nonunique
            .as_ref()
            .map_or(0, |nu| nu.built_at_secs);
        *guard = Some(Arc::new(snapshot));
        self.base_built_at_secs
            .store(base_built_at_secs, Ordering::Release);
        self.nonunique_version
            .store(initial_nu_version, Ordering::Release);
        true
    }

    /// Returns `true` once a [`QuerySnapshot`] is installed and ready to serve queries.
    pub fn is_ready(&self) -> bool {
        self.query.read().expect("query lock poisoned").is_some()
    }

    /// Build state with an index and empty format catalog (tests / formats disabled).
    pub(crate) fn new_with_index(index: UniquesIndex) -> Self {
        Self::new_with_index_and_settings(index, &CollectionsSettings::default())
    }

    pub(crate) fn new_with_index_and_settings(
        index: UniquesIndex,
        collections_settings: &CollectionsSettings,
    ) -> Self {
        Self::new(QuerySnapshot::from_parts(
            Arc::new(index),
            None,
            Arc::new(BTreeMap::new()),
            Arc::new(FormatIndex::empty()),
            false,
            CollectionStore::new(collections_settings),
        ))
    }

    pub fn snapshot(&self) -> Option<Arc<QuerySnapshot>> {
        self.query
            .read()
            .expect("query lock poisoned")
            .clone()
    }

    pub fn index(&self) -> Option<Arc<UniquesIndex>> {
        self.snapshot().map(|s| Arc::clone(&s.index))
    }

    pub fn formats(&self) -> Option<Arc<FormatIndex>> {
        self.snapshot().map(|s| Arc::clone(&s.formats))
    }

    pub fn current_built_at_secs(&self) -> u64 {
        self.base_built_at_secs.load(Ordering::Acquire)
    }

    pub fn current_nonunique_version(&self) -> u64 {
        self.nonunique_version.load(Ordering::Acquire)
    }

    pub(crate) async fn lock_full_reload(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.full_reload_lock.lock().await
    }

    pub(crate) fn try_claim_full_reload_waiter(&self) -> bool {
        self.full_reload_waiting
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(crate) fn clear_full_reload_waiter(&self) {
        self.full_reload_waiting.store(false, Ordering::Release);
    }

    /// Atomically swap the non-unique index plus lightweight metadata overlays (families, artist
    /// credits, effect texts, set names, and Unique status flags) into the active snapshot when
    /// `version` is strictly newer than the last applied overlay. Clones only the lightweight
    /// fields of [`UniquesIndex`] while sharing `Arc<UniquesCore>` (zero copy of `cards.bin` or
    /// heavy Roaring bitmaps), performing all work on a blocking thread outside the write lock.
    pub(crate) async fn commit_nonunique_if_newer(
        &self,
        overlay: LoadedNonUniqueOverlay,
        settings: &Settings,
    ) -> anyhow::Result<Option<(u64, u64)>> {
        let LoadedNonUniqueOverlay {
            version,
            mut nonunique,
            families,
            artist_credits,
            overlays,
        } = overlay;
        if version <= self.nonunique_version.load(Ordering::Acquire) {
            return Ok(None);
        }

        let Some(current) = self.snapshot() else {
            return Ok(None);
        };
        let expected_core = Arc::clone(&current.index.core);
        let formats_enabled = current.formats_enabled;
        let collections = current.collections.clone();
        let new_families = if !families.is_empty() {
            Arc::new(families)
        } else {
            Arc::clone(&current.families)
        };
        let artists_settings = settings.artists.clone();
        let formats_source = settings
            .formats
            .as_ref()
            .filter(|f| f.is_enabled())
            .map(|f| self.formats_source_for(&f.source));
        let current_index = Arc::clone(&current.index);
        let current_formats = Arc::clone(&current.formats);
        let families_for_build = Arc::clone(&new_families);

        let next = tokio::task::spawn_blocking(move || {
            nonunique.bind_families(&families_for_build);

            let credits = match artist_credits {
                Some(file) => Arc::new(crate::index::loader::resolve_artist_credits(
                    Some(&file),
                    &artists_settings,
                )?),
                None => Arc::clone(&current_index.artist_credits),
            };
            nonunique.artist_credits = Arc::clone(&credits);

            // Zero-copy clone: `core: Arc<UniquesCore>` is only refcount-bumped.
            let mut patched_index = (*current_index).clone();
            let meta_overlay = crate::index::uniques_index::UniquesMetadataOverlay::from_loaded(
                Some(&nonunique),
                families_for_build.as_ref(),
                &overlays,
                Some(credits),
            );
            if !meta_overlay.is_empty() {
                patched_index.apply_metadata_overlay(meta_overlay)?;
            }

            let new_formats = match formats_source.as_ref() {
                Some(source) => Arc::new(load_format_index_from_source(
                    &patched_index,
                    Some(&nonunique),
                    source,
                )),
                None => current_formats,
            };
            anyhow::Ok(Arc::new(QuerySnapshot::from_parts(
                Arc::new(patched_index),
                Some(Arc::new(nonunique)),
                new_families,
                new_formats,
                formats_enabled,
                collections,
            )))
        })
        .await??;

        let mut guard = self.query.write().expect("query lock poisoned");
        let Some(active) = guard.as_ref() else {
            return Ok(None);
        };
        let old_version = self.nonunique_version.load(Ordering::Acquire);
        if version <= old_version || !Arc::ptr_eq(&active.index.core, &expected_core) {
            return Ok(None);
        }

        *guard = Some(next);
        self.nonunique_version.store(version, Ordering::Release);
        Ok(Some((old_version, version)))
    }

    /// Atomically commit an assembled snapshot under the write lock iff an initial snapshot has
    /// already been installed (`is_ready()`) and its base archive version (`base_secs`) is strictly
    /// newer than the currently active base archive version. Keeps [`Self::install_initial_snapshot`]
    /// as the sole initial publisher and keeps `base_built_at_secs` independent from live
    /// non-unique overlay bumps so newer live edits cannot starve a full index reload.
    ///
    /// Returns `Some((old_base_secs, new_base_secs, needs_overlay_catchup))`, where
    /// `needs_overlay_catchup` is `true` when a concurrent live non-unique overlay newer than
    /// `applied_nu_version` committed while the full bundle was being loaded.
    pub(crate) fn commit_assembled_with_versions(
        &self,
        snapshot: QuerySnapshot,
        base_secs: u64,
        applied_nu_version: u64,
    ) -> Option<(u64, u64, bool)> {
        let mut guard = self.query.write().expect("query lock poisoned");
        if guard.is_none() {
            return None;
        }
        let old_base_secs = self.base_built_at_secs.load(Ordering::Acquire);
        if base_secs > old_base_secs {
            let prev_nu = self.nonunique_version.load(Ordering::Acquire);
            *guard = Some(Arc::new(snapshot));
            self.base_built_at_secs.store(base_secs, Ordering::Release);
            self.nonunique_version
                .store(applied_nu_version, Ordering::Release);
            Some((old_base_secs, base_secs, prev_nu > applied_nu_version))
        } else {
            None
        }
    }

    /// Atomically commit an assembled snapshot under the write lock iff its effective
    /// `built_at_secs` (`max(unique, nonunique)`) is strictly newer than the currently active
    /// base snapshot.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn commit_assembled_if_newer(&self, snapshot: QuerySnapshot) -> Option<(u64, u64)> {
        let base_secs = snapshot.effective_built_at_secs();
        let applied_nu_version = snapshot
            .nonunique
            .as_ref()
            .map_or(0, |nu| nu.built_at_secs);
        self.commit_assembled_with_versions(snapshot, base_secs, applied_nu_version)
            .map(|(old_secs, new_secs, _)| (old_secs, new_secs))
    }

    /// Atomically swap `formats` under the write lock iff the active `index` and `nonunique`
    /// `Arc` identities still match the snapshot the formats were built against, preventing a
    /// formats hot-reload from clobbering a concurrent unique or non-unique index hot-reload
    /// (even within the same second).
    pub(crate) fn swap_formats_if_same_index(
        &self,
        expected_index: &Arc<UniquesIndex>,
        expected_nonunique: Option<&Arc<NonUniqueQueryIndex>>,
        new_formats: Arc<FormatIndex>,
    ) -> bool {
        let mut guard = self.query.write().expect("query lock poisoned");
        let Some(active) = guard.as_ref() else {
            return false;
        };
        let same_unique = Arc::ptr_eq(&active.index, expected_index);
        let same_nonunique = match (active.nonunique.as_ref(), expected_nonunique) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !same_unique || !same_nonunique {
            return false;
        }
        let mut next = (**active).clone();
        next.formats = new_formats;
        *guard = Some(Arc::new(next));
        true
    }
}

impl ServerState {
    /// Wrap loaded app state with minimal settings for integration tests (formats disabled).
    pub fn for_test(app: AppState) -> Self {
        use crate::config::{
            ArtistsSettings, CardsSettings, CollectionsSettings, HttpIndexSettings, HttpSettings,
            IndexSettings, IndexSourceKind, NonUniqueOverlaySettings, ObjectStoreSettings,
            ReloadSettings, ServerSettings, Settings,
        };

        Self {
            app: Arc::new(app),
            settings: Arc::new(Settings {
                server: ServerSettings { port: 8080 },
                http: HttpSettings::default(),
                index: IndexSettings {
                    source: IndexSourceKind::Disk,
                    path: None,
                    reload: ReloadSettings {
                        enabled: false,
                        interval_secs: None,
                        api_key: None,
                    },
                    object_store: ObjectStoreSettings::default(),
                    http: HttpIndexSettings::default(),
                    nonunique: NonUniqueOverlaySettings::default(),
                },
                formats: None,
                collections: CollectionsSettings {
                    max_memory_bytes: 1024 * 1024,
                    ..CollectionsSettings::default()
                },
                cards: CardsSettings::default(),
                artists: ArtistsSettings::default(),
            }),
            nonunique_source: None,
            reload_source: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use index_core::catalog::Catalog;
    use roaring::RoaringBitmap;

    use crate::collections::CollectionStore;
    use crate::config::CollectionsSettings;
    use crate::formats::FormatIndex;
    use crate::index::UniquesIndex;

    use super::{AppState, QuerySnapshot};

    fn test_collections_settings() -> CollectionsSettings {
        CollectionsSettings {
            max_memory_bytes: 1024 * 1024,
            ..CollectionsSettings::default()
        }
    }

    fn minimal_index(built_at_secs: u64) -> UniquesIndex {
        UniquesIndex::minimal_for_test(
            Catalog {
                set: "TEST".to_string(),
                faction_order: vec![],
                families: vec![],
                total_bit_span: 0,
            },
            built_at_secs,
        )
    }

    fn snapshot_with_index(built_at_secs: u64) -> QuerySnapshot {
        QuerySnapshot::from_parts(
            Arc::new(minimal_index(built_at_secs)),
            None,
            Arc::new(BTreeMap::new()),
            Arc::new(FormatIndex::empty()),
            false,
            CollectionStore::new(&test_collections_settings()),
        )
    }

    #[test]
    fn commit_assembled_if_newer_replaces_when_strictly_newer() {
        let state = AppState::new(snapshot_with_index(10));
        let swapped = state.commit_assembled_if_newer(snapshot_with_index(20));
        assert_eq!(swapped, Some((10, 20)));
        assert_eq!(state.current_built_at_secs(), 20);
    }

    #[test]
    fn commit_assembled_if_newer_skips_when_equal_or_older() {
        let state = AppState::new(snapshot_with_index(20));
        assert_eq!(state.commit_assembled_if_newer(snapshot_with_index(20)), None);
        assert_eq!(state.commit_assembled_if_newer(snapshot_with_index(10)), None);
        assert_eq!(state.current_built_at_secs(), 20);
    }

    #[test]
    fn commit_assembled_if_newer_discards_collections() {
        use crate::collections::CollectionBitmaps;

        let state = AppState::new(snapshot_with_index(10));
        state.snapshot().unwrap().collections.insert(
            "deck",
            Arc::new(CollectionBitmaps {
                unique: RoaringBitmap::from_iter([1]),
                nonunique: RoaringBitmap::new(),
            }),
        );
        assert!(state.snapshot().unwrap().collections.contains("deck"));

        state
            .commit_assembled_if_newer(snapshot_with_index(20))
            .expect("swapped");

        assert!(!state.snapshot().unwrap().collections.contains("deck"));
    }

    #[test]
    fn swap_formats_if_same_index_rejects_stale_formats_reload() {
        let state = AppState::new(snapshot_with_index(10));
        let snap10 = state.snapshot().unwrap();

        // Concurrent index hot-reload advances built_at_secs from 10 to 20.
        state
            .commit_assembled_if_newer(snapshot_with_index(20))
            .expect("swapped to 20");
        let snap20 = state.snapshot().unwrap();

        let mut stale_formats = FormatIndex::empty();
        stale_formats
            .manifest_versions
            .insert("frontier".to_string(), 99);
        assert!(
            !state.swap_formats_if_same_index(
                &snap10.index,
                snap10.nonunique.as_ref(),
                Arc::new(stale_formats),
            ),
            "formats built against index v10 must not clobber index v20"
        );
        assert_eq!(state.current_built_at_secs(), 20);
        assert!(state.formats().unwrap().manifest_versions.is_empty());

        // Even a distinct Arc with the exact same built_at_secs (20) must be rejected.
        let other_v20 = Arc::new(minimal_index(20));
        assert!(
            !state.swap_formats_if_same_index(&other_v20, None, Arc::new(FormatIndex::empty())),
            "formats built against a distinct Arc with identical built_at_secs must be rejected"
        );

        let mut fresh_formats = FormatIndex::empty();
        fresh_formats
            .manifest_versions
            .insert("frontier".to_string(), 100);
        assert!(state.swap_formats_if_same_index(
            &snap20.index,
            snap20.nonunique.as_ref(),
            Arc::new(fresh_formats),
        ));
        assert_eq!(
            state.formats().unwrap().manifest_versions.get("frontier"),
            Some(&100)
        );
    }

    #[test]
    fn warming_state_transitions_to_ready_once_via_install_initial_snapshot() {
        let state = AppState::new_warming();
        assert!(!state.is_ready());
        assert!(state.snapshot().is_none());
        assert!(state.index().is_none());
        assert!(state.formats().is_none());
        assert_eq!(state.current_built_at_secs(), 0);

        assert!(state.install_initial_snapshot(snapshot_with_index(42)));
        assert!(state.is_ready());
        assert!(state.snapshot().is_some());
        assert_eq!(state.current_built_at_secs(), 42);

        // Second call does not overwrite the installed snapshot.
        assert!(!state.install_initial_snapshot(snapshot_with_index(99)));
        assert_eq!(state.current_built_at_secs(), 42);

        // Hot-reload still works normally after warmup completes.
        assert_eq!(
            state.commit_assembled_if_newer(snapshot_with_index(100)),
            Some((42, 100))
        );
        assert_eq!(state.current_built_at_secs(), 100);
    }

    #[test]
    fn app_state_initializes_nonunique_version_from_embedded_nonunique() {
        use crate::index::NonUniqueQueryIndex;
        use index_core::nonunique::{NonUniqueCatalog, NonUniqueManifest};

        let mut nu = NonUniqueQueryIndex::minimal_for_test(NonUniqueCatalog {
            set: "TEST".to_string(),
            references: vec![],
        });
        nu.built_at_secs = NonUniqueManifest {
            version: 1,
            set: "TEST".to_string(),
            built_at_secs: 55,
            card_count: 0,
            source_sets: Some(vec![]),
        }
        .built_at_secs;

        let snapshot = QuerySnapshot::from_parts(
            Arc::new(minimal_index(10)),
            Some(Arc::new(nu)),
            Arc::new(BTreeMap::new()),
            Arc::new(FormatIndex::empty()),
            false,
            CollectionStore::new(&test_collections_settings()),
        );
        let state = AppState::new(snapshot);
        assert_eq!(state.current_built_at_secs(), 55);
        assert_eq!(state.current_nonunique_version(), 55);
    }

    #[test]
    fn commit_assembled_not_blocked_by_newer_nonunique_overlay_and_signals_catchup() {
        use crate::index::NonUniqueQueryIndex;
        use index_core::nonunique::NonUniqueCatalog;
        use std::sync::atomic::Ordering;

        let state = AppState::new(snapshot_with_index(1000));
        // Simulate a live non-unique overlay at version 1103 having committed before a full build at 1100.
        state.nonunique_version.store(1103, Ordering::Release);
        assert_eq!(state.current_built_at_secs(), 1000);

        let mut nu_1100 = NonUniqueQueryIndex::minimal_for_test(NonUniqueCatalog {
            set: "TEST".to_string(),
            references: vec![],
        });
        nu_1100.built_at_secs = 1100;
        let full_1100 = QuerySnapshot::from_parts(
            Arc::new(minimal_index(1100)),
            Some(Arc::new(nu_1100)),
            Arc::new(BTreeMap::new()),
            Arc::new(FormatIndex::empty()),
            false,
            CollectionStore::new(&test_collections_settings()),
        );

        let res = state.commit_assembled_with_versions(full_1100, 1100, 1100);
        assert_eq!(res, Some((1000, 1100, true)));
        assert_eq!(state.current_built_at_secs(), 1100);
        assert_eq!(state.current_nonunique_version(), 1100);
    }

    #[test]
    fn commit_assembled_with_versions_rejects_uninitialized_warming_state() {
        let state = AppState::new_warming();
        assert!(!state.is_ready());
        assert_eq!(
            state.commit_assembled_with_versions(snapshot_with_index(100), 100, 0),
            None
        );
        assert!(!state.is_ready());
        assert!(state.snapshot().is_none());
        assert_eq!(state.current_built_at_secs(), 0);

        // Only install_initial_snapshot may publish the initial snapshot.
        assert!(state.install_initial_snapshot(snapshot_with_index(100)));
        assert!(state.is_ready());
        assert_eq!(
            state.commit_assembled_with_versions(snapshot_with_index(200), 200, 0),
            Some((100, 200, false))
        );
    }
}
