mod disk;
mod http;
mod overlay;
mod remote;
mod source;
mod tick;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::config::Settings;
use crate::index::AppState;
use tokio::sync::{watch, Notify};

pub use disk::DiskIndexSource;
pub use http::HttpIndexSource;
pub use overlay::OverlaySource;
pub use remote::RemoteIndexSource;
pub use source::{IndexSource, IndexVersionToken};

/// Coordinates serialized hot-reload passes triggered by background polling or
/// `POST /internal/reload`, allowing `?wait=true` callers to wait until a pass that started
/// *after* their request arrived has completed.
pub struct ReloadCoordinator {
    requested: AtomicU64,
    notify: Notify,
    completed_tx: watch::Sender<u64>,
}

impl Default for ReloadCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl ReloadCoordinator {
    pub fn new() -> Self {
        let (completed_tx, _) = watch::channel(0);
        Self {
            requested: AtomicU64::new(0),
            notify: Notify::new(),
            completed_tx,
        }
    }

    /// Request a reload pass and return the generation number that will be marked complete once
    /// a reload pass starting after this call finishes.
    pub fn trigger(&self) -> u64 {
        let target = self.requested.fetch_add(1, Ordering::AcqRel) + 1;
        self.notify.notify_one();
        target
    }

    /// Wait until either a new trigger arrives (`requested > completed`) or `interval` elapses,
    /// returning the `requested` generation snapshot captured *before* running the reload pass.
    pub(crate) async fn wait_for_next_pass(&self, completed: u64, interval: Option<Duration>) -> u64 {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let current_requested = self.requested.load(Ordering::Acquire);
            if current_requested > completed {
                return current_requested;
            }
            match interval {
                Some(duration) => {
                    let _ = tokio::time::timeout(duration, notified).await;
                    return self.requested.load(Ordering::Acquire);
                }
                None => {
                    notified.await;
                    let after = self.requested.load(Ordering::Acquire);
                    if after > completed {
                        return after;
                    }
                }
            }
        }
    }

    /// Mark all triggers up to `generation` as completed.
    pub(crate) fn mark_completed(&self, generation: u64) {
        self.completed_tx.send_if_modified(|cur| {
            if generation > *cur {
                *cur = generation;
                true
            } else {
                false
            }
        });
    }

    /// Wait up to `timeout` for a pass covering `target` to finish.
    pub async fn wait_completed(
        &self,
        target: u64,
        timeout: Duration,
    ) -> Result<(), tokio::time::error::Elapsed> {
        let mut rx = self.completed_tx.subscribe();
        tokio::time::timeout(timeout, async move {
            let _ = rx.wait_for(|&done| done >= target).await;
        })
        .await
    }
}

#[derive(Clone)]
pub enum AnyIndexSource {
    Disk(DiskIndexSource),
    Http(HttpIndexSource),
    Remote(RemoteIndexSource),
}

impl IndexSource for AnyIndexSource {
    fn read_version(&self) -> anyhow::Result<IndexVersionToken> {
        match self {
            Self::Disk(source) => source.read_version(),
            Self::Http(source) => source.read_version(),
            Self::Remote(source) => source.read_version(),
        }
    }

    fn load_bundle(
        &self,
        version: &IndexVersionToken,
    ) -> anyhow::Result<crate::index::loader::LoadedIndexBundle> {
        match self {
            Self::Disk(source) => source.load_bundle(version),
            Self::Http(source) => source.load_bundle(version),
            Self::Remote(source) => source.load_bundle(version),
        }
    }
}

/// Apply the overlay published since the index in service, if any.
pub async fn refresh_overlay(
    state: &AppState,
    settings: &Arc<Settings>,
    source: &OverlaySource,
) -> anyhow::Result<()> {
    tick::reload_overlay(state, settings, source).await
}

/// Check the published versions at each `index.reload.interval_secs`, when polling is enabled, and
/// each time `coordinator` is triggered. This task is the only one to replace the index, so
/// versions are applied one at a time.
pub fn spawn_hot_reload(
    state: Arc<AppState>,
    settings: Arc<Settings>,
    source: impl IndexSource + 'static,
    overlay: Option<OverlaySource>,
    coordinator: Arc<ReloadCoordinator>,
) {
    let reload = &settings.index.reload;
    let interval = reload
        .interval_secs
        .filter(|_| reload.enabled)
        .map(Duration::from_secs);
    tokio::spawn(async move {
        let mut completed = 0u64;
        loop {
            let generation = coordinator.wait_for_next_pass(completed, interval).await;
            // The overlay first: it is the one that changes often, and it loads fast.
            if let Some(overlay) = &overlay {
                if let Err(e) = tick::reload_overlay(&state, &settings, overlay).await {
                    tracing::error!("overlay hot-reload failed: {e:#}");
                }
            }
            if let Err(e) = tick::reload_index(&state, &settings, &source, overlay.as_ref()).await {
                tracing::error!("index hot-reload failed: {e:#}");
            }
            if generation > completed {
                completed = generation;
                coordinator.mark_completed(completed);
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use axum::body::Body;
    use axum::http::Request;
    use index_core::card::LocaleText;
    use index_core::catalog::{Catalog, FamilyEntry, FamilySet};
    use index_core::idgd_catalog::IdGdCatalogEntry;
    use roaring::RoaringBitmap;
    use serde_json::json;
    use tower::ServiceExt;

    use super::*;
    use crate::collections::CollectionBitmaps;
    use crate::config::{FormatsSettings, FormatsSourceConfig};
    use crate::http::ServerState;
    use crate::index::loader::http_archive::test_server::{pack, TestServer};
    use crate::index::UniquesIndex;

    fn text(text: &str) -> BTreeMap<String, LocaleText> {
        let locale = "en_US".to_string();
        BTreeMap::from([(locale.clone(), LocaleText { locale, text: text.into() })])
    }

    /// Uniques 1 and 2 of AX_01 (family 42); 3 is a gap.
    fn unique_index(built_at_secs: u64) -> UniquesIndex {
        let catalog = Catalog {
            set: "ALL_SETS".into(),
            faction_order: vec!["AX".into()],
            families: vec![FamilyEntry {
                start_bit: 0,
                faction: "AX".into(),
                family_number: "01".into(),
                family_id: "AX_01".into(),
                source_set: Some("CORE".into()),
                max_unique_id: 3,
                card_count: 2,
                first_reference: "ALT_CORE_B_AX_01_U_1".into(),
                name: BTreeMap::from([("en_US".into(), "Old name".into())]),
                artist: "Old artist".into(),
                card_sub_types: vec![],
                set: FamilySet {
                    reference: "CORE".into(),
                    name: "Old set".into(),
                    code: None,
                },
                card_family_id: Some(42),
                collector_family_number: None,
            }],
            total_bit_span: 3,
        };
        let mut index = UniquesIndex::minimal_for_test(catalog, built_at_secs);
        index.idgd_catalog.entries = vec![IdGdCatalogEntry {
            id_gd: 10,
            card_count: 1,
            bitmap_bytes: 1,
            bitmap_file: "10.roar".into(),
            element_type: "OUTPUT".into(),
            translations: text("Old text."),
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
        index.core_mut().id_gd_whole = BTreeMap::from([(10, RoaringBitmap::from_iter([0]))]);
        index.core_mut().present_cards = RoaringBitmap::from_iter([0, 1]);
        index
    }

    fn publish_overlay(server: &TestServer, version: u64, references: &[&str]) {
        let entries = [
            (
                "nonunique/manifest.json",
                json!({"version": 1, "set": "X", "built_at_secs": version, "card_count": 0, "source_sets": []}),
            ),
            ("nonunique/catalog.json", json!({"set": "X", "references": references})),
            (
                "nonunique/subtypes.json",
                json!({"ROBOT": {"en_US": "Robot", "fr_FR": "Robot"}}),
            ),
            (
                "families.json",
                json!({"families": [{"id": 42, "name": {"en_US": "New name"}, "card_type": "CHARACTER", "subtypes": ["ROBOT"]}]}),
            ),
            (
                "idgd_texts.json",
                json!({"entries": [{"id_gd": 10, "element_type": "OUTPUT", "translations": text("New text.")}]}),
            ),
            ("sets.json", json!({"sets": {"CORE": "New set"}})),
            (
                "unique_overlay.json",
                json!({
                    "banned_entries": ["AX_01_U", "AX_01_C"],
                    "suspended_entries": ["ALT_CORE_B_AX_01_U_2", "ALT_CORE_B_AX_99_U_1"],
                    "errated_refs": ["ALT_CORE_B_AX_01_U_1"],
                    "family_artists": {"42": "New artist"},
                }),
            ),
        ]
        .map(|(name, body)| (name, body.to_string().into_bytes()));
        let cards = vec![0; references.len() * index_core::nonunique::RECORD_SIZE];
        let mut files: Vec<(&str, &[u8])> =
            entries.iter().map(|(name, body)| (*name, &body[..])).collect();
        files.push(("nonunique/cards.bin", &cards));

        server.put("/search/nonunique.tar.zst", pack(&files));
        server.put(
            "/search/nonunique_version.json",
            json!({"version": version, "archive_object": "nonunique.tar.zst"}).to_string(),
        );
    }

    /// A server with the index of version 10, whose overlay is published on `published`.
    fn server_state(published: &TestServer) -> (ServerState, OverlaySource) {
        let mut server = ServerState::for_test(AppState::new_with_index(unique_index(10)));
        let mut settings = (*server.settings).clone();
        settings.index.overlay.url = format!("{}/search/nonunique.tar.zst", published.base_url);
        settings.index.reload.api_key = "secret".into();
        server.settings = Arc::new(settings);
        let overlay = OverlaySource::from_settings(&server.settings).expect("overlay configured");
        (server, overlay)
    }

    #[derive(Clone)]
    struct NewIndex(u64);

    impl IndexSource for NewIndex {
        fn read_version(&self) -> anyhow::Result<IndexVersionToken> {
            Ok(IndexVersionToken::Local(self.0))
        }

        fn load_bundle(
            &self,
            _version: &IndexVersionToken,
        ) -> anyhow::Result<crate::index::loader::LoadedIndexBundle> {
            Ok(crate::index::loader::LoadedIndexBundle {
                index: unique_index(self.0),
                nonunique: None,
                families: BTreeMap::new(),
                artist_credits: None,
                published_base_version: None,
            })
        }
    }

    #[tokio::test]
    async fn overlay_updates_the_metadata_and_shares_the_card_records() {
        let published = TestServer::start();
        let (server, overlay) = server_state(&published);
        let before = server.app.snapshot();
        refresh_overlay(&server.app, &server.settings, &overlay).await.unwrap();
        assert!(Arc::ptr_eq(&before, &server.app.snapshot()), "nothing published");

        publish_overlay(&published, 20, &["ALT_CORE_B_AX_01_C"]);
        refresh_overlay(&server.app, &server.settings, &overlay).await.unwrap();

        let after = server.app.snapshot();
        assert_eq!((after.base_version, after.overlay_version), (10, 20));
        assert!(Arc::ptr_eq(&before.index.core, &after.index.core));
        assert_eq!(after.nonunique.as_ref().unwrap().total(), 1);
        let family = &after.index.catalog.families[0];
        assert_eq!(family.name["en_US"], "New name");
        assert_eq!(family.artist, "New artist");
        assert_eq!(family.set.name, "New set");
        assert_eq!(family.card_sub_types[0].name["fr_FR"], "Robot");
        assert_eq!(after.index.subtype_bitmaps["ROBOT"].len(), 3);
        assert_eq!(after.index.bitmap_for_effect_text("new text").len(), 1);
        assert!(after.index.bitmap_for_effect_text("old text").is_empty());
        assert_eq!(after.index.banned, RoaringBitmap::from_iter([0, 1]));
        assert_eq!(after.index.suspended, RoaringBitmap::from_iter([1]));
        assert_eq!(after.index.errated, RoaringBitmap::from_iter([0]));
    }

    #[tokio::test]
    async fn collections_survive_an_overlay_that_does_not_move_the_prints() {
        let published = TestServer::start();
        let (server, overlay) = server_state(&published);
        let refresh = || refresh_overlay(&server.app, &server.settings, &overlay);
        publish_overlay(&published, 20, &["ALT_CORE_B_AX_01_C"]);
        refresh().await.unwrap();
        server
            .app
            .snapshot()
            .collections
            .insert("deck", Arc::new(CollectionBitmaps::default()));

        publish_overlay(&published, 21, &["ALT_CORE_B_AX_01_C"]);
        refresh().await.unwrap();
        assert!(server.app.snapshot().collections.contains("deck"));

        publish_overlay(&published, 22, &["ALT_ALIZE_B_AX_01_C", "ALT_CORE_B_AX_01_C"]);
        refresh().await.unwrap();
        assert!(!server.app.snapshot().collections.contains("deck"));
    }

    #[tokio::test]
    async fn unreadable_formats_keep_their_content_across_an_overlay() {
        let published = TestServer::start();
        let (mut server, overlay) = server_state(&published);
        published.put(
            "/formats/manifest.json",
            r#"[{"id":"std","path":"std.json","version":1}]"#,
        );
        published.put(
            "/formats/std.json",
            r#"{"id":"std","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1","ALT_CORE_B_AX_01_C"]}"#,
        );
        let mut settings = (*server.settings).clone();
        settings.formats = Some(FormatsSettings {
            source: FormatsSourceConfig::Http {
                manifest_url: format!("{}/formats/manifest.json", published.base_url),
            },
            reload_interval_secs: 0,
        });
        server.settings = Arc::new(settings);
        let refresh = || refresh_overlay(&server.app, &server.settings, &overlay);
        publish_overlay(&published, 20, &["ALT_CORE_B_AX_01_C"]);
        refresh().await.unwrap();
        assert_eq!(server.app.formats().manifest_versions["std"], 1);

        published.put("/formats/manifest.json", "{ truncated");
        publish_overlay(&published, 21, &["ALT_ALIZE_B_AX_01_C", "ALT_CORE_B_AX_01_C"]);
        refresh().await.unwrap();
        let snapshot = server.app.snapshot();
        assert_eq!(snapshot.overlay_version, 21);
        assert_eq!(snapshot.formats.validate("std", true), Ok(()));
        let mut prints = RoaringBitmap::from_iter([0, 1]);
        snapshot.formats.apply_to_nonunique("std", &mut prints);
        assert_eq!(prints, RoaringBitmap::from_iter([1]), "the print moved from 0 to 1");
        assert!(snapshot.formats.manifest_versions.is_empty(), "due for a reload");
    }

    #[tokio::test]
    async fn full_reload_brings_the_overlay_published_since() {
        let published = TestServer::start();
        let (server, overlay) = server_state(&published);
        publish_overlay(&published, 30, &["ALT_CORE_B_AX_01_C"]);
        refresh_overlay(&server.app, &server.settings, &overlay).await.unwrap();
        let reload = |version| {
            let source = NewIndex(version);
            let (server, overlay) = (&server, &overlay);
            async move {
                tick::reload_index(&server.app, &server.settings, &source, Some(overlay)).await
            }
        };

        // The full index is older than the overlay, but newer than the active full index.
        reload(20).await.unwrap();
        let snapshot = server.app.snapshot();
        assert_eq!((snapshot.base_version, snapshot.overlay_version), (20, 30));
        assert_eq!(snapshot.index.catalog.families[0].name["en_US"], "New name");

        // Without its overlay, a full index does not replace the active one.
        published.set_down(true);
        assert!(reload(25).await.is_err());
        assert_eq!(server.app.current_built_at_secs(), 20);

        // An overlay older than the full index is obsolete.
        published.set_down(false);
        reload(40).await.unwrap();
        let snapshot = server.app.snapshot();
        assert_eq!((snapshot.base_version, snapshot.overlay_version), (40, 40));
        assert_eq!(snapshot.index.catalog.families[0].name["en_US"], "Old name");
    }

    #[tokio::test]
    async fn reload_request_needs_the_key_and_wakes_the_task_up() {
        let published = TestServer::start();
        let (server, overlay) = server_state(&published);
        publish_overlay(&published, 20, &["ALT_CORE_B_AX_01_C"]);
        let router = crate::http::app(server.clone());
        let post = |key: &'static str| {
            let request = Request::post("/internal/reload")
                .header("x-api-key", key)
                .body(Body::empty())
                .unwrap();
            let router = router.clone();
            async move { router.oneshot(request).await.unwrap().status() }
        };
        // Polling is disabled: only a request can trigger a check.
        spawn_hot_reload(
            Arc::clone(&server.app),
            Arc::clone(&server.settings),
            NewIndex(10),
            Some(overlay),
            Arc::clone(&server.reload),
        );
        assert_eq!(post("wrong").await, 401);
        assert_eq!(post("secret").await, 202);
        tokio::time::timeout(Duration::from_secs(20), async {
            while server.app.snapshot().overlay_version != 20 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the overlay is applied");

        let mut settings = (*server.settings).clone();
        settings.index.reload.api_key.clear();
        let disabled = ServerState { settings: Arc::new(settings), ..server.clone() };
        let request = Request::post("/internal/reload").body(Body::empty()).unwrap();
        let response = crate::http::app(disabled).oneshot(request).await.unwrap();
        assert_eq!(response.status(), 404);
    }

    #[tokio::test]
    async fn reload_request_wait_true_waits_for_pass_and_has_no_cors_headers() {
        use http_body_util::BodyExt;

        let published = TestServer::start();
        let (server, overlay) = server_state(&published);
        publish_overlay(&published, 20, &["ALT_CORE_B_AX_01_C"]);
        let router = crate::http::app(server.clone());
        spawn_hot_reload(
            Arc::clone(&server.app),
            Arc::clone(&server.settings),
            NewIndex(10),
            Some(overlay),
            Arc::clone(&server.reload),
        );

        let response = router
            .clone()
            .oneshot(
                Request::post("/internal/reload?wait=true")
                    .header("x-api-key", "secret")
                    .header(axum::http::header::ORIGIN, "https://evil.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert!(
            response
                .headers()
                .get(axum::http::header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none(),
            "/internal/reload must never emit CORS headers"
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["reloaded"], true);
        assert_eq!(json["baseVersion"], 10);
        assert_eq!(json["overlayVersion"], 20);
        assert_eq!(server.app.snapshot().overlay_version, 20);

        // OPTIONS preflight on /internal/reload must also not receive CORS headers.
        let preflight = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(axum::http::Method::OPTIONS)
                    .uri("/internal/reload")
                    .header(axum::http::header::ORIGIN, "https://evil.example")
                    .header(axum::http::header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(preflight
            .headers()
            .get(axum::http::header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none());

        // Invalid `wait` value returns 400.
        let bad = router
            .oneshot(
                Request::post("/internal/reload?wait=maybe")
                    .header("x-api-key", "secret")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad.status(), 400);
    }

    #[tokio::test]
    async fn reload_request_wait_true_returns_504_on_timeout() {
        let published = TestServer::start();
        let (mut server, _overlay) = server_state(&published);
        // No reload worker spawned -> wait times out cleanly with 504.
        server.reload_wait_timeout = Duration::from_millis(30);
        let response = crate::http::app(server)
            .oneshot(
                Request::post("/internal/reload?wait=true")
                    .header("x-api-key", "secret")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), 504);
    }

    #[tokio::test]
    async fn full_reload_does_not_regress_overlay_on_missing_or_stale_nonunique_sidecar() {
        let published = TestServer::start();
        let (server, overlay) = server_state(&published);
        publish_overlay(&published, 30, &["ALT_CORE_B_AX_01_C"]);
        refresh_overlay(&server.app, &server.settings, &overlay)
            .await
            .unwrap();
        assert_eq!(
            (
                server.app.snapshot().base_version,
                server.app.snapshot().overlay_version
            ),
            (10, 30)
        );

        // Transient 404 on nonunique_version.json while loading base v20 must NOT regress overlay v30.
        published.remove("/search/nonunique_version.json");
        tick::reload_index(&server.app, &server.settings, &NewIndex(20), Some(&overlay))
            .await
            .unwrap();
        assert_eq!(
            (
                server.app.snapshot().base_version,
                server.app.snapshot().overlay_version
            ),
            (10, 30)
        );

        // Stale CDN serving nonunique_version.json v25 while active overlay is v30 must NOT regress.
        publish_overlay(&published, 25, &["ALT_CORE_B_AX_01_C"]);
        tick::reload_index(&server.app, &server.settings, &NewIndex(20), Some(&overlay))
            .await
            .unwrap();
        assert_eq!(
            (
                server.app.snapshot().base_version,
                server.app.snapshot().overlay_version
            ),
            (10, 30)
        );
    }

    #[tokio::test]
    async fn overlay_reload_reuses_unique_format_bitmaps_without_refetching_unchanged_pool_files() {
        let published = TestServer::start();
        let (mut server, overlay) = server_state(&published);
        published.put(
            "/formats/manifest.json",
            r#"[{"id":"std","path":"std.json","version":1}]"#,
        );
        published.put(
            "/formats/std.json",
            r#"{"id":"std","version":1,"included_refs":["ALT_CORE_B_AX_01_U_1"],"excluded_nonunique_patterns":["LY_29"]}"#,
        );
        let mut settings = (*server.settings).clone();
        settings.formats = Some(FormatsSettings {
            source: FormatsSourceConfig::Http {
                manifest_url: format!("{}/formats/manifest.json", published.base_url),
            },
            reload_interval_secs: 0,
        });
        server.settings = Arc::new(settings);

        publish_overlay(&published, 20, &["ALT_CORE_B_AX_01_C"]);
        refresh_overlay(&server.app, &server.settings, &overlay)
            .await
            .unwrap();
        assert_eq!(published.hits("/formats/std.json"), 1);

        // Second overlay adds a banned non-unique print (LY_29) while formats manifest is unchanged.
        publish_overlay(
            &published,
            21,
            &["ALT_CORE_B_AX_01_C", "ALT_CORE_B_LY_29_C"],
        );
        refresh_overlay(&server.app, &server.settings, &overlay)
            .await
            .unwrap();
        assert_eq!(
            published.hits("/formats/std.json"),
            1,
            "unchanged format pool file must not be re-fetched on overlay reload"
        );
        let snapshot = server.app.snapshot();
        assert_eq!(snapshot.overlay_version, 21);
        let mut prints = RoaringBitmap::from_iter([0, 1]);
        snapshot.formats.apply_to_nonunique("std", &mut prints);
        assert_eq!(
            prints,
            RoaringBitmap::from_iter([0]),
            "newly added banned non-unique print must be excluded"
        );
        let mut uniques = RoaringBitmap::from_iter([0, 1]);
        snapshot.formats.apply_to_unique("std", &mut uniques);
        assert_eq!(
            uniques,
            RoaringBitmap::from_iter([0]),
            "unique format bitmap must be preserved"
        );
    }

    #[tokio::test]
    async fn http_index_source_fetches_version_once_and_does_not_loop_when_sidecar_gt_built_at() {
        let published = TestServer::start();
        let fixture_dir = std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/minimal_index"
        ));
        let mut files: Vec<(String, Vec<u8>)> = Vec::new();
        for entry in std::fs::read_dir(fixture_dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_file() {
                let name = path.file_name().unwrap().to_string_lossy().to_string();
                files.push((name, std::fs::read(&path).unwrap()));
            }
        }
        let slices: Vec<(&str, &[u8])> = files
            .iter()
            .map(|(n, b)| (n.as_str(), b.as_slice()))
            .collect();
        let archive = pack(&slices);
        let digest = crate::index::loader::sidecar::sha256_hex(&archive);
        // minimal_index manifest has built_at_secs = 0; publish sidecar version = 500 > 0.
        published.put("/search/full_index-500.tar.zst", archive);
        published.put(
            "/search/version.json",
            json!({
                "version": 500,
                "archive_object": "search/full_index-500.tar.zst",
                "sha256": digest,
            })
            .to_string(),
        );

        let server = ServerState::for_test(AppState::new_with_index(unique_index(10)));
        let client = crate::index::HttpIndexClient::new(
            format!("{}/search/full_index.tar.zst", published.base_url),
            None,
        );
        let source = HttpIndexSource::new(client);

        tick::reload_index(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(server.app.snapshot().base_version, 500);
        assert_eq!(
            published.hits("/search/version.json"),
            1,
            "version.json must be fetched only once per reload (no TOCTOU double-fetch)"
        );
        assert_eq!(published.hits("/search/full_index-500.tar.zst"), 1);

        // Next tick sees published 500 <= base_version 500 -> does NOT re-download archive!
        tick::reload_index(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(published.hits("/search/version.json"), 2);
        assert_eq!(published.hits("/search/full_index-500.tar.zst"), 1);
    }
}
