mod disk;
mod http;
mod overlay;
mod remote;
mod source;
mod tick;

use std::sync::Arc;
use std::time::Duration;

use crate::config::Settings;
use crate::index::AppState;
use tokio::sync::Notify;

pub use disk::DiskIndexSource;
pub use http::HttpIndexSource;
pub use overlay::OverlaySource;
pub use remote::RemoteIndexSource;
pub use source::{IndexSource, IndexVersionToken};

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
/// each time `requests` is notified. This task is the only one to replace the index, so versions
/// are applied one at a time.
pub fn spawn_hot_reload(
    state: Arc<AppState>,
    settings: Arc<Settings>,
    source: impl IndexSource + 'static,
    overlay: Option<OverlaySource>,
    requests: Arc<Notify>,
) {
    let reload = &settings.index.reload;
    let interval = reload
        .interval_secs
        .filter(|_| reload.enabled)
        .map(Duration::from_secs);
    tokio::spawn(async move {
        loop {
            match interval {
                // Elapsed or notified: check either way.
                Some(interval) => drop(tokio::time::timeout(interval, requests.notified()).await),
                None => requests.notified().await,
            }
            // The overlay first: it is the one that changes often, and it loads fast.
            if let Some(overlay) = &overlay {
                if let Err(e) = tick::reload_overlay(&state, &settings, overlay).await {
                    tracing::error!("overlay hot-reload failed: {e:#}");
                }
            }
            if let Err(e) = tick::reload_index(&state, &settings, &source, overlay.as_ref()).await {
                tracing::error!("index hot-reload failed: {e:#}");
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
        index.idgd_by_id = HashMap::from([(10, 0)]);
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
            Arc::clone(&server.reload_requests),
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
}
