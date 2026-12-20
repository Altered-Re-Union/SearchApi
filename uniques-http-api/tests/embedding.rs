use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::routing::get;
use axum::Router;
use http_body_util::BodyExt;
use index_core::nonunique::build_nonunique_index;
use tokio::net::TcpListener;
use tower::ServiceExt;
use uniques_http_api::http::{api_router, internal_reload_router};
use uniques_http_api::{
    build_reload_source, load_index, load_initial_snapshot, load_snapshot_from_settings, AppState,
    CardSearchFilter, CompareOp, CostPredicate, HttpIndexSettings, IndexSettings, IndexSourceKind,
    KindFilter, ReloadSettings, ServerState, Settings,
};

const FIXTURE_INDEX: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/minimal_index");

struct TempGuard(PathBuf);
impl Drop for TempGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let target = dst.join(entry.file_name());
        if path.is_dir() {
            copy_dir_recursive(&path, &target);
        } else {
            fs::copy(&path, &target).unwrap();
        }
    }
}

fn build_hybrid_snapshot() -> (TempGuard, uniques_http_api::QuerySnapshot) {
    let root = std::env::temp_dir().join(format!("embedding_test_{}", uuid::Uuid::new_v4()));
    let idx_dir = root.join("idx");
    copy_dir_recursive(Path::new(FIXTURE_INDEX), &idx_dir);

    // Populate unique stat & faction bitmaps for bit 0 (`ALT_TEST_B_AX_04_U_1`: AX, main=2, recall=3, forest=1, mountain=2, ocean=0).
    let mut bit0 = roaring::RoaringBitmap::new();
    bit0.insert(0);
    let mut bit0_bytes = Vec::new();
    bit0.serialize_into(&mut bit0_bytes).unwrap();
    fs::create_dir_all(idx_dir.join("factions")).unwrap();
    fs::write(idx_dir.join("factions").join("AX.roar"), &bit0_bytes).unwrap();
    fs::write(
        idx_dir.join("factions_summary.json"),
        r#"{"version":1,"set":"TEST","total_cards_indexed":1,"source":"mainFaction.reference","factions":[{"reference":"AX","card_count":1,"bitmap_file":"factions/AX.roar"}],"unknown_count":0,"bitmap_dir":"factions"}"#,
    )
    .unwrap();
    for (dir, file) in [
        ("main_cost", "02.roar"),
        ("recall_cost", "03.roar"),
        ("forest_power", "01.roar"),
        ("mountain_power", "02.roar"),
        ("ocean_power", "00.roar"),
    ] {
        let p = idx_dir.join("stats").join(dir);
        fs::create_dir_all(&p).unwrap();
        fs::write(p.join(file), &bit0_bytes).unwrap();
    }
    fs::write(
        idx_dir.join("stats_summary.json"),
        r#"{"version":1,"set":"TEST","total_cards_indexed":1,"fields":[
            {"field":"main_cost","element_reference":"MAIN_COST","bitmap_dir":"stats/main_cost","counts":{"2":1}},
            {"field":"recall_cost","element_reference":"RECALL_COST","bitmap_dir":"stats/recall_cost","counts":{"3":1}},
            {"field":"forest_power","element_reference":"FOREST_POWER","bitmap_dir":"stats/forest_power","counts":{"1":1}},
            {"field":"mountain_power","element_reference":"MOUNTAIN_POWER","bitmap_dir":"stats/mountain_power","counts":{"2":1}},
            {"field":"ocean_power","element_reference":"OCEAN_POWER","bitmap_dir":"stats/ocean_power","counts":{"0":1}}
        ]}"#,
    )
    .unwrap();

    let csv_root = root.join("cardsdata").join("data").join("csv");
    let core_dir = csv_root.join("NonUnique").join("CORE");
    let alize_dir = csv_root.join("NonUnique").join("ALIZE");
    fs::create_dir_all(&core_dir).unwrap();
    fs::create_dir_all(&alize_dir).unwrap();

    fs::write(
        csv_root.join("Sets.csv"),
        "Reference,Name_en_US,Name_fr_FR,Name_es_ES,Name_de_DE,Name_it_IT\n\
CORE,Beyond the Gates,Au-dela des Portes,,,\n\
ALIZE,Trial by Frost,L'Epreuve du Givre,,,\n",
    )
    .unwrap();
    fs::write(csv_root.join("Artists.csv"), "Id,NickName\n1,Fixture Artist\n").unwrap();
    fs::write(
        csv_root.join("CardTypes.csv"),
        "Reference,Name_en_US,Name_fr_FR,Name_es_ES,Name_de_DE,Name_it_IT\n\
CHARACTER,Character,Personnage,,,\n\
SPELL,Spell,Sort,,,\n",
    )
    .unwrap();
    fs::write(
        csv_root.join("CardFamilies.csv"),
        "Id,Reference,CardTypeReference,Name_en_US,Name_fr_FR,Name_es_ES,Name_de_DE,Name_it_IT\n\
101,FAM_ALPHA,CHARACTER,Alpha Construct,Automate Alpha,,,\n\
102,FAM_OMEGA,CHARACTER,Omega Colossus,Colosse Omega,,,\n\
103,FAM_BOLT,SPELL,Frost Bolt,Eclair de Givre,,,\n",
    )
    .unwrap();
    fs::write(
        csv_root.join("CardSubTypes.csv"),
        "Reference,Name_en_US\n\
ENGINEER,Engineer\n\
ROBOT,Robot\n",
    )
    .unwrap();
    fs::write(
        csv_root.join("Factions.csv"),
        "Reference,Name_en_US\nAX,Axiom\nBR,Bravos\nYZ,Yzmir\n",
    )
    .unwrap();
    fs::write(
        csv_root.join("CardFamilySubTypes.csv"),
        "CardFamilyId,CardSubTypeReference\n\
101,ENGINEER\n\
102,ROBOT\n",
    )
    .unwrap();
    fs::write(
        csv_root.join("Keywords.csv"),
        "Reference,DisplayWeb_en_US,DisplayWeb_fr_FR,DisplayWeb_es_ES,DisplayWeb_de_DE,DisplayWeb_it_IT\n",
    )
    .unwrap();
    fs::write(
        csv_root.join("EffectFragments.csv"),
        "IdGd,KeywordReference,Slot,Text_en_US,Text_fr_FR,Text_es_ES,Text_de_DE,Text_it_IT\n",
    )
    .unwrap();
    fs::write(
        core_dir.join("NonUniquePrints.csv"),
        "Id,Reference,CardFamilyId,SetReference,FactionReference,RarityReference,ProductReference,IsSerialized,ArtistId,CollectorNumberFormatted,MAIN_COST,RECALL_COST,MOUNTAIN_POWER,OCEAN_POWER,FOREST_POWER,PERMANENT,RESERVE,IsBanned,IsErrated,IsSuspended\n\
1,ALT_CORE_B_AX_01_C,101,CORE,AX,C,B,0,1,BTG-001-C,2,3,2,0,1,,,0,0,0\n\
2,ALT_CORE_B_BR_02_R1,102,CORE,BR,R,B,0,1,BTG-002-R1,5,4,5,3,4,,,0,0,0\n\
3,ALT_CORE_B_YZ_03_C,103,CORE,YZ,C,B,0,1,BTG-003-C,3,2,,,,,,0,0,0\n",
    )
    .unwrap();
    fs::write(
        core_dir.join("PrintEffectFragments.csv"),
        "PrintId,EffectId,DisplayIndex,TriggerId,ConditionId\n",
    )
    .unwrap();
    fs::write(
        alize_dir.join("NonUniquePrints.csv"),
        "Id,Reference,CardFamilyId,SetReference,FactionReference,RarityReference,ProductReference,IsSerialized,ArtistId,CollectorNumberFormatted,MAIN_COST,RECALL_COST,MOUNTAIN_POWER,OCEAN_POWER,FOREST_POWER,PERMANENT,RESERVE,IsBanned,IsErrated,IsSuspended\n",
    )
    .unwrap();
    fs::write(
        alize_dir.join("PrintEffectFragments.csv"),
        "PrintId,EffectId,DisplayIndex,TriggerId,ConditionId\n",
    )
    .unwrap();

    build_nonunique_index(
        &root.join("cardsdata"),
        &["CORE".to_string(), "ALIZE".to_string()],
        &idx_dir,
    )
    .unwrap();

    let settings = Settings {
        index: IndexSettings {
            source: IndexSourceKind::Disk,
            path: Some(idx_dir.display().to_string()),
            ..IndexSettings::default()
        },
        ..Settings::default()
    };
    settings.validate().unwrap();
    let snapshot = load_snapshot_from_settings(&settings).unwrap();
    (TempGuard(root), snapshot)
}

fn ready_server() -> ServerState {
    let mut server = ServerState::for_test(load_index(Path::new(FIXTURE_INDEX)).unwrap());
    let mut settings = (*server.settings).clone();
    settings.index.reload.api_key = Some("reload-secret".to_string());
    server.settings = Arc::new(settings);
    server
}

fn warming_server() -> ServerState {
    let mut server = ServerState::for_test(AppState::new_warming());
    let mut settings = (*server.settings).clone();
    settings.index.reload.api_key = Some("reload-secret".to_string());
    server.settings = Arc::new(settings);
    server
}

async fn response_json(resp: axum::response::Response) -> serde_json::Value {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn api_router_serves_v2_without_cors_or_healthz_or_internal_reload() {
    let router = api_router(ready_server());

    let search = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v2/search")
                .header(header::ORIGIN, "https://example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(search.status(), StatusCode::OK);
    assert!(
        search
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none(),
        "api_router must not attach CorsLayer"
    );

    let health = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::NOT_FOUND);

    let reload = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/reload")
                .header("x-api-key", "reload-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reload.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn api_router_with_cors_layer_sets_expected_cors_headers() {
    let server = ready_server();
    let permissive = api_router(server.clone()).layer(uniques_http_api::http::cors_layer(
        &server.settings.http,
    ));
    let ok = permissive
        .oneshot(
            Request::builder()
                .uri("/api/v2/search")
                .header(header::ORIGIN, "https://example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    assert_eq!(
        ok.headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some("*")
    );

    let mut restricted_server = ready_server();
    let mut settings = (*restricted_server.settings).clone();
    settings.http.cors_allowed_origins = vec!["https://alteredcore.com".to_string()];
    restricted_server.settings = Arc::new(settings);
    let restricted = api_router(restricted_server.clone()).layer(
        uniques_http_api::http::cors_layer(&restricted_server.settings.http),
    );

    let allowed = restricted
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v2/search")
                .header(header::ORIGIN, "https://alteredcore.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(allowed.status(), StatusCode::OK);
    assert_eq!(
        allowed
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some("https://alteredcore.com")
    );

    let disallowed = restricted
        .oneshot(
            Request::builder()
                .uri("/api/v2/search")
                .header(header::ORIGIN, "https://evil.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(disallowed.status(), StatusCode::OK);
    assert!(disallowed
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        .is_none());
}

#[tokio::test]
async fn internal_reload_router_serves_only_internal_reload() {
    let router = internal_reload_router(ready_server());

    let unauth = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/reload")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let ok = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/reload")
                .header("x-api-key", "reload-secret")
                .header(header::ORIGIN, "https://example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    assert!(ok
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        .is_none());

    let health = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::NOT_FOUND);

    let search = router
        .oneshot(
            Request::builder()
                .uri("/api/v2/search")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(search.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn warming_state_returns_503_with_retry_after_then_recovers_after_install() {
    let server = warming_server();
    assert!(!server.app.is_ready());
    assert!(server.app.snapshot().is_none());

    let api = api_router(server.clone());
    let reload = internal_reload_router(server.clone());

    let endpoints: &[(&str, &str, &str)] = &[
        ("GET", "/api/v2/search", ""),
        ("POST", "/api/v2/search", "limit=10"),
        ("GET", "/api/v2/search/facets", ""),
        ("GET", "/api/v2/cards", ""),
        ("POST", "/api/v2/cards", "limit=10"),
        ("GET", "/api/v2/card/ALT_TEST_B_AX_04_U_1", ""),
        ("GET", "/api/v2/effects", ""),
        ("GET", "/api/v2/effects/filtered?editing=trigger:0", ""),
        ("GET", "/api/v2/artists", ""),
        ("GET", "/api/v2/family/1", ""),
        ("POST", "/api/v2/collection/c1", "ALT_TEST_B_AX_04_U_1"),
    ];

    for &(method, uri, body) in endpoints {
        let resp = api
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "expected 503 for {method} {uri}"
        );
        assert_eq!(
            resp.headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("2"),
            "expected Retry-After: 2 for {method} {uri}"
        );
        let json = response_json(resp).await;
        assert_eq!(json, serde_json::json!({ "error": "index_warming_up" }));
    }

    // /internal/reload still enforces auth before returning 503 while warming.
    let unauth_reload = reload
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/reload")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_reload.status(), StatusCode::UNAUTHORIZED);

    let auth_reload = reload
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/reload")
                .header("x-api-key", "reload-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(auth_reload.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        auth_reload
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok()),
        Some("2")
    );

    // Install initial snapshot in the background and verify endpoints transition to 200 OK.
    let settings = Settings {
        index: IndexSettings {
            source: IndexSourceKind::Disk,
            path: Some(FIXTURE_INDEX.to_string()),
            ..IndexSettings::default()
        },
        ..Settings::default()
    };
    let snapshot = load_snapshot_from_settings(&settings).unwrap();
    assert!(server.app.install_initial_snapshot(snapshot));
    assert!(server.app.is_ready());
    assert!(server.app.snapshot().is_some());

    let search_ok = api
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v2/card/ALT_TEST_B_AX_04_U_1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(search_ok.status(), StatusCode::OK);

    let reload_ok = reload
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/reload")
                .header("x-api-key", "reload-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reload_ok.status(), StatusCode::OK);
}

#[test]
fn in_process_query_helpers_filter_refs_and_hydrate_cards_v2() {
    let (_guard, snapshot) = build_hybrid_snapshot();

    // Direct single-card lookup across unique & non-unique branches.
    let u = snapshot
        .card_by_reference("ALT_TEST_B_AX_04_U_1", false)
        .unwrap();
    assert_eq!(u.reference, "ALT_TEST_B_AX_04_U_1");
    let nu = snapshot
        .card_by_reference("ALT_CORE_B_AX_01_C", false)
        .unwrap();
    assert_eq!(nu.reference, "ALT_CORE_B_AX_01_C");

    // Batch lookup: empty input returns empty Vec (never scans all cards).
    assert!(snapshot.cards_by_references(&[]).unwrap().is_empty());
    assert!(snapshot
        .filter_cards_by_refs(&[], &CardSearchFilter::default())
        .unwrap()
        .is_empty());

    let batch = snapshot
        .cards_by_references(&[
            "ALT_TEST_B_AX_04_U_1".to_string(),
            "ALT_CORE_B_BR_02_R1".to_string(),
            "ALT_UNKNOWN_B_AX_99_C".to_string(),
        ])
        .unwrap();
    let batch_refs: Vec<&str> = batch.iter().map(|c| c.reference.as_str()).collect();
    assert_eq!(batch_refs.len(), 2);
    assert!(batch_refs.contains(&"ALT_TEST_B_AX_04_U_1"));
    assert!(batch_refs.contains(&"ALT_CORE_B_BR_02_R1"));

    // Filtered ref list with faction, subTypes, name, collectorNumber, numeric cost/power.
    let all_refs = vec![
        "ALT_TEST_B_AX_04_U_1".to_string(),
        "ALT_CORE_B_AX_01_C".to_string(),
        "ALT_CORE_B_BR_02_R1".to_string(),
        "ALT_CORE_B_YZ_03_C".to_string(),
    ];

    let by_faction_and_cost = snapshot
        .filter_cards_by_refs(
            &all_refs,
            &CardSearchFilter {
                factions: vec!["br".to_string()],
                main_cost: Some(CostPredicate::RangeBounds(vec![
                    (CompareOp::Gte, 4),
                    (CompareOp::Lte, 6),
                ])),
                forest_power: Some(CostPredicate::Exact(4)),
                ..CardSearchFilter::default()
            },
        )
        .unwrap();
    assert_eq!(by_faction_and_cost.len(), 1);
    assert_eq!(by_faction_and_cost[0].reference, "ALT_CORE_B_BR_02_R1");

    let by_subtype_and_name = snapshot
        .filter_cards_by_refs(
            &all_refs,
            &CardSearchFilter {
                sub_types: vec!["engineer".to_string()],
                name: Some("alpha".to_string()),
                ..CardSearchFilter::default()
            },
        )
        .unwrap();
    assert_eq!(by_subtype_and_name.len(), 1);
    assert_eq!(by_subtype_and_name[0].reference, "ALT_CORE_B_AX_01_C");

    let by_collector = snapshot
        .filter_cards_by_refs(
            &all_refs,
            &CardSearchFilter {
                collector_numbers: vec!["BTG-003-C".to_string()],
                ..CardSearchFilter::default()
            },
        )
        .unwrap();
    assert_eq!(by_collector.len(), 1);
    assert_eq!(by_collector[0].reference, "ALT_CORE_B_YZ_03_C");

    let uniques_only = snapshot
        .filter_cards_by_refs(
            &all_refs,
            &CardSearchFilter {
                kind: KindFilter::UniqueOnly,
                factions: vec!["AX".to_string()],
                sub_types: vec!["ENGINEER".to_string()],
                main_cost: Some(CostPredicate::Exact(2)),
                forest_power: Some(CostPredicate::Exact(1)),
                ..CardSearchFilter::default()
            },
        )
        .unwrap();
    assert_eq!(uniques_only.len(), 1);
    assert_eq!(uniques_only[0].reference, "ALT_TEST_B_AX_04_U_1");

    // Unconstrained search_cards with limit & offset.
    let full = snapshot
        .search_cards(&CardSearchFilter {
            kind: KindFilter::NonUniqueOnly,
            main_cost: Some(CostPredicate::AnyOf(vec![2, 3])),
            ..CardSearchFilter::default()
        })
        .unwrap();
    assert_eq!(full.total, 2);
    assert_eq!(full.cards.len(), 2);

    let paged = snapshot
        .search_cards(&CardSearchFilter {
            kind: KindFilter::NonUniqueOnly,
            main_cost: Some(CostPredicate::AnyOf(vec![2, 3])),
            offset: 1,
            limit: Some(1),
            ..CardSearchFilter::default()
        })
        .unwrap();
    assert_eq!(paged.total, 2);
    assert_eq!(paged.cards.len(), 1);
}

#[tokio::test]
async fn programmatic_http_settings_warm_up_with_disk_cache_end_to_end() {
    let mut tar_bytes = Vec::new();
    {
        let enc = zstd::Encoder::new(&mut tar_bytes, 0).unwrap();
        let mut builder = tar::Builder::new(enc);
        for entry in fs::read_dir(Path::new(FIXTURE_INDEX)).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                continue;
            }
            let bytes = fs::read(&path).unwrap();
            let mut hdr = tar::Header::new_gnu();
            hdr.set_size(bytes.len() as u64);
            hdr.set_mode(0o644);
            hdr.set_cksum();
            builder
                .append_data(&mut hdr, path.file_name().unwrap(), &bytes[..])
                .unwrap();
        }
        builder.into_inner().unwrap().finish().unwrap();
    }
    let archive = Arc::new(tar_bytes);
    let downloads = Arc::new(AtomicUsize::new(0));
    let dl_ref = Arc::clone(&downloads);
    let archive_ref = Arc::clone(&archive);

    let mock = Router::new()
        .route(
            "/index/version.json",
            get(|| async { r#"{"version":77,"archive_object":"full_index.tar.zst"}"# }),
        )
        .route(
            "/index/full_index.tar.zst",
            get(move || {
                let dl = Arc::clone(&dl_ref);
                let data = Arc::clone(&archive_ref);
                async move {
                    dl.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::OK, (*data).clone())
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock_task = tokio::spawn(async move {
        let _ = axum::serve(listener, mock).await;
    });

    let cache_dir =
        std::env::temp_dir().join(format!("embed_http_cache_{}", uuid::Uuid::new_v4()));
    let _guard = TempGuard(cache_dir.clone());

    let settings = Arc::new(Settings {
        index: IndexSettings {
            source: IndexSourceKind::Http,
            http: HttpIndexSettings {
                url: format!("http://{addr}/index/full_index.tar.zst"),
                cache_dir: Some(cache_dir.clone()),
            },
            reload: ReloadSettings {
                enabled: false,
                interval_secs: None,
                api_key: Some("k".to_string()),
            },
            ..IndexSettings::default()
        },
        ..Settings::default()
    });
    settings.validate().unwrap();

    // First startup downloads once and populates cache.
    let reload_src = build_reload_source(&settings).unwrap();
    let s1 = Arc::clone(&settings);
    let rs1 = reload_src.clone();
    let snap1 = tokio::task::spawn_blocking(move || load_initial_snapshot(&s1, rs1.as_ref()))
        .await
        .unwrap()
        .unwrap();
    let app_state = Arc::new(AppState::new_warming());
    assert!(app_state.install_initial_snapshot(snap1));
    assert_eq!(downloads.load(Ordering::SeqCst), 1);

    // Second startup reuses local cache with zero archive download.
    let s2 = Arc::clone(&settings);
    let snap2 = tokio::task::spawn_blocking(move || load_initial_snapshot(&s2, None))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap2.index.catalog().set, "TEST");
    assert_eq!(downloads.load(Ordering::SeqCst), 1);

    mock_task.abort();
}
