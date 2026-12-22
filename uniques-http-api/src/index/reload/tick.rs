use crate::config::Settings;
use crate::http::state::AppState;
use crate::index::QuerySnapshot;

use super::nonunique::{reload_nonunique_inner, NonUniqueOverlaySource};
use super::source::IndexSource;

pub(super) async fn reload_tick(
    state: &AppState,
    settings: &Settings,
    source: &(impl IndexSource + 'static),
    nonunique_source: Option<&NonUniqueOverlaySource>,
) -> anyhow::Result<()> {
    let reload_guard = state.lock_full_reload().await;
    reload_tick_locked(state, settings, source, nonunique_source, &reload_guard).await
}

pub(super) async fn reload_tick_locked(
    state: &AppState,
    settings: &Settings,
    source: &(impl IndexSource + 'static),
    nonunique_source: Option<&NonUniqueOverlaySource>,
    _reload_guard: &tokio::sync::MutexGuard<'_, ()>,
) -> anyhow::Result<()> {
    if !state.is_ready() {
        return Ok(());
    }
    let version_source = source.clone();
    let (remote_version, sidecar) =
        tokio::task::spawn_blocking(move || version_source.read_version_with_sidecar()).await??;
    let current = state.current_built_at_secs();
    if remote_version <= current {
        return Ok(());
    }

    tracing::info!(
        "index hot-reload starting: version {current} -> {remote_version} (loading index...)"
    );
    let started = std::time::Instant::now();

    let source = source.clone();
    let nu_source_for_load = nonunique_source.cloned();
    let formats_settings = settings.formats.clone();
    let artists_settings = settings.artists.clone();
    let collections_settings = settings.collections.clone();
    let (snapshot, base_secs, applied_nu_version) = tokio::task::spawn_blocking(move || {
        let mut bundle = source.load_bundle_with_sidecar(sidecar.as_ref())?;
        let embedded_nu_version = bundle.nonunique.as_ref().map_or(0, |nu| nu.built_at_secs);
        let base_secs = bundle
            .index
            .manifest()
            .built_at_secs
            .max(embedded_nu_version);
        let mut applied_nu_version = embedded_nu_version;

        if let Some(nu_src) = nu_source_for_load {
            match nu_src.load_overlay_if_newer_sync(applied_nu_version) {
                Ok(Some(overlay)) => {
                    applied_nu_version = overlay.version;
                    bundle.nonunique = Some(overlay.nonunique);
                    if !overlay.families.is_empty() {
                        bundle.families = overlay.families;
                    }
                    if overlay.artist_credits.is_some() {
                        bundle.artist_credits = overlay.artist_credits;
                    }
                    bundle.overlays.merge_from(overlay.overlays);
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(
                        "index hot-reload nonunique overlay merge skipped ({}): {err:#}",
                        nu_src.label()
                    );
                }
            }
        }

        let snapshot = QuerySnapshot::assemble(
            bundle,
            &artists_settings,
            formats_settings.as_ref(),
            &collections_settings,
        )?;
        anyhow::Ok((snapshot, base_secs, applied_nu_version))
    })
    .await??;

    let elapsed = started.elapsed();

    match state.commit_assembled_with_versions(snapshot, base_secs, applied_nu_version) {
        Some((old_secs, new_secs, needs_overlay_catchup)) => {
            tracing::info!(
                "index hot-reloaded: version {old_secs} -> {new_secs} (loaded in {:.2}s, nonunique_version={applied_nu_version})",
                elapsed.as_secs_f64()
            );
            if needs_overlay_catchup
                && let Some(nu_src) = nonunique_source
                    && let Err(err) = reload_nonunique_inner(state, settings, nu_src).await {
                        tracing::error!("nonunique catch-up after full reload failed: {err:#}");
                    }
        }
        None => {
            tracing::info!(
                "index hot-reload skipped after load: version still {current} (loaded in {:.2}s, another swap won)",
                elapsed.as_secs_f64()
            );
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;

    use index_core::catalog::Catalog;

    use crate::http::ServerState;
    use crate::index::loader::LoadedIndexBundle;
    use crate::index::UniquesIndex;

    use super::*;

    #[derive(Clone)]
    struct FakeIndexSource {
        remote_version: Arc<AtomicU64>,
        bundle_version: Arc<AtomicU64>,
        load_calls: Arc<AtomicUsize>,
    }

    impl FakeIndexSource {
        fn new(remote_version: u64, bundle_version: u64) -> Self {
            Self {
                remote_version: Arc::new(AtomicU64::new(remote_version)),
                bundle_version: Arc::new(AtomicU64::new(bundle_version)),
                load_calls: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    impl IndexSource for FakeIndexSource {
        fn read_version(&self) -> anyhow::Result<u64> {
            Ok(self.remote_version.load(Ordering::SeqCst))
        }

        fn load_bundle(&self) -> anyhow::Result<LoadedIndexBundle> {
            self.load_calls.fetch_add(1, Ordering::SeqCst);
            let built_at_secs = self.bundle_version.load(Ordering::SeqCst);
            Ok(LoadedIndexBundle {
                index: UniquesIndex::minimal_for_test(
                    Catalog {
                        set: "TEST".to_string(),
                        faction_order: vec![],
                        families: vec![],
                        total_bit_span: 0,
                    },
                    built_at_secs,
                ),
                nonunique: None,
                families: BTreeMap::new(),
                artist_credits: None,
                overlays: crate::index::loader::MetadataOverlays::default(),
            })
        }
    }

    fn test_server(initial_version: u64) -> ServerState {
        let index = UniquesIndex::minimal_for_test(
            Catalog {
                set: "TEST".to_string(),
                faction_order: vec![],
                families: vec![],
                total_bit_span: 0,
            },
            initial_version,
        );
        ServerState::for_test(AppState::new_with_index(index))
    }

    #[tokio::test]
    async fn reload_tick_skips_load_when_version_unchanged() {
        let server = test_server(10);
        let source = FakeIndexSource::new(10, 10);
        reload_tick(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.app.current_built_at_secs(), 10);
    }

    #[tokio::test]
    async fn reload_tick_swaps_when_remote_version_is_newer() {
        let server = test_server(10);
        let source = FakeIndexSource::new(20, 20);
        reload_tick(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.app.current_built_at_secs(), 20);
    }

    #[tokio::test]
    async fn reload_tick_ignores_stale_bundle_when_loaded_version_is_not_newer() {
        let server = test_server(10);
        // Remote manifest claims v20, but the loaded bundle turns out to be v10.
        let source = FakeIndexSource::new(20, 10);
        reload_tick(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.app.current_built_at_secs(), 10);
    }

    #[tokio::test]
    async fn reload_tick_merges_newer_nonunique_overlay_from_disk() {
        use std::io::Write;
        let dir = std::env::temp_dir().join(format!("reload_tick_nu_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let archive_path = dir.join("nonunique.tar.zst");

        // Build a minimal valid nonunique.tar.zst (empty catalog + manifest at built_at_secs=25).
        {
            let file = std::fs::File::create(&archive_path).unwrap();
            let enc = zstd::stream::Encoder::new(file, 1).unwrap();
            let mut tar = tar::Builder::new(enc);
            let entries: &[(&str, &[u8])] = &[
                (
                    "nonunique/manifest.json",
                    br#"{"version":1,"set":"TEST","built_at_secs":25,"card_count":0,"source_sets":[]}"#,
                ),
                (
                    "nonunique/catalog.json",
                    br#"{"set":"TEST","references":[]}"#,
                ),
                ("nonunique/prints.json", b"[]"),
                ("nonunique/cards.bin", b""),
            ];
            for (name, payload) in entries {
                let mut header = tar::Header::new_gnu();
                header.set_size(payload.len() as u64);
                header.set_mode(0o644);
                header.set_cksum();
                tar.append_data(&mut header, *name, *payload).unwrap();
            }
            let enc = tar.into_inner().unwrap();
            let mut f = enc.finish().unwrap();
            f.flush().unwrap();
        }
        std::fs::write(
            dir.join(super::super::nonunique::NONUNIQUE_VERSION_OBJECT),
            r#"{"version":30,"archive_object":"nonunique.tar.zst"}"#,
        )
        .unwrap();

        let server = test_server(10);
        let source = FakeIndexSource::new(20, 20);
        let nu_source = NonUniqueOverlaySource::Disk { dir: dir.clone() };
        reload_tick(&server.app, &server.settings, &source, Some(&nu_source))
            .await
            .unwrap();

        // Base archive version stays 20 while the newer overlay (30) is merged into the snapshot.
        assert_eq!(server.app.current_built_at_secs(), 20);
        assert_eq!(server.app.current_nonunique_version(), 30);
        assert!(server.app.snapshot().expect("snapshot ready").nonunique.is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn http_reload_tick_fetches_version_json_only_once() {
        use axum::{routing::get, Router};
        use crate::index::loader::sidecar::sha256_hex;
        use crate::index::loader::HttpIndexClient;
        use crate::index::reload::HttpIndexSource;

        const FIXTURE_INDEX: &str =
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/minimal_index");

        let mut tar_bytes = Vec::new();
        {
            let encoder = zstd::Encoder::new(&mut tar_bytes, 0).unwrap();
            let mut builder = tar::Builder::new(encoder);
            for entry in std::fs::read_dir(FIXTURE_INDEX).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    continue;
                }
                let name = path.file_name().unwrap().to_string_lossy().to_string();
                let bytes = if name == "manifest.json" {
                    let mut val: serde_json::Value =
                        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                    val["built_at_secs"] = serde_json::json!(20);
                    serde_json::to_vec(&val).unwrap()
                } else {
                    std::fs::read(&path).unwrap()
                };
                let mut hdr = tar::Header::new_gnu();
                hdr.set_size(bytes.len() as u64);
                hdr.set_mode(0o644);
                hdr.set_cksum();
                builder.append_data(&mut hdr, name, &bytes[..]).unwrap();
            }
            builder.into_inner().unwrap().finish().unwrap();
        }
        let sha = sha256_hex(&tar_bytes);
        let archive = Arc::new(tar_bytes);
        let version_hits = Arc::new(AtomicUsize::new(0));
        let v_hits = Arc::clone(&version_hits);

        let app = Router::new()
            .route(
                "/search/version.json",
                get(move || {
                    v_hits.fetch_add(1, Ordering::SeqCst);
                    let body = format!(
                        r#"{{"version":20,"archive_object":"full_index-20.tar.zst","sha256":"{sha}"}}"#
                    );
                    async move { body }
                }),
            )
            .route(
                "/search/full_index-20.tar.zst",
                get(move || {
                    let archive = Arc::clone(&archive);
                    async move { (*archive).clone() }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mock = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let server = test_server(10);
        let client = HttpIndexClient::new(format!("http://{addr}/search/full_index.tar.zst"));
        let source = HttpIndexSource::new(client);
        reload_tick(&server.app, &server.settings, &source, None)
            .await
            .unwrap();

        assert_eq!(server.app.current_built_at_secs(), 20);
        assert_eq!(
            version_hits.load(Ordering::SeqCst),
            1,
            "reload_tick must pass fetched sidecar to load_bundle without re-fetching version.json"
        );

        mock.abort();
    }
}
