use std::sync::Arc;
use std::time::Instant;

use crate::config::Settings;
use crate::index::AppState;
use crate::index::QuerySnapshot;

use super::overlay::OverlaySource;
use super::source::IndexSource;

/// Swap in the published full index when it is newer than the active one, with the overlay
/// published since.
pub(super) async fn reload_index(
    state: &AppState,
    settings: &Arc<Settings>,
    source: &(impl IndexSource + 'static),
    overlay: Option<&OverlaySource>,
) -> anyhow::Result<()> {
    let current_snap = state.snapshot();
    let current_base = current_snap.base_version;
    let current_overlay = current_snap.overlay_version;
    let started = Instant::now();
    let source = source.clone();
    let overlay = overlay.cloned();
    let settings = Arc::clone(settings);
    let snapshot = tokio::task::spawn_blocking(move || {
        let token = source.read_version()?;
        let published = token.version();
        if published <= current_base {
            return Ok(None);
        }
        tracing::info!("index hot-reload starting: version {current_base} -> {published}");
        // Before the index, which is much larger: without its overlay, the new index would bring
        // cards back to an older state, so the active one stays until both can be read.
        let overlay = match overlay {
            Some(overlay) => overlay.load_newer_than(published)?,
            None => None,
        };
        let expected_overlay_version = overlay.as_ref().map_or(published, |(v, _)| *v);
        if expected_overlay_version < current_overlay {
            tracing::warn!(
                "index hot-reload deferred: effective overlay version {expected_overlay_version} \
                 would regress active overlay {current_overlay}"
            );
            return Ok(None);
        }
        let snapshot = QuerySnapshot::assemble(
            source.load_bundle(&token)?,
            &settings.artists,
            settings.formats.as_ref(),
            &settings.collections,
        )?;
        match overlay {
            Some((version, overlay)) if version > snapshot.base_version => {
                snapshot.with_overlay(version, overlay, &settings)
            }
            Some((version, _)) => {
                tracing::info!(
                    "discarding overlay version {version}: not newer than loaded base version {}",
                    snapshot.base_version
                );
                Ok(snapshot)
            }
            None => Ok(snapshot),
        }
        .map(Some)
    })
    .await??;
    let Some(snapshot) = snapshot else {
        return Ok(());
    };

    let elapsed = started.elapsed().as_secs_f64();
    let loaded_base = snapshot.base_version;
    let loaded_overlay = snapshot.overlay_version;
    match state.commit_assembled_if_newer(snapshot) {
        Some((old, new)) => {
            tracing::info!("index hot-reloaded: version {old} -> {new} ({elapsed:.2}s)");
        }
        None => {
            tracing::warn!(
                "index hot-reload skipped: loaded (base={loaded_base}, overlay={loaded_overlay}) \
                 does not advance active (base={current_base}, overlay={current_overlay}) ({elapsed:.2}s)"
            );
        }
    }
    Ok(())
}

/// Apply the published overlay when it is newer than the active one.
pub(super) async fn reload_overlay(
    state: &AppState,
    settings: &Arc<Settings>,
    source: &OverlaySource,
) -> anyhow::Result<()> {
    let started = Instant::now();
    let current = state.snapshot();
    let source = source.clone();
    let settings = Arc::clone(settings);
    let snapshot = tokio::task::spawn_blocking(move || {
        source
            .load_newer_than(current.overlay_version)?
            .map(|(version, overlay)| current.with_overlay(version, overlay, &settings))
            .transpose()
    })
    .await??;

    if let Some((old, new)) = snapshot.and_then(|s| state.commit_overlay_if_newer(s)) {
        tracing::info!(
            "overlay hot-reloaded: version {old} -> {new} ({:.2}s)",
            started.elapsed().as_secs_f64()
        );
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
    use crate::index::loader::sidecar::IndexVersionSidecar;
    use crate::index::loader::LoadedIndexBundle;
    use crate::index::reload::source::IndexVersionToken;
    use crate::index::UniquesIndex;

    use super::*;

    #[derive(Clone)]
    struct FakeIndexSource {
        remote_version: Arc<AtomicU64>,
        bundle_version: Arc<AtomicU64>,
        use_sidecar: bool,
        load_calls: Arc<AtomicUsize>,
    }

    impl FakeIndexSource {
        fn new(remote_version: u64, bundle_version: u64) -> Self {
            Self {
                remote_version: Arc::new(AtomicU64::new(remote_version)),
                bundle_version: Arc::new(AtomicU64::new(bundle_version)),
                use_sidecar: false,
                load_calls: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn with_sidecar(remote_version: u64, bundle_version: u64) -> Self {
            Self {
                use_sidecar: true,
                ..Self::new(remote_version, bundle_version)
            }
        }
    }

    impl IndexSource for FakeIndexSource {
        fn read_version(&self) -> anyhow::Result<IndexVersionToken> {
            let v = self.remote_version.load(Ordering::SeqCst);
            if self.use_sidecar {
                Ok(IndexVersionToken::Sidecar(IndexVersionSidecar {
                    version: v,
                    archive_object: "full_index.tar.zst".to_string(),
                    sha256: None,
                }))
            } else {
                Ok(IndexVersionToken::Local(v))
            }
        }

        fn load_bundle(&self, version: &IndexVersionToken) -> anyhow::Result<LoadedIndexBundle> {
            self.load_calls.fetch_add(1, Ordering::SeqCst);
            let built_at_secs = self.bundle_version.load(Ordering::SeqCst);
            let published_base_version = match version {
                IndexVersionToken::Sidecar(s) => Some(s.version),
                IndexVersionToken::Local(_) => None,
            };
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
                published_base_version,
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
    async fn reload_index_skips_load_when_version_unchanged() {
        let server = test_server(10);
        let source = FakeIndexSource::new(10, 10);
        reload_index(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.app.current_built_at_secs(), 10);
    }

    #[tokio::test]
    async fn reload_index_swaps_when_remote_version_is_newer() {
        let server = test_server(10);
        let source = FakeIndexSource::new(20, 20);
        reload_index(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.app.current_built_at_secs(), 20);
    }

    #[tokio::test]
    async fn reload_index_ignores_stale_bundle_when_loaded_version_is_not_newer() {
        let server = test_server(10);
        // Local source claims v20, but the loaded bundle turns out to be v10.
        let source = FakeIndexSource::new(20, 10);
        reload_index(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.app.current_built_at_secs(), 10);
    }

    #[tokio::test]
    async fn reload_index_decouples_sidecar_version_from_manifest_built_at_secs() {
        // Sidecar version (105) is strictly greater than manifest.built_at_secs (100).
        // Loading it must record base_version = 105 so subsequent ticks do NOT loop.
        let server = test_server(100);
        let source = FakeIndexSource::with_sidecar(105, 100);

        reload_index(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.app.current_built_at_secs(), 105);

        // Second tick with the same sidecar version must not reload again.
        reload_index(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn reload_index_supports_monotonic_counter_sidecar_versions() {
        // Manifest built_at_secs is a large Unix timestamp, while version.json uses small
        // monotonic counters (1 -> 2). Decoupling lets counter 2 supersede counter 1 cleanly.
        let mut initial = UniquesIndex::minimal_for_test(
            Catalog {
                set: "TEST".to_string(),
                faction_order: vec![],
                families: vec![],
                total_bit_span: 0,
            },
            1_710_000_000,
        );
        initial.core_mut().present_cards = roaring::RoaringBitmap::new();
        let snap = QuerySnapshot::from_parts_with_version(
            Arc::new(initial),
            None,
            Arc::new(BTreeMap::new()),
            Arc::new(crate::formats::FormatIndex::empty()),
            crate::collections::CollectionStore::new(&crate::config::CollectionsSettings::default()),
            Some(1),
        );
        let server = ServerState::for_test(AppState::new(snap));
        assert_eq!(server.app.current_built_at_secs(), 1);

        let source = FakeIndexSource::with_sidecar(2, 1_710_000_500);
        reload_index(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 1);
        assert_eq!(server.app.current_built_at_secs(), 2);

        // Next tick with same counter 2 is a no-op.
        reload_index(&server.app, &server.settings, &source, None)
            .await
            .unwrap();
        assert_eq!(source.load_calls.load(Ordering::SeqCst), 1);
    }
}
