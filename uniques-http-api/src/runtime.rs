use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use tokio::task::JoinHandle;

use crate::config::Settings;
use crate::formats::spawn_formats_hot_reload_task;
use crate::http::{AppState, QuerySnapshot, ServerState};
use crate::index::{
    build_reload_source, load_initial_snapshot, reload_nonunique_once, spawn_hot_reload_task,
    spawn_nonunique_hot_reload_task, NonUniqueOverlaySource,
};

const INITIAL_RETRY_BACKOFF: Duration = Duration::from_secs(2);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(30);

/// Shared async runtime handle for both the standalone `uniques-http-api` binary and embedded host
/// servers.
///
/// Owns an [`AppState::new_warming`] instance, loads the initial snapshot on Tokio's blocking pool
/// with exponential retry backoff, applies the startup non-unique overlay, and spawns configured
/// non-unique, full-index, and formats hot-reload loops. Calling [`SearchRuntime::shutdown`]
/// cancels the warmup loop and all spawned reload tasks.
#[derive(Clone)]
pub struct SearchRuntime {
    server: Arc<ServerState>,
    stopped: Arc<AtomicBool>,
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl fmt::Debug for SearchRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let tracked_tasks = self
            .tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len();
        f.debug_struct("SearchRuntime")
            .field("ready", &self.is_ready())
            .field("stopped", &self.stopped.load(Ordering::Acquire))
            .field("tracked_tasks", &tracked_tasks)
            .finish()
    }
}

impl SearchRuntime {
    /// Validate `settings`, initialize a warming [`AppState`], and immediately spawn background
    /// index warmup plus configured hot-reload loops on the current Tokio runtime.
    pub fn start(settings: Settings) -> Result<Self> {
        Self::start_with_backoff(settings, INITIAL_RETRY_BACKOFF, MAX_RETRY_BACKOFF)
    }

    pub(crate) fn start_with_backoff(
        settings: Settings,
        initial_backoff: Duration,
        max_backoff: Duration,
    ) -> Result<Self> {
        settings.validate()?;
        let settings = Arc::new(settings);
        let reload_source = build_reload_source(&settings)?;
        let nonunique_source = NonUniqueOverlaySource::from_settings(&settings)?;
        let app = Arc::new(AppState::new_warming());
        let server = Arc::new(ServerState {
            app,
            settings,
            nonunique_source,
            reload_source,
        });

        let runtime = Self {
            server,
            stopped: Arc::new(AtomicBool::new(false)),
            tasks: Arc::new(Mutex::new(Vec::new())),
        };
        runtime.spawn_supervisor(initial_backoff, max_backoff);
        Ok(runtime)
    }

    fn push_task_if_running(&self, handle: JoinHandle<()>) {
        let mut guard = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        if self.stopped.load(Ordering::Acquire) {
            handle.abort();
        } else {
            guard.push(handle);
        }
    }

    fn spawn_supervisor(&self, initial_backoff: Duration, max_backoff: Duration) {
        let rt = self.clone();
        let handle = tokio::spawn(async move {
            let server = Arc::clone(&rt.server);
            let mut backoff = initial_backoff;
            loop {
                if rt.stopped.load(Ordering::Acquire) {
                    return;
                }
                let settings_clone = Arc::clone(&server.settings);
                let reload_src_clone = server.reload_source.clone();
                let load_res = tokio::task::spawn_blocking(move || {
                    load_initial_snapshot(&settings_clone, reload_src_clone.as_ref())
                })
                .await;

                if rt.stopped.load(Ordering::Acquire) {
                    return;
                }

                match load_res {
                    Ok(Ok(snapshot)) => {
                        let installed = server.app.install_initial_snapshot(snapshot);
                        tracing::info!(
                            installed,
                            built_at_secs = server.app.current_built_at_secs(),
                            "SearchApi index warmup complete"
                        );
                        break;
                    }
                    Ok(Err(err)) => {
                        tracing::error!(
                            error = %err,
                            retry_in_ms = backoff.as_millis() as u64,
                            "SearchApi initial index load failed; retrying"
                        );
                    }
                    Err(join_err) => {
                        tracing::error!(
                            error = %join_err,
                            retry_in_ms = backoff.as_millis() as u64,
                            "SearchApi warmup task panicked; retrying"
                        );
                    }
                }
                tokio::time::sleep(backoff).await;
                backoff = backoff.saturating_mul(2).min(max_backoff);
            }

            if rt.stopped.load(Ordering::Acquire) {
                return;
            }

            if let Some(ref nu_source) = server.nonunique_source {
                if let Err(err) =
                    reload_nonunique_once(&server.app, &server.settings, nu_source).await
                {
                    tracing::warn!(error = %err, "nonunique startup overlay skipped");
                }
                if rt.stopped.load(Ordering::Acquire) {
                    return;
                }
                if let Some(interval_secs) = server.settings.nonunique_reload_interval_secs() {
                    rt.push_task_if_running(spawn_nonunique_hot_reload_task(
                        Arc::clone(&server.app),
                        Arc::clone(&server.settings),
                        nu_source.clone(),
                        interval_secs,
                    ));
                }
            }

            if server.settings.index.reload.enabled
                && let Some(ref source) = server.reload_source
            {
                match server.settings.index.reload.interval_secs() {
                    Ok(interval_secs) => {
                        rt.push_task_if_running(spawn_hot_reload_task(
                            Arc::clone(&server.app),
                            Arc::clone(&server.settings),
                            source.clone(),
                            server.nonunique_source.clone(),
                            interval_secs,
                        ));
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "index hot-reload interval invalid");
                    }
                }
            }

            if let Some(interval_secs) = server
                .settings
                .formats
                .as_ref()
                .and_then(|f| f.reload_interval_secs())
            {
                rt.push_task_if_running(spawn_formats_hot_reload_task(
                    Arc::clone(&server.app),
                    Arc::clone(&server.settings),
                    interval_secs,
                ));
            }
        });
        self.push_task_if_running(handle);
    }

    pub fn server(&self) -> Arc<ServerState> {
        Arc::clone(&self.server)
    }

    pub fn server_state(&self) -> ServerState {
        (*self.server).clone()
    }

    pub fn app(&self) -> Arc<AppState> {
        Arc::clone(&self.server.app)
    }

    pub fn settings(&self) -> Arc<Settings> {
        Arc::clone(&self.server.settings)
    }

    pub fn is_ready(&self) -> bool {
        self.server.app.is_ready()
    }

    pub fn snapshot(&self) -> Option<Arc<QuerySnapshot>> {
        self.server.app.snapshot()
    }

    pub fn install_initial_snapshot(&self, snapshot: QuerySnapshot) -> bool {
        self.server.app.install_initial_snapshot(snapshot)
    }

    /// Stop background warmup and abort all tracked hot-reload tasks. Safe to call multiple times.
    pub fn shutdown(&self) {
        let mut guard = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        self.stopped.store(true, Ordering::Release);
        for handle in guard.drain(..) {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;
    use std::sync::atomic::AtomicUsize;

    use axum::{http::StatusCode, routing::get, Router};
    use tokio::net::TcpListener;

    use super::*;
    use crate::config::{HttpIndexSettings, IndexSettings, IndexSourceKind, ReloadSettings};

    const FIXTURE_INDEX: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/minimal_index");

    fn pack_fixture_archive() -> Vec<u8> {
        let mut tar_bytes = Vec::new();
        {
            let encoder = zstd::Encoder::new(&mut tar_bytes, 0).unwrap();
            let mut builder = tar::Builder::new(encoder);
            for entry in fs::read_dir(Path::new(FIXTURE_INDEX)).unwrap() {
                let path = entry.unwrap().path();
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
        tar_bytes
    }

    #[tokio::test]
    async fn start_warms_up_retries_transient_failure_and_shuts_down_cleanly() {
        let archive = Arc::new(pack_fixture_archive());
        let archive_hits = Arc::new(AtomicUsize::new(0));
        let hits = Arc::clone(&archive_hits);
        let mock = Router::new()
            .route("/index/version.json", get(|| async { StatusCode::NOT_FOUND }))
            .route(
                "/index/full_index.tar.zst",
                get(move || {
                    let hits = Arc::clone(&hits);
                    let archive = Arc::clone(&archive);
                    async move {
                        if hits.fetch_add(1, Ordering::SeqCst) == 0 {
                            return (StatusCode::SERVICE_UNAVAILABLE, Vec::new());
                        }
                        (StatusCode::OK, (*archive).clone())
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, mock).await;
        });

        let settings = Settings {
            index: IndexSettings {
                source: IndexSourceKind::Http,
                http: HttpIndexSettings {
                    url: format!("http://{addr}/index/full_index.tar.zst"),
                    cache_dir: None,
                },
                reload: ReloadSettings {
                    enabled: true,
                    interval_secs: Some(60),
                    api_key: Some("super-secret".to_string()),
                },
                ..IndexSettings::default()
            },
            ..Settings::default()
        };

        let rt = SearchRuntime::start_with_backoff(
            settings,
            Duration::from_millis(10),
            Duration::from_millis(50),
        )
        .expect("runtime starts");
        assert!(!format!("{rt:?}").contains("super-secret"));

        tokio::time::timeout(Duration::from_secs(5), async {
            while !rt.is_ready() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("runtime should become ready after retry");

        assert!(rt.snapshot().is_some());
        assert!(rt.server().app.is_ready());
        assert!(rt.server_state().app.is_ready());
        assert!(archive_hits.load(Ordering::SeqCst) >= 2);

        rt.shutdown();
        let tracked = rt.tasks.lock().unwrap().len();
        assert_eq!(tracked, 0);

        server.abort();
    }

    #[tokio::test]
    async fn start_rejects_invalid_settings_before_spawning() {
        let settings = Settings::default(); // Disk source without index.path
        assert!(SearchRuntime::start(settings).is_err());
    }
}
