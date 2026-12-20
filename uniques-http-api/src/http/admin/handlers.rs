use std::sync::Arc;

use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::http::{AppState, ServerState};
use crate::index::{reload_full_locked, reload_nonunique_once};

#[derive(Serialize)]
pub struct HelloResponse {
    pub message: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReloadResponse {
    pub reloaded: bool,
    pub previous_version: u64,
    pub current_version: u64,
}

pub async fn healthz() -> Json<HelloResponse> {
    Json(HelloResponse {
        message: "Hello World",
    })
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let a_hash = Sha256::digest(a);
    let b_hash = Sha256::digest(b);
    let mut diff = 0u8;
    for (x, y) in a_hash.iter().zip(b_hash.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

struct WaiterResetGuard {
    app: Arc<AppState>,
    armed: bool,
}

impl WaiterResetGuard {
    fn new(app: Arc<AppState>) -> Self {
        Self { app, armed: true }
    }

    fn disarm_and_clear(&mut self) {
        if self.armed {
            self.armed = false;
            self.app.clear_full_reload_waiter();
        }
    }
}

impl Drop for WaiterResetGuard {
    fn drop(&mut self) {
        if self.armed {
            self.app.clear_full_reload_waiter();
        }
    }
}

fn spawn_full_reload(server: &ServerState) {
    let Some(full_source) = server.reload_source.clone() else {
        return;
    };
    if !server.app.try_claim_full_reload_waiter() {
        return;
    }
    let app = Arc::clone(&server.app);
    let settings = Arc::clone(&server.settings);
    let nu_source = server.nonunique_source.clone();
    tokio::spawn(async move {
        let mut reset = WaiterResetGuard::new(Arc::clone(&app));
        let reload_guard = app.lock_full_reload().await;
        reset.disarm_and_clear();
        if let Err(err) = reload_full_locked(
            &app,
            &settings,
            &full_source,
            nu_source.as_ref(),
            &reload_guard,
        )
        .await
        {
            tracing::error!("internal_reload full index failed: {err:#}");
        }
    });
}

pub async fn internal_reload(
    State(server): State<ServerState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let Some(expected) = server.settings.reload_api_key() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let provided = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("");
    if !constant_time_eq(provided.as_bytes(), expected.as_bytes()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }

    if !server.app.is_ready() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "2")],
            Json(json!({ "error": "index_warming_up" })),
        )
            .into_response();
    }

    let previous_version = server.app.current_nonunique_version();
    let response = match server.nonunique_source.as_ref() {
        None => (
            StatusCode::OK,
            Json(ReloadResponse {
                reloaded: false,
                previous_version,
                current_version: previous_version,
            }),
        )
            .into_response(),
        Some(source) => match reload_nonunique_once(&server.app, &server.settings, source).await {
            Ok(Some((old_v, new_v))) => (
                StatusCode::OK,
                Json(ReloadResponse {
                    reloaded: true,
                    previous_version: old_v,
                    current_version: new_v,
                }),
            )
                .into_response(),
            Ok(None) => (
                StatusCode::OK,
                Json(ReloadResponse {
                    reloaded: false,
                    previous_version,
                    current_version: server.app.current_nonunique_version(),
                }),
            )
                .into_response(),
            Err(err) => {
                tracing::error!("internal_reload failed: {err:#}");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": "reload failed" })),
                )
                    .into_response()
            }
        },
    };

    // Always schedule at most one coalesced full-index reload check (even if the overlay reload failed).
    spawn_full_reload(&server);
    response
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use axum::{http::StatusCode, routing::get, Router};
    use index_core::catalog::Catalog;
    use tokio::net::TcpListener;

    use crate::http::{app, AppState, ServerState};
    use crate::index::{
        AnyIndexSource, HttpIndexClient, HttpIndexSource, HttpNonUniqueSource,
        NonUniqueOverlaySource, UniquesIndex,
    };

    fn test_server_with_reload(mock_addr: std::net::SocketAddr) -> ServerState {
        let index = UniquesIndex::minimal_for_test(
            Catalog {
                set: "TEST".to_string(),
                faction_order: vec![],
                families: vec![],
                total_bit_span: 0,
            },
            1,
        );
        let mut server = ServerState::for_test(AppState::new_with_index(index));
        let mut settings = (*server.settings).clone();
        settings.index.reload.api_key = Some("test-key".to_string());
        server.settings = Arc::new(settings);
        let client = HttpIndexClient::new(format!("http://{mock_addr}/search/full_index.tar.zst"));
        server.reload_source = Some(AnyIndexSource::Http(HttpIndexSource::new(client)));
        server
    }

    #[tokio::test]
    async fn internal_reload_returns_200_and_triggers_background_full_reload_check() {
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let tx = Arc::new(std::sync::Mutex::new(Some(tx)));
        let mock = Router::new().route(
            "/search/version.json",
            get(move || {
                let tx = Arc::clone(&tx);
                async move {
                    if let Some(sender) = tx.lock().unwrap().take() {
                        let _ = sender.send(());
                    }
                    StatusCode::NOT_FOUND
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mock_server = tokio::spawn(async move {
            let _ = axum::serve(listener, mock).await;
        });

        let server = test_server_with_reload(addr);
        let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_addr = api_listener.local_addr().unwrap();
        let api_server = tokio::spawn(async move {
            let _ = axum::serve(api_listener, app(server)).await;
        });

        let resp = tokio::task::spawn_blocking(move || {
            reqwest::blocking::Client::new()
                .post(format!("http://{api_addr}/internal/reload"))
                .header("x-api-key", "test-key")
                .send()
                .unwrap()
        })
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = tokio::task::spawn_blocking(move || {
            serde_json::from_slice(&resp.bytes().unwrap()).unwrap()
        })
        .await
        .unwrap();
        assert_eq!(body["reloaded"], false);

        tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("background full reload should probe version.json")
            .expect("oneshot sender should fire");

        api_server.abort();
        mock_server.abort();
    }

    #[tokio::test]
    async fn internal_reload_still_triggers_full_reload_check_when_nonunique_fails() {
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let tx = Arc::new(std::sync::Mutex::new(Some(tx)));
        let mock = Router::new()
            .route(
                "/search/nonunique_version.json",
                get(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
            )
            .route(
                "/search/version.json",
                get(move || {
                    let tx = Arc::clone(&tx);
                    async move {
                        if let Some(sender) = tx.lock().unwrap().take() {
                            let _ = sender.send(());
                        }
                        StatusCode::NOT_FOUND
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mock_server = tokio::spawn(async move {
            let _ = axum::serve(listener, mock).await;
        });

        let mut server = test_server_with_reload(addr);
        server.nonunique_source = Some(NonUniqueOverlaySource::Http(HttpNonUniqueSource::new(
            format!("http://{addr}/search"),
        )));
        let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_addr = api_listener.local_addr().unwrap();
        let api_server = tokio::spawn(async move {
            let _ = axum::serve(api_listener, app(server)).await;
        });

        let resp = tokio::task::spawn_blocking(move || {
            reqwest::blocking::Client::new()
                .post(format!("http://{api_addr}/internal/reload"))
                .header("x-api-key", "test-key")
                .send()
                .unwrap()
        })
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body: serde_json::Value = tokio::task::spawn_blocking(move || {
            serde_json::from_slice(&resp.bytes().unwrap()).unwrap()
        })
        .await
        .unwrap();
        assert_eq!(body, serde_json::json!({ "error": "reload failed" }));

        tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("background full reload should still probe version.json after overlay failure")
            .expect("oneshot sender should fire");

        api_server.abort();
        mock_server.abort();
    }

    #[test]
    fn constant_time_eq_handles_matching_mismatching_and_different_lengths() {
        assert!(super::constant_time_eq(b"secret-key", b"secret-key"));
        assert!(super::constant_time_eq(b"", b""));
        assert!(!super::constant_time_eq(b"secret-key", b"secret-kex"));
        assert!(!super::constant_time_eq(b"short", b"much-longer-secret-key"));
        assert!(!super::constant_time_eq(b"", b"non-empty"));
        assert!(!super::constant_time_eq(b"prefix", b"prefix-extra"));
    }
}
