use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::http::ServerState;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HelloResponse {
    pub message: &'static str,
    pub base_version: u64,
    pub overlay_version: u64,
}

pub async fn healthz(State(server): State<ServerState>) -> Json<HelloResponse> {
    let snapshot = server.app.snapshot();
    Json(HelloResponse {
        message: "Hello World",
        base_version: snapshot.base_version,
        overlay_version: snapshot.overlay_version,
    })
}

#[derive(Debug, Default, Deserialize)]
pub struct ReloadQuery {
    #[serde(default)]
    pub wait: Option<String>,
}

fn parse_wait_flag(raw: Option<&str>) -> Result<bool, StatusCode> {
    match raw.map(str::trim) {
        None | Some("") => Ok(false),
        Some(v) if v.eq_ignore_ascii_case("true") || v == "1" => Ok(true),
        Some(v) if v.eq_ignore_ascii_case("false") || v == "0" => Ok(false),
        Some(_) => Err(StatusCode::BAD_REQUEST),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReloadResponse {
    reloaded: bool,
    base_version: u64,
    overlay_version: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReloadTimeoutResponse {
    error: &'static str,
    base_version: u64,
    overlay_version: u64,
}

/// `POST /internal/reload`: ask the serialized reload task to check the published index and
/// overlay now, instead of at its next poll.
///
/// - Default (no `wait` or `?wait=false`): answers `202 Accepted` immediately; requests received
///   while a check is running are merged into one more check.
/// - `?wait=true` (or `?wait=1`): waits up to `server.reload_wait_timeout` (30s) for a reload pass
///   that started *after* this request arrived to finish, returning `200 OK` with
///   `{"reloaded": true, "baseVersion": ..., "overlayVersion": ...}`, or `504 Gateway Timeout` on
///   timeout.
pub async fn request_reload(
    State(server): State<ServerState>,
    headers: HeaderMap,
    Query(query): Query<ReloadQuery>,
) -> Response {
    let expected = server.settings.index.reload.api_key.trim();
    if expected.is_empty() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let provided = headers.get("x-api-key").map_or(&b""[..], |v| v.as_bytes());
    // Comparing digests keeps the comparison time independent of the key.
    if Sha256::digest(provided) != Sha256::digest(expected) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let wait = match parse_wait_flag(query.wait.as_deref()) {
        Ok(wait) => wait,
        Err(status) => return status.into_response(),
    };
    let target = server.reload.trigger();
    if !wait {
        return StatusCode::ACCEPTED.into_response();
    }
    match server
        .reload
        .wait_completed(target, server.reload_wait_timeout)
        .await
    {
        Ok(()) => {
            let snapshot = server.app.snapshot();
            (
                StatusCode::OK,
                Json(ReloadResponse {
                    reloaded: true,
                    base_version: snapshot.base_version,
                    overlay_version: snapshot.overlay_version,
                }),
            )
                .into_response()
        }
        Err(_) => {
            let snapshot = server.app.snapshot();
            (
                StatusCode::GATEWAY_TIMEOUT,
                Json(ReloadTimeoutResponse {
                    error: "reload_timeout",
                    base_version: snapshot.base_version,
                    overlay_version: snapshot.overlay_version,
                }),
            )
                .into_response()
        }
    }
}
