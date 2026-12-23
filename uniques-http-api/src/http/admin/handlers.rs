use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::http::ServerState;

#[derive(Serialize)]
pub struct HelloResponse {
    pub message: &'static str,
}

pub async fn healthz() -> Json<HelloResponse> {
    Json(HelloResponse {
        message: "Hello World",
    })
}

/// `POST /internal/reload`: ask the reload task to check the published index and overlay now,
/// instead of at its next poll. Answers `202` without waiting; requests received while a check is
/// running are merged into one more check.
pub async fn request_reload(State(server): State<ServerState>, headers: HeaderMap) -> StatusCode {
    let expected = server.settings.index.reload.api_key.trim();
    if expected.is_empty() {
        return StatusCode::NOT_FOUND;
    }
    let provided = headers.get("x-api-key").map_or(&b""[..], |v| v.as_bytes());
    // Comparing digests keeps the comparison time independent of the key.
    if Sha256::digest(provided) != Sha256::digest(expected) {
        return StatusCode::UNAUTHORIZED;
    }
    server.reload_requests.notify_one();
    StatusCode::ACCEPTED
}
