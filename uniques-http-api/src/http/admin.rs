mod handlers;

use axum::{
    routing::{get, post},
    Router,
};

use crate::http::ServerState;

pub fn reload_router() -> Router<ServerState> {
    Router::new().route("/internal/reload", post(handlers::internal_reload))
}

pub fn router() -> Router<ServerState> {
    Router::new()
        .route("/healthz", get(handlers::healthz))
        .merge(reload_router())
}
