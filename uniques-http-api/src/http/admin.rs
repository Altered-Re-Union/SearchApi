mod handlers;

use axum::{
    routing::{get, post},
    Router,
};

use crate::http::ServerState;

pub fn public_router() -> Router<ServerState> {
    Router::new().route("/healthz", get(handlers::healthz))
}

pub fn internal_router() -> Router<ServerState> {
    Router::new().route("/internal/reload", post(handlers::request_reload))
}
