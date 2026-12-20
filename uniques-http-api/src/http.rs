pub(crate) mod admin;
pub mod api;
pub mod state;

use axum::http::HeaderValue;
use axum::Router;
use tower_http::cors::{AllowOrigin, CorsLayer};

pub use state::{AppState, QuerySnapshot, ServerState};

/// Build a [`CorsLayer`] matching the standalone server's CORS policy for `http`.
///
/// An empty `cors_allowed_origins` list enables permissive CORS (`Access-Control-Allow-Origin: *`);
/// a non-empty list restricts allowed origins to those entries.
pub fn cors_layer(http: &crate::config::HttpSettings) -> CorsLayer {
    let origins: Vec<HeaderValue> = http
        .cors_allowed_origins
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .filter_map(|s| HeaderValue::from_str(s).ok())
        .collect();
    if origins.is_empty() {
        CorsLayer::permissive()
    } else {
        CorsLayer::permissive().allow_origin(AllowOrigin::list(origins))
    }
}

pub fn api_router(server: ServerState) -> Router {
    let collections = server.settings.collections.clone();
    let cards = server.settings.cards.clone();
    api::router(&collections, &cards).with_state(server)
}

pub fn internal_reload_router(server: ServerState) -> Router {
    admin::reload_router().with_state(server)
}

pub fn app(server: ServerState) -> Router {
    let collections = server.settings.collections.clone();
    let cards = server.settings.cards.clone();
    let cors = cors_layer(&server.settings.http);
    Router::new()
        .merge(admin::router())
        .merge(api::router(&collections, &cards))
        .layer(cors)
        .with_state(server)
}
