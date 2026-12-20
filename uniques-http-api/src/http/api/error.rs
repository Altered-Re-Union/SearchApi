use std::sync::Arc;

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

use crate::http::{AppState, QuerySnapshot};
use crate::index::QueryError;

#[derive(Debug)]
pub(crate) struct ApiError(
    pub(crate) StatusCode,
    #[allow(dead_code)]
    pub(crate) Json<Value>,
    Option<&'static str>,
);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self.2 {
            Some(retry_after) => (
                self.0,
                [(header::RETRY_AFTER, retry_after)],
                self.1,
            )
                .into_response(),
            None => (self.0, self.1).into_response(),
        }
    }
}

pub(crate) type ApiResult<T> = Result<T, ApiError>;

pub(crate) fn index_warming_up() -> ApiError {
    ApiError(
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({ "error": "index_warming_up" })),
        Some("2"),
    )
}

pub(crate) fn require_snapshot(app: &AppState) -> ApiResult<Arc<QuerySnapshot>> {
    app.snapshot().ok_or_else(index_warming_up)
}

pub(crate) fn bad_request(message: impl Into<String>) -> ApiError {
    ApiError(
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": message.into() })),
        None,
    )
}

pub(crate) fn not_found(message: impl Into<String>) -> ApiError {
    ApiError(
        StatusCode::NOT_FOUND,
        Json(json!({ "error": message.into() })),
        None,
    )
}

pub(crate) fn map_query_error(err: QueryError) -> ApiError {
    bad_request(err.message())
}

pub(crate) fn internal_server_error(message: impl Into<String>) -> ApiError {
    ApiError(
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": message.into() })),
        None,
    )
}

pub(crate) fn collection_not_loaded(collection_id: String) -> ApiError {
    ApiError(
        StatusCode::UNPROCESSABLE_ENTITY,
        Json(json!({
            "error": "collection_not_loaded",
            "collection": collection_id,
        })),
        None,
    )
}
