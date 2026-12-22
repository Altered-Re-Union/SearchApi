use serde::Serialize;

// --- Response bodies ---

/// `GET /api/v2/effects/filtered` response body.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectsFilteredResponse {
    /// Echo of the `editing=<part>:<slot>` request param.
    pub editing: String,
    /// idGds of the edited part that still yield an existing ability under the current filters.
    pub id_gds: Vec<u32>,
}
