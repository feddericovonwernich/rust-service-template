use axum::http::StatusCode;

#[utoipa::path(
    get,
    path = "/health/live",
    responses((status = 200, description = "Service is live"))
)]
pub async fn live() -> (StatusCode, &'static str) {
    (StatusCode::OK, "ok")
}
