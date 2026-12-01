pub mod health;

use axum::{Json, Router, routing::get};
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(paths(health::live))]
struct ApiDoc;

pub fn router() -> Router {
    Router::new()
        .route("/health/live", get(health::live))
        .route("/openapi.json", get(openapi))
}

async fn openapi() -> Json<utoipa::openapi::OpenApi> {
    Json(ApiDoc::openapi())
}
