#[allow(dead_code)]
#[path = "../src/config.rs"]
mod config;
#[path = "../src/http/mod.rs"]
mod http;
#[allow(dead_code)]
#[path = "../src/startup.rs"]
mod startup;
#[allow(dead_code)]
#[path = "../src/telemetry.rs"]
mod telemetry;

use axum::{body::{Body, to_bytes}, http::Request};
use tower::ServiceExt;

#[tokio::test]
async fn liveness_endpoint_returns_ok() {
    let response = startup::router()
        .oneshot(Request::builder().uri("/health/live").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    assert_eq!(to_bytes(response.into_body(), usize::MAX).await.unwrap(), "ok");
}

#[tokio::test]
async fn openapi_document_lists_the_liveness_route() {
    let response = startup::router()
        .oneshot(
            Request::builder()
                .uri("/openapi.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let document = String::from_utf8(body.to_vec()).unwrap();
    assert!(document.contains(r#""/health/live""#));
}
