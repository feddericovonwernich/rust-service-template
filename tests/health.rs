use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use service::startup::{self, postgres::connect, rabbitmq::RabbitMqPublisher};
use testcontainers::{GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner};
use tower::ServiceExt;

async fn dependencies() -> (
    sqlx::PgPool,
    RabbitMqPublisher,
    testcontainers::ContainerAsync<GenericImage>,
    testcontainers::ContainerAsync<GenericImage>,
) {
    let database = GenericImage::new("postgres", "17.2-alpine")
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_DB", "service")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_USER", "postgres")
        .start()
        .await
        .expect("PostgreSQL container starts");
    let database_port = database
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port is mapped");
    let pool = connect(&format!(
        "postgres://postgres:postgres@127.0.0.1:{database_port}/service"
    ))
    .await
    .expect("database migrations run");

    let rabbitmq = GenericImage::new("rabbitmq", "4.1-management-alpine")
        .with_wait_for(WaitFor::message_on_stdout("Server startup complete"))
        .start()
        .await
        .expect("RabbitMQ container starts");
    let rabbitmq_port = rabbitmq
        .get_host_port_ipv4(5672)
        .await
        .expect("RabbitMQ port is mapped");
    let management_port = rabbitmq
        .get_host_port_ipv4(15672)
        .await
        .expect("management port mapped");
    reqwest::Client::new()
        .put(format!("http://127.0.0.1:{management_port}/api/policies/%2F/retry"))
        .basic_auth("guest", Some("guest"))
        .json(&serde_json::json!({"pattern": "^service\\..*\\.messages\\.retry$", "apply-to": "quorum_queues", "definition": {"dead-letter-strategy": "at-least-once", "overflow": "reject-publish", "dead-letter-exchange": ""}}))
        .send().await.expect("policy request").error_for_status().expect("policy installed");
    let publisher = RabbitMqPublisher::connect(
        &format!("amqp://127.0.0.1:{rabbitmq_port}/%2f"),
        &format!("http://guest:guest@127.0.0.1:{management_port}"),
        "health",
        &[],
    )
    .await
    .expect("RabbitMQ publisher connects");

    (pool, publisher, database, rabbitmq)
}

async fn readiness_status(router: axum::Router) -> StatusCode {
    router
        .oneshot(
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .expect("readiness request is valid"),
        )
        .await
        .expect("router responds")
        .status()
}

#[tokio::test]
async fn liveness_endpoint_returns_ok() {
    let (pool, publisher, _database, _rabbitmq) = dependencies().await;
    let response = startup::router(pool, publisher)
        .oneshot(
            Request::builder()
                .uri("/health/live")
                .body(Body::empty())
                .expect("liveness request is valid"),
        )
        .await
        .expect("router responds");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body reads"),
        "ok"
    );
}

#[tokio::test]
async fn readiness_returns_ok_when_postgresql_and_rabbitmq_are_healthy() {
    let (pool, publisher, _database, _rabbitmq) = dependencies().await;

    assert_eq!(
        readiness_status(startup::router(pool, publisher)).await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn readiness_returns_service_unavailable_when_postgresql_is_unavailable() {
    let (pool, publisher, _database, _rabbitmq) = dependencies().await;
    let router = startup::router(pool.clone(), publisher);
    pool.close().await;

    assert_eq!(
        readiness_status(router).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn readiness_returns_service_unavailable_when_rabbitmq_is_unavailable() {
    let (pool, publisher, _database, _rabbitmq) = dependencies().await;
    let router = startup::router(pool, publisher.clone());
    publisher.close().await.expect("RabbitMQ connection closes");

    assert_eq!(
        readiness_status(router).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn openapi_document_lists_the_liveness_route() {
    let (pool, publisher, _database, _rabbitmq) = dependencies().await;
    let response = startup::router(pool, publisher)
        .oneshot(
            Request::builder()
                .uri("/openapi.json")
                .body(Body::empty())
                .expect("OpenAPI request is valid"),
        )
        .await
        .expect("router responds");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body reads");
    let document = String::from_utf8(body.to_vec()).expect("OpenAPI is UTF-8");
    assert!(document.contains(r#""/health/live""#));
    assert!(document.contains(r#""/health/ready""#));
}
