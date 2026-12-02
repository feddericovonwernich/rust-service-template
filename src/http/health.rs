use axum::{extract::State, http::StatusCode};
use sqlx::PgPool;

use crate::startup::rabbitmq::RabbitMqPublisher;

#[derive(Clone)]
pub struct Readiness {
    database: PgPool,
    rabbitmq: RabbitMqPublisher,
}

impl Readiness {
    pub fn new(database: PgPool, rabbitmq: RabbitMqPublisher) -> Self {
        Self { database, rabbitmq }
    }
}
#[utoipa::path(
    get,
    path = "/health/live",
    responses((status = 200, description = "Service is live"))
)]
pub async fn live() -> (StatusCode, &'static str) {
    (StatusCode::OK, "ok")
}

#[utoipa::path(
    get,
    path = "/health/ready",
    responses(
        (status = 200, description = "Required dependencies are ready"),
        (status = 503, description = "A required dependency is unavailable")
    )
)]
pub async fn ready(State(readiness): State<Readiness>) -> (StatusCode, &'static str) {
    if readiness.database.acquire().await.is_ok() && readiness.rabbitmq.is_connected() {
        (StatusCode::OK, "ok")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "unavailable")
    }
}
