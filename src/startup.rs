#[allow(dead_code)]
#[path = "application/message_handler.rs"]
pub mod message_handler;
#[allow(dead_code)]
#[path = "adapters/inbound/messaging/mod.rs"]
pub mod messaging;
#[allow(dead_code)]
#[path = "application/outbox_dispatch.rs"]
pub mod outbox_dispatch;
#[allow(dead_code)]
#[path = "adapters/outbound/postgres/mod.rs"]
pub mod postgres;
#[allow(dead_code)]
#[path = "adapters/outbound/rabbitmq/mod.rs"]
pub mod rabbitmq;

use axum::Router;
use sqlx::PgPool;

use crate::{config::Config, http, telemetry::Telemetry};

pub fn router(pool: PgPool, publisher: rabbitmq::RabbitMqPublisher) -> Router {
    http::router(http::health::Readiness::new(pool, publisher))
}

pub async fn serve(config: Config, telemetry: Telemetry) -> Result<(), Box<dyn std::error::Error>> {
    let result = async {
        let pool = postgres::connect(&config.database_url).await?;
        let publisher = rabbitmq::RabbitMqPublisher::connect(&config.rabbitmq_url).await?;
        tokio::spawn(dispatch_outbox(pool.clone(), publisher.clone()));
        let listener = tokio::net::TcpListener::bind(config.bind_address).await?;
        axum::serve(listener, router(pool, publisher))
            .with_graceful_shutdown(shutdown_signal())
            .await?;
        Ok(())
    }
    .await;
    telemetry.shutdown();
    result
}

pub async fn redrive_dead_letters(config: &Config) -> Result<usize, Box<dyn std::error::Error>> {
    let publisher = rabbitmq::RabbitMqPublisher::connect(&config.rabbitmq_url).await?;
    Ok(publisher.redrive_dead_letters().await?)
}

async fn dispatch_outbox(pool: PgPool, publisher: rabbitmq::RabbitMqPublisher) {
    loop {
        let result = async {
            let mut transaction = pool.begin().await?;
            let dispatched =
                postgres::OutboxStore::dispatch_next(&mut transaction, &publisher).await?;
            transaction.commit().await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(dispatched)
        }
        .await;
        if matches!(result, Ok(false)) {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
}

async fn shutdown_signal() {
    let interrupt = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install SIGINT handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(unix)]
    tokio::select! {
        _ = interrupt => {},
        _ = terminate => {},
    }

    #[cfg(not(unix))]
    interrupt.await;
}
