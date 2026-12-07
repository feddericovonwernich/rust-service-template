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

use std::error::Error;

use axum::Router;
use sqlx::PgPool;

use crate::{
    config::Config,
    http,
    startup::{
        message_handler::MessageHandler,
        messaging::{PostgresUnitOfWorkFactory, RabbitMqConsumer},
    },
    telemetry::Telemetry,
};

pub fn router(pool: PgPool, publisher: rabbitmq::RabbitMqPublisher) -> Router {
    http::router(http::health::Readiness::new(pool, publisher))
}

/// Starts HTTP and outbox delivery only. A service must opt into consuming by
/// supplying its real handler to `serve_with_consumer`.
pub async fn serve(config: Config, telemetry: Telemetry) -> Result<(), Box<dyn Error>> {
    let result = async {
        let pool = postgres::connect(&config.database_url).await?;
        let publisher = rabbitmq::RabbitMqPublisher::connect(
            &config.rabbitmq_url,
            &config.rabbitmq_management_url,
            &config.service_identity,
            &config.event_bindings,
        )
        .await?;
        let listener = tokio::net::TcpListener::bind(config.bind_address).await?;
        let app = router(pool.clone(), publisher.clone());
        let http = async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await
        };
        tokio::pin!(http);
        tokio::select! {
            result = dispatch_outbox(pool, publisher) => result?,
            result = &mut http => result?,
        }
        Ok(())
    }
    .await;
    telemetry.shutdown();
    result
}

/// Starts the service with a real application message handler.
///
/// Worker failures win the supervision race and terminate the process instead
/// of being detached or retried in a hot loop.
#[allow(dead_code)]
pub async fn serve_with_consumer<Handler, Factory>(
    config: Config,
    telemetry: Telemetry,
    handler: Handler,
    unit_of_work_factory: Factory,
) -> Result<(), Box<dyn Error>>
where
    Factory: PostgresUnitOfWorkFactory,
    for<'transaction> Handler: MessageHandler<Factory::UnitOfWork<'transaction>>,
{
    let result = async {
        let pool = postgres::connect(&config.database_url).await?;
        let publisher = rabbitmq::RabbitMqPublisher::connect(
            &config.rabbitmq_url,
            &config.rabbitmq_management_url,
            &config.service_identity,
            &config.event_bindings,
        )
        .await?;
        let consumer = RabbitMqConsumer::connect(
            &config.rabbitmq_url,
            &config.rabbitmq_management_url,
            &config.service_identity,
            &config.event_bindings,
            pool.clone(),
            unit_of_work_factory,
        )
        .await?;
        let listener = tokio::net::TcpListener::bind(config.bind_address).await?;
        let app = router(pool.clone(), publisher.clone());
        let http = async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await
        };
        tokio::pin!(http);
        tokio::select! {
            result = dispatch_outbox(pool, publisher) => result?,
            result = consumer.consume_loop(&handler) => result?,
            result = &mut http => result?,
        }
        Ok(())
    }
    .await;
    telemetry.shutdown();
    result
}

pub async fn redrive_dead_letters(config: &Config) -> Result<usize, Box<dyn Error>> {
    let publisher = rabbitmq::RabbitMqPublisher::connect(
        &config.rabbitmq_url,
        &config.rabbitmq_management_url,
        &config.service_identity,
        &config.event_bindings,
    )
    .await?;
    Ok(publisher.redrive_dead_letters().await?)
}

async fn dispatch_outbox(
    pool: PgPool,
    publisher: rabbitmq::RabbitMqPublisher,
) -> Result<(), Box<dyn Error>> {
    loop {
        let mut transaction = pool.begin().await?;
        let dispatched = postgres::OutboxStore::dispatch_next(&mut transaction, &publisher)
            .await
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        transaction.commit().await?;
        if !dispatched {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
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
