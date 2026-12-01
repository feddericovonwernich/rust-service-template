#[allow(dead_code)]
#[path = "adapters/outbound/postgres/mod.rs"]
pub mod postgres;
#[allow(dead_code)]
#[path = "application/outbox_dispatch.rs"]
pub mod outbox_dispatch;

use axum::Router;

use crate::{config::Config, http, telemetry::Telemetry};

pub fn router() -> Router {
    http::router()
}

pub async fn serve(config: Config, telemetry: Telemetry) -> Result<(), Box<dyn std::error::Error>> {
    let result = async {
        let _pool = postgres::connect(&config.database_url).await?;
        let listener = tokio::net::TcpListener::bind(config.bind_address).await?;
        axum::serve(listener, router())
            .with_graceful_shutdown(shutdown_signal())
            .await?;
        Ok(())
    }
    .await;
    telemetry.shutdown();
    result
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
