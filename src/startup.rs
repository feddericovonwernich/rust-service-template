use std::io;

use axum::Router;

use crate::{config::Config, http, telemetry::Telemetry};

pub fn router() -> Router {
    http::router()
}

pub async fn serve(config: Config, telemetry: Telemetry) -> io::Result<()> {
    let listener = tokio::net::TcpListener::bind(config.bind_address).await?;
    let result = axum::serve(listener, router())
        .with_graceful_shutdown(shutdown_signal())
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
