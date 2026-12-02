mod config;
mod contracts;
mod http;
mod startup;
mod telemetry;

use std::env;

use config::Config;
use telemetry::Telemetry;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load()?;
    let _profile = &config.profile;
    let telemetry = Telemetry::init(&config.otlp_endpoint)?;
    if env::args()
        .skip(1)
        .any(|argument| argument == "--redrive-dead-letters")
    {
        startup::redrive_dead_letters(&config).await?;
        telemetry.shutdown();
        return Ok(());
    }
    startup::serve(config, telemetry).await?;
    Ok(())
}
