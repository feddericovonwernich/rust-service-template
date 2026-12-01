mod config;
mod http;
mod startup;
mod telemetry;

use config::Config;
use telemetry::Telemetry;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load()?;
    let _profile = &config.profile;
    let telemetry = Telemetry::init(&config.otlp_endpoint)?;
    startup::serve(config, telemetry).await?;
    Ok(())
}
