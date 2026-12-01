use std::{env, fmt, net::SocketAddr};

use figment::{
    Figment,
    providers::{Env, Format, Toml},
};
use serde::Deserialize;

#[derive(Debug, PartialEq, Eq)]
pub enum ConfigError {
    InvalidConfiguration,
    MissingOtlpEndpoint,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration => formatter.write_str("invalid service configuration"),
            Self::MissingOtlpEndpoint => formatter.write_str("OTLP collector endpoint is required"),
        }
    }
}

impl std::error::Error for ConfigError {}

#[derive(Debug, Deserialize)]
struct RawConfig {
    #[serde(default = "default_bind_address")]
    bind_address: SocketAddr,
    otlp_endpoint: Option<String>,
}

#[derive(Debug)]
pub struct Config {
    pub bind_address: SocketAddr,
    pub otlp_endpoint: String,
    pub profile: String,
}

impl Config {
    pub fn load() -> Result<Self, ConfigError> {
        let profile = env::var("SERVICE_PROFILE").unwrap_or_else(|_| "default".to_owned());
        let figment = Figment::from(Toml::string(
            r#"
                [default]
                bind_address = "0.0.0.0:8080"

                [development]
                bind_address = "127.0.0.1:8080"
            "#,
        ).nested())
        .select(profile.clone())
        .merge(Env::prefixed("SERVICE_").ignore(&["PROFILE"]).profile(profile.clone()));
        let raw = figment.extract::<RawConfig>().map_err(|_| ConfigError::InvalidConfiguration)?;
        let otlp_endpoint = raw
            .otlp_endpoint
            .filter(|endpoint| !endpoint.is_empty())
            .ok_or(ConfigError::MissingOtlpEndpoint)?;

        Ok(Self {
            bind_address: raw.bind_address,
            otlp_endpoint,
            profile,
        })
    }
}

fn default_bind_address() -> SocketAddr {
    "0.0.0.0:8080".parse().expect("valid default bind address")
}
