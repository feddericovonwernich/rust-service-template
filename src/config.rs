// {% capture config %}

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
    MissingDatabaseUrl,
    MissingRabbitMqUrl,
    MissingRabbitMqManagementUrl,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration => formatter.write_str("invalid service configuration"),
            Self::MissingOtlpEndpoint => formatter.write_str("OTLP collector endpoint is required"),
            Self::MissingDatabaseUrl => formatter.write_str("database URL is required"),
            Self::MissingRabbitMqUrl => formatter.write_str("RabbitMQ URL is required"),
            Self::MissingRabbitMqManagementUrl => {
                formatter.write_str("RabbitMQ management URL is required")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

#[derive(Debug, Deserialize)]
struct RawConfig {
    #[serde(default = "default_bind_address")]
    bind_address: SocketAddr,
    otlp_endpoint: Option<String>,
    database_url: Option<String>,
    rabbitmq_url: Option<String>,
    rabbitmq_management_url: Option<String>,
    identity: Option<String>,
    event_bindings: Option<String>,
}

#[derive(Debug)]
pub struct Config {
    pub bind_address: SocketAddr,
    pub otlp_endpoint: String,
    pub database_url: String,
    pub rabbitmq_url: String,
    pub rabbitmq_management_url: String,
    pub service_identity: String,
    pub event_bindings: Vec<String>,
    pub profile: String,
}

impl Config {
    pub fn load() -> Result<Self, ConfigError> {
        let profile = env::var("SERVICE_PROFILE").unwrap_or_else(|_| "default".to_owned());
        let figment = Figment::from(
            Toml::string(
                r#"
                [default]
                bind_address = "0.0.0.0:8080"

                [development]
                bind_address = "127.0.0.1:8080"
            "#,
            )
            .nested(),
        )
        .select(profile.clone())
        .merge(
            Env::prefixed("SERVICE_")
                .ignore(&["PROFILE"])
                .profile(profile.clone()),
        );
        let raw = figment
            .extract::<RawConfig>()
            .map_err(|_| ConfigError::InvalidConfiguration)?;
        let otlp_endpoint = raw
            .otlp_endpoint
            .filter(|endpoint| !endpoint.is_empty())
            .ok_or(ConfigError::MissingOtlpEndpoint)?;

        let database_url = raw
            .database_url
            .filter(|url| !url.is_empty())
            .ok_or(ConfigError::MissingDatabaseUrl)?;

        let rabbitmq_url = raw
            .rabbitmq_url
            .filter(|url| !url.is_empty())
            .ok_or(ConfigError::MissingRabbitMqUrl)?;

        let rabbitmq_management_url = raw
            .rabbitmq_management_url
            .filter(|url| !url.is_empty())
            .ok_or(ConfigError::MissingRabbitMqManagementUrl)?;
        let service_identity = raw.identity.unwrap_or_else(|| "rust-template".to_owned());
        let event_bindings = raw
            .event_bindings
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|binding| !binding.is_empty())
            .map(str::to_owned)
            .collect();

        Ok(Self {
            bind_address: raw.bind_address,
            otlp_endpoint,
            database_url,
            rabbitmq_url,
            profile,
            rabbitmq_management_url,
            service_identity,
            event_bindings,
        })
    }
}

fn default_bind_address() -> SocketAddr {
    "0.0.0.0:8080".parse().expect("valid default bind address")
}

// {% endcapture %}{% assign identity = service_slug | prepend: '"' | append: '"' %}{{ config | replace: '"rust-template"', identity }}
