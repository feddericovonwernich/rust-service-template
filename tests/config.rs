use std::{env, sync::Mutex};

use service::config::{Config, ConfigError};

static ENVIRONMENT: Mutex<()> = Mutex::new(());

fn with_environment(test: impl FnOnce()) {
    let guard = ENVIRONMENT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let keys = [
        "SERVICE_PROFILE",
        "SERVICE_OTLP_ENDPOINT",
        "SERVICE_DATABASE_URL",
        "SERVICE_RABBITMQ_URL",
        "SERVICE_RABBITMQ_MANAGEMENT_URL",
        "SERVICE_IDENTITY",
        "SERVICE_EVENT_BINDINGS",
        "SERVICE_BIND_ADDRESS",
        "SERVICE_SECRET",
    ];
    let saved = keys
        .iter()
        .map(|key| (*key, env::var_os(key)))
        .collect::<Vec<_>>();

    for key in keys {
        unsafe { env::remove_var(key) };
    }

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(test));

    for (key, value) in saved {
        match value {
            Some(value) => unsafe { env::set_var(key, value) },
            None => unsafe { env::remove_var(key) },
        }
    }
    drop(guard);
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}

#[test]
fn rejects_a_missing_otlp_endpoint_without_exposing_environment_values() {
    with_environment(|| {
        unsafe { env::set_var("SERVICE_SECRET", "super-secret-value") };

        let error = Config::load().unwrap_err();

        assert_eq!(error, ConfigError::MissingOtlpEndpoint);
        assert!(!error.to_string().contains("super-secret-value"));
    });
}

#[test]
fn rejects_a_missing_rabbitmq_url_without_exposing_environment_values() {
    with_environment(|| {
        unsafe { env::set_var("SERVICE_OTLP_ENDPOINT", "http://collector:4318") };
        unsafe { env::set_var("SERVICE_DATABASE_URL", "postgres://database/service") };
        unsafe { env::set_var("SERVICE_SECRET", "super-secret-value") };

        let error = Config::load().unwrap_err();

        assert_eq!(error, ConfigError::MissingRabbitMqUrl);
        assert!(!error.to_string().contains("super-secret-value"));
    });
}

#[test]
fn environment_overrides_the_selected_figment_profile() {
    with_environment(|| {
        unsafe { env::set_var("SERVICE_PROFILE", "development") };
        unsafe { env::set_var("SERVICE_OTLP_ENDPOINT", "http://collector:4318") };
        unsafe { env::set_var("SERVICE_BIND_ADDRESS", "127.0.0.1:9010") };
        unsafe { env::set_var("SERVICE_DATABASE_URL", "postgres://database/service") };
        unsafe { env::set_var("SERVICE_RABBITMQ_URL", "amqp://broker/service") };
        unsafe { env::set_var("SERVICE_RABBITMQ_MANAGEMENT_URL", "http://broker:15672") };
        unsafe { env::set_var("SERVICE_IDENTITY", "inventory") };
        unsafe { env::set_var("SERVICE_EVENT_BINDINGS", "orders.created, stock.updated") };

        let config = Config::load().unwrap();

        assert_eq!(config.profile, "development");
        assert_eq!(config.otlp_endpoint, "http://collector:4318");
        assert_eq!(config.database_url, "postgres://database/service");
        assert_eq!(config.rabbitmq_url, "amqp://broker/service");
        assert_eq!(config.service_identity, "inventory");
        assert_eq!(config.event_bindings, ["orders.created", "stock.updated"]);
        assert_eq!(config.bind_address.to_string(), "127.0.0.1:9010");
    });
}

#[test]
fn development_profile_sets_loopback_bind_address() {
    with_environment(|| {
        unsafe { env::set_var("SERVICE_PROFILE", "development") };
        unsafe { env::set_var("SERVICE_OTLP_ENDPOINT", "http://collector:4318") };
        unsafe { env::set_var("SERVICE_DATABASE_URL", "postgres://database/service") };
        unsafe { env::set_var("SERVICE_RABBITMQ_URL", "amqp://broker/service") };
        unsafe { env::set_var("SERVICE_RABBITMQ_MANAGEMENT_URL", "http://broker:15672") };
        let config = Config::load().unwrap();

        assert_eq!(config.bind_address.to_string(), "127.0.0.1:8080");
    });
}

#[test]
fn rejects_a_missing_database_url() {
    with_environment(|| {
        unsafe { env::set_var("SERVICE_OTLP_ENDPOINT", "http://collector:4318") };

        let error = Config::load().unwrap_err();

        assert_eq!(error, ConfigError::MissingDatabaseUrl);
        assert_eq!(error.to_string(), "database URL is required");
    });
}

#[test]
fn rejects_an_invalid_bind_address_as_invalid_configuration() {
    with_environment(|| {
        unsafe { env::set_var("SERVICE_OTLP_ENDPOINT", "http://collector:4318") };
        unsafe { env::set_var("SERVICE_DATABASE_URL", "postgres://database/service") };
        unsafe { env::set_var("SERVICE_RABBITMQ_URL", "amqp://broker/service") };
        unsafe { env::set_var("SERVICE_RABBITMQ_MANAGEMENT_URL", "http://broker:15672") };
        unsafe { env::set_var("SERVICE_BIND_ADDRESS", "not-an-address") };

        let error = Config::load().unwrap_err();

        assert_eq!(error, ConfigError::InvalidConfiguration);
        assert_eq!(error.to_string(), "invalid service configuration");
    });
}
