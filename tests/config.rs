#[allow(dead_code)]
#[path = "../src/config.rs"]
mod config;

use std::{env, sync::Mutex};

use config::{Config, ConfigError};

static ENVIRONMENT: Mutex<()> = Mutex::new(());

fn with_environment(test: impl FnOnce()) {
    let _guard = ENVIRONMENT.lock().unwrap();
    let keys = [
        "SERVICE_PROFILE",
        "SERVICE_OTLP_ENDPOINT",
        "SERVICE_BIND_ADDRESS",
        "SERVICE_SECRET",
    ];
    let saved = keys
        .iter()
        .map(|key| (*key, env::var(key).ok()))
        .collect::<Vec<_>>();

    for key in keys {
        unsafe { env::remove_var(key) };
    }

    test();

    for (key, value) in saved {
        match value {
            Some(value) => unsafe { env::set_var(key, value) },
            None => unsafe { env::remove_var(key) },
        }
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
fn environment_overrides_the_selected_figment_profile() {
    with_environment(|| {
        unsafe { env::set_var("SERVICE_PROFILE", "development") };
        unsafe { env::set_var("SERVICE_OTLP_ENDPOINT", "http://collector:4318") };
        unsafe { env::set_var("SERVICE_BIND_ADDRESS", "127.0.0.1:9010") };

        let config = Config::load().unwrap();

        assert_eq!(config.profile, "development");
        assert_eq!(config.otlp_endpoint, "http://collector:4318");
        assert_eq!(config.bind_address.to_string(), "127.0.0.1:9010");
    });
}
