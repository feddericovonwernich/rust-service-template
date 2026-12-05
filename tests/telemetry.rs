#[test]
fn rejects_an_invalid_collector_endpoint() {
    let error = service::telemetry::Telemetry::init("not a URL")
        .err()
        .expect("invalid endpoint is rejected");

    assert_eq!(error.to_string(), "failed to initialize telemetry");
}
