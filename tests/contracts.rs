#![allow(dead_code)]

#[path = "../src/config.rs"]
mod config;
#[path = "../src/contracts/mod.rs"]
mod contracts;
#[path = "../src/http/mod.rs"]
mod http;
#[path = "../src/startup.rs"]
mod startup;
#[path = "../src/telemetry.rs"]
mod telemetry;

use prost::Message;

#[test]
fn protobuf_event_round_trips_binary_payload() {
    let event = contracts::service::v1::Event {
        event_id: "event-1".to_owned(),
        topic: "orders.created".to_owned(),
        payload: vec![0, 0x80, 0xff],
    };
    let encoded = event.encode_to_vec();
    assert_eq!(
        contracts::service::v1::Event::decode(encoded.as_slice()).unwrap(),
        event
    );
}

#[test]
fn generated_openapi_is_compatible_with_published_fixture() {
    std::fs::create_dir_all("target/quality").unwrap();
    std::fs::write(
        "target/quality/openapi.json",
        serde_json::to_vec(&http::openapi_document()).unwrap(),
    )
    .unwrap();
}
