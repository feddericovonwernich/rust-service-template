use std::{
    env,
    error::Error,
    fmt,
    future::Future,
    process::Command,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use service::startup::{
    message_handler::{IncomingMessage, MessageHandler, MessageUnitOfWork},
    messaging::{PostgresUnitOfWorkFactory, RabbitMqConsumer},
    outbox_dispatch::{OutboxDispatcher, OutboxMessage},
    postgres::{OutboxStore, connect},
    rabbitmq::RabbitMqPublisher,
};
use sqlx::{PgConnection, PgPool};
use testcontainers::{GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner};

const RABBITMQ_IMAGE: &str = "rabbitmq";
const RABBITMQ_TAG: &str = "4.1-management-alpine";
const PRIMARY_QUEUE: &str = "service.test.messages";
const DEAD_QUEUE: &str = "service.test.messages.dead";
// ponytail: two concurrent fixtures cap resource use; share isolated containers if runtime becomes limiting.
static TEST_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

fn bindings() -> Vec<String> {
    vec!["orders".into()]
}

async fn database_url() -> (String, testcontainers::ContainerAsync<GenericImage>) {
    let container = GenericImage::new("postgres", "17.2-alpine")
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_DB", "service")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_USER", "postgres")
        .start()
        .await
        .expect("PostgreSQL container starts");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port is mapped");

    (
        format!("postgres://postgres:postgres@127.0.0.1:{port}/service"),
        container,
    )
}

async fn rabbitmq_url() -> (String, String, testcontainers::ContainerAsync<GenericImage>) {
    let container = GenericImage::new(RABBITMQ_IMAGE, RABBITMQ_TAG)
        .with_wait_for(WaitFor::message_on_stdout("Server startup complete"))
        .start()
        .await
        .expect("RabbitMQ container starts");
    let port = container
        .get_host_port_ipv4(5672)
        .await
        .expect("RabbitMQ port is mapped");

    let management_port = container
        .get_host_port_ipv4(15672)
        .await
        .expect("management port mapped");
    let management = format!("http://guest:guest@127.0.0.1:{management_port}");
    reqwest::Client::new()
        .put(format!("http://127.0.0.1:{management_port}/api/policies/%2F/retry"))
        .basic_auth("guest", Some("guest"))
        .json(&serde_json::json!({"pattern": "^service\\..*\\.messages\\.retry$", "apply-to": "quorum_queues", "definition": {"dead-letter-strategy": "at-least-once", "overflow": "reject-publish", "dead-letter-exchange": ""}}))
        .send().await.expect("policy request").error_for_status().expect("policy installed");
    (
        format!("amqp://127.0.0.1:{port}/%2f"),
        management,
        container,
    )
}

async fn open_rabbitmq_channel(url: &str) -> (lapin::Connection, lapin::Channel) {
    let connection = lapin::Connection::connect(url, lapin::ConnectionProperties::default())
        .await
        .expect("RabbitMQ test connection opens");
    let channel = connection
        .create_channel()
        .await
        .expect("RabbitMQ test channel opens");
    (connection, channel)
}

async fn pool() -> (PgPool, testcontainers::ContainerAsync<GenericImage>) {
    let (url, container) = database_url().await;
    (
        connect(&url).await.expect("database migrations run"),
        container,
    )
}

#[derive(Debug)]
struct RejectedPublish;

impl fmt::Display for RejectedPublish {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("broker confirmation rejected the publish")
    }
}

impl Error for RejectedPublish {}

struct RejectingDispatcher;

impl OutboxDispatcher for RejectingDispatcher {
    type Error = RejectedPublish;

    #[allow(clippy::manual_async_fn)]
    fn dispatch(
        &self,
        _message: OutboxMessage,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async { Err(RejectedPublish) }
    }
}

#[derive(Debug)]
struct HandlerError;

impl fmt::Display for HandlerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("handler failed")
    }
}

impl Error for HandlerError {}

struct DomainEffectUnitOfWorkFactory;

struct DomainEffectUnitOfWork<'transaction> {
    connection: &'transaction mut PgConnection,
}

trait DomainEffectUnitOfWorkPort: MessageUnitOfWork {
    fn record_domain_effect(
        &mut self,
        message_id: &str,
    ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send;
}

impl MessageUnitOfWork for DomainEffectUnitOfWork<'_> {}

impl DomainEffectUnitOfWorkPort for DomainEffectUnitOfWork<'_> {
    async fn record_domain_effect(
        &mut self,
        message_id: &str,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        sqlx::query("INSERT INTO domain_effects (message_id) VALUES ($1)")
            .bind(message_id)
            .execute(&mut *self.connection)
            .await?;
        Ok(())
    }
}

impl PostgresUnitOfWorkFactory for DomainEffectUnitOfWorkFactory {
    type UnitOfWork<'transaction> = DomainEffectUnitOfWork<'transaction>;

    fn bind<'transaction>(
        &self,
        connection: &'transaction mut PgConnection,
    ) -> Self::UnitOfWork<'transaction> {
        DomainEffectUnitOfWork { connection }
    }
}

struct CountingHandler {
    attempts: AtomicUsize,
    failures_before_success: usize,
}

impl CountingHandler {
    fn new(failures_before_success: usize) -> Self {
        Self {
            attempts: AtomicUsize::new(0),
            failures_before_success,
        }
    }
}

impl<U> MessageHandler<U> for CountingHandler
where
    U: MessageUnitOfWork,
{
    type Error = HandlerError;

    fn handle(
        &self,
        _message: &IncomingMessage,
        _unit_of_work: &mut U,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
        let failures_before_success = self.failures_before_success;
        async move {
            if attempt < failures_before_success {
                Err(HandlerError)
            } else {
                Ok(())
            }
        }
    }
}

struct PayloadHandler {
    payloads: Mutex<Vec<Vec<u8>>>,
    failures_before_success: usize,
    attempts: AtomicUsize,
}

impl PayloadHandler {
    fn failing() -> Self {
        Self {
            payloads: Mutex::new(Vec::new()),
            failures_before_success: usize::MAX,
            attempts: AtomicUsize::new(0),
        }
    }

    fn succeeding() -> Self {
        Self {
            payloads: Mutex::new(Vec::new()),
            failures_before_success: 0,
            attempts: AtomicUsize::new(0),
        }
    }
}

impl<U> MessageHandler<U> for PayloadHandler
where
    U: MessageUnitOfWork,
{
    type Error = HandlerError;

    fn handle(
        &self,
        message: &IncomingMessage,
        _unit_of_work: &mut U,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.payloads
            .lock()
            .expect("payload collection is available")
            .push(message.payload.clone());
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
        let failures_before_success = self.failures_before_success;
        async move {
            if attempt < failures_before_success {
                Err(HandlerError)
            } else {
                Ok(())
            }
        }
    }
}

async fn outbox_state(pool: &PgPool, message_id: &str) -> String {
    sqlx::query_scalar("SELECT state FROM outbox_messages WHERE message_id = $1")
        .bind(message_id)
        .fetch_one(pool)
        .await
        .expect("outbox row exists")
}

async fn inbox_count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM inbox_messages")
        .fetch_one(pool)
        .await
        .expect("inbox count is available")
}

async fn consume_when_ready<H>(
    consumer: &RabbitMqConsumer<DomainEffectUnitOfWorkFactory>,
    handler: &H,
) where
    for<'transaction> H: MessageHandler<DomainEffectUnitOfWork<'transaction>>,
{
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            if consumer
                .consume_one(handler)
                .await
                .expect("delivery is processed")
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("delivery arrives before timeout");
}

#[tokio::test]
async fn invalid_service_identities_are_rejected_before_connecting() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let too_long = "a".repeat(215);
    for identity in ["", "-name", "name-", "two--parts", "Upper", "é", &too_long] {
        assert!(matches!(
            RabbitMqPublisher::connect("invalid", "invalid", identity, &[]).await,
            Err(service::startup::rabbitmq::RabbitMqError::InvalidTopology)
        ));
    }
}

#[tokio::test]
async fn event_is_copied_to_distinct_bound_services_with_unchanged_metadata() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (url, management, _rabbitmq) = rabbitmq_url().await;
    let first = RabbitMqPublisher::connect(&url, &management, "test", &["orders.*".into()])
        .await
        .unwrap();
    let _second = RabbitMqPublisher::connect(&url, &management, "other", &["orders.#".into()])
        .await
        .unwrap();
    let message = OutboxMessage {
        message_id: "binary-event".into(),
        topic: "orders.created".into(),
        payload: vec![0, 255, 128],
    };
    first.dispatch(message.clone()).await.unwrap();
    let (_connection, channel) = open_rabbitmq_channel(&url).await;
    for queue in ["service.test.messages", "service.other.messages"] {
        let delivery = channel
            .basic_get(queue.into(), lapin::options::BasicGetOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(delivery.delivery.data, message.payload);
        assert_eq!(
            delivery
                .delivery
                .properties
                .message_id()
                .as_ref()
                .unwrap()
                .as_str(),
            "binary-event"
        );
        assert_eq!(
            delivery
                .delivery
                .properties
                .kind()
                .as_ref()
                .unwrap()
                .as_str(),
            "orders.created"
        );
        delivery
            .delivery
            .ack(lapin::options::BasicAckOptions::default())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn outbox_rejects_oversized_metadata_before_persisting() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let mut transaction = pool.begin().await.unwrap();
    assert!(
        OutboxStore::persist(&mut transaction, &"é".repeat(128), "orders", b"payload")
            .await
            .is_err()
    );
    assert!(
        OutboxStore::persist(&mut transaction, "id", "", b"payload")
            .await
            .is_err()
    );
    assert!(
        OutboxStore::persist(&mut transaction, "id", "orders.*", b"payload")
            .await
            .is_err()
    );
    assert!(
        OutboxStore::persist(&mut transaction, "id", "orders.#", b"payload")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn unsafe_retry_policy_prevents_connection() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (url, management, _rabbitmq) = rabbitmq_url().await;
    let endpoint = management.replace("guest:guest@", "");
    reqwest::Client::new()
        .delete(format!("{endpoint}/api/policies/%2F/retry"))
        .basic_auth("guest", Some("guest"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert!(
        RabbitMqPublisher::connect(&url, &management, "test", &bindings())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn management_from_another_broker_is_rejected_without_exposing_credentials() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (url, _management, _rabbitmq) = rabbitmq_url().await;
    let (other_url, other_management, _other_rabbitmq) = rabbitmq_url().await;
    let _other_publisher =
        RabbitMqPublisher::connect(&other_url, &other_management, "test", &bindings())
            .await
            .unwrap();
    let error = match RabbitMqPublisher::connect(&url, &other_management, "test", &bindings()).await
    {
        Ok(_) => panic!("different broker accepted"),
        Err(error) => error,
    };
    assert!(!error.to_string().contains(&other_management));
    assert!(!error.to_string().contains("guest"));
    let (_connection, channel) = open_rabbitmq_channel(&url).await;
    assert!(
        channel
            .queue_declare(
                PRIMARY_QUEUE.into(),
                lapin::options::QueueDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
                lapin::types::FieldTable::default()
            )
            .await
            .is_err()
    );
    let (_connection, channel) = open_rabbitmq_channel(&url).await;
    assert!(
        channel
            .exchange_declare(
                "service.events".into(),
                lapin::ExchangeKind::Topic,
                lapin::options::ExchangeDeclareOptions {
                    passive: true,
                    ..Default::default()
                },
                lapin::types::FieldTable::default()
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn stale_binding_fails_startup_without_removing_old_subscription() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (url, management, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&url, &management, "test", &bindings())
        .await
        .unwrap();
    let error =
        match RabbitMqPublisher::connect(&url, &management, "test", &["new.event".into()]).await {
            Ok(_) => panic!("stale binding accepted"),
            Err(error) => error,
        };
    assert!(error.to_string().contains("stale event bindings"));
    assert!(
        publisher
            .dispatch(OutboxMessage {
                message_id: "must-not-route".into(),
                topic: "new.event".into(),
                payload: vec![1]
            })
            .await
            .is_err()
    );
    publisher
        .dispatch(OutboxMessage {
            message_id: "still-routed".into(),
            topic: "orders".into(),
            payload: vec![255],
        })
        .await
        .unwrap();
    let (_connection, channel) = open_rabbitmq_channel(&url).await;
    let delivery = channel
        .basic_get(
            PRIMARY_QUEUE.into(),
            lapin::options::BasicGetOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivery.delivery.data, [255]);
    delivery
        .delivery
        .ack(lapin::options::BasicAckOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn malformed_retry_header_is_quarantined_with_other_headers_intact() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (url, management, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&url, &management, "test", &bindings())
        .await
        .unwrap();
    let consumer = RabbitMqConsumer::connect(
        &url,
        &management,
        "test",
        &bindings(),
        pool,
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .unwrap();
    let (_connection, channel) = open_rabbitmq_channel(&url).await;
    channel
        .confirm_select(lapin::options::ConfirmSelectOptions::default())
        .await
        .expect("publisher confirms enabled");
    let mut headers = lapin::types::FieldTable::default();
    headers.insert(
        "x-service-retry-count".into(),
        lapin::types::AMQPValue::LongString("bad".into()),
    );
    headers.insert(
        "trace-id".into(),
        lapin::types::AMQPValue::LongString("trace".into()),
    );
    assert!(
        channel
            .basic_publish(
                "".into(),
                PRIMARY_QUEUE.into(),
                lapin::options::BasicPublishOptions::default(),
                &[0, 255],
                lapin::BasicProperties::default()
                    .with_message_id("id".into())
                    .with_type("orders".into())
                    .with_headers(headers.clone())
            )
            .await
            .unwrap()
            .await
            .unwrap()
            .is_ack()
    );
    let handler = CountingHandler::new(0);
    assert!(consumer.consume_one(&handler).await.unwrap());
    assert_eq!(handler.attempts.load(Ordering::SeqCst), 0);
    let dead = channel
        .basic_get(
            DEAD_QUEUE.into(),
            lapin::options::BasicGetOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dead.delivery.data, [0, 255]);
    assert_eq!(
        dead.delivery.properties.headers().as_ref().unwrap(),
        &headers
    );
    dead.delivery
        .ack(lapin::options::BasicAckOptions::default())
        .await
        .unwrap();
    assert_eq!(publisher.dead_letter_count().await.unwrap(), 0);
}

#[tokio::test]
async fn dead_letters_do_not_inherit_per_message_expiration() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (url, management, _rabbitmq) = rabbitmq_url().await;
    let _publisher = RabbitMqPublisher::connect(&url, &management, "test", &bindings())
        .await
        .unwrap();
    let consumer = RabbitMqConsumer::connect(
        &url,
        &management,
        "test",
        &bindings(),
        pool,
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .unwrap();
    let (_connection, channel) = open_rabbitmq_channel(&url).await;
    channel
        .confirm_select(lapin::options::ConfirmSelectOptions::default())
        .await
        .unwrap();
    for (id, count) in [
        (
            "malformed-expiration",
            lapin::types::AMQPValue::LongString("bad".into()),
        ),
        ("terminal-expiration", lapin::types::AMQPValue::LongUInt(3)),
    ] {
        let mut headers = lapin::types::FieldTable::default();
        headers.insert("x-service-retry-count".into(), count);
        headers.insert(
            "trace-id".into(),
            lapin::types::AMQPValue::LongString("trace".into()),
        );
        let properties = lapin::BasicProperties::default()
            .with_message_id(id.into())
            .with_type("orders".into())
            .with_content_type("application/protobuf".into())
            .with_priority(4)
            .with_timestamp(42)
            .with_correlation_id("correlation".into())
            .with_expiration("3000".into())
            .with_headers(headers);
        assert!(
            channel
                .basic_publish(
                    "".into(),
                    PRIMARY_QUEUE.into(),
                    lapin::options::BasicPublishOptions::default(),
                    &[0, 255],
                    properties
                )
                .await
                .unwrap()
                .await
                .unwrap()
                .is_ack()
        );
        assert!(
            consumer
                .consume_one(&CountingHandler::new(usize::MAX))
                .await
                .unwrap()
        );
    }
    // Wait beyond the original publisher's TTL to prove both confirmed DLQ copies survive.
    tokio::time::sleep(std::time::Duration::from_millis(3_200)).await;
    for id in ["malformed-expiration", "terminal-expiration"] {
        let message = channel
            .basic_get(
                DEAD_QUEUE.into(),
                lapin::options::BasicGetOptions::default(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(message.delivery.data, [0, 255]);
        assert_eq!(
            message
                .delivery
                .properties
                .message_id()
                .as_ref()
                .unwrap()
                .as_str(),
            id
        );
        assert_eq!(
            message
                .delivery
                .properties
                .kind()
                .as_ref()
                .unwrap()
                .as_str(),
            "orders"
        );
        assert_eq!(
            message
                .delivery
                .properties
                .correlation_id()
                .as_ref()
                .unwrap()
                .as_str(),
            "correlation"
        );
        assert_eq!(
            message
                .delivery
                .properties
                .content_type()
                .as_ref()
                .unwrap()
                .as_str(),
            "application/protobuf"
        );
        assert_eq!(*message.delivery.properties.priority(), Some(4));
        assert_eq!(*message.delivery.properties.timestamp(), Some(42));
        assert!(message.delivery.properties.expiration().is_none());
        assert_eq!(
            message
                .delivery
                .properties
                .headers()
                .as_ref()
                .unwrap()
                .inner()
                .get(&lapin::types::ShortString::from("trace-id")),
            Some(&lapin::types::AMQPValue::LongString("trace".into()))
        );
        let expected_count = if id == "malformed-expiration" {
            lapin::types::AMQPValue::LongString("bad".into())
        } else {
            lapin::types::AMQPValue::LongUInt(3)
        };
        assert_eq!(
            message
                .delivery
                .properties
                .headers()
                .as_ref()
                .unwrap()
                .inner()
                .get(&lapin::types::ShortString::from("x-service-retry-count")),
            Some(&expected_count)
        );
        message
            .delivery
            .ack(lapin::options::BasicAckOptions::default())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn signed_retry_header_is_incremented_without_losing_application_headers() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (url, management, _rabbitmq) = rabbitmq_url().await;
    let _publisher = RabbitMqPublisher::connect(&url, &management, "test", &bindings())
        .await
        .unwrap();
    let consumer = RabbitMqConsumer::connect(
        &url,
        &management,
        "test",
        &bindings(),
        pool,
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .unwrap();
    let (_connection, channel) = open_rabbitmq_channel(&url).await;
    channel
        .confirm_select(lapin::options::ConfirmSelectOptions::default())
        .await
        .expect("publisher confirms enabled");
    let mut headers = lapin::types::FieldTable::default();
    headers.insert(
        "x-service-retry-count".into(),
        lapin::types::AMQPValue::ShortShortInt(1),
    );
    headers.insert(
        "trace-id".into(),
        lapin::types::AMQPValue::LongString("trace".into()),
    );
    assert!(
        channel
            .basic_publish(
                "".into(),
                PRIMARY_QUEUE.into(),
                lapin::options::BasicPublishOptions::default(),
                &[0, 255],
                lapin::BasicProperties::default()
                    .with_message_id("id".into())
                    .with_type("orders".into())
                    .with_headers(headers)
            )
            .await
            .unwrap()
            .await
            .unwrap()
            .is_ack()
    );
    assert!(
        consumer
            .consume_one(&CountingHandler::new(usize::MAX))
            .await
            .unwrap()
    );
    let retry = channel
        .basic_get(
            "service.test.messages.retry".into(),
            lapin::options::BasicGetOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    let headers = retry.delivery.properties.headers().as_ref().unwrap();
    assert_eq!(
        headers
            .inner()
            .get(&lapin::types::ShortString::from("x-service-retry-count")),
        Some(&lapin::types::AMQPValue::LongUInt(2))
    );
    assert_eq!(
        headers
            .inner()
            .get(&lapin::types::ShortString::from("trace-id")),
        Some(&lapin::types::AMQPValue::LongString("trace".into()))
    );
    assert_eq!(retry.delivery.data, [0, 255]);
    retry
        .delivery
        .ack(lapin::options::BasicAckOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn policy_downgrade_after_retry_confirmation_leaves_original_unacknowledged() {
    use std::sync::{Arc, atomic::AtomicBool};
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (url, management, _rabbitmq) = rabbitmq_url().await;
    let endpoint = management.replace("guest:guest@", "");
    let armed = Arc::new(AtomicBool::new(false));
    let checks = Arc::new(AtomicUsize::new(0));
    let client = reqwest::Client::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://guest:guest@{}", listener.local_addr().unwrap());
    let router = axum::Router::new().fallback(axum::routing::any({
        let endpoint = endpoint.clone();
        let armed = armed.clone();
        let checks = checks.clone();
        let client = client.clone();
        move |axum::extract::OriginalUri(uri): axum::extract::OriginalUri| {
            let endpoint = endpoint.clone();
            let armed = armed.clone();
            let checks = checks.clone();
            let client = client.clone();
            async move {
                let path = uri.path_and_query().unwrap().as_str();
                if path.contains("/api/queues/") && path.ends_with(".messages.retry")
                    && armed.load(Ordering::SeqCst) && checks.fetch_add(1, Ordering::SeqCst) == 1
                {
                    client.put(format!("{endpoint}/api/policies/%2F/retry"))
                        .basic_auth("guest", Some("guest"))
                        .json(&serde_json::json!({"pattern": "^service\\..*\\.messages\\.retry$", "apply-to": "quorum_queues", "definition": {"dead-letter-strategy": "at-most-once", "overflow": "reject-publish", "dead-letter-exchange": ""}}))
                        .send().await.unwrap().error_for_status().unwrap();
                    // Return the real queue response only after the downgrade is visible.
                    loop {
                        let queue: serde_json::Value = client.get(format!("{endpoint}{path}"))
                            .basic_auth("guest", Some("guest")).send().await.unwrap().json().await.unwrap();
                        if queue["effective_policy_definition"]["dead-letter-strategy"] == "at-most-once" {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                }
                let response = client.get(format!("{endpoint}{path}"))
                    .basic_auth("guest", Some("guest")).send().await.unwrap();
                let status = response.status();
                (status, response.text().await.unwrap())
            }
        }
    }));
    let proxy = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let publisher = RabbitMqPublisher::connect(&url, &proxy_url, "test", &bindings())
        .await
        .unwrap();
    let consumer = RabbitMqConsumer::connect(
        &url,
        &proxy_url,
        "test",
        &bindings(),
        pool.clone(),
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .unwrap();
    let (_connection, channel) = open_rabbitmq_channel(&url).await;
    channel
        .confirm_select(lapin::options::ConfirmSelectOptions::default())
        .await
        .unwrap();
    let mut headers = lapin::types::FieldTable::default();
    headers.insert(
        "trace-id".into(),
        lapin::types::AMQPValue::LongString("trace".into()),
    );
    assert!(
        channel
            .basic_publish(
                "".into(),
                PRIMARY_QUEUE.into(),
                lapin::options::BasicPublishOptions::default(),
                &[0, 255],
                lapin::BasicProperties::default()
                    .with_message_id("policy-race".into())
                    .with_type("orders".into())
                    .with_headers(headers.clone())
            )
            .await
            .unwrap()
            .await
            .unwrap()
            .is_ack()
    );
    armed.store(true, Ordering::SeqCst);
    assert!(
        consumer
            .consume_one(&CountingHandler::new(usize::MAX))
            .await
            .is_err()
    );
    assert_eq!(checks.load(Ordering::SeqCst), 2);
    assert_eq!(inbox_count(&pool).await, 0);
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let queue: serde_json::Value = client
                .get(format!(
                    "{endpoint}/api/queues/%2F/service.test.messages.retry"
                ))
                .basic_auth("guest", Some("guest"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if queue["effective_policy_definition"]["dead-letter-strategy"] == "at-most-once" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("broker policy downgrade becomes effective");
    drop(consumer);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Some(message) = channel
                .basic_get(
                    PRIMARY_QUEUE.into(),
                    lapin::options::BasicGetOptions::default(),
                )
                .await
                .unwrap()
            {
                let redelivered = message.delivery.redelivered;
                if redelivered {
                    assert_eq!(message.delivery.data, [0, 255]);
                    assert_eq!(
                        message
                            .delivery
                            .properties
                            .message_id()
                            .as_ref()
                            .unwrap()
                            .as_str(),
                        "policy-race"
                    );
                    assert_eq!(
                        message
                            .delivery
                            .properties
                            .kind()
                            .as_ref()
                            .unwrap()
                            .as_str(),
                        "orders"
                    );
                    assert_eq!(
                        message.delivery.properties.headers().as_ref().unwrap(),
                        &headers
                    );
                }
                message
                    .delivery
                    .ack(lapin::options::BasicAckOptions::default())
                    .await
                    .unwrap();
                if redelivered {
                    break;
                }
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .expect("unacknowledged original is requeued");
    drop(publisher);
    proxy.abort();
}

#[tokio::test]
async fn rejected_publish_leaves_the_outbox_message_pending() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::persist(&mut transaction, "outbox-rejected", "orders", b"{}")
        .await
        .expect("outbox message persists");
    transaction.commit().await.expect("seed commits");

    let mut transaction = pool.begin().await.expect("transaction starts");
    let error = OutboxStore::dispatch_next(&mut transaction, &RejectingDispatcher)
        .await
        .expect_err("rejected confirmation fails dispatch");
    assert_eq!(
        error.to_string(),
        "broker confirmation rejected the publish"
    );
    transaction
        .commit()
        .await
        .expect("failed dispatch commits unchanged row");

    assert_eq!(outbox_state(&pool, "outbox-rejected").await, "pending");
}

#[tokio::test]
async fn mandatory_unroutable_publish_leaves_the_outbox_message_pending() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("RabbitMQ connects");
    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::persist(&mut transaction, "unroutable", "orders", b"{}")
        .await
        .expect("outbox message is persisted");
    transaction.commit().await.expect("transaction commits");
    let (_connection, channel) = open_rabbitmq_channel(&rabbitmq_url).await;
    channel
        .queue_delete(
            PRIMARY_QUEUE.into(),
            lapin::options::QueueDeleteOptions::default(),
        )
        .await
        .expect("primary queue deletion succeeds");

    let mut transaction = pool.begin().await.expect("transaction starts");
    assert!(
        OutboxStore::dispatch_next(&mut transaction, &publisher)
            .await
            .is_err()
    );
    transaction
        .rollback()
        .await
        .expect("transaction rolls back");
    assert_eq!(outbox_state(&pool, "unroutable").await, "pending");
}

#[tokio::test]
async fn confirmed_publish_marks_one_outbox_message_sent_in_its_caller_transaction() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("publisher connects");
    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::persist(&mut transaction, "outbox-confirmed", "orders", b"{}")
        .await
        .expect("outbox message persists");
    transaction.commit().await.expect("seed commits");

    let mut transaction = pool.begin().await.expect("transaction starts");
    assert!(
        OutboxStore::dispatch_next(&mut transaction, &publisher)
            .await
            .expect("broker confirms publish")
    );
    transaction.commit().await.expect("sent state commits");

    assert_eq!(outbox_state(&pool, "outbox-confirmed").await, "sent");
}

#[tokio::test]
async fn a_pending_outbox_message_is_recovered_after_a_previous_publish_failure() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("publisher connects");
    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::persist(&mut transaction, "outbox-recovery", "orders", b"{}")
        .await
        .expect("outbox message persists");
    transaction.commit().await.expect("seed commits");

    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::dispatch_next(&mut transaction, &RejectingDispatcher)
        .await
        .expect_err("first publish fails");
    transaction
        .commit()
        .await
        .expect("failed dispatch keeps row pending");

    let mut transaction = pool.begin().await.expect("recovery transaction starts");
    assert!(
        OutboxStore::dispatch_next(&mut transaction, &publisher)
            .await
            .expect("recovery publish confirms")
    );
    transaction.commit().await.expect("recovery commits");

    assert_eq!(outbox_state(&pool, "outbox-recovery").await, "sent");
}

#[tokio::test]
async fn non_utf8_payload_round_trips_through_outbox_delivery_retry_and_dead_letter() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let payload = vec![0, 159, 255, 128];
    let (pool, _database) = pool().await;
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("publisher connects");
    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::persist(&mut transaction, "binary-payload", "orders", &payload)
        .await
        .expect("binary outbox message persists");
    transaction.commit().await.expect("seed commits");

    let stored: Vec<u8> =
        sqlx::query_scalar("SELECT payload FROM outbox_messages WHERE message_id = $1")
            .bind("binary-payload")
            .fetch_one(&pool)
            .await
            .expect("binary outbox payload exists");
    assert_eq!(stored, payload);

    let mut transaction = pool.begin().await.expect("transaction starts");
    assert!(
        OutboxStore::dispatch_next(&mut transaction, &publisher)
            .await
            .expect("broker confirms binary publish")
    );
    transaction.commit().await.expect("sent state commits");

    let consumer = RabbitMqConsumer::connect(
        &rabbitmq_url,
        &management_url,
        "test",
        &bindings(),
        pool,
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .expect("consumer connects");
    let failing_handler = PayloadHandler::failing();
    for _ in 0..4 {
        consume_when_ready(&consumer, &failing_handler).await;
    }
    assert_eq!(
        *failing_handler
            .payloads
            .lock()
            .expect("payload collection is available"),
        vec![payload.clone(); 4]
    );

    let (_connection, channel) = open_rabbitmq_channel(&rabbitmq_url).await;
    let dead_letter = channel
        .basic_get(
            DEAD_QUEUE.into(),
            lapin::options::BasicGetOptions::default(),
        )
        .await
        .expect("dead letter is available")
        .expect("dead letter exists");
    assert_eq!(dead_letter.delivery.data, payload);
    dead_letter
        .delivery
        .ack(lapin::options::BasicAckOptions::default())
        .await
        .expect("dead letter acknowledgement succeeds");

    publisher
        .dispatch(OutboxMessage {
            message_id: "binary-payload-redrive".into(),
            topic: "orders".into(),
            payload: vec![0, 159, 255, 128],
        })
        .await
        .expect("binary redrive publish confirms");
    let successful_handler = PayloadHandler::succeeding();
    assert!(
        consumer
            .consume_one(&successful_handler)
            .await
            .expect("binary delivery succeeds")
    );
    assert_eq!(
        *successful_handler
            .payloads
            .lock()
            .expect("payload collection is available"),
        vec![vec![0, 159, 255, 128]]
    );
}

#[tokio::test]
async fn duplicate_delivery_invokes_the_handler_once() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("publisher connects");
    let consumer = RabbitMqConsumer::connect(
        &rabbitmq_url,
        &management_url,
        "test",
        &bindings(),
        pool.clone(),
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .expect("consumer connects");
    let handler = CountingHandler::new(0);
    let message = OutboxMessage {
        message_id: "duplicate-delivery".to_owned(),
        topic: "orders".to_owned(),
        payload: b"{}".to_vec(),
    };

    publisher
        .dispatch(message.clone())
        .await
        .expect("first publish confirms");
    publisher
        .dispatch(message)
        .await
        .expect("duplicate publish confirms");
    assert!(
        consumer
            .consume_one(&handler)
            .await
            .expect("first delivery succeeds")
    );
    assert!(
        consumer
            .consume_one(&handler)
            .await
            .expect("duplicate delivery succeeds")
    );

    assert_eq!(handler.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(inbox_count(&pool).await, 1);
}

#[tokio::test]
async fn transient_failure_is_retried_before_the_message_is_acknowledged() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("publisher connects");
    let consumer = RabbitMqConsumer::connect(
        &rabbitmq_url,
        &management_url,
        "test",
        &bindings(),
        pool.clone(),
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .expect("consumer connects");
    let handler = CountingHandler::new(1);

    publisher
        .dispatch(OutboxMessage {
            message_id: "transient-retry".to_owned(),
            topic: "orders".to_owned(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("publish confirms");
    assert!(
        consumer
            .consume_one(&handler)
            .await
            .expect("retry is scheduled")
    );
    consume_when_ready(&consumer, &handler).await;

    assert_eq!(handler.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(inbox_count(&pool).await, 1);
    assert_eq!(
        publisher
            .dead_letter_count()
            .await
            .expect("DLQ count is available"),
        0
    );
}

#[tokio::test]
async fn terminal_failure_routes_the_message_to_the_durable_dead_letter_queue() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("publisher connects");
    let consumer = RabbitMqConsumer::connect(
        &rabbitmq_url,
        &management_url,
        "test",
        &bindings(),
        pool,
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .expect("consumer connects");
    let handler = CountingHandler::new(usize::MAX);

    publisher
        .dispatch(OutboxMessage {
            message_id: "terminal-failure".to_owned(),
            topic: "orders".to_owned(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("publish confirms");
    for _ in 0..4 {
        consume_when_ready(&consumer, &handler).await;
    }

    assert_eq!(handler.attempts.load(Ordering::SeqCst), 4);
    assert_eq!(
        publisher
            .dead_letter_count()
            .await
            .expect("DLQ count is available"),
        1
    );
}

#[tokio::test]
async fn redrive_preserves_message_identity_and_returns_the_message_to_idempotent_consumption() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("publisher connects");
    let consumer = RabbitMqConsumer::connect(
        &rabbitmq_url,
        &management_url,
        "test",
        &bindings(),
        pool.clone(),
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .expect("consumer connects");
    let failing_handler = CountingHandler::new(usize::MAX);

    publisher
        .dispatch(OutboxMessage {
            message_id: "redrive-idempotent".to_owned(),
            topic: "orders".to_owned(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("publish confirms");
    for _ in 0..4 {
        consume_when_ready(&consumer, &failing_handler).await;
    }

    assert_eq!(
        publisher
            .redrive_dead_letters()
            .await
            .expect("redrive confirms publishes"),
        1
    );
    let successful_handler = CountingHandler::new(0);
    assert!(
        consumer
            .consume_one(&successful_handler)
            .await
            .expect("redriven delivery succeeds")
    );

    assert_eq!(successful_handler.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(inbox_count(&pool).await, 1);
    assert_eq!(
        publisher.dead_letter_count().await.expect("DLQ is drained"),
        0
    );
}

struct EffectHandler {
    fail_after_effect: bool,
}

impl<U> MessageHandler<U> for EffectHandler
where
    U: DomainEffectUnitOfWorkPort,
{
    type Error = Box<dyn Error + Send + Sync>;

    fn handle(
        &self,
        message: &IncomingMessage,
        unit_of_work: &mut U,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let message_id = message.message_id.clone();
        let fail_after_effect = self.fail_after_effect;
        async move {
            unit_of_work.record_domain_effect(&message_id).await?;
            if fail_after_effect {
                return Err(Box::new(HandlerError) as Box<dyn Error + Send + Sync>);
            }
            Ok(())
        }
    }
}

async fn domain_effect_count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM domain_effects")
        .fetch_one(pool)
        .await
        .expect("domain effect count is available")
}

#[tokio::test]
async fn handler_effect_and_inbox_claim_commit_or_roll_back_together() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    sqlx::query("CREATE TABLE domain_effects (message_id TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("domain effect table is created");
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("RabbitMQ connects");
    let consumer = RabbitMqConsumer::connect(
        &rabbitmq_url,
        &management_url,
        "test",
        &bindings(),
        pool.clone(),
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .expect("consumer connects");

    publisher
        .dispatch(OutboxMessage {
            message_id: "atomic-rollback".into(),
            topic: "orders".into(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("message is published");
    consumer
        .consume_one(&EffectHandler {
            fail_after_effect: true,
        })
        .await
        .expect("failed handler is processed");
    assert_eq!(inbox_count(&pool).await, 0);
    assert_eq!(domain_effect_count(&pool).await, 0);
    let handler = EffectHandler {
        fail_after_effect: false,
    };
    consume_when_ready(&consumer, &handler).await;
    assert_eq!(inbox_count(&pool).await, 1);
    assert_eq!(domain_effect_count(&pool).await, 1);

    publisher
        .dispatch(OutboxMessage {
            message_id: "atomic-commit".into(),
            topic: "orders".into(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("message is published");
    // The earlier failed delivery has now been retried and committed.
    assert!(
        consumer
            .consume_one(&handler)
            .await
            .expect("successful handler is processed")
    );
    publisher
        .dispatch(OutboxMessage {
            message_id: "atomic-commit".into(),
            topic: "orders".into(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("duplicate is published");
    assert!(
        consumer
            .consume_one(&handler)
            .await
            .expect("duplicate is processed")
    );
    assert_eq!(inbox_count(&pool).await, 2);
    assert_eq!(domain_effect_count(&pool).await, 2);
}

#[tokio::test]
async fn malformed_message_is_confirmed_to_dead_letter_before_acknowledgement() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("RabbitMQ connects");
    let consumer = RabbitMqConsumer::connect(
        &rabbitmq_url,
        &management_url,
        "test",
        &bindings(),
        pool,
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .expect("consumer connects");

    let (_connection, channel) = open_rabbitmq_channel(&rabbitmq_url).await;
    channel
        .confirm_select(lapin::options::ConfirmSelectOptions::default())
        .await
        .expect("RabbitMQ publisher confirms are enabled");
    let confirmation = channel
        .basic_publish(
            "".into(),
            PRIMARY_QUEUE.into(),
            lapin::options::BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            b"not-json",
            lapin::BasicProperties::default(),
        )
        .await
        .expect("malformed message publish starts")
        .await
        .expect("malformed message publish is confirmed");
    assert!(confirmation.is_ack());
    assert!(
        consumer
            .consume_one(&CountingHandler::new(0))
            .await
            .expect("malformed delivery is handled")
    );
    assert_eq!(
        publisher
            .dead_letter_count()
            .await
            .expect("DLQ is inspected"),
        1
    );
}

#[tokio::test]
async fn confirmed_publish_then_rollback_is_recovered_and_idempotent() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    sqlx::query("CREATE TABLE domain_effects (message_id TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("domain effect table is created");
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("RabbitMQ connects");
    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::persist(&mut transaction, "crash-window", "orders", b"{}")
        .await
        .expect("outbox message is persisted");
    transaction.commit().await.expect("transaction commits");

    let mut transaction = pool.begin().await.expect("transaction starts");
    assert!(
        OutboxStore::dispatch_next(&mut transaction, &publisher)
            .await
            .expect("broker confirms publish")
    );
    transaction
        .rollback()
        .await
        .expect("simulated crash rolls back");
    assert_eq!(outbox_state(&pool, "crash-window").await, "pending");

    let mut transaction = pool.begin().await.expect("transaction starts");
    assert!(
        OutboxStore::dispatch_next(&mut transaction, &publisher)
            .await
            .expect("recovery republishes pending row")
    );
    transaction
        .commit()
        .await
        .expect("recovery commits sent state");

    let consumer = RabbitMqConsumer::connect(
        &rabbitmq_url,
        &management_url,
        "test",
        &bindings(),
        pool.clone(),
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .expect("consumer connects");
    let handler = EffectHandler {
        fail_after_effect: false,
    };
    assert!(
        consumer
            .consume_one(&handler)
            .await
            .expect("first delivery is consumed")
    );
    assert!(
        consumer
            .consume_one(&handler)
            .await
            .expect("recovered duplicate is consumed")
    );
    assert_eq!(domain_effect_count(&pool).await, 1);
}

#[tokio::test]
async fn consumer_loop_runs_the_injected_handler() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (pool, _database) = pool().await;
    sqlx::query("CREATE TABLE domain_effects (message_id TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("domain effect table is created");
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url, &management_url, "test", &bindings())
        .await
        .expect("RabbitMQ connects");
    let consumer = RabbitMqConsumer::connect(
        &rabbitmq_url,
        &management_url,
        "test",
        &bindings(),
        pool.clone(),
        DomainEffectUnitOfWorkFactory,
    )
    .await
    .expect("consumer connects");
    publisher
        .dispatch(OutboxMessage {
            message_id: "loop-injected-handler".into(),
            topic: "orders".into(),
            payload: b"{}".to_vec(),
        })
        .await
        .expect("message is published");

    let handler = EffectHandler {
        fail_after_effect: false,
    };
    let completed = async {
        while domain_effect_count(&pool).await != 1 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    };
    tokio::select! {
        result = consumer.consume_loop(&handler) => panic!("consumer loop stopped: {result:?}"),
        result = tokio::time::timeout(std::time::Duration::from_secs(15), completed) => {
            result.expect("handler effect committed before timeout");
        }
    }
}

fn service_command() -> Command {
    let mut command = Command::new(env!(concat!("CARGO_BIN_EXE_", env!("CARGO_PKG_NAME"))));
    for (key, _) in env::vars_os() {
        if key.to_string_lossy().starts_with("OTEL_") {
            command.env_remove(key);
        }
    }
    command
}

#[tokio::test]
async fn redrive_cli_succeeds_when_the_dead_letter_queue_is_empty() {
    let _slot = TEST_SLOTS.acquire().await.expect("test slot available");
    let (rabbitmq_url, management_url, _rabbitmq) = rabbitmq_url().await;
    let output = service_command()
        .arg("--redrive-dead-letters")
        .env("SERVICE_PROFILE", "production")
        .env("SERVICE_OTLP_ENDPOINT", "http://127.0.0.1:4318/v1/traces")
        .env(
            "SERVICE_DATABASE_URL",
            "postgres://unused:unused@127.0.0.1:1/service",
        )
        .env("SERVICE_RABBITMQ_URL", rabbitmq_url)
        .env("SERVICE_RABBITMQ_MANAGEMENT_URL", management_url)
        .env("SERVICE_IDENTITY", "test")
        .env("SERVICE_BIND_ADDRESS", "127.0.0.1:0")
        .output()
        .expect("redrive command starts");

    assert!(
        output.status.success(),
        "redrive command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn service_cli_exits_when_postgres_is_unavailable() {
    let output = service_command()
        .env("SERVICE_PROFILE", "production")
        .env("SERVICE_OTLP_ENDPOINT", "http://127.0.0.1:4318/v1/traces")
        .env(
            "SERVICE_DATABASE_URL",
            "postgres://unused:unused@127.0.0.1:1/service?connect_timeout=1",
        )
        .env(
            "SERVICE_RABBITMQ_URL",
            "amqp://guest:guest@127.0.0.1:5672/%2f",
        )
        .env("SERVICE_BIND_ADDRESS", "127.0.0.1:0")
        .output()
        .expect("service command starts");

    assert!(
        !output.status.success(),
        "service unexpectedly started without PostgreSQL"
    );
}
