#![allow(dead_code)]

#[path = "../src/config.rs"]
mod config;
#[path = "../src/http/mod.rs"]
mod http;
#[path = "../src/startup.rs"]
mod startup;
#[path = "../src/telemetry.rs"]
mod telemetry;

use std::{
    error::Error,
    fmt,
    future::Future,
    sync::atomic::{AtomicUsize, Ordering},
};

use sqlx::PgPool;
use startup::{
    message_handler::{IncomingMessage, MessageHandler},
    messaging::RabbitMqConsumer,
    outbox_dispatch::{OutboxDispatcher, OutboxMessage},
    postgres::{OutboxStore, connect},
    rabbitmq::RabbitMqPublisher,
};
use testcontainers::{GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner};

const RABBITMQ_IMAGE: &str = "rabbitmq";
const RABBITMQ_TAG: &str = "4.1-alpine";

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

async fn rabbitmq_url() -> (String, testcontainers::ContainerAsync<GenericImage>) {
    let container = GenericImage::new(RABBITMQ_IMAGE, RABBITMQ_TAG)
        .with_wait_for(WaitFor::message_on_stdout("Server startup complete"))
        .start()
        .await
        .expect("RabbitMQ container starts");
    let port = container
        .get_host_port_ipv4(5672)
        .await
        .expect("RabbitMQ port is mapped");

    (format!("amqp://127.0.0.1:{port}/%2f"), container)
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

impl MessageHandler for CountingHandler {
    type Error = HandlerError;

    fn handle(
        &self,
        _message: &IncomingMessage,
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

#[tokio::test]
async fn rejected_publish_leaves_the_outbox_message_pending() {
    let (pool, _database) = pool().await;
    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::persist(&mut transaction, "outbox-rejected", "orders", "{}")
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
async fn confirmed_publish_marks_one_outbox_message_sent_in_its_caller_transaction() {
    let (pool, _database) = pool().await;
    let (rabbitmq_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url)
        .await
        .expect("publisher connects");
    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::persist(&mut transaction, "outbox-confirmed", "orders", "{}")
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
    let (pool, _database) = pool().await;
    let (rabbitmq_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url)
        .await
        .expect("publisher connects");
    let mut transaction = pool.begin().await.expect("transaction starts");
    OutboxStore::persist(&mut transaction, "outbox-recovery", "orders", "{}")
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
async fn duplicate_delivery_invokes_the_handler_once() {
    let (pool, _database) = pool().await;
    let (rabbitmq_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url)
        .await
        .expect("publisher connects");
    let consumer = RabbitMqConsumer::connect(&rabbitmq_url, pool.clone())
        .await
        .expect("consumer connects");
    let handler = CountingHandler::new(0);
    let message = OutboxMessage {
        message_id: "duplicate-delivery".to_owned(),
        topic: "orders".to_owned(),
        payload: "{}".to_owned(),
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
    let (pool, _database) = pool().await;
    let (rabbitmq_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url)
        .await
        .expect("publisher connects");
    let consumer = RabbitMqConsumer::connect(&rabbitmq_url, pool.clone())
        .await
        .expect("consumer connects");
    let handler = CountingHandler::new(1);

    publisher
        .dispatch(OutboxMessage {
            message_id: "transient-retry".to_owned(),
            topic: "orders".to_owned(),
            payload: "{}".to_owned(),
        })
        .await
        .expect("publish confirms");
    assert!(
        consumer
            .consume_one(&handler)
            .await
            .expect("retry is scheduled")
    );
    assert!(
        consumer
            .consume_one(&handler)
            .await
            .expect("retried delivery succeeds")
    );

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
    let (pool, _database) = pool().await;
    let (rabbitmq_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url)
        .await
        .expect("publisher connects");
    let consumer = RabbitMqConsumer::connect(&rabbitmq_url, pool)
        .await
        .expect("consumer connects");
    let handler = CountingHandler::new(usize::MAX);

    publisher
        .dispatch(OutboxMessage {
            message_id: "terminal-failure".to_owned(),
            topic: "orders".to_owned(),
            payload: "{}".to_owned(),
        })
        .await
        .expect("publish confirms");
    for _ in 0..4 {
        assert!(
            consumer
                .consume_one(&handler)
                .await
                .expect("delivery is processed")
        );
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
    let (pool, _database) = pool().await;
    let (rabbitmq_url, _rabbitmq) = rabbitmq_url().await;
    let publisher = RabbitMqPublisher::connect(&rabbitmq_url)
        .await
        .expect("publisher connects");
    let consumer = RabbitMqConsumer::connect(&rabbitmq_url, pool.clone())
        .await
        .expect("consumer connects");
    let failing_handler = CountingHandler::new(usize::MAX);

    publisher
        .dispatch(OutboxMessage {
            message_id: "redrive-idempotent".to_owned(),
            topic: "orders".to_owned(),
            payload: "{}".to_owned(),
        })
        .await
        .expect("publish confirms");
    for _ in 0..4 {
        assert!(
            consumer
                .consume_one(&failing_handler)
                .await
                .expect("failed delivery is processed")
        );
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
