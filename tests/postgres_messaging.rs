#![allow(dead_code)]

#[path = "../src/config.rs"]
mod config;
#[path = "../src/http/mod.rs"]
mod http;
#[path = "../src/startup.rs"]
mod startup;
#[path = "../src/telemetry.rs"]
mod telemetry;

use sqlx::PgPool;
use startup::postgres::{InboxStore, OutboxStore, connect};
use testcontainers::{GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner};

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

async fn domain_effects(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM domain_effects")
        .fetch_one(pool)
        .await
        .expect("domain effects count")
}

#[tokio::test]
async fn migrations_create_messaging_tables_on_a_clean_database() {
    let (url, _container) = database_url().await;
    let pool = connect(&url).await.expect("migrations succeed");

    let tables = sqlx::query_scalar::<_, String>(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name",
    )
    .fetch_all(&pool)
    .await
    .expect("tables are listed");

    assert_eq!(
        tables,
        ["_sqlx_migrations", "inbox_messages", "outbox_messages"]
    );
}

#[tokio::test]
async fn outbox_and_domain_effect_roll_back_together() {
    let (url, _container) = database_url().await;
    let pool = connect(&url).await.expect("migrations succeed");
    sqlx::query("CREATE TABLE domain_effects (message_id TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("domain table created");

    let mut transaction = pool.begin().await.expect("transaction begins");
    sqlx::query("INSERT INTO domain_effects (message_id) VALUES ($1)")
        .bind("rolled-back")
        .execute(&mut *transaction)
        .await
        .expect("domain effect recorded");
    OutboxStore::persist(&mut transaction, "rolled-back", "orders", b"{}")
        .await
        .expect("outbox message recorded");
    transaction
        .rollback()
        .await
        .expect("transaction rolls back");

    assert_eq!(domain_effects(&pool).await, 0);
    let outbox_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outbox_messages")
        .fetch_one(&pool)
        .await
        .expect("outbox count");
    assert_eq!(outbox_count, 0);
}

#[tokio::test]
async fn outbox_and_domain_effect_commit_together() {
    let (url, _container) = database_url().await;
    let pool = connect(&url).await.expect("migrations succeed");
    sqlx::query("CREATE TABLE domain_effects (message_id TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("domain table created");

    let mut transaction = pool.begin().await.expect("transaction begins");
    sqlx::query("INSERT INTO domain_effects (message_id) VALUES ($1)")
        .bind("committed")
        .execute(&mut *transaction)
        .await
        .expect("domain effect recorded");
    OutboxStore::persist(&mut transaction, "committed", "orders", b"{}")
        .await
        .expect("outbox message recorded");
    transaction.commit().await.expect("transaction commits");

    assert_eq!(domain_effects(&pool).await, 1);
    let state: String =
        sqlx::query_scalar("SELECT state FROM outbox_messages WHERE message_id = $1")
            .bind("committed")
            .fetch_one(&pool)
            .await
            .expect("outbox message exists");
    assert_eq!(state, "pending");
}

#[tokio::test]
async fn duplicate_inbox_delivery_applies_one_business_effect() {
    let (url, _container) = database_url().await;
    let pool = connect(&url).await.expect("migrations succeed");
    sqlx::query("CREATE TABLE domain_effects (message_id TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("domain table created");

    for _ in 0..2 {
        let mut transaction = pool.begin().await.expect("transaction begins");
        if InboxStore::claim(&mut transaction, "delivery-1")
            .await
            .expect("inbox claim succeeds")
        {
            sqlx::query("INSERT INTO domain_effects (message_id) VALUES ($1)")
                .bind("delivery-1")
                .execute(&mut *transaction)
                .await
                .expect("business effect recorded once");
        }
        transaction.commit().await.expect("transaction commits");
    }

    assert_eq!(domain_effects(&pool).await, 1);
    let inbox_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM inbox_messages")
        .fetch_one(&pool)
        .await
        .expect("inbox count");
    assert_eq!(inbox_count, 1);
}
