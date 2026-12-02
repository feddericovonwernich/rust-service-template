pub mod inbox;
pub mod outbox;

#[allow(unused_imports)]
pub use inbox::InboxStore;
#[allow(unused_imports)]
pub use outbox::OutboxStore;

use sqlx::{PgPool, postgres::PgPoolOptions};

pub async fn connect(database_url: &str) -> Result<PgPool, Box<dyn std::error::Error>> {
    let pool = PgPoolOptions::new().connect(database_url).await?;
    sqlx::migrate!("./migrations").run(&pool).await?;
    Ok(pool)
}
