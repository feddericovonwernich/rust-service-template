use sqlx::{Postgres, Transaction};

use crate::startup::postgres::OutboxStore;

pub async fn mark_sent(
    transaction: &mut Transaction<'_, Postgres>,
    message_id: &str,
) -> Result<bool, sqlx::Error> {
    OutboxStore::mark_sent(transaction, message_id).await
}
