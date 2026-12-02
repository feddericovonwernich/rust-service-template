use sqlx::{Postgres, Transaction};

pub struct InboxStore;

impl InboxStore {
    pub async fn claim(
        transaction: &mut Transaction<'_, Postgres>,
        message_id: &str,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            "INSERT INTO inbox_messages (message_id) VALUES ($1) ON CONFLICT (message_id) DO NOTHING",
        )
        .bind(message_id)
        .execute(&mut **transaction)
        .await?;
        Ok(result.rows_affected() == 1)
    }
}
