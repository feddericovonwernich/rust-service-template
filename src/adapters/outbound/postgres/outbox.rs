use sqlx::{Postgres, Transaction};

pub struct OutboxStore;

impl OutboxStore {
    pub async fn persist(
        transaction: &mut Transaction<'_, Postgres>,
        message_id: &str,
        topic: &str,
        payload: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO outbox_messages (message_id, topic, payload) VALUES ($1, $2, $3)",
        )
        .bind(message_id)
        .bind(topic)
        .bind(payload)
        .execute(&mut **transaction)
        .await?;
        Ok(())
    }

    pub async fn mark_sent(
        transaction: &mut Transaction<'_, Postgres>,
        message_id: &str,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            "UPDATE outbox_messages SET state = 'sent', sent_at = CURRENT_TIMESTAMP WHERE message_id = $1 AND state = 'pending'",
        )
        .bind(message_id)
        .execute(&mut **transaction)
        .await?;
        Ok(result.rows_affected() == 1)
    }
}
