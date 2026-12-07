use std::error::Error;

use sqlx::{Postgres, Transaction};

use crate::startup::outbox_dispatch::{OutboxDispatcher, OutboxMessage};
pub struct OutboxStore;

impl OutboxStore {
    pub async fn persist(
        transaction: &mut Transaction<'_, Postgres>,
        message_id: &str,
        topic: &str,
        payload: &[u8],
    ) -> Result<(), sqlx::Error> {
        if message_id.is_empty()
            || message_id.len() > 255
            || message_id.contains('\0')
            || topic.is_empty()
            || topic.len() > 255
            || topic.bytes().any(|c| matches!(c, b'\0' | b'*' | b'#'))
        {
            return Err(sqlx::Error::InvalidArgument(
                "invalid message ID or event type".into(),
            ));
        }
        sqlx::query("INSERT INTO outbox_messages (message_id, topic, payload) VALUES ($1, $2, $3)")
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

    /// Holds one row lock through broker confirmation. This limits throughput by broker round-trip
    /// latency; upgrade to leased claims when a single dispatcher can no longer meet demand.
    pub async fn dispatch_next<D>(
        transaction: &mut Transaction<'_, Postgres>,
        dispatcher: &D,
    ) -> Result<bool, Box<dyn Error + Send + Sync>>
    where
        D: OutboxDispatcher,
        D::Error: Error + Send + Sync + 'static,
    {
        let message = sqlx::query_as::<_, (String, String, Vec<u8>)>(
            "SELECT message_id, topic, payload
             FROM outbox_messages
             WHERE state = 'pending'
             ORDER BY created_at
             LIMIT 1
             FOR UPDATE SKIP LOCKED",
        )
        .fetch_optional(&mut **transaction)
        .await?;
        let Some((message_id, topic, payload)) = message else {
            return Ok(false);
        };

        dispatcher
            .dispatch(OutboxMessage {
                message_id: message_id.clone(),
                topic,
                payload,
            })
            .await?;
        Self::mark_sent(transaction, &message_id).await?;
        Ok(true)
    }
}
