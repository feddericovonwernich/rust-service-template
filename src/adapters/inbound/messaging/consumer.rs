use std::error::Error;

use lapin::options::{BasicAckOptions, BasicGetOptions};
use sqlx::PgPool;

use crate::startup::{
    message_handler::{IncomingMessage, MessageHandler},
    postgres::InboxStore,
    rabbitmq::{PRIMARY_QUEUE, RabbitMqError, RabbitMqPublisher, outbox_message},
};

const MAX_RETRIES: u8 = 3;

pub struct RabbitMqConsumer {
    pool: PgPool,
    publisher: RabbitMqPublisher,
}

impl RabbitMqConsumer {
    pub async fn connect(url: &str, pool: PgPool) -> Result<Self, RabbitMqError> {
        Ok(Self {
            pool,
            publisher: RabbitMqPublisher::connect(url).await?,
        })
    }

    pub async fn consume_one<H>(&self, handler: &H) -> Result<bool, Box<dyn Error + Send + Sync>>
    where
        H: MessageHandler,
    {
        let Some(message) = self
            .publisher
            .channel()
            .basic_get(PRIMARY_QUEUE.into(), BasicGetOptions::default())
            .await?
        else {
            return Ok(false);
        };
        let outbound = outbox_message(&message.delivery.data, &message.delivery.properties)?;
        let retry_count = message.delivery.properties.priority().unwrap_or(0);
        let incoming = IncomingMessage {
            message_id: outbound.message_id.clone(),
            topic: outbound.topic.clone(),
            payload: outbound.payload.clone(),
        };

        let mut transaction = self.pool.begin().await?;
        if !InboxStore::claim(&mut transaction, &incoming.message_id).await? {
            transaction.commit().await?;
            message.delivery.ack(BasicAckOptions::default()).await?;
            return Ok(true);
        }

        match handler.handle(&incoming).await {
            Ok(()) => {
                transaction.commit().await?;
                message.delivery.ack(BasicAckOptions::default()).await?;
            }
            Err(_) if retry_count < MAX_RETRIES => {
                drop(transaction);
                self.publisher.retry(&outbound, retry_count + 1).await?;
                message.delivery.ack(BasicAckOptions::default()).await?;
            }
            Err(_) => {
                drop(transaction);
                self.publisher.dead_letter(&outbound, retry_count).await?;
                message.delivery.ack(BasicAckOptions::default()).await?;
            }
        }
        Ok(true)
    }
}
