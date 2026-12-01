use std::error::Error;

use lapin::options::{BasicAckOptions, BasicGetOptions};
use sqlx::{PgPool, Postgres, Transaction};

use crate::startup::{
    message_handler::{IncomingMessage, MessageHandler, MessageUnitOfWork},
    postgres::InboxStore,
    rabbitmq::{PRIMARY_QUEUE, RabbitMqError, RabbitMqPublisher, outbox_message, retry_count},
};

const MAX_RETRIES: u8 = 3;

pub struct RabbitMqConsumer {
    pool: PgPool,
    publisher: RabbitMqPublisher,
}

pub struct PostgresMessageUnitOfWork<'unit_of_work, 'transaction> {
    transaction: &'unit_of_work mut Transaction<'transaction, Postgres>,
}

impl<'unit_of_work, 'transaction> PostgresMessageUnitOfWork<'unit_of_work, 'transaction> {
    fn new(transaction: &'unit_of_work mut Transaction<'transaction, Postgres>) -> Self {
        Self { transaction }
    }
}

impl MessageUnitOfWork for PostgresMessageUnitOfWork<'_, '_> {
    async fn record_domain_effect(
        &mut self,
        message_id: &str,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        sqlx::query("INSERT INTO domain_effects (message_id) VALUES ($1)")
            .bind(message_id)
            .execute(&mut **self.transaction)
            .await?;
        Ok(())
    }
}

impl RabbitMqConsumer {
    pub async fn connect(url: &str, pool: PgPool) -> Result<Self, RabbitMqError> {
        Ok(Self {
            pool,
            publisher: RabbitMqPublisher::connect(url).await?,
        })
    }

    pub async fn consume_loop<H>(&self, handler: &H) -> Result<(), Box<dyn Error>>
    where
        H: MessageHandler,
    {
        loop {
            if !self.consume_one(handler).await? {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }

    pub async fn consume_one<H>(&self, handler: &H) -> Result<bool, Box<dyn Error>>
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
        let outbound = match outbox_message(&message.delivery.data, &message.delivery.properties) {
            Ok(message) => message,
            Err(_) => {
                self.publisher
                    .dead_letter_raw(&message.delivery.data, &message.delivery.properties)
                    .await?;
                message.delivery.ack(BasicAckOptions::default()).await?;
                return Ok(true);
            }
        };
        let retry_count = retry_count(&message.delivery.properties);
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

        let handled = {
            let mut unit_of_work = PostgresMessageUnitOfWork::new(&mut transaction);
            handler.handle(&incoming, &mut unit_of_work).await
        };
        match handled {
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
