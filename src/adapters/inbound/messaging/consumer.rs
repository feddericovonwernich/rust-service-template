use std::error::Error;

use lapin::options::{BasicAckOptions, BasicGetOptions};
use sqlx::{PgConnection, PgPool};

use crate::startup::{
    message_handler::{IncomingMessage, MessageHandler, MessageUnitOfWork},
    postgres::InboxStore,
    rabbitmq::{RabbitMqError, RabbitMqPublisher, outbox_message, retry_count},
};

const MAX_RETRIES: u32 = 3;

pub trait PostgresUnitOfWorkFactory {
    type UnitOfWork<'transaction>: MessageUnitOfWork;

    fn bind<'transaction>(
        &self,
        connection: &'transaction mut PgConnection,
    ) -> Self::UnitOfWork<'transaction>;
}

pub struct RabbitMqConsumer<Factory> {
    pool: PgPool,
    publisher: RabbitMqPublisher,
    unit_of_work_factory: Factory,
}

impl<Factory> RabbitMqConsumer<Factory>
where
    Factory: PostgresUnitOfWorkFactory,
{
    pub async fn connect(
        url: &str,
        management_url: &str,
        identity: &str,
        bindings: &[String],
        pool: PgPool,
        unit_of_work_factory: Factory,
    ) -> Result<Self, RabbitMqError> {
        Ok(Self {
            pool,
            publisher: RabbitMqPublisher::connect(url, management_url, identity, bindings).await?,
            unit_of_work_factory,
        })
    }

    pub async fn consume_loop<Handler>(&self, handler: &Handler) -> Result<(), Box<dyn Error>>
    where
        for<'transaction> Handler: MessageHandler<Factory::UnitOfWork<'transaction>>,
    {
        loop {
            if !self.consume_one(handler).await? {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    }

    pub async fn consume_one<Handler>(&self, handler: &Handler) -> Result<bool, Box<dyn Error>>
    where
        for<'transaction> Handler: MessageHandler<Factory::UnitOfWork<'transaction>>,
    {
        let Some(message) = self
            .publisher
            .channel()
            .basic_get(
                self.publisher.primary_queue().into(),
                BasicGetOptions::default(),
            )
            .await?
        else {
            return Ok(false);
        };
        let envelope = outbox_message(&message.delivery.data, &message.delivery.properties)
            .and_then(|outbound| {
                retry_count(&message.delivery.properties).map(|count| (outbound, count))
            });
        let (outbound, retry_count) = match envelope {
            Ok(envelope) => envelope,
            Err(_) => {
                self.publisher
                    .dead_letter_raw(&message.delivery.data, &message.delivery.properties)
                    .await?;
                message.delivery.ack(BasicAckOptions::default()).await?;
                return Ok(true);
            }
        };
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
            let mut unit_of_work = self.unit_of_work_factory.bind(&mut transaction);
            handler.handle(&incoming, &mut unit_of_work).await.is_ok()
        };
        if handled {
            transaction.commit().await?;
            message.delivery.ack(BasicAckOptions::default()).await?;
        } else if retry_count < MAX_RETRIES {
            drop(transaction);
            self.publisher
                .retry(&outbound, &message.delivery.properties, retry_count + 1)
                .await?;
            message.delivery.ack(BasicAckOptions::default()).await?;
        } else {
            drop(transaction);
            self.publisher
                .dead_letter(&outbound, &message.delivery.properties, retry_count)
                .await?;
            message.delivery.ack(BasicAckOptions::default()).await?;
        }
        Ok(true)
    }
}
