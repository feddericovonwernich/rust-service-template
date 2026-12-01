use std::{error::Error, fmt, future::Future, sync::Arc};

use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties,
    options::{
        BasicAckOptions, BasicGetOptions, BasicPublishOptions, ConfirmSelectOptions,
        QueueDeclareOptions,
    },
    types::{FieldTable, ShortString},
};

use crate::startup::outbox_dispatch::{OutboxDispatcher, OutboxMessage};

pub const PRIMARY_QUEUE: &str = "service.messages";
pub const DEAD_LETTER_QUEUE: &str = "service.messages.dead";

#[derive(Debug)]
pub enum RabbitMqError {
    Broker(lapin::Error),
    RejectedConfirmation,
    MissingMessageId,
    MissingTopic,
    InvalidPayload,
}

impl fmt::Display for RabbitMqError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Broker(error) => error.fmt(formatter),
            Self::RejectedConfirmation => formatter.write_str("broker rejected the publish"),
            Self::MissingMessageId => formatter.write_str("message is missing an ID"),
            Self::MissingTopic => formatter.write_str("message is missing a topic"),
            Self::InvalidPayload => formatter.write_str("message payload is not UTF-8"),
        }
    }
}

impl Error for RabbitMqError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Broker(error) => Some(error),
            _ => None,
        }
    }
}

impl From<lapin::Error> for RabbitMqError {
    fn from(error: lapin::Error) -> Self {
        Self::Broker(error)
    }
}

#[derive(Clone)]
pub struct RabbitMqPublisher {
    connection: Arc<Connection>,
    channel: Channel,
}

impl RabbitMqPublisher {
    pub async fn connect(url: &str) -> Result<Self, RabbitMqError> {
        let connection = Arc::new(Connection::connect(url, ConnectionProperties::default()).await?);
        let channel = connection.create_channel().await?;
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await?;
        let publisher = Self {
            connection,
            channel,
        };
        publisher.declare_queues().await?;
        Ok(publisher)
    }

    pub fn is_connected(&self) -> bool {
        self.connection.status().connected()
    }

    pub async fn close(&self) -> Result<(), RabbitMqError> {
        self.connection
            .close(200, "service shutdown".into())
            .await?;
        Ok(())
    }

    pub async fn dead_letter_count(&self) -> Result<u32, RabbitMqError> {
        Ok(self
            .channel
            .queue_declare(
                DEAD_LETTER_QUEUE.into(),
                QueueDeclareOptions::durable(),
                FieldTable::default(),
            )
            .await?
            .message_count())
    }

    pub async fn redrive_dead_letters(&self) -> Result<usize, RabbitMqError> {
        let mut redriven = 0;
        while let Some(message) = self
            .channel
            .basic_get(DEAD_LETTER_QUEUE.into(), BasicGetOptions::default())
            .await?
        {
            let outbound = outbox_message(&message.delivery.data, &message.delivery.properties)?;
            self.publish_to(PRIMARY_QUEUE, &outbound, 0).await?;
            message.delivery.ack(BasicAckOptions::default()).await?;
            redriven += 1;
        }
        Ok(redriven)
    }

    pub(crate) async fn retry(
        &self,
        message: &OutboxMessage,
        retry_count: u8,
    ) -> Result<(), RabbitMqError> {
        self.publish_to(PRIMARY_QUEUE, message, retry_count).await
    }

    pub(crate) async fn dead_letter(
        &self,
        message: &OutboxMessage,
        retry_count: u8,
    ) -> Result<(), RabbitMqError> {
        self.publish_to(DEAD_LETTER_QUEUE, message, retry_count)
            .await
    }

    pub(crate) fn channel(&self) -> &Channel {
        &self.channel
    }

    async fn declare_queues(&self) -> Result<(), RabbitMqError> {
        self.channel
            .queue_declare(
                PRIMARY_QUEUE.into(),
                QueueDeclareOptions::durable(),
                FieldTable::default(),
            )
            .await?;
        self.channel
            .queue_declare(
                DEAD_LETTER_QUEUE.into(),
                QueueDeclareOptions::durable(),
                FieldTable::default(),
            )
            .await?;
        Ok(())
    }

    async fn publish_to(
        &self,
        queue: &str,
        message: &OutboxMessage,
        retry_count: u8,
    ) -> Result<(), RabbitMqError> {
        let properties = BasicProperties::default()
            .with_delivery_mode(2)
            .with_message_id(ShortString::from(message.message_id.as_str()))
            .with_type(ShortString::from(message.topic.as_str()))
            .with_priority(retry_count);
        let confirmation = self
            .channel
            .basic_publish(
                "".into(),
                queue.into(),
                BasicPublishOptions::default(),
                message.payload.as_bytes(),
                properties,
            )
            .await?
            .await?;
        if confirmation.is_ack() {
            Ok(())
        } else {
            Err(RabbitMqError::RejectedConfirmation)
        }
    }
}

impl OutboxDispatcher for RabbitMqPublisher {
    type Error = RabbitMqError;

    #[allow(clippy::manual_async_fn)]
    fn dispatch(
        &self,
        message: OutboxMessage,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async move { self.retry(&message, 0).await }
    }
}

pub(crate) fn outbox_message(
    payload: &[u8],
    properties: &BasicProperties,
) -> Result<OutboxMessage, RabbitMqError> {
    Ok(OutboxMessage {
        message_id: properties
            .message_id()
            .as_ref()
            .ok_or(RabbitMqError::MissingMessageId)?
            .to_string(),
        topic: properties
            .kind()
            .as_ref()
            .ok_or(RabbitMqError::MissingTopic)?
            .to_string(),
        payload: String::from_utf8(payload.to_vec()).map_err(|_| RabbitMqError::InvalidPayload)?,
    })
}
