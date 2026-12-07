use std::{error::Error, fmt, future::Future, sync::Arc};

use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties, ExchangeKind,
    options::{
        BasicAckOptions, BasicGetOptions, BasicPublishOptions, ConfirmSelectOptions,
        ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable, LongString, ShortString},
};

use crate::startup::outbox_dispatch::{OutboxDispatcher, OutboxMessage};

pub const EVENT_EXCHANGE: &str = "service.events";
const RETRY_COUNT_HEADER: &str = "x-service-retry-count";
const RETRY_DELAY_MILLIS: u32 = 1_000;

#[derive(Debug)]
pub enum RabbitMqError {
    Broker(lapin::Error),
    RejectedConfirmation,
    UnroutableMessage,
    MissingMessageId,
    MissingTopic,
    InvalidMessageId,
    InvalidTopic,
    InvalidRetryCount,
    InvalidTopology,
    StaleBindings,
    UnsafeRetryPolicy,
}

impl fmt::Display for RabbitMqError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Broker(error) => error.fmt(formatter),
            Self::RejectedConfirmation => formatter.write_str("broker rejected the publish"),
            Self::UnroutableMessage => formatter.write_str("broker returned an unroutable message"),
            Self::MissingMessageId => formatter.write_str("message is missing an ID"),
            Self::InvalidMessageId => {
                formatter.write_str("message ID must be a nonempty AMQP short string")
            }
            Self::InvalidTopic => formatter.write_str("topic must be a nonempty AMQP short string"),
            Self::InvalidRetryCount => formatter.write_str("invalid retry count"),
            Self::InvalidTopology => formatter.write_str("invalid RabbitMQ topology configuration"),
            Self::UnsafeRetryPolicy => {
                formatter.write_str("RabbitMQ retry policy verification failed")
            }
            Self::StaleBindings => formatter.write_str(
                "stale event bindings: reconcile broker bindings after coordinating all replicas",
            ),
            Self::MissingTopic => formatter.write_str("message is missing a topic"),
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
    primary_queue: String,
    retry_queue: String,
    dead_queue: String,
    management_url: String,
    management_client: reqwest::Client,
    vhost: String,
    connection_name: String,
}

impl RabbitMqPublisher {
    pub async fn connect(
        url: &str,
        management_url: &str,
        identity: &str,
        bindings: &[String],
    ) -> Result<Self, RabbitMqError> {
        if identity.len() > 214
            || identity.split('-').any(|part| {
                part.is_empty()
                    || !part
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            })
        {
            return Err(RabbitMqError::InvalidTopology);
        }
        for binding in bindings {
            if binding.is_empty() || binding.len() > 255 || binding.contains('\0') {
                return Err(RabbitMqError::InvalidTopic);
            }
        }
        let primary_queue = format!("service.{identity}.messages");
        let retry_queue = format!("{primary_queue}.retry");
        let dead_queue = format!("{primary_queue}.dead");
        let connection_name = format!("service-{}", uuid::Uuid::new_v4());
        let properties =
            ConnectionProperties::default().with_connection_name(connection_name.as_str().into());
        let connection = Arc::new(Connection::connect(url, properties).await?);
        let actual_vhost = connection.status().vhost();
        if actual_vhost.is_empty() {
            return Err(RabbitMqError::InvalidTopology);
        }
        let vhost = percent_encoding::utf8_percent_encode(
            actual_vhost.as_str(),
            percent_encoding::NON_ALPHANUMERIC,
        )
        .to_string();
        let channel = connection.create_channel().await?;
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await?;
        let publisher = Self {
            connection,
            channel,
            primary_queue,
            retry_queue,
            dead_queue,
            management_url: management_url.to_owned(),
            management_client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(3))
                .build()
                .map_err(|_| RabbitMqError::UnsafeRetryPolicy)?,
            vhost,
            connection_name,
        };
        publisher.verify_connection().await?;
        publisher.declare_queues().await?;
        publisher.verify_retry_policy().await?;
        publisher.verify_bindings(bindings, false).await?;
        for binding in bindings {
            publisher
                .channel
                .queue_bind(
                    publisher.primary_queue.as_str().into(),
                    EVENT_EXCHANGE.into(),
                    binding.as_str().into(),
                    QueueBindOptions::default(),
                    FieldTable::default(),
                )
                .await?;
        }
        publisher.verify_bindings(bindings, true).await?;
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
                self.dead_queue.as_str().into(),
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
            .basic_get(self.dead_queue.as_str().into(), BasicGetOptions::default())
            .await?
        {
            let original = &message.delivery.properties;
            let properties = original
                .clone()
                .with_headers(retry_headers(original.headers().as_ref(), 0));
            self.publish_raw_to_queue(&self.primary_queue, &message.delivery.data, properties)
                .await?;
            message.delivery.ack(BasicAckOptions::default()).await?;
            redriven += 1;
        }
        Ok(redriven)
    }
    pub(crate) async fn retry(
        &self,
        message: &OutboxMessage,
        properties: &BasicProperties,
        retry_count: u32,
    ) -> Result<(), RabbitMqError> {
        self.verify_connection().await?;
        self.verify_retry_policy().await?;
        self.publish_to(&self.retry_queue, message, properties.clone(), retry_count)
            .await?;
        self.verify_connection().await?;
        self.verify_retry_policy().await
    }

    pub(crate) async fn dead_letter(
        &self,
        message: &OutboxMessage,
        properties: &BasicProperties,
        retry_count: u32,
    ) -> Result<(), RabbitMqError> {
        self.publish_to(
            &self.dead_queue,
            message,
            without_expiration(properties),
            retry_count,
        )
        .await
    }

    pub(crate) async fn dead_letter_raw(
        &self,
        payload: &[u8],
        properties: &BasicProperties,
    ) -> Result<(), RabbitMqError> {
        self.publish_raw_to_queue(
            &self.dead_queue,
            payload,
            without_expiration(properties).with_delivery_mode(2),
        )
        .await
    }

    pub(crate) fn channel(&self) -> &Channel {
        &self.channel
    }
    pub(crate) fn primary_queue(&self) -> &str {
        &self.primary_queue
    }

    async fn declare_queues(&self) -> Result<(), RabbitMqError> {
        self.channel
            .exchange_declare(
                EVENT_EXCHANGE.into(),
                ExchangeKind::Topic,
                ExchangeDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await?;
        self.channel
            .queue_declare(
                self.primary_queue.as_str().into(),
                QueueDeclareOptions::durable(),
                FieldTable::default(),
            )
            .await?;
        let mut retry_arguments = FieldTable::default();
        retry_arguments.insert(
            "x-message-ttl".into(),
            AMQPValue::LongUInt(RETRY_DELAY_MILLIS),
        );
        retry_arguments.insert(
            "x-queue-type".into(),
            AMQPValue::LongString(LongString::from("quorum")),
        );
        retry_arguments.insert(
            "x-dead-letter-exchange".into(),
            AMQPValue::LongString(LongString::from("")),
        );
        retry_arguments.insert(
            "x-dead-letter-routing-key".into(),
            AMQPValue::LongString(LongString::from(self.primary_queue.as_str())),
        );
        self.channel
            .queue_declare(
                self.retry_queue.as_str().into(),
                QueueDeclareOptions::durable(),
                retry_arguments,
            )
            .await?;
        self.channel
            .queue_declare(
                self.dead_queue.as_str().into(),
                QueueDeclareOptions::durable(),
                FieldTable::default(),
            )
            .await?;
        Ok(())
    }
    async fn management_get(&self, path: &str) -> Result<serde_json::Value, RabbitMqError> {
        let mut url = reqwest::Url::parse(&self.management_url)
            .map_err(|_| RabbitMqError::UnsafeRetryPolicy)?;
        if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
            return Err(RabbitMqError::UnsafeRetryPolicy);
        }
        let username = percent_encoding::percent_decode_str(url.username())
            .decode_utf8()
            .map_err(|_| RabbitMqError::UnsafeRetryPolicy)?
            .into_owned();
        let password = url
            .password()
            .map(|value| {
                percent_encoding::percent_decode_str(value)
                    .decode_utf8()
                    .map(|value| value.into_owned())
            })
            .transpose()
            .map_err(|_| RabbitMqError::UnsafeRetryPolicy)?;
        url.set_path(path);
        url.set_query(None);
        let _ = url.set_username("");
        let _ = url.set_password(None);
        self.management_client
            .get(url)
            .basic_auth(username, password)
            .send()
            .await
            .map_err(|_| RabbitMqError::UnsafeRetryPolicy)?
            .error_for_status()
            .map_err(|_| RabbitMqError::UnsafeRetryPolicy)?
            .json()
            .await
            .map_err(|_| RabbitMqError::UnsafeRetryPolicy)
    }
    async fn verify_connection(&self) -> Result<(), RabbitMqError> {
        // RabbitMQ management publishes connection records asynchronously after AMQP opens.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            let response = self.management_get("/api/connections").await?;
            let connections = response
                .as_array()
                .ok_or(RabbitMqError::UnsafeRetryPolicy)?;
            let vhost = self.connection.status().vhost();
            let matches = connections
                .iter()
                .filter(|connection| {
                    connection["client_properties"]["connection_name"] == self.connection_name
                        && connection["vhost"] == vhost.as_str()
                })
                .count();
            if !self.connection.status().connected() || matches > 1 {
                return Err(RabbitMqError::UnsafeRetryPolicy);
            }
            if matches == 1 {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(RabbitMqError::UnsafeRetryPolicy);
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    }

    async fn verify_bindings(
        &self,
        bindings: &[String],
        require_all: bool,
    ) -> Result<(), RabbitMqError> {
        let response = self
            .management_get(&format!(
                "/api/queues/{}/{}/bindings",
                self.vhost, self.primary_queue
            ))
            .await?;
        let actual = response.as_array().ok_or(RabbitMqError::StaleBindings)?;
        for binding in actual {
            let source = binding["source"]
                .as_str()
                .ok_or(RabbitMqError::StaleBindings)?;
            if source == EVENT_EXCHANGE {
                let key = binding["routing_key"]
                    .as_str()
                    .ok_or(RabbitMqError::StaleBindings)?;
                let arguments = binding["arguments"]
                    .as_object()
                    .ok_or(RabbitMqError::StaleBindings)?;
                if !arguments.is_empty() || !bindings.iter().any(|allowed| allowed == key) {
                    return Err(RabbitMqError::StaleBindings);
                }
            }
        }
        if require_all
            && bindings.iter().any(|expected| {
                !actual.iter().any(|binding| {
                    binding["source"] == EVENT_EXCHANGE
                        && binding["routing_key"] == expected.as_str()
                })
            })
        {
            return Err(RabbitMqError::StaleBindings);
        }
        Ok(())
    }

    async fn verify_retry_policy(&self) -> Result<(), RabbitMqError> {
        let flags = self.management_get("/api/feature-flags").await?;
        let flags = flags.as_array().ok_or(RabbitMqError::UnsafeRetryPolicy)?;
        let mut matching = flags.iter().filter(|flag| flag["name"] == "stream_queue");
        if matching
            .next()
            .is_none_or(|flag| flag["state"] != "enabled")
            || matching.next().is_some()
        {
            return Err(RabbitMqError::UnsafeRetryPolicy);
        }
        let vhost = percent_encoding::percent_decode_str(&self.vhost)
            .decode_utf8()
            .map_err(|_| RabbitMqError::UnsafeRetryPolicy)?;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            let queue = self
                .management_get(&format!("/api/queues/{}/{}", self.vhost, self.retry_queue))
                .await?;
            if queue["name"] != self.retry_queue
                || queue["vhost"] != vhost.as_ref()
                || queue["arguments"]["x-queue-type"] != "quorum"
                || queue["arguments"]["x-dead-letter-exchange"] != ""
                || queue["arguments"]["x-dead-letter-routing-key"] != self.primary_queue
            {
                return Err(RabbitMqError::UnsafeRetryPolicy);
            }
            let policy = &queue["effective_policy_definition"];
            if !policy.is_null() && !policy.as_object().is_some_and(|object| object.is_empty()) {
                return if policy["dead-letter-strategy"] == "at-least-once"
                    && policy["overflow"] == "reject-publish"
                    && policy["dead-letter-exchange"] == ""
                {
                    Ok(())
                } else {
                    Err(RabbitMqError::UnsafeRetryPolicy)
                };
            }
            // The effective policy may not yet be published by management after declaration.
            if tokio::time::Instant::now() >= deadline {
                return Err(RabbitMqError::UnsafeRetryPolicy);
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    }

    async fn publish_to(
        &self,
        queue: &str,
        message: &OutboxMessage,
        properties: BasicProperties,
        retry_count: u32,
    ) -> Result<(), RabbitMqError> {
        let headers = retry_headers(properties.headers().as_ref(), retry_count);
        let properties = properties.with_delivery_mode(2).with_headers(headers);
        self.publish_raw_to_queue(queue, &message.payload, properties)
            .await
    }

    pub(crate) async fn publish_raw_to_queue(
        &self,
        queue: &str,
        payload: &[u8],
        properties: BasicProperties,
    ) -> Result<(), RabbitMqError> {
        self.publish_raw("", queue, payload, properties).await
    }

    async fn publish_raw(
        &self,
        exchange: &str,
        queue: &str,
        payload: &[u8],
        properties: BasicProperties,
    ) -> Result<(), RabbitMqError> {
        let confirmation = self
            .channel
            .basic_publish(
                exchange.into(),
                queue.into(),
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                payload,
                properties,
            )
            .await?
            .await?;
        if !confirmation.is_ack() {
            return Err(RabbitMqError::RejectedConfirmation);
        }
        if confirmation.take_message().is_none() {
            Ok(())
        } else {
            Err(RabbitMqError::UnroutableMessage)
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
        async move {
            validate_message(&message.message_id, &message.topic)?;
            let properties = BasicProperties::default()
                .with_message_id(ShortString::from(message.message_id.as_str()))
                .with_type(ShortString::from(message.topic.as_str()));
            self.publish_raw(
                EVENT_EXCHANGE,
                &message.topic,
                &message.payload,
                properties.with_delivery_mode(2),
            )
            .await
        }
    }
}

pub(crate) fn validate_message(message_id: &str, topic: &str) -> Result<(), RabbitMqError> {
    if message_id.is_empty() || message_id.len() > 255 || message_id.contains('\0') {
        return Err(RabbitMqError::InvalidMessageId);
    }
    if topic.is_empty()
        || topic.len() > 255
        || topic.bytes().any(|c| matches!(c, b'\0' | b'*' | b'#'))
    {
        return Err(RabbitMqError::InvalidTopic);
    }
    Ok(())
}

pub(crate) fn retry_count(properties: &BasicProperties) -> Result<u32, RabbitMqError> {
    let value = match properties
        .headers()
        .as_ref()
        .and_then(|headers| headers.inner().get(&ShortString::from(RETRY_COUNT_HEADER)))
    {
        None => 0,
        Some(AMQPValue::LongUInt(value)) => i64::from(*value),
        Some(AMQPValue::LongInt(value)) => i64::from(*value),
        Some(AMQPValue::ShortShortInt(value)) => i64::from(*value),
        Some(AMQPValue::ShortInt(value)) => i64::from(*value),
        Some(AMQPValue::ShortShortUInt(value)) => i64::from(*value),
        Some(AMQPValue::ShortUInt(value)) => i64::from(*value),
        Some(AMQPValue::LongLongInt(value)) => *value,
        _ => return Err(RabbitMqError::InvalidRetryCount),
    };
    if !(0..=i64::from(i32::MAX)).contains(&value) {
        return Err(RabbitMqError::InvalidRetryCount);
    }
    Ok(value as u32)
}

fn retry_headers(existing: Option<&FieldTable>, retry_count: u32) -> FieldTable {
    let mut headers = existing.cloned().unwrap_or_default();
    headers.insert(RETRY_COUNT_HEADER.into(), AMQPValue::LongUInt(retry_count));
    headers
}

fn without_expiration(properties: &BasicProperties) -> BasicProperties {
    if properties.expiration().is_none() {
        return properties.clone();
    }
    let mut result = BasicProperties::default();
    macro_rules! copy_property {
        ($get:ident, $set:ident) => {
            if let Some(value) = properties.$get() {
                result = result.$set(value.clone());
            }
        };
    }
    copy_property!(content_type, with_content_type);
    copy_property!(content_encoding, with_content_encoding);
    copy_property!(headers, with_headers);
    copy_property!(correlation_id, with_correlation_id);
    copy_property!(reply_to, with_reply_to);
    copy_property!(message_id, with_message_id);
    copy_property!(kind, with_type);
    copy_property!(user_id, with_user_id);
    copy_property!(app_id, with_app_id);
    copy_property!(cluster_id, with_cluster_id);
    if let Some(value) = properties.delivery_mode() {
        result = result.with_delivery_mode(*value);
    }
    if let Some(value) = properties.priority() {
        result = result.with_priority(*value);
    }
    if let Some(value) = properties.timestamp() {
        result = result.with_timestamp(*value);
    }
    result
}

pub(crate) fn outbox_message(
    payload: &[u8],
    properties: &BasicProperties,
) -> Result<OutboxMessage, RabbitMqError> {
    let message_id = properties
        .message_id()
        .as_ref()
        .ok_or(RabbitMqError::MissingMessageId)?
        .to_string();
    let topic = properties
        .kind()
        .as_ref()
        .ok_or(RabbitMqError::MissingTopic)?
        .to_string();
    validate_message(&message_id, &topic)?;
    Ok(OutboxMessage {
        message_id,
        topic,
        payload: payload.to_vec(),
    })
}
