use std::future::Future;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxMessage {
    pub message_id: String,
    pub topic: String,
    pub payload: Vec<u8>,
}

pub trait OutboxDispatcher {
    type Error;

    fn dispatch(
        &self,
        message: OutboxMessage,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}
