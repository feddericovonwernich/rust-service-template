use std::future::Future;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingMessage {
    pub message_id: String,
    pub topic: String,
    pub payload: String,
}

pub trait MessageHandler {
    type Error;

    fn handle(
        &self,
        message: &IncomingMessage,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}
