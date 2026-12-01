use std::{error::Error, future::Future};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingMessage {
    pub message_id: String,
    pub topic: String,
    pub payload: String,
}

/// Application-owned transaction boundary for message handlers.
///
/// Services extend this port with their transaction-scoped repository methods;
/// adapters keep database driver types behind the boundary.
pub trait MessageUnitOfWork: Send {
    fn record_domain_effect(
        &mut self,
        message_id: &str,
    ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send;
}

pub trait MessageHandler {
    type Error;

    fn handle<U>(
        &self,
        message: &IncomingMessage,
        unit_of_work: &mut U,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send
    where
        U: MessageUnitOfWork;
}
