use std::future::Future;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingMessage {
    pub message_id: String,
    pub topic: String,
    pub payload: Vec<u8>,
}

/// Marker for an application-defined transaction-scoped unit of work.
///
/// A service defines its domain-specific repository capabilities as traits
/// extending this marker; adapters implement those capabilities per database.
pub trait MessageUnitOfWork: Send {}

pub trait MessageHandler<UnitOfWork>
where
    UnitOfWork: MessageUnitOfWork,
{
    type Error;

    fn handle(
        &self,
        message: &IncomingMessage,
        unit_of_work: &mut UnitOfWork,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}
