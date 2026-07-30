use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Client,
    Agent,
}

#[derive(Deserialize)]
pub struct IncomingPayload {
    pub target_id: Option<Uuid>,
    pub content: String,
}

#[derive(Serialize)]
pub struct OutgoingPayload {
    pub sender_id: Uuid,
    pub content: String,
    pub is_agent: bool,
}
