use std::{collections::HashMap, time::Instant};
use tokio::sync::{RwLock, mpsc};
use uuid::Uuid;

use crate::{
    config::TICKET_TIMEOUT,
    models::{OutgoingPayload, Role},
};

pub struct AppState {
    clients: RwLock<HashMap<Uuid, mpsc::UnboundedSender<String>>>,
    agents: RwLock<HashMap<Uuid, mpsc::UnboundedSender<String>>>,
    tickets: RwLock<HashMap<String, (Uuid, Instant)>>,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            clients: RwLock::new(HashMap::new()),
            agents: RwLock::new(HashMap::new()),
            tickets: RwLock::new(HashMap::new()),
        }
    }

    pub async fn generate_ticket(&self, agent_id: Uuid) -> String {
        let ticket = Uuid::new_v4().to_string();
        let expiration = Instant::now() + TICKET_TIMEOUT;

        self.tickets
            .write()
            .await
            .insert(ticket.clone(), (agent_id, expiration));
        ticket
    }

    pub async fn validate_and_consume_ticket(&self, ticket: &str) -> Option<Uuid> {
        let mut tickets = self.tickets.write().await;

        if let Some((agent_id, expiration)) = tickets.remove(ticket)
            && Instant::now() <= expiration
        {
            return Some(agent_id);
        }
        None
    }

    pub async fn add_connection(
        &self,
        tx: mpsc::UnboundedSender<String>,
        role: Role,
        explicit_id: Option<Uuid>,
    ) -> Uuid {
        let id = explicit_id.unwrap_or_else(Uuid::new_v4);

        match role {
            Role::Client => self.clients.write().await.insert(id, tx),
            Role::Agent => self.agents.write().await.insert(id, tx),
        };
        id
    }

    pub async fn remove_connection(&self, id: Uuid, role: Role) {
        match role {
            Role::Client => self.clients.write().await.remove(&id),
            Role::Agent => self.agents.write().await.remove(&id),
        };
    }

    pub async fn route_message(
        &self,
        sender_id: Uuid,
        role: Role,
        target_id: Option<Uuid>,
        content: String,
    ) {
        let payload = OutgoingPayload {
            sender_id,
            content,
            is_agent: role == Role::Agent,
        };

        let Ok(json_msg) = serde_json::to_string(&payload) else {
            log::error!("Error serializing message");
            return;
        };

        match role {
            Role::Client => {
                let agents = self.agents.read().await;
                for tx in agents.values() {
                    let _ = tx.send(json_msg.clone());
                }
            }
            Role::Agent => {
                let Some(client_id) = target_id else {
                    log::warn!("Agent {sender_id} doesn't have a specified target_id",);
                    return;
                };

                let clients = self.clients.read().await;
                if let Some(tx) = clients.get(&client_id) {
                    let _ = tx.send(json_msg);
                }
            }
        }
    }
}
