use actix_ws::{Message, Session};
use futures_util::StreamExt as _;
use std::sync::Arc;
use std::time::Instant;
use tokio::{sync::mpsc, time::interval};
use uuid::Uuid;

use crate::config::{CLIENT_TIMEOUT, HEARTBEAT_INTERVAL};
use crate::models::{IncomingPayload, Role};
use crate::state::AppState;

pub async fn handle_chat_ws(
    mut session: Session,
    mut msg_stream: actix_ws::MessageStream,
    state: Arc<AppState>,
    role: Role,
    explicit_id: Option<Uuid>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let conn_id = state.add_connection(tx, role, explicit_id).await;

    let mut last_heartbeat = Instant::now();
    let mut interval = interval(HEARTBEAT_INTERVAL);

    let close_reason = loop {
        tokio::select! {
            Some(msg) = rx.recv() => {
                if session.text(msg).await.is_err() {
                    break None;
                }
            }

            Some(Ok(msg)) = msg_stream.next() => {
                match msg {
                    Message::Ping(bytes) => {
                        last_heartbeat = Instant::now();
                        let _ = session.pong(&bytes).await;
                    }
                    Message::Pong(_) => {
                        last_heartbeat = Instant::now();
                    }
                    Message::Text(text) => {
                        let Ok(payload) = serde_json::from_str::<IncomingPayload>(&text) else {
                            log::warn!("Payload JSON invalide reçu du client {}", conn_id);
                            continue;
                        };

                        state.route_message(conn_id, role, payload.target_id, payload.content).await;
                    }
                    Message::Close(reason) => break reason,
                    _ => break None,
                }
            }

            _ = interval.tick() => {
                if Instant::now().duration_since(last_heartbeat) > CLIENT_TIMEOUT {
                    break None;
                }
                if session.ping(b"").await.is_err() {
                    break None;
                }
            }

            else => break None,
        }
    };

    state.remove_connection(conn_id, role).await;
    let _ = session.close(close_reason).await;
}
