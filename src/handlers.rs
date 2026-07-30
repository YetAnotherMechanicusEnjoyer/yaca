use actix_web::{Error, HttpRequest, HttpResponse, Responder, web};
use serde::Deserialize;
use std::sync::Arc;
use uuid::Uuid;

use crate::models::Role;
use crate::session::handle_chat_ws;
use crate::state::AppState;

pub async fn generate_ws_ticket(state: web::Data<Arc<AppState>>) -> impl Responder {
    let agent_id = Uuid::new_v4();

    let ticket = state.generate_ticket(agent_id).await;
    HttpResponse::Ok().json(serde_json::json!({ "ticket": ticket }))
}

#[derive(Deserialize)]
pub struct WsQuery {
    pub ticket: String,
}

pub async fn agent_chat_route(
    req: HttpRequest,
    stream: web::Payload,
    query: web::Query<WsQuery>,
    state: web::Data<Arc<AppState>>,
) -> Result<HttpResponse, Error> {
    let app_state = state.get_ref().clone();

    let Some(agent_id) = app_state.validate_and_consume_ticket(&query.ticket).await else {
        log::warn!("WebSocket agent connexion attempt denied: invalid or expired ticket");
        return Ok(HttpResponse::Unauthorized().body("Access denied"));
    };

    let (res, session, msg_stream) = actix_ws::handle(&req, stream)?;

    actix_web::rt::spawn(handle_chat_ws(
        session,
        msg_stream,
        app_state,
        Role::Agent,
        Some(agent_id),
    ));

    Ok(res)
}

pub async fn client_chat_route(
    req: HttpRequest,
    stream: web::Payload,
    state: web::Data<Arc<AppState>>,
) -> Result<HttpResponse, Error> {
    let (res, session, msg_stream) = actix_ws::handle(&req, stream)?;
    let app_state = state.get_ref().clone();

    actix_web::rt::spawn(handle_chat_ws(
        session,
        msg_stream,
        app_state,
        Role::Client,
        None,
    ));

    Ok(res)
}
