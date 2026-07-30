mod config;
mod handlers;
mod models;
mod session;
mod state;

use crate::config::{SERVER_HOST, SERVER_PORT};
use crate::state::AppState;
use actix_web::{App, HttpServer, web};
use std::sync::Arc;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    env_logger::init_from_env(env_logger::Env::new().default_filter_or("info"));

    log::info!("Starting WebSocket server on {SERVER_HOST}:{SERVER_PORT}",);

    let app_state = Arc::new(AppState::new());

    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(app_state.clone()))
            .route("/api/ticket", web::post().to(handlers::generate_ws_ticket))
            .route("/ws/client", web::get().to(handlers::client_chat_route))
            .route("/ws/agent", web::get().to(handlers::agent_chat_route))
    })
    .bind((SERVER_HOST, SERVER_PORT))?
    .run()
    .await
}
