use std::time::Duration;

pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
pub const CLIENT_TIMEOUT: Duration = Duration::from_secs(10);
pub const SERVER_PORT: u16 = 8080;
pub const SERVER_HOST: &str = "127.0.0.1";
pub const TICKET_TIMEOUT: Duration = Duration::from_secs(15);
