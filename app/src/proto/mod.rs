pub mod addr;
pub mod authx;
pub mod fnos_session;
pub mod fnos_ws;
pub mod http;
pub mod sign;
pub mod trace;
pub mod transfer;
pub mod ws;

/// Application identity shared by HTTP and WebSocket requests.
pub const USER_AGENT: &str = concat!("fn-sync-client/", env!("CARGO_PKG_VERSION"), " (linux)");
