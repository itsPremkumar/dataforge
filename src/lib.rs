pub mod error;
pub mod kafka;
pub mod monitoring;
pub mod pipeline;
pub mod schema;
pub mod store;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const NAME: &str = env!("CARGO_PKG_NAME");
