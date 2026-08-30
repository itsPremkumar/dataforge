use thiserror::Error;

#[derive(Error, Debug, Clone)]
pub enum DataForgeError {
    #[error("Schema error: {0}")]
    Schema(String),

    #[error("Pipeline error: {0}")]
    Pipeline(String),

    #[error("Kafka error: {0}")]
    Kafka(String),

    #[error("Store error: {0}")]
    Store(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("IO error: {0}")]
    Io(String),

    #[error("Exactly-once violation: {0}")]
    ExactlyOnceViolation(String),

    #[error("Dashboard error: {0}")]
    Dashboard(String),
}

pub type Result<T> = std::result::Result<T, DataForgeError>;
