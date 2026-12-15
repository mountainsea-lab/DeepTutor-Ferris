//! Native Rust `M-09` (Domestic IM), `M-10` (Matrix), and `M-11` (International & Community IM)
//! channels and Partner persistence store matching `deeptutor/services/partners/manager.py`.

pub mod channels;
pub mod config;
pub mod domestic;
pub mod matrix;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum PartnerError {
    #[error("Invalid input: {0}")]
    InvalidInput(String),
    #[error("Partner already exists: {0}")]
    AlreadyExists(String),
    #[error("Not found: {0}")]
    NotFound(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("YAML error: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Channel protocol error: {0}")]
    Channel(String),
}
