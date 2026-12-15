//! Native Rust `M-13` replacement for DeepTutor:
//! - Keyless DuckDuckGo HTML web search (`ddg`)
//! - SSRF-hardened HTTP fetch + readable HTML-to-Markdown extraction (`extractor`)

pub mod ddg;
pub mod extractor;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum FetchError {
    #[error("Invalid input: {0}")]
    InvalidInput(String),
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Provider error: {0}")]
    Provider(String),
}
