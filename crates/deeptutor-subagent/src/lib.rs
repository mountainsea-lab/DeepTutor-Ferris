//! Native Rust `M-14` subagent connector layer matching `deeptutor/services/subagent/`.
//!
//! Includes:
//! - `vt100`: VT100/ANSI escape & screen-buffer text scrubber (replacing Python `pyte`)
//! - `config`: `data/user/settings/subagent.json` settings load/merge/atomic-save
//! - `registry`: 12-backend subagent catalog & concurrent CLI detection (`detect_all`)
//! - `runner`: `tokio::process` streaming-json subprocess runner (Claude Code, Codex, Grok CLI).

pub mod config;
pub mod registry;
pub mod runner;
pub mod vt100;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum SubagentError {
    #[error("Unknown backend kind: {0}")]
    UnknownBackend(String),
    #[error("Process error: {0}")]
    Process(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
