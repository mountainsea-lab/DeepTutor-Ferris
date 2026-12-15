//! Subagent backend registry & concurrent local CLI probing
//! matching `deeptutor/services/subagent/registry.py`.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::process::Command;

#[derive(Debug, Clone, Copy)]
pub struct BackendDescriptor {
    pub kind: &'static str,
    pub display_name: &'static str,
    pub cli_command: Option<&'static str>,
    pub local_cli: bool,
    pub detectable: bool,
}

pub const REGISTERED_BACKENDS: &[BackendDescriptor] = &[
    BackendDescriptor {
        kind: "claude_code",
        display_name: "Claude Code",
        cli_command: Some("claude"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "codex",
        display_name: "Codex CLI",
        cli_command: Some("codex"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "grok",
        display_name: "Grok CLI",
        cli_command: Some("grok"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "antigravity",
        display_name: "Antigravity CLI",
        cli_command: Some("agy"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "kimi",
        display_name: "Kimi CLI",
        cli_command: Some("kimi"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "opencode",
        display_name: "OpenCode",
        cli_command: Some("opencode"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "mimo",
        display_name: "MiMo Code",
        cli_command: Some("mimo"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "hermes",
        display_name: "Hermes Agent",
        cli_command: Some("hermes"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "hermes_remote",
        display_name: "Hermes Remote",
        cli_command: None,
        local_cli: false,
        detectable: true,
    },
    BackendDescriptor {
        kind: "openclaw",
        display_name: "OpenClaw",
        cli_command: Some("openclaw"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "deepseek_harness",
        display_name: "DeepSeek Harness",
        cli_command: Some("deepseek"),
        local_cli: true,
        detectable: true,
    },
    BackendDescriptor {
        kind: "acp",
        display_name: "ACP Agent",
        cli_command: None,
        local_cli: true,
        detectable: true,
    },
];

pub fn list_backend_kinds() -> Vec<&'static str> {
    REGISTERED_BACKENDS.iter().map(|b| b.kind).collect()
}

pub fn get_backend(kind: &str) -> Option<&'static BackendDescriptor> {
    let clean = kind.trim();
    REGISTERED_BACKENDS.iter().find(|b| b.kind == clean)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DetectResult {
    pub kind: String,
    pub display_name: String,
    pub available: bool,
    pub version: String,
    pub detail: String,
}

async fn probe_cli(cmd: &str, arg: &str) -> Result<String, String> {
    let fut = Command::new(cmd).arg(arg).output();
    let out = tokio::time::timeout(Duration::from_secs(3), fut)
        .await
        .map_err(|_| format!("Timed out running `{cmd} {arg}`"))?
        .map_err(|e| format!("{e}"))?;
    if !out.status.success() {
        return Err(format!("Exit code {:?}", out.status.code()));
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        Ok(String::from_utf8_lossy(&out.stderr).trim().to_string())
    } else {
        Ok(trimmed.lines().next().unwrap_or("").trim().to_string())
    }
}

pub async fn detect_backend(desc: &BackendDescriptor) -> DetectResult {
    let Some(cmd) = desc.cli_command else {
        return DetectResult {
            kind: desc.kind.to_string(),
            display_name: desc.display_name.to_string(),
            available: false,
            version: String::new(),
            detail: format!(
                "Configure {} endpoint in Subagent settings.",
                desc.display_name
            ),
        };
    };

    match probe_cli(cmd, "--version").await {
        Ok(version) => {
            if desc.kind == "grok" {
                let help_ok = tokio::time::timeout(
                    Duration::from_secs(3),
                    Command::new(cmd).arg("--help").output(),
                )
                .await
                .ok()
                .and_then(Result::ok)
                .is_some_and(|o| {
                    let s = String::from_utf8_lossy(&o.stdout);
                    s.contains("--output-format") && s.contains("streaming-json")
                });
                if !help_ok {
                    return DetectResult {
                        kind: desc.kind.to_string(),
                        display_name: desc.display_name.to_string(),
                        available: false,
                        version: String::new(),
                        detail: "Incompatible grok binary (requires native `--output-format streaming-json`)."
                            .to_string(),
                    };
                }
            }
            DetectResult {
                kind: desc.kind.to_string(),
                display_name: desc.display_name.to_string(),
                available: true,
                version,
                detail: String::new(),
            }
        }
        Err(_) => DetectResult {
            kind: desc.kind.to_string(),
            display_name: desc.display_name.to_string(),
            available: false,
            version: String::new(),
            detail: format!("`{cmd}` was not found on PATH."),
        },
    }
}

/// Concurrently probe all detectable subagent backends.
pub async fn detect_all() -> Vec<DetectResult> {
    let mut handles = Vec::with_capacity(REGISTERED_BACKENDS.len());
    for desc in REGISTERED_BACKENDS {
        if desc.local_cli || desc.detectable {
            handles.push(tokio::spawn(async move { detect_backend(desc).await }));
        }
    }
    let mut out = Vec::with_capacity(handles.len());
    for h in handles {
        if let Ok(res) = h.await {
            out.push(res);
        }
    }
    out
}
