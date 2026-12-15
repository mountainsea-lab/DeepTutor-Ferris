//! Native Rust resident-memory probe matching `deeptutor/runtime/memory_probe.py`
//! and `GET /api/system/memory`.

use std::collections::{HashMap, HashSet};

use serde::Serialize;
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};

pub const SUPERVISOR_PID_ENV: &str = "DEEPTUTOR_SUPERVISOR_PID";
pub const MAX_REPORTED_PROCESSES: usize = 12;

#[derive(Debug, Clone, Serialize)]
pub struct ProcessGroupRow {
    pub label: String,
    pub count: usize,
    pub rss_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MemoryResponsePayload {
    pub available: bool,
    pub total_rss_bytes: u64,
    pub limit_bytes: Option<u64>,
    pub available_bytes: Option<u64>,
    pub limit_source: &'static str,
    pub usage_ratio: Option<f64>,
    pub partial: bool,
    pub processes: Vec<ProcessGroupRow>,
}

pub fn capture() -> MemoryResponsePayload {
    let mut sys = System::new();
    sys.refresh_memory();
    sys.refresh_processes_specifics(
        ProcessesToUpdate::All,
        true,
        ProcessRefreshKind::nothing()
            .with_memory()
            .with_cmd(sysinfo::UpdateKind::OnlyIfNotSet),
    );

    let root_pid = std::env::var(SUPERVISOR_PID_ENV)
        .ok()
        .and_then(|raw| raw.trim().parse::<u32>().ok())
        .map(Pid::from_u32)
        .unwrap_or_else(|| Pid::from_u32(std::process::id()));

    // Collect root_pid and all its descendants.
    let mut tree_pids = HashSet::new();
    tree_pids.insert(root_pid);
    loop {
        let mut added = false;
        for (pid, proc_) in sys.processes() {
            if !tree_pids.contains(pid)
                && let Some(parent) = proc_.parent()
                && tree_pids.contains(&parent)
            {
                tree_pids.insert(*pid);
                added = true;
            }
        }
        if !added {
            break;
        }
    }

    let mut grouped: HashMap<String, (usize, u64)> = HashMap::new();
    let mut total_rss_bytes: u64 = 0;

    for pid in &tree_pids {
        if let Some(proc_) = sys.process(*pid) {
            let rss = proc_.memory();
            total_rss_bytes = total_rss_bytes.saturating_add(rss);
            let label = classify_process_label(proc_.name().to_string_lossy().as_ref());
            let entry = grouped.entry(label).or_insert((0, 0));
            entry.0 += 1;
            entry.1 = entry.1.saturating_add(rss);
        }
    }

    let mut ranked: Vec<ProcessGroupRow> = grouped
        .into_iter()
        .map(|(label, (count, rss_bytes))| ProcessGroupRow {
            label,
            count,
            rss_bytes,
        })
        .collect();
    ranked.sort_by(|a, b| {
        b.rss_bytes
            .cmp(&a.rss_bytes)
            .then_with(|| a.label.cmp(&b.label))
    });

    let mut processes = Vec::new();
    if ranked.len() > MAX_REPORTED_PROCESSES {
        let overflow = ranked.split_off(MAX_REPORTED_PROCESSES);
        processes.extend(ranked);
        let other_count: usize = overflow.iter().map(|r| r.count).sum();
        let other_rss: u64 = overflow.iter().map(|r| r.rss_bytes).sum();
        processes.push(ProcessGroupRow {
            label: "other".to_string(),
            count: other_count,
            rss_bytes: other_rss,
        });
    } else {
        processes = ranked;
    }

    let total_mem = sys.total_memory();
    let avail_mem = sys.available_memory();
    let (limit_bytes, available_bytes, limit_source) = if total_mem > 0 {
        (Some(total_mem), Some(avail_mem), "host")
    } else {
        (None, None, "unknown")
    };
    let usage_ratio = limit_bytes
        .filter(|&lim| lim > 0)
        .map(|lim| total_rss_bytes as f64 / lim as f64);

    MemoryResponsePayload {
        available: !processes.is_empty(),
        total_rss_bytes,
        limit_bytes,
        available_bytes,
        limit_source,
        usage_ratio,
        partial: false,
        processes,
    }
}

fn classify_process_label(name: &str) -> String {
    let lower = name.trim().to_ascii_lowercase();
    if lower.contains("deeptutor-server") {
        "rust-backend".to_string()
    } else if lower.contains("python") {
        "python-worker".to_string()
    } else if lower.contains("node") {
        "frontend".to_string()
    } else if lower.is_empty() {
        "process".to_string()
    } else {
        lower
    }
}
