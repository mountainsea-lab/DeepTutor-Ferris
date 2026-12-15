use std::ffi::OsString;
use std::io::Write;
use std::net::{Ipv6Addr, SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{FromRequestParts, Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

use crate::ws_proxy;

const ROOT: &str = match option_env!("RUST_ANYTHING_REPO") {
    Some(root) => root,
    None => concat!(env!("CARGO_MANIFEST_DIR"), "/../.."),
};
const RUN: &[&str] = &["python", "-m", "deeptutor.api.run_server"];
const FALLBACK_LOG: &str = "RUST_ANYTHING_FALLBACK_LOG";
const READY: Option<&str> = Some("GET /health/ready");
const DEFAULT_READY_TIMEOUT_SECS: u64 = 90;
const MAX_JOURNALED_BODY_BYTES: usize = 64 * 1024 * 1024;

fn resolve(word: &str, port: u16) -> OsString {
    let word = word.replace("{port}", &port.to_string());
    if word.starts_with('-') {
        return word.into();
    }
    let path = Path::new(ROOT).join(&word);
    let looks_like_path = word.contains('/') || word.contains('\\') || path.is_file();
    if looks_like_path && path.exists() {
        return std::path::absolute(&path).unwrap_or(path).into_os_string();
    }
    word.into()
}

fn log() -> Option<std::fs::File> {
    let path = std::env::var_os(FALLBACK_LOG)?;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .ok()
}

/// Tells `rust-anything app replay` this build counts its fallbacks, even when it makes none.
pub fn report_fallbacks() {
    let _ = log();
}

/// The original Python server — either spawned as a managed child process on a free loopback port
/// (default, 100% compatible with `rust-anything app replay`) or attached via `DEEPTUTOR_UPSTREAM_URL`.
#[derive(Clone)]
pub struct Original {
    base: String,
    mode: &'static str,
    client: reqwest::Client,
    child: Arc<Running>,
}

/// The original's process and the processes it started, stopped when the last handle goes.
struct Running(Mutex<Option<Child>>);

impl Running {
    fn none() -> Arc<Self> {
        Arc::new(Self(Mutex::new(None)))
    }

    fn signal(&self, signal: &str) {
        if let Ok(slot) = self.0.lock()
            && let Some(child) = slot.as_ref()
        {
            #[cfg(unix)]
            let _ = Command::new("kill")
                .args([signal, "--", &format!("-{}", child.id())])
                .stderr(Stdio::null())
                .status();
            #[cfg(windows)]
            if signal == "-KILL" {
                let _ = Command::new("taskkill")
                    .args(["/T", "/F", "/PID", &child.id().to_string()])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
        }
    }

    fn exited(&self) -> Option<std::process::ExitStatus> {
        let mut slot = self.0.lock().ok()?;
        slot.as_mut()?.try_wait().ok().flatten()
    }

    fn stop(&self) {
        self.signal("-KILL");
        if let Ok(mut slot) = self.0.lock()
            && let Some(mut child) = slot.take()
        {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Set by Ctrl-C or SIGTERM, which the original also gets: SIGTERM only while it starts, so
/// once it serves, the open requests finish before it stops.
static STOPPING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static STARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// A port free on both loopback addresses.
fn free_port() -> u16 {
    for _ in 0..16 {
        let v4 = TcpListener::bind("127.0.0.1:0").expect("a free port");
        let port = v4.local_addr().expect("a free port").port();
        match TcpListener::bind(SocketAddr::from((Ipv6Addr::LOCALHOST, port))) {
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => continue,
            _ => return port,
        }
    }
    panic!("no free loopback port");
}

fn build_proxy_client() -> reqwest::Client {
    // Deliberately omit a global `read_timeout` so long-lived SSE streams, LLM turns,
    // and heavy document ingestion requests are never cut off mid-stream.
    reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("an HTTP client")
}

fn ready_probe_request() -> Option<String> {
    if let Ok(custom) = std::env::var("DEEPTUTOR_READY_PATH") {
        let trimmed = custom.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
            return None;
        }
        return Some(if trimmed.contains(' ') {
            trimmed.to_string()
        } else {
            format!("GET {trimmed}")
        });
    }
    READY.map(str::to_owned)
}

fn ready_timeout() -> Duration {
    let secs = std::env::var("DEEPTUTOR_READY_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&s| s > 0)
        .unwrap_or(DEFAULT_READY_TIMEOUT_SECS);
    Duration::from_secs(secs)
}

impl Original {
    /// Attach to an already-running upstream HTTP/WS server without spawning a child process.
    /// Useful for external dev servers (`DEEPTUTOR_UPSTREAM_URL`) and automated integration tests.
    pub fn with_upstream_url(base_url: impl Into<String>) -> Self {
        let base = base_url.into().trim_end_matches('/').to_string();
        Self {
            base,
            mode: "external_upstream",
            client: build_proxy_client(),
            child: Running::none(),
        }
    }

    /// Pure-Rust standalone mode (`DEEPTUTOR_STANDALONE_RUST=1`): never spawns Python.
    /// Any unported route returns a structured JSON `501 Not Implemented`.
    pub fn standalone_rust() -> Self {
        Self {
            base: String::new(),
            mode: "standalone_rust",
            client: build_proxy_client(),
            child: Running::none(),
        }
    }

    pub fn is_standalone(&self) -> bool {
        self.mode == "standalone_rust"
    }

    pub fn upstream_base(&self) -> &str {
        &self.base
    }

    pub fn mode_label(&self) -> &'static str {
        self.mode
    }

    pub async fn start() -> Self {
        let standalone_env = std::env::var("DEEPTUTOR_STANDALONE_RUST")
            .ok()
            .map(|v| v.trim().to_ascii_lowercase());
        if matches!(standalone_env.as_deref(), Some("1" | "true" | "yes" | "on")) {
            STARTED.store(true, std::sync::atomic::Ordering::Relaxed);
            return Self::standalone_rust();
        }
        if let Ok(external) = std::env::var("DEEPTUTOR_UPSTREAM_URL") {
            let trimmed = external.trim();
            if !trimmed.is_empty() {
                STARTED.store(true, std::sync::atomic::Ordering::Relaxed);
                return Self::with_upstream_url(trimmed);
            }
        }
        let python_override = std::env::var("DEEPTUTOR_PYTHON")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());

        let force_python = matches!(
            standalone_env.as_deref(),
            Some("0" | "false" | "no" | "off")
        );
        let python_tree_present = Path::new(ROOT)
            .join("deeptutor")
            .join("api")
            .join("run_server.py")
            .is_file()
            || std::env::current_dir()
                .map(|d| {
                    d.join("deeptutor")
                        .join("api")
                        .join("run_server.py")
                        .is_file()
                })
                .unwrap_or(false);
        if !force_python && python_override.is_none() && !python_tree_present {
            tracing::info!(
                "No Python backend tree detected; defaulting to pure-Rust standalone mode"
            );
            STARTED.store(true, std::sync::atomic::Ordering::Relaxed);
            return Self::standalone_rust();
        }

        let client = build_proxy_client();
        let ready_req = ready_probe_request();
        let timeout = ready_timeout();

        let (default_program, rest) = RUN.split_first().expect("the original's command");

        let mut attempt = 0;
        'start: loop {
            attempt += 1;
            let port = free_port();
            let program = python_override.as_deref().unwrap_or(default_program);
            let mut command = Command::new(resolve(program, port));
            command
                .args(rest.iter().map(|w| resolve(w, port)))
                .args(std::env::args_os().skip(1))
                .current_dir(ROOT)
                .env("PORT", port.to_string())
                // DeepTutor's `run_server.py` reads `BACKEND_PORT` via `load_launch_settings`.
                .env("BACKEND_PORT", port.to_string())
                .env_remove(FALLBACK_LOG)
                .env_remove(journal::ENV)
                .stdin(Stdio::null());
            #[cfg(unix)]
            std::os::unix::process::CommandExt::process_group(&mut command, 0);
            #[cfg(unix)]
            let (mut interrupt, mut terminate) = {
                use tokio::signal::unix::{SignalKind, signal};
                (
                    signal(SignalKind::interrupt()).expect("a SIGINT handler"),
                    signal(SignalKind::terminate()).expect("a SIGTERM handler"),
                )
            };
            let running = Arc::new(Running(Mutex::new(Some(
                command
                    .spawn()
                    .expect("starting the original Python server"),
            ))));
            #[cfg(unix)]
            {
                let running = Arc::downgrade(&running);
                tokio::spawn(async move {
                    let signal = tokio::select! {
                        _ = interrupt.recv() => "-INT",
                        _ = terminate.recv() => "-TERM",
                    };
                    STOPPING.store(true, std::sync::atomic::Ordering::Relaxed);
                    if (signal == "-INT" || !STARTED.load(std::sync::atomic::Ordering::Relaxed))
                        && let Some(running) = running.upgrade()
                    {
                        running.signal(signal);
                    }
                });
            }
            let deadline = Instant::now().checked_add(timeout);
            loop {
                let mut up = None;
                for host in ["127.0.0.1", "[::1]"] {
                    let left = deadline.map_or(Duration::from_secs(5), |d| {
                        d.saturating_duration_since(Instant::now())
                            .min(Duration::from_secs(5))
                    });
                    let answers = if let Some(ref request) = ready_req {
                        let (method, path) = request.split_once(' ').unwrap_or(("GET", request));
                        let method = reqwest::Method::from_bytes(method.as_bytes())
                            .unwrap_or(reqwest::Method::GET);
                        let url = format!("http://{host}:{port}{path}");
                        left > Duration::ZERO
                            && tokio::time::timeout(left, client.request(method, url).send())
                                .await
                                .is_ok_and(|r| r.is_ok_and(|resp| resp.status().is_success()))
                    } else {
                        let ip = host.trim_matches(['[', ']']);
                        left > Duration::ZERO
                            && tokio::time::timeout(
                                left,
                                tokio::net::TcpStream::connect((ip, port)),
                            )
                            .await
                            .is_ok_and(|r| r.is_ok())
                    };
                    if answers {
                        up = Some(host);
                        break;
                    }
                }
                if STOPPING.load(std::sync::atomic::Ordering::Relaxed) {
                    panic!("stopped before the original listened on port {port}");
                }
                if let Some(status) = running.exited() {
                    let taken = std::net::TcpStream::connect(("127.0.0.1", port)).is_ok()
                        || std::net::TcpStream::connect((Ipv6Addr::LOCALHOST, port)).is_ok();
                    if taken && attempt < 3 {
                        continue 'start;
                    }
                    panic!("the original exited ({status}) before listening on port {port}");
                }
                if let Some(host) = up {
                    STARTED.store(true, std::sync::atomic::Ordering::Relaxed);
                    return Original {
                        base: format!("http://{host}:{port}"),
                        mode: "managed_child",
                        client,
                        child: running,
                    };
                }
                if !deadline.is_none_or(|d| Instant::now() < d) {
                    panic!(
                        "the original did not become ready on port {port} within {}s",
                        timeout.as_secs()
                    );
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    pub fn stop(&self) {
        self.child.stop();
    }
}

/// Writes the journal line off the async workers (the file system may be slow) and waits for it
/// before the answer goes out, so a client that has its answer finds the line written.
async fn journal_http(
    method: &str,
    target: &str,
    sent: &Option<axum::body::Bytes>,
    status: Option<u16>,
) {
    if let Some(sent) = sent {
        let (method, target, sent) = (method.to_string(), target.to_string(), sent.clone());
        let _ = tokio::task::spawn_blocking(move || {
            journal::record_http(&method, &target, &sent, status);
        })
        .await;
    }
}

/// Sends any unported HTTP, SSE, or WebSocket request to the original Python server.
/// Each call counts as one fallback for `rust-anything`.
pub async fn proxy(State(original): State<Original>, req: Request) -> Response {
    let (mut parts, body) = req.into_parts();
    let target = parts
        .uri
        .path_and_query()
        .map_or("/", |p| p.as_str())
        .to_string();
    let method_str = parts.method.to_string();

    if let Some(mut file) = log() {
        let _ = writeln!(file, "{method_str} {target}");
    }

    if original.is_standalone() {
        return (
            StatusCode::NOT_IMPLEMENTED,
            axum::Json(serde_json::json!({
                "detail": "Endpoint not yet migrated; server is running in standalone Rust mode without a Python upstream.",
                "standalone_rust": true,
                "method": method_str,
                "path": target,
            })),
        )
            .into_response();
    }

    // Intercept any WebSocket upgrade request (all 9 DeepTutor WS endpoints) and
    // bridge frames full-duplex instead of stripping Upgrade/Connection headers.
    if ws_proxy::is_websocket_upgrade(&parts.headers) {
        let sent = journal::enabled().then(axum::body::Bytes::new);
        let client_headers = parts.headers.clone();
        match WebSocketUpgrade::from_request_parts(&mut parts, &original).await {
            Ok(ws) => {
                let (status, resp) =
                    ws_proxy::handle_upgrade(ws, &client_headers, &target, &original).await;
                journal_http(&method_str, &target, &sent, status).await;
                return resp;
            }
            Err(rejection) => {
                let resp = rejection.into_response();
                journal_http(&method_str, &target, &sent, Some(resp.status().as_u16())).await;
                return resp;
            }
        }
    }

    let mut request = original
        .client
        .request(parts.method.clone(), format!("{}{target}", original.base));

    let sent = if journal::enabled() {
        let Ok(bytes) = axum::body::to_bytes(body, MAX_JOURNALED_BODY_BYTES).await else {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                "front door: request body too large or unreadable",
            )
                .into_response();
        };
        request = request.body(bytes.clone());
        Some(bytes)
    } else {
        // Stream request bodies directly so large PDF/DOCX/video uploads do not buffer in RAM.
        request = request.body(reqwest::Body::wrap_stream(body.into_data_stream()));
        None
    };

    let conn_headers: Vec<String> = parts
        .headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(|h| h.trim().to_ascii_lowercase())
        .collect();
    for (name, value) in &parts.headers {
        let lower = name.as_str().to_ascii_lowercase();
        let hop = matches!(
            lower.as_str(),
            "host"
                | "connection"
                | "keep-alive"
                | "proxy-connection"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
                | "content-length"
        ) || conn_headers.iter().any(|h| h == &lower);
        if !hop {
            request = request.header(name, value);
        }
    }

    match request.send().await {
        Ok(answer) => {
            let status = answer.status();
            let mut response = Response::builder().status(status);
            for (name, value) in answer.headers() {
                if name != header::TRANSFER_ENCODING && name != header::CONNECTION {
                    response = response.header(name, value);
                }
            }
            // Stream the response body directly (preserving SSE flush behavior & large downloads).
            journal_http(&method_str, &target, &sent, Some(status.as_u16())).await;
            response
                .body(Body::from_stream(answer.bytes_stream()))
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
        }
        Err(e) => {
            journal_http(&method_str, &target, &sent, None).await;
            (
                StatusCode::BAD_GATEWAY,
                format!("front door: the original did not answer: {e}"),
            )
                .into_response()
        }
    }
}

#[allow(dead_code)]
mod journal {
    // Compatible with `rust-anything`'s strict fallback journal reader (`obligations fallbacks`).

    use std::ffi::OsString;
    use std::io::Write;

    pub const ENV: &str = "RUST_ANYTHING_FALLBACK_JOURNAL";
    pub const MAX_FILE: u64 = 1024 * 1024;
    pub const MAX_LINE: usize = 64 * 1024;
    pub const HTTP_STATUS_MIN: u16 = 100;
    pub const HTTP_STATUS_MAX: u16 = 999;

    pub fn fnv(bytes: &[u8]) -> String {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for b in bytes {
            hash ^= u64::from(*b);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        format!("{hash:016x}")
    }

    fn target() -> Option<OsString> {
        std::env::var_os(ENV).filter(|path| !path.is_empty())
    }

    pub fn enabled() -> bool {
        target().is_some()
    }

    fn quote(text: &str, out: &mut String) {
        out.push('"');
        for c in text.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
                c => out.push(c),
            }
        }
        out.push('"');
    }

    pub fn cli_line(args: &[OsString], stdin: Option<&[u8]>, status: u8) -> String {
        let mut lossy = false;
        let mut line = String::from("{\"v\":1,\"kind\":\"cli\",\"args\":[");
        for (i, arg) in args.iter().enumerate() {
            if i > 0 {
                line.push(',');
            }
            match arg.to_str() {
                Some(text) => quote(text, &mut line),
                None => {
                    lossy = true;
                    quote(&arg.to_string_lossy(), &mut line);
                }
            }
        }
        line.push(']');
        if lossy {
            line.push_str(",\"lossy\":true");
        }
        if let Some(input) = stdin {
            line.push_str(&format!(
                ",\"stdin_bytes\":{},\"stdin_fnv\":\"{}\"",
                input.len(),
                fnv(input)
            ));
        }
        line.push_str(&format!(",\"status\":{status}}}"));
        bounded(line)
    }

    pub fn http_line(method: &str, path: &str, body: &[u8], status: Option<u16>) -> String {
        if !path.starts_with('/') {
            return skipped(path.len(), path.as_bytes());
        }
        let status = status.filter(|s| (HTTP_STATUS_MIN..=HTTP_STATUS_MAX).contains(s));
        let mut line = String::from("{\"v\":1,\"kind\":\"http\",\"method\":");
        quote(method, &mut line);
        line.push_str(",\"path\":");
        quote(path, &mut line);
        if !body.is_empty() {
            line.push_str(&format!(
                ",\"body_bytes\":{},\"body_fnv\":\"{}\"",
                body.len(),
                fnv(body)
            ));
        }
        if let Some(status) = status {
            line.push_str(&format!(",\"status\":{status}"));
        }
        line.push('}');
        bounded(line)
    }

    fn skipped(bytes: usize, what: &[u8]) -> String {
        format!(
            "{{\"v\":1,\"kind\":\"skipped\",\"bytes\":{bytes},\"fnv\":\"{}\"}}",
            fnv(what)
        )
    }

    fn bounded(line: String) -> String {
        if line.len() > MAX_LINE {
            skipped(line.len(), line.as_bytes())
        } else {
            line
        }
    }

    #[cfg(unix)]
    fn is_standard_stream(file: &std::fs::File) -> bool {
        use std::os::fd::AsFd;
        use std::os::unix::fs::MetadataExt;
        let Ok(mine) = file.metadata() else {
            return true;
        };
        [
            std::io::stdout().as_fd().try_clone_to_owned(),
            std::io::stderr().as_fd().try_clone_to_owned(),
        ]
        .into_iter()
        .flatten()
        .any(|fd| {
            std::fs::File::from(fd)
                .metadata()
                .is_ok_and(|m| m.dev() == mine.dev() && m.ino() == mine.ino())
        })
    }

    #[cfg(not(unix))]
    fn is_standard_stream(_file: &std::fs::File) -> bool {
        false
    }

    pub fn append_to(path: &std::ffi::OsStr, line: &str) {
        match std::fs::metadata(path) {
            Ok(meta) if meta.is_file() => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            _ => return,
        }
        let mut options = std::fs::OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let Ok(mut file) = options.open(path) else {
            return;
        };
        match file.metadata() {
            Ok(meta) if meta.is_file() && meta.len() < MAX_FILE => {}
            _ => return,
        }
        if is_standard_stream(&file) {
            return;
        }
        let mut bytes = Vec::with_capacity(line.len() + 1);
        bytes.extend_from_slice(line.as_bytes());
        bytes.push(b'\n');
        let _ = file.write_all(&bytes);
    }

    fn append(line: &str) {
        if let Some(path) = target() {
            append_to(&path, line);
        }
    }

    pub fn record_cli(args: &[OsString], stdin: Option<&[u8]>, status: u8) {
        if enabled() {
            append(&cli_line(args, stdin, status));
        }
    }

    pub fn record_http(method: &str, path: &str, body: &[u8], status: Option<u16>) {
        if enabled() {
            append(&http_line(method, path, body, status));
        }
    }
}

/// Ctrl-C or SIGTERM: stop taking requests and finish the open ones.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("a SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
