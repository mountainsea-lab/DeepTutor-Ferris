//! Native Rust `M-15` Security Guard middleware matching `deeptutor/api/security_guard.py`.
//!
//! Disabled by default (`system.json -> security_guard.enabled == false`).
//! When enabled:
//! - Resolves real client IP honoring `trusted_proxies` (IP/CIDR) right-to-left over `X-Forwarded-For`
//! - Enforces `exempt_ips`, `whitelist`, `blacklist` (IP or CIDR notation via `ipnet`)
//! - Enforces per-IP sliding-window rate limits (`rate_limit` / `rate_limit_window` seconds -> HTTP 429)
//! - Screens URL path, query string, and non-Referer headers for traversal/probe/SQLi/XSS/cmdi patterns -> HTTP 400
//! - Never reads request bodies and never intercepts WebSocket upgrades or `/_front_door/*`.
//! - Kill switch: `RUST_ANYTHING_UNIT_SECURITY_GUARD=original` disables native guard enforcement.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_config::SecurityGuardSettings;
use ipnet::IpNet;
use regex::Regex;
use serde_json::json;

use crate::native_routes::{AppState, unit_killed_to_original};

const MAX_TRACKED_IPS: usize = 16_384;

#[derive(Clone, Default)]
pub struct SecurityGuardState {
    hits: Arc<Mutex<HashMap<IpAddr, VecDeque<Instant>>>>,
}

impl SecurityGuardState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a request for `ip` inside the sliding window and return `Ok(())` or `Err(retry_after_secs)`.
    fn check_rate_limit(&self, ip: IpAddr, limit: u32, window_secs: u32) -> Result<(), u64> {
        let now = Instant::now();
        let window = Duration::from_secs(u64::from(window_secs.max(1)));
        let max_hits = limit.max(1) as usize;

        let mut map = self.hits.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() >= MAX_TRACKED_IPS && !map.contains_key(&ip) {
            map.retain(|_, q| q.back().is_some_and(|t| now.duration_since(*t) < window));
        }
        let queue = map.entry(ip).or_default();
        while let Some(&front) = queue.front() {
            if now.duration_since(front) >= window {
                queue.pop_front();
            } else {
                break;
            }
        }
        if queue.len() >= max_hits {
            let wait = queue
                .front()
                .map(|oldest| {
                    window
                        .saturating_sub(now.duration_since(*oldest))
                        .as_secs()
                        .max(1)
                })
                .unwrap_or(1);
            return Err(wait);
        }
        queue.push_back(now);
        Ok(())
    }
}

fn ip_matches_entry(ip: IpAddr, entry: &str) -> bool {
    let trimmed = entry.trim();
    if trimmed.is_empty() {
        return false;
    }
    if let Ok(exact) = trimmed.parse::<IpAddr>() {
        return normalize_ip(ip) == normalize_ip(exact);
    }
    if let Ok(net) = trimmed.parse::<IpNet>() {
        return net.contains(&normalize_ip(ip));
    }
    false
}

fn ip_in_list(ip: IpAddr, list: &[String]) -> bool {
    list.iter().any(|entry| ip_matches_entry(ip, entry))
}

fn normalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 => v4,
    }
}

/// Resolve the effective client IP honoring `trusted_proxies` right-to-left over `X-Forwarded-For`.
pub fn resolve_client_ip(
    peer_ip: IpAddr,
    headers: &HeaderMap,
    trusted_proxies: &[String],
) -> IpAddr {
    let peer = normalize_ip(peer_ip);
    if !ip_in_list(peer, trusted_proxies) {
        return peer;
    }

    if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        let mut chain: Vec<IpAddr> = xff
            .split(',')
            .filter_map(|part| part.trim().parse::<IpAddr>().ok())
            .map(normalize_ip)
            .collect();
        while let Some(candidate) = chain.pop() {
            if !ip_in_list(candidate, trusted_proxies) {
                return candidate;
            }
        }
    }

    if let Some(real_ip) = headers
        .get("x-real-ip")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<IpAddr>().ok())
    {
        return normalize_ip(real_ip);
    }

    peer
}

struct DetectionRules {
    path_probes: Regex,
    traversal: Regex,
    sqli: Regex,
    xss: Regex,
    cmdi: Regex,
}

fn detection_rules() -> &'static DetectionRules {
    static RULES: OnceLock<DetectionRules> = OnceLock::new();
    RULES.get_or_init(|| DetectionRules {
        path_probes: Regex::new(
            r"(?i)(^|/)\.env($|[/.])|(^|/)\.git(/|$)|(^|/)(wp-admin|wp-login\.php|xmlrpc\.php|phpinfo\.php|cgi-bin)(/|$)|/etc/passwd",
        )
        .expect("valid probe regex"),
        traversal: Regex::new(r"(?i)(\.\./|\.\.\\|%2e%2e(%2f|%5c|/|\\)|%252e%252e)")
            .expect("valid traversal regex"),
        sqli: Regex::new(
            r"(?i)(\bunion\s+all\s+select\b|\bunion\s+select\b|'\s*or\s*'1'\s*=\s*'1|\bor\s+1\s*=\s*1\b|;\s*drop\s+table\b|\bsleep\s*\(\s*\d+\s*\)|\bbenchmark\s*\()",
        )
        .expect("valid sqli regex"),
        xss: Regex::new(r"(?i)(<\s*script\b|javascript\s*:|\bon(error|load|mouseover)\s*=)")
            .expect("valid xss regex"),
        cmdi: Regex::new(r"(?i)(;\s*(cat|ls|id|whoami|uname|curl|wget)\b|\|\s*(sh|bash|cmd)\b|\$\([^)]+\))")
            .expect("valid cmdi regex"),
    })
}

fn percent_decode_lossy(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Inspect path, query string, and non-Referer headers for attack patterns
/// (matching `security_guard.py`: never scans bodies, never flags Referer for SSRF).
pub fn detect_suspicious_request(
    path: &str,
    query: Option<&str>,
    headers: &HeaderMap,
) -> Option<&'static str> {
    let rules = detection_rules();
    let decoded_path = percent_decode_lossy(path);

    if rules.traversal.is_match(path) || rules.traversal.is_match(&decoded_path) {
        return Some("path_traversal");
    }
    if rules.path_probes.is_match(path) || rules.path_probes.is_match(&decoded_path) {
        return Some("scanner_probe");
    }

    if let Some(raw_q) = query
        && !raw_q.is_empty()
    {
        let decoded_q = percent_decode_lossy(raw_q);
        for candidate in [raw_q, decoded_q.as_str()] {
            if rules.traversal.is_match(candidate) {
                return Some("path_traversal");
            }
            if rules.sqli.is_match(candidate) {
                return Some("sqli");
            }
            if rules.xss.is_match(candidate) {
                return Some("xss");
            }
            if rules.cmdi.is_match(candidate) {
                return Some("command_injection");
            }
        }
    }

    for (name, value) in headers {
        let h = name.as_str();
        // Skip cookies/auth/referer/user-agent noise that legitimately carry symbols or LAN URLs.
        if matches!(
            h,
            "referer" | "origin" | "cookie" | "authorization" | "accept" | "accept-language"
        ) {
            continue;
        }
        let Ok(val_str) = value.to_str() else {
            continue;
        };
        if rules.xss.is_match(val_str) {
            return Some("xss");
        }
        if rules.sqli.is_match(val_str) {
            return Some("sqli");
        }
        if rules.cmdi.is_match(val_str) {
            return Some("command_injection");
        }
    }

    None
}

fn evaluate_guard(
    guard: &SecurityGuardState,
    cfg: &SecurityGuardSettings,
    peer_ip: IpAddr,
    path: &str,
    query: Option<&str>,
    headers: &HeaderMap,
) -> Option<Response> {
    if !cfg.enabled {
        return None;
    }

    let client_ip = resolve_client_ip(peer_ip, headers, &cfg.trusted_proxies);

    if ip_in_list(client_ip, &cfg.exempt_ips) {
        return None;
    }

    if !cfg.whitelist.is_empty() && !ip_in_list(client_ip, &cfg.whitelist) {
        return Some(
            (
                StatusCode::FORBIDDEN,
                Json(json!({ "detail": "IP address not allowed" })),
            )
                .into_response(),
        );
    }

    if ip_in_list(client_ip, &cfg.blacklist) {
        return Some(
            (
                StatusCode::FORBIDDEN,
                Json(json!({ "detail": "IP address is blocked" })),
            )
                .into_response(),
        );
    }

    if let Some(category) = detect_suspicious_request(path, query, headers) {
        return Some(
            (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "detail": "Suspicious request blocked by security guard",
                    "category": category,
                })),
            )
                .into_response(),
        );
    }

    if let Err(retry_after) =
        guard.check_rate_limit(client_ip, cfg.rate_limit, cfg.rate_limit_window)
    {
        let mut resp = (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "detail": "Rate limit exceeded" })),
        )
            .into_response();
        if let Ok(val) = HeaderValue::from_str(&retry_after.to_string()) {
            resp.headers_mut().insert(header::RETRY_AFTER, val);
        }
        return Some(resp);
    }

    None
}

pub async fn security_guard_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    if unit_killed_to_original("SECURITY_GUARD") {
        return next.run(req).await;
    }
    let path = req.uri().path();
    if path.starts_with("/_front_door/") {
        return next.run(req).await;
    }
    // Never screen WebSocket handshakes (matching security_guard.py:11).
    let is_ws = req
        .headers()
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    if is_ws {
        return next.run(req).await;
    }

    let cfg = state.core.settings.load_system(true).security_guard;
    if !cfg.enabled {
        return next.run(req).await;
    }

    let peer_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip())
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));

    if let Some(blocked) = evaluate_guard(
        &state.security_guard,
        &cfg,
        peer_ip,
        path,
        req.uri().query(),
        req.headers(),
    ) {
        return blocked;
    }

    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_xff_right_to_left_only_for_trusted_proxies() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("1.2.3.4, 203.0.113.5, 10.0.0.2"),
        );
        let trusted = vec!["127.0.0.1".to_string(), "10.0.0.0/8".to_string()];

        // Untrusted peer cannot spoof XFF
        let spoofed = resolve_client_ip("198.51.100.7".parse().unwrap(), &headers, &trusted);
        assert_eq!(spoofed, "198.51.100.7".parse::<IpAddr>().unwrap());

        // Trusted peer peels trusted proxy 10.0.0.2 and lands on 203.0.113.5
        let real = resolve_client_ip("127.0.0.1".parse().unwrap(), &headers, &trusted);
        assert_eq!(real, "203.0.113.5".parse::<IpAddr>().unwrap());
    }

    #[test]
    fn detects_probes_traversal_sqli_xss_while_ignoring_localhost_referer() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::REFERER,
            HeaderValue::from_static("http://127.0.0.1:3782/chat?tab=main"),
        );
        assert_eq!(
            detect_suspicious_request("/api/sessions", Some("limit=20"), &headers),
            None
        );
        assert_eq!(
            detect_suspicious_request("/.env", None, &headers),
            Some("scanner_probe")
        );
        assert_eq!(
            detect_suspicious_request("/api/%2e%2e/secret", None, &headers),
            Some("path_traversal")
        );
        assert_eq!(
            detect_suspicious_request("/api/sessions", Some("q=1+UNION+SELECT+password"), &headers),
            Some("sqli")
        );
        assert_eq!(
            detect_suspicious_request("/api/search", Some("q=<script>alert(1)</script>"), &headers),
            Some("xss")
        );
    }

    #[test]
    fn enforces_blacklist_whitelist_exempt_and_rate_limit() {
        let guard = SecurityGuardState::new();
        let cfg = SecurityGuardSettings {
            enabled: true,
            rate_limit: 2,
            rate_limit_window: 60,
            trusted_proxies: vec!["127.0.0.1".to_string()],
            exempt_ips: vec!["10.10.10.10".to_string()],
            whitelist: vec![],
            blacklist: vec!["192.0.2.0/24".to_string()],
        };
        let headers = HeaderMap::new();

        // Blacklisted CIDR -> 403
        let blocked = evaluate_guard(
            &guard,
            &cfg,
            "192.0.2.99".parse().unwrap(),
            "/health",
            None,
            &headers,
        )
        .unwrap();
        assert_eq!(blocked.status(), StatusCode::FORBIDDEN);

        // Exempt IP bypasses even probes & rate limits
        assert!(
            evaluate_guard(
                &guard,
                &cfg,
                "10.10.10.10".parse().unwrap(),
                "/.env",
                None,
                &headers,
            )
            .is_none()
        );

        // Normal client allowed 2 times, 3rd returns 429 with Retry-After
        let client: IpAddr = "203.0.113.42".parse().unwrap();
        assert!(evaluate_guard(&guard, &cfg, client, "/health", None, &headers).is_none());
        assert!(evaluate_guard(&guard, &cfg, client, "/health", None, &headers).is_none());
        let limited = evaluate_guard(&guard, &cfg, client, "/health", None, &headers).unwrap();
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(limited.headers().contains_key(header::RETRY_AFTER));
    }
}
