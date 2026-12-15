//! SSRF-hardened HTTP fetcher + readable HTML-to-Markdown extractor
//! matching `deeptutor/tools/web_fetch.py`.
//!
//! Security guarantees:
//! - Only `http://` and `https://` schemes are accepted.
//! - Every host (initial URL and every redirect hop up to `MAX_REDIRECTS`) is
//!   DNS-resolved and rejected if any IP is loopback, private RFC1918, link-local,
//!   CGNAT (`100.64.0.0/10`), unique-local IPv6, multicast, or unspecified.
//! - Streaming response download stops hard at `MAX_RESPONSE_BYTES` (4 MiB).
//! - Readable HTML-to-Markdown conversion via `scraper` strips navigation/chrome
//!   and prefers `<article>` / `<main>` content blocks.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use futures_util::StreamExt;
use scraper::{ElementRef, Html, Node, Selector};
use serde::{Deserialize, Serialize};
use url::Url;

pub const DEFAULT_MAX_CHARS: usize = 50_000;
pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const DEFAULT_TIMEOUT_SECS: u64 = 15;
pub const MAX_REDIRECTS: usize = 5;
pub const DEFAULT_USER_AGENT: &str = "DeepTutor/1.0 (+https://hkuds.dev/deeptutor)";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FetchOutcome {
    pub ok: bool,
    pub markdown: String,
    pub url: String,
    pub title: String,
    pub truncated: bool,
    pub error: String,
}

impl FetchOutcome {
    pub fn err(url: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            ok: false,
            markdown: String::new(),
            url: url.into(),
            title: String::new(),
            truncated: false,
            error: error.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FetchOptions {
    pub max_chars: usize,
    pub timeout_secs: u64,
    pub user_agent: String,
    /// Only for isolated local tests pointing at `127.0.0.1` mock servers;
    /// MUST stay `false` in production!
    pub allow_private_hosts: bool,
}

impl Default for FetchOptions {
    fn default() -> Self {
        Self {
            max_chars: DEFAULT_MAX_CHARS,
            timeout_secs: DEFAULT_TIMEOUT_SECS,
            user_agent: DEFAULT_USER_AGENT.to_string(),
            allow_private_hosts: false,
        }
    }
}

/// Returns `true` if `ip` is private, loopback, link-local, CGNAT, multicast, or unspecified.
pub fn is_disallowed_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_disallowed_v4(v4),
        IpAddr::V6(v6) => is_disallowed_v6(v6),
    }
}

fn is_disallowed_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_multicast()
        || ip.is_unspecified()
        // Shared address space / CGNAT: 100.64.0.0/10
        || (o[0] == 100 && (o[1] & 0xC0) == 64)
        // Reserved / benchmark / current network
        || o[0] == 0
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19))
        || o[0] >= 240
}

fn is_disallowed_v6(ip: Ipv6Addr) -> bool {
    if let Some(mapped) = ip.to_ipv4_mapped() {
        return is_disallowed_v4(mapped);
    }
    let seg0 = ip.segments()[0];
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        // Unique local fc00::/7
        || (seg0 & 0xfe00) == 0xfc00
        // Link-local fe80::/10
        || (seg0 & 0xffc0) == 0xfe80
}

/// Validate a URL host against SSRF rules (checks IP literals and DNS answers).
pub async fn validate_host_safe(host: &str, port: u16) -> Result<(), String> {
    let trimmed = host.trim().trim_matches(['[', ']']);
    if trimmed.is_empty() {
        return Err("URL is missing a host.".to_string());
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower == "localhost" || lower.ends_with(".localhost") || lower.ends_with(".local") {
        return Err(format!(
            "Refusing to fetch private/loopback host: {trimmed}."
        ));
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        if is_disallowed_ip(ip) {
            return Err(format!(
                "Refusing to fetch private/loopback host: {trimmed}."
            ));
        }
        return Ok(());
    }

    let lookup = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::net::lookup_host((trimmed, port)),
    )
    .await
    .map_err(|_| format!("DNS lookup timed out for host: {trimmed}."))?
    .map_err(|e| format!("DNS resolution failed for {trimmed}: {e}"))?;

    let mut any = false;
    for addr in lookup {
        any = true;
        if is_disallowed_ip(addr.ip()) {
            return Err(format!(
                "Refusing to fetch private/loopback host: {trimmed}."
            ));
        }
    }
    if !any {
        return Err(format!("DNS returned no addresses for host: {trimmed}."));
    }
    Ok(())
}

/// Extract `(title, markdown)` from raw HTML using `scraper`.
pub fn html_to_markdown(html: &str) -> (String, String) {
    let doc = Html::parse_document(html);

    let title = Selector::parse("title")
        .ok()
        .and_then(|sel| doc.select(&sel).next())
        .map(|el| {
            el.text()
                .collect::<String>()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_default();

    // Prefer semantic content containers before falling back to `<body>` or root.
    let container = ["article", "main", "[role='main']", "body"]
        .iter()
        .find_map(|css| {
            Selector::parse(css)
                .ok()
                .and_then(|s| doc.select(&s).next())
        })
        .unwrap_or_else(|| doc.root_element());

    let mut out = String::new();
    render_element(container, &mut out, 0);
    let cleaned = normalize_markdown(&out);
    (title, cleaned)
}

const SKIP_TAGS: &[&str] = &[
    "script", "style", "noscript", "template", "svg", "canvas", "iframe", "nav", "footer", "aside",
    "form", "button",
];

fn render_element(el: ElementRef<'_>, out: &mut String, list_depth: usize) {
    let tag = el.value().name().to_ascii_lowercase();
    if SKIP_TAGS.contains(&tag.as_str()) {
        return;
    }

    match tag.as_str() {
        "h1" | "h2" | "h3" | "h4" | "h5" | "h6" => {
            let level = tag[1..].parse::<usize>().unwrap_or(1);
            let text = inline_text(el);
            if !text.is_empty() {
                ensure_blank_line(out);
                for _ in 0..level {
                    out.push('#');
                }
                out.push(' ');
                out.push_str(&text);
                out.push_str("\n\n");
            }
        }
        "p" => {
            let text = inline_text(el);
            if !text.is_empty() {
                ensure_blank_line(out);
                out.push_str(&text);
                out.push_str("\n\n");
            }
        }
        "pre" => {
            let raw = el.text().collect::<String>();
            let trimmed = raw.trim_matches('\n');
            if !trimmed.trim().is_empty() {
                ensure_blank_line(out);
                out.push_str("```\n");
                out.push_str(trimmed);
                out.push_str("\n```\n\n");
            }
        }
        "blockquote" => {
            let mut inner = String::new();
            for child in el.children() {
                if let Some(child_el) = ElementRef::wrap(child) {
                    render_element(child_el, &mut inner, list_depth);
                } else if let Node::Text(t) = child.value() {
                    let s = t.text.trim();
                    if !s.is_empty() {
                        inner.push_str(s);
                        inner.push('\n');
                    }
                }
            }
            let norm = normalize_markdown(&inner);
            if !norm.is_empty() {
                ensure_blank_line(out);
                for line in norm.lines() {
                    out.push_str("> ");
                    out.push_str(line);
                    out.push('\n');
                }
                out.push('\n');
            }
        }
        "ul" | "ol" => {
            ensure_newline(out);
            let mut idx = 1usize;
            for child in el.children() {
                if let Some(child_el) = ElementRef::wrap(child)
                    && child_el.value().name().eq_ignore_ascii_case("li")
                {
                    let text = inline_text(child_el);
                    if !text.is_empty() {
                        for _ in 0..list_depth {
                            out.push_str("  ");
                        }
                        if tag == "ol" {
                            out.push_str(&format!("{idx}. {text}\n"));
                            idx += 1;
                        } else {
                            out.push_str(&format!("- {text}\n"));
                        }
                    }
                    for nested in child_el.children() {
                        if let Some(nel) = ElementRef::wrap(nested) {
                            let nt = nel.value().name().to_ascii_lowercase();
                            if nt == "ul" || nt == "ol" {
                                render_element(nel, out, list_depth + 1);
                            }
                        }
                    }
                }
            }
            if list_depth == 0 {
                out.push('\n');
            }
        }
        "hr" => {
            ensure_blank_line(out);
            out.push_str("---\n\n");
        }
        "br" => out.push('\n'),
        "tr" => {
            let cells: Vec<String> = el
                .children()
                .filter_map(ElementRef::wrap)
                .filter(|c| matches!(c.value().name().to_ascii_lowercase().as_str(), "td" | "th"))
                .map(inline_text)
                .collect();
            if !cells.is_empty() {
                ensure_newline(out);
                out.push_str("| ");
                out.push_str(&cells.join(" | "));
                out.push_str(" |\n");
            }
        }
        _ => {
            let mut loose = String::new();
            for child in el.children() {
                if let Some(child_el) = ElementRef::wrap(child) {
                    let ctag = child_el.value().name().to_ascii_lowercase();
                    if is_inline_tag(&ctag) {
                        append_inline(child_el, &mut loose);
                    } else {
                        flush_loose(&mut loose, out);
                        render_element(child_el, out, list_depth);
                    }
                } else if let Node::Text(t) = child.value() {
                    let collapsed = t.text.split_whitespace().collect::<Vec<_>>().join(" ");
                    if !collapsed.is_empty() {
                        if !loose.is_empty() && !loose.ends_with(' ') {
                            loose.push(' ');
                        }
                        loose.push_str(&collapsed);
                    }
                }
            }
            flush_loose(&mut loose, out);
        }
    }
}

fn is_inline_tag(tag: &str) -> bool {
    matches!(
        tag,
        "a" | "span"
            | "strong"
            | "b"
            | "em"
            | "i"
            | "code"
            | "small"
            | "sup"
            | "sub"
            | "mark"
            | "abbr"
            | "time"
            | "kbd"
    )
}

fn inline_text(el: ElementRef<'_>) -> String {
    let mut buf = String::new();
    for child in el.children() {
        if let Some(child_el) = ElementRef::wrap(child) {
            let tag = child_el.value().name().to_ascii_lowercase();
            if tag == "ul" || tag == "ol" || SKIP_TAGS.contains(&tag.as_str()) {
                continue;
            }
            append_inline(child_el, &mut buf);
        } else if let Node::Text(t) = child.value() {
            push_spaced(&mut buf, &t.text);
        }
    }
    buf.trim().to_string()
}

fn append_inline(el: ElementRef<'_>, out: &mut String) {
    let tag = el.value().name().to_ascii_lowercase();
    if SKIP_TAGS.contains(&tag.as_str()) {
        return;
    }
    match tag.as_str() {
        "a" => {
            let label = inline_text(el);
            let href = el.value().attr("href").unwrap_or("").trim();
            if label.is_empty() {
                return;
            }
            if href.starts_with("http://") || href.starts_with("https://") {
                push_spaced(out, &format!("[{label}]({href})"));
            } else {
                push_spaced(out, &label);
            }
        }
        "code" | "kbd" => {
            let code = el.text().collect::<String>();
            let trimmed = code.trim();
            if !trimmed.is_empty() {
                push_spaced(out, &format!("`{trimmed}`"));
            }
        }
        "strong" | "b" => {
            let inner = inline_text(el);
            if !inner.is_empty() {
                push_spaced(out, &format!("**{inner}**"));
            }
        }
        "em" | "i" => {
            let inner = inline_text(el);
            if !inner.is_empty() {
                push_spaced(out, &format!("*{inner}*"));
            }
        }
        "br" => out.push('\n'),
        _ => {
            for child in el.children() {
                if let Some(child_el) = ElementRef::wrap(child) {
                    append_inline(child_el, out);
                } else if let Node::Text(t) = child.value() {
                    push_spaced(out, &t.text);
                }
            }
        }
    }
}

fn push_spaced(out: &mut String, raw: &str) {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return;
    }
    if !out.is_empty()
        && !out.ends_with([' ', '\n', '(', '[', '"', '\''])
        && !collapsed.starts_with(['.', ',', ';', ':', '!', '?', ')', ']'])
    {
        out.push(' ');
    }
    out.push_str(&collapsed);
}

fn flush_loose(loose: &mut String, out: &mut String) {
    let trimmed = loose.trim();
    if !trimmed.is_empty() {
        ensure_newline(out);
        out.push_str(trimmed);
        out.push('\n');
    }
    loose.clear();
}

fn ensure_newline(out: &mut String) {
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
}

fn ensure_blank_line(out: &mut String) {
    if out.is_empty() {
        return;
    }
    if !out.ends_with('\n') {
        out.push_str("\n\n");
    } else if !out.ends_with("\n\n") {
        out.push('\n');
    }
}

fn normalize_markdown(raw: &str) -> String {
    let mut lines = Vec::new();
    let mut blank_run = 0usize;
    for line in raw.lines() {
        let trimmed = line.trim_end();
        if trimmed.is_empty() {
            blank_run += 1;
            if blank_run <= 1 && !lines.is_empty() {
                lines.push(String::new());
            }
        } else {
            blank_run = 0;
            lines.push(trimmed.to_string());
        }
    }
    while lines.last().is_some_and(|l| l.is_empty()) {
        lines.pop();
    }
    lines.join("\n")
}

fn truncate_chars(text: &str, max_chars: usize) -> (String, bool) {
    let count = text.chars().count();
    if count <= max_chars {
        return (text.to_string(), false);
    }
    let cut: String = text.chars().take(max_chars).collect();
    (format!("{cut}\n…[truncated]"), true)
}

/// Fetch `raw_url` with full SSRF protection and extract readable Markdown.
pub async fn fetch_url_as_markdown(raw_url: &str) -> FetchOutcome {
    fetch_url_as_markdown_with_options(raw_url, FetchOptions::default()).await
}

/// Fetch `raw_url` with explicit options (`max_chars`, timeout, redirect/SSRF guard).
pub async fn fetch_url_as_markdown_with_options(raw_url: &str, opts: FetchOptions) -> FetchOutcome {
    let cleaned = raw_url
        .trim()
        .trim_matches(|c| matches!(c, '`' | '"' | '\''));
    let mut current = match Url::parse(cleaned) {
        Ok(u) => u,
        Err(_) => {
            return FetchOutcome::err(
                cleaned,
                format!("Invalid URL: {cleaned}. Use http:// or https://."),
            );
        }
    };
    if !matches!(current.scheme(), "http" | "https") {
        return FetchOutcome::err(
            cleaned,
            format!(
                "Unsupported URL scheme: {}. Use http:// or https://.",
                current.scheme()
            ),
        );
    }

    let client = match reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(opts.timeout_secs.max(1)))
        .user_agent(opts.user_agent.clone())
        .build()
    {
        Ok(c) => c,
        Err(e) => return FetchOutcome::err(cleaned, format!("HTTP client init failed: {e}")),
    };

    let mut response = None;
    for hop in 0..=MAX_REDIRECTS {
        let Some(host) = current.host_str() else {
            return FetchOutcome::err(current.as_str(), "URL is missing a host.");
        };
        let port = current.port_or_known_default().unwrap_or(80);
        if !opts.allow_private_hosts
            && let Err(reason) = validate_host_safe(host, port).await
        {
            return FetchOutcome::err(current.as_str(), reason);
        }

        let resp = match client
            .get(current.clone())
            .header(
                "Accept",
                "text/html, text/markdown, text/plain;q=0.9, */*;q=0.5",
            )
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => return FetchOutcome::err(current.as_str(), format!("Fetch failed: {e}")),
        };

        if resp.status().is_redirection() {
            if hop == MAX_REDIRECTS {
                return FetchOutcome::err(current.as_str(), "Too many redirects.");
            }
            let Some(loc) = resp
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
            else {
                return FetchOutcome::err(current.as_str(), "Redirect missing Location header.");
            };
            let next = match current.join(loc.trim()) {
                Ok(u) if matches!(u.scheme(), "http" | "https") => u,
                _ => {
                    return FetchOutcome::err(
                        current.as_str(),
                        format!("Invalid redirect target: {loc}"),
                    );
                }
            };
            current = next;
            continue;
        }

        response = Some(resp);
        break;
    }

    let Some(resp) = response else {
        return FetchOutcome::err(current.as_str(), "No HTTP response received.");
    };
    if !resp.status().is_success() {
        return FetchOutcome::err(
            current.as_str(),
            format!("HTTP {} fetching {}", resp.status().as_u16(), current),
        );
    }

    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    // Stream download up to MAX_RESPONSE_BYTES
    let mut raw_bytes = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(b) => {
                let remaining = MAX_RESPONSE_BYTES.saturating_sub(raw_bytes.len());
                if remaining == 0 {
                    break;
                }
                let take = remaining.min(b.len());
                raw_bytes.extend_from_slice(&b[..take]);
                if take < b.len() {
                    break;
                }
            }
            Err(e) => {
                return FetchOutcome::err(current.as_str(), format!("Error reading body: {e}"));
            }
        }
    }

    let body_text = String::from_utf8_lossy(&raw_bytes).into_owned();
    let (title, extracted) = if content_type.contains("text/plain")
        || content_type.contains("text/markdown")
        || content_type.contains("application/json")
    {
        (String::new(), body_text.trim().to_string())
    } else {
        html_to_markdown(&body_text)
    };

    if extracted.trim().is_empty() {
        return FetchOutcome::err(
            current.as_str(),
            format!("No readable text content extracted from {current}."),
        );
    }

    let (markdown, truncated) = truncate_chars(&extracted, opts.max_chars.max(64));
    FetchOutcome {
        ok: true,
        markdown,
        url: current.to_string(),
        title,
        truncated,
        error: String::new(),
    }
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::http::{HeaderValue, StatusCode, header};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn converts_html_article_to_clean_markdown() {
        let html = r#"
        <html>
          <head><title>Fourier Transform Notes</title></head>
          <body>
            <nav>Site Menu | Login</nav>
            <article>
              <h1>Fourier Transform</h1>
              <p>A signal decomposes into <strong>sinusoids</strong> via <a href="https://example.org/ft">Euler's formula</a>.</p>
              <ul>
                <li>Time domain</li>
                <li>Frequency domain</li>
              </ul>
              <pre><code>X(w) = integral x(t) e^(-iwt) dt</code></pre>
            </article>
            <footer>Copyright 2026</footer>
          </body>
        </html>
        "#;
        let (title, md) = html_to_markdown(html);
        assert_eq!(title, "Fourier Transform Notes");
        assert!(md.contains("# Fourier Transform"));
        assert!(md.contains("**sinusoids**"));
        assert!(md.contains("[Euler's formula](https://example.org/ft)"));
        assert!(md.contains("- Time domain"));
        assert!(md.contains("```"));
        assert!(!md.contains("Site Menu"));
        assert!(!md.contains("Copyright 2026"));
    }

    #[tokio::test]
    async fn blocks_ssrf_loopback_private_and_non_http_schemes() {
        let r1 = fetch_url_as_markdown("http://127.0.0.1:8001/secret").await;
        assert!(!r1.ok);
        assert!(r1.error.contains("private/loopback"));

        let r2 = fetch_url_as_markdown("http://169.254.169.254/latest/meta-data/").await;
        assert!(!r2.ok);
        assert!(r2.error.contains("private/loopback"));

        let r3 = fetch_url_as_markdown("file:///etc/passwd").await;
        assert!(!r3.ok);
        assert!(r3.error.contains("Unsupported URL scheme"));
    }

    #[tokio::test]
    async fn follows_redirect_and_truncates_extracted_markdown() {
        let app = Router::new()
            .route(
                "/old",
                get(|| async {
                    let mut resp = StatusCode::FOUND.into_response();
                    resp.headers_mut()
                        .insert(header::LOCATION, HeaderValue::from_static("/article"));
                    resp
                }),
            )
            .route(
                "/article",
                get(|| async {
                    let mut resp = (
                        StatusCode::OK,
                        "<html><head><title>Demo</title></head><body><main><h2>Rust Fetch</h2><p>Alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu.</p></main></body></html>",
                    )
                        .into_response();
                    resp.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("text/html; charset=utf-8"),
                    );
                    resp
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let out = fetch_url_as_markdown_with_options(
            &format!("http://{addr}/old"),
            FetchOptions {
                max_chars: 70,
                allow_private_hosts: true,
                ..FetchOptions::default()
            },
        )
        .await;
        assert!(out.ok, "fetch error: {}", out.error);
        assert_eq!(out.title, "Demo");
        assert!(out.url.ends_with("/article"));
        assert!(out.truncated);
        assert!(out.markdown.contains("## Rust Fetch"));
        assert!(out.markdown.ends_with("…[truncated]"));
    }
}
