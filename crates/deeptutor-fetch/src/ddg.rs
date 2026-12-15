//! Keyless DuckDuckGo HTML search provider (native Rust replacement for `ddgs`).
//!
//! Fetches `https://html.duckduckgo.com/html/` (overridable via `DEEPTUTOR_DDG_HTML_URL`
//! or explicit parameter for tests), parses ranked web results with `scraper`, and
//! decodes DuckDuckGo `uddg=` redirect links cleanly into canonical target URLs.

use std::time::Duration;

use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::FetchError;

const DEFAULT_DDG_HTML_URL: &str = "https://html.duckduckgo.com/html/";
const BROWSER_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SearchHit {
    pub title: String,
    pub url: String,
    pub snippet: String,
    pub source: String,
}

/// Unwrap DuckDuckGo `/l/?uddg=<encoded-url>` redirect links into clean target URLs.
pub fn decode_ddg_redirect_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let normalized = if trimmed.starts_with("//") {
        format!("https:{trimmed}")
    } else if trimmed.starts_with('/') {
        format!("https://duckduckgo.com{trimmed}")
    } else {
        trimmed.to_string()
    };
    if let Ok(parsed) = Url::parse(&normalized) {
        if parsed
            .host_str()
            .is_some_and(|h| h.ends_with("duckduckgo.com"))
            && parsed.path().starts_with("/l/")
        {
            for (k, v) in parsed.query_pairs() {
                if k == "uddg" && !v.trim().is_empty() {
                    return v.into_owned();
                }
            }
        }
        return parsed.to_string();
    }
    trimmed.to_string()
}

fn collapse_whitespace(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Parse DuckDuckGo HTML or Lite result pages into ranked `SearchHit` rows.
pub fn parse_ddg_html(html: &str, max_results: usize) -> Vec<SearchHit> {
    let limit = max_results.clamp(1, 20);
    let doc = Html::parse_document(html);
    let mut hits = Vec::new();

    if let (Ok(result_sel), Ok(title_sel), Ok(snippet_sel)) = (
        Selector::parse(".result, .web-result"),
        Selector::parse("a.result__a"),
        Selector::parse(".result__snippet"),
    ) {
        for container in doc.select(&result_sel) {
            if hits.len() >= limit {
                break;
            }
            let Some(link) = container.select(&title_sel).next() else {
                continue;
            };
            let title = collapse_whitespace(&link.text().collect::<String>());
            let raw_href = link.value().attr("href").unwrap_or("");
            let url = decode_ddg_redirect_url(raw_href);
            if title.is_empty() || url.is_empty() {
                continue;
            }
            let snippet = container
                .select(&snippet_sel)
                .next()
                .map(|n| collapse_whitespace(&n.text().collect::<String>()))
                .unwrap_or_default();
            if hits.iter().any(|h: &SearchHit| h.url == url) {
                continue;
            }
            hits.push(SearchHit {
                title,
                url,
                snippet,
                source: "DuckDuckGo".to_string(),
            });
        }
    }

    // Fallback selector for DuckDuckGo Lite table layout (`a.result-link`).
    if hits.is_empty()
        && let Ok(link_sel) = Selector::parse("a.result-link")
    {
        for link in doc.select(&link_sel) {
            if hits.len() >= limit {
                break;
            }
            let title = collapse_whitespace(&link.text().collect::<String>());
            let raw_href = link.value().attr("href").unwrap_or("");
            let url = decode_ddg_redirect_url(raw_href);
            if title.is_empty() || url.is_empty() {
                continue;
            }
            hits.push(SearchHit {
                title,
                url,
                snippet: String::new(),
                source: "DuckDuckGo".to_string(),
            });
        }
    }

    hits
}

/// Perform a keyless DuckDuckGo HTML web search.
pub async fn search_duckduckgo_html(
    client: &reqwest::Client,
    query: &str,
    max_results: usize,
) -> Result<Vec<SearchHit>, FetchError> {
    let env_url = std::env::var("DEEPTUTOR_DDG_HTML_URL")
        .ok()
        .filter(|s| !s.trim().is_empty());
    search_duckduckgo_html_with_url(client, env_url.as_deref(), query, max_results).await
}

/// Perform a keyless DuckDuckGo HTML search against an optional explicit base URL.
pub async fn search_duckduckgo_html_with_url(
    client: &reqwest::Client,
    base_url_override: Option<&str>,
    query: &str,
    max_results: usize,
) -> Result<Vec<SearchHit>, FetchError> {
    let q = query.trim();
    if q.is_empty() {
        return Err(FetchError::InvalidInput(
            "Search query cannot be empty.".to_string(),
        ));
    }
    let endpoint = base_url_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_DDG_HTML_URL);

    let resp = client
        .post(endpoint)
        .timeout(Duration::from_secs(20))
        .header("User-Agent", BROWSER_USER_AGENT)
        .header("Accept-Language", "en-US,en;q=0.9")
        .form(&[("q", q), ("kl", "")])
        .send()
        .await?;

    if !resp.status().is_success() {
        return Err(FetchError::Provider(format!(
            "DuckDuckGo HTML search returned HTTP {}",
            resp.status()
        )));
    }
    let html = resp.text().await?;
    Ok(parse_ddg_html(&html, max_results))
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::routing::post;
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn decodes_redirect_urls_and_parses_ddg_html_results() {
        assert_eq!(
            decode_ddg_redirect_url(
                "//duckduckgo.com/l/?uddg=https%3A%2F%2Fdoc.rust-lang.org%2Fbook%2F&rut=abc"
            ),
            "https://doc.rust-lang.org/book/"
        );
        assert_eq!(
            decode_ddg_redirect_url("https://example.com/guide"),
            "https://example.com/guide"
        );

        let html = r#"
        <html><body>
          <div class="result results_links">
            <h2 class="result__title">
              <a class="result__a" href="//duckduckgo.com/l/?uddg=https%3A%2F%2Fdoc.rust-lang.org%2F">The Rust Book</a>
            </h2>
            <a class="result__snippet">Official guide to ownership &amp; borrowing.</a>
          </div>
          <div class="result results_links">
            <h2 class="result__title">
              <a class="result__a" href="https://tokio.rs/">Tokio Async Runtime</a>
            </h2>
            <a class="result__snippet">Asynchronous runtime for Rust.</a>
          </div>
        </body></html>
        "#;

        let hits = parse_ddg_html(html, 5);
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].title, "The Rust Book");
        assert_eq!(hits[0].url, "https://doc.rust-lang.org/");
        assert_eq!(hits[0].snippet, "Official guide to ownership & borrowing.");
        assert_eq!(hits[1].url, "https://tokio.rs/");
    }

    #[tokio::test]
    async fn executes_end_to_end_keyless_ddg_html_search() {
        let app = Router::new().route(
            "/html/",
            post(|body: String| async move {
                assert!(body.contains("q=rust+ownership"));
                r#"<html><body>
                  <div class="result">
                    <a class="result__a" href="//duckduckgo.com/l/?uddg=https%3A%2F%2Frust-lang.org%2Flearn">Learn Rust</a>
                    <div class="result__snippet">Start learning Rust today.</div>
                  </div>
                </body></html>"#
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{addr}/html/");
        let hits = search_duckduckgo_html_with_url(&client, Some(&url), "rust ownership", 5)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].title, "Learn Rust");
        assert_eq!(hits[0].url, "https://rust-lang.org/learn");
    }
}
