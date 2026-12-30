use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use axum::extract::Query;
use axum::extract::ws::{Message as AxumWsMsg, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Json};
use axum::routing::{delete, get, patch, post};
use deeptutor_auth::{AuthService, Role};
use deeptutor_config::{
    AuthSettings, RuntimePaths, RuntimeSettingsService, SecurityGuardSettings, SystemSettings,
};
use deeptutor_server::build_app_with_paths;
use deeptutor_server::original::Original;
use deeptutor_store::{SqliteSessionStore, db_path_for_user};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as TungMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

async fn start_mock_upstream() -> SocketAddr {
    let upstream = Router::new()
        .route(
            "/api/v1/echo",
            post(
                |Query(q): Query<std::collections::HashMap<String, String>>,
                 headers: HeaderMap,
                 body: String| async move {
                    let auth = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let mut resp = Json(json!({
                        "query": q,
                        "auth": auth,
                        "body": body,
                    }))
                    .into_response();
                    resp.headers_mut()
                        .append(header::SET_COOKIE, HeaderValue::from_static("a=1; Path=/"));
                    resp.headers_mut()
                        .append(header::SET_COOKIE, HeaderValue::from_static("b=2; Path=/"));
                    resp
                },
            ),
        )
        .route(
            "/api/v1/sse",
            get(|| async {
                let stream = futures_util::stream::iter([
                    Ok::<Event, Infallible>(Event::default().data("chunk-1")),
                    Ok::<Event, Infallible>(Event::default().data("chunk-2")),
                    Ok::<Event, Infallible>(Event::default().data("[DONE]")),
                ]);
                Sse::new(stream)
            }),
        )
        .route(
            "/ws",
            get(|headers: HeaderMap, ws: WebSocketUpgrade| async move {
                if headers.get("x-reject-auth").and_then(|v| v.to_str().ok()) == Some("1") {
                    return (StatusCode::UNAUTHORIZED, "unauthorized ws").into_response();
                }
                let proto = headers
                    .get("sec-websocket-protocol")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let mut ws = ws;
                if let Some(p) = proto {
                    ws = ws.protocols([p]);
                }
                ws.on_upgrade(|mut socket| async move {
                    while let Some(Ok(msg)) = socket.recv().await {
                        match msg {
                            AxumWsMsg::Text(t) => {
                                if let Ok(v) = serde_json::from_str::<Value>(t.as_str())
                                    && v.get("type").and_then(Value::as_str) == Some("start_turn")
                                {
                                    let cap = v
                                        .get("capability")
                                        .and_then(Value::as_str)
                                        .unwrap_or("chat");
                                    let ev = json!({
                                        "type": "content",
                                        "source": cap,
                                        "stage": "reporting",
                                        "content": format!("python-upstream:{cap}"),
                                        "metadata": {"execution_runtime": "python-upstream"},
                                        "session_id": "py_sess_1",
                                        "turn_id": "py_turn_1",
                                        "seq": 1,
                                        "timestamp": 1.0,
                                        "protocol_version": "2.0"
                                    });
                                    let _ =
                                        socket.send(AxumWsMsg::Text(ev.to_string().into())).await;
                                    continue;
                                }
                                let reply = format!("echo:{t}");
                                if socket.send(AxumWsMsg::Text(reply.into())).await.is_err() {
                                    break;
                                }
                            }
                            AxumWsMsg::Binary(b) => {
                                let mut out = vec![0xFF];
                                out.extend_from_slice(&b);
                                if socket.send(AxumWsMsg::Binary(out.into())).await.is_err() {
                                    break;
                                }
                            }
                            AxumWsMsg::Close(_) => break,
                            _ => {}
                        }
                    }
                })
            }),
        )
        .route(
            "/api/v1/partners/{partner_id}",
            get(|headers: HeaderMap, ws: WebSocketUpgrade| async move {
                if headers.get("x-reject-auth").and_then(|v| v.to_str().ok()) == Some("1") {
                    return (StatusCode::UNAUTHORIZED, "unauthorized ws").into_response();
                }
                let proto = headers
                    .get("sec-websocket-protocol")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let mut ws = ws;
                if let Some(p) = proto {
                    ws = ws.protocols([p]);
                }
                ws.on_upgrade(|mut socket| async move {
                    while let Some(Ok(msg)) = socket.recv().await {
                        match msg {
                            AxumWsMsg::Text(t) => {
                                let reply = format!("echo:{t}");
                                if socket.send(AxumWsMsg::Text(reply.into())).await.is_err() {
                                    break;
                                }
                            }
                            AxumWsMsg::Binary(b) => {
                                let mut out = vec![0xFF];
                                out.extend_from_slice(&b);
                                if socket.send(AxumWsMsg::Binary(out.into())).await.is_err() {
                                    break;
                                }
                            }
                            AxumWsMsg::Close(_) => break,
                            _ => {}
                        }
                    }
                })
            }),
        )
        .route(
            "/api/v1/knowledge-bases/{kb_name}/progress",
            get(|uri: Uri, ws: WebSocketUpgrade| async move {
                let path = uri.to_string();
                ws.on_upgrade(move |mut socket| async move {
                    let _ = socket
                        .send(AxumWsMsg::Text(format!("progress:{path}").into()))
                        .await;
                    let _ = socket.close().await;
                })
            }),
        )
        .route(
            "/api/sessions/{session_id}",
            delete(|| async { Json(json!({"deleted": true, "via": "python_fallback"})) }),
        )
        .route(
            "/api/sessions/{session_id}/organization",
            patch(|| async { Json(json!({"session": {"moved": true}, "via": "python_fallback"})) }),
        )
        .route(
            "/api/sessions/{session_id}/migrate-watching",
            post(|| async { Json(json!({"migrated": true, "via": "python_fallback"})) }),
        )
        .route(
            "/api/sessions/{session_id}/_unported_probe",
            post(|| async { Json(json!({"probed": true, "via": "python_fallback"})) }),
        )
        .route(
            "/api/settings/catalog",
            get(|| async { Json(json!({"catalog": {}, "via": "python_fallback"})) }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, upstream).await;
    });
    addr
}

async fn start_front_door(upstream: SocketAddr, paths: RuntimePaths) -> SocketAddr {
    let original = Original::with_upstream_url(format!("http://{upstream}"));
    let app = build_app_with_paths(original, paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });
    addr
}

#[tokio::test]
async fn proxies_http_json_post_headers_and_multi_cookies() {
    let dir = tempdir().unwrap();
    let upstream = start_mock_upstream().await;
    let proxy = start_front_door(upstream, RuntimePaths::with_home(dir.path())).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // POST to unported route proxies transparently to Python upstream
    let resp = client
        .post(format!("http://{proxy}/api/v1/echo?lang=zh&mode=chat"))
        .header(header::AUTHORIZATION, "Bearer test-token")
        .body(r#"{"q":"hello"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let cookies: Vec<&str> = resp
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    assert_eq!(cookies, vec!["a=1; Path=/", "b=2; Path=/"]);

    let echoed: Value = resp.json().await.unwrap();
    assert_eq!(echoed["query"]["lang"], "zh");
    assert_eq!(echoed["query"]["mode"], "chat");
    assert_eq!(echoed["auth"], "Bearer test-token");
    assert_eq!(echoed["body"], r#"{"q":"hello"}"#);
}

#[tokio::test]
async fn proxies_sse_streaming_chunks() {
    let dir = tempdir().unwrap();
    let upstream = start_mock_upstream().await;
    let proxy = start_front_door(upstream, RuntimePaths::with_home(dir.path())).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    let resp = client
        .get(format!("http://{proxy}/api/v1/sse"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/event-stream")
    );
    let text = resp.text().await.unwrap();
    assert!(text.contains("data: chunk-1"));
    assert!(text.contains("data: chunk-2"));
    assert!(text.contains("data: [DONE]"));
}

#[tokio::test]
async fn proxies_full_duplex_websockets_and_auth_rejection() {
    let dir = tempdir().unwrap();
    let upstream = start_mock_upstream().await;
    let proxy = start_front_door(upstream, RuntimePaths::with_home(dir.path())).await;

    // 1. Unported partner WS endpoint proxies full-duplex text + binary + subprotocol via ws_proxy
    let mut req = format!("ws://{proxy}/api/v1/partners/p1?session=abc")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("sec-websocket-protocol", "deeptutor.v1".parse().unwrap());
    let (mut ws, resp) = connect_async(req).await.unwrap();
    assert_eq!(
        resp.headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("deeptutor.v1")
    );

    ws.send(TungMsg::Text("ping-turn".into())).await.unwrap();
    let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(msg, TungMsg::Text("echo:ping-turn".into()));

    ws.send(TungMsg::Binary(vec![1, 2, 3].into()))
        .await
        .unwrap();
    let bin = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(bin, TungMsg::Binary(vec![0xFF, 1, 2, 3].into()));
    let _ = ws.close(None).await;

    // 2. Workspace-scoped /ws bypasses native handler cleanly to Python ws_proxy
    let (mut scoped_ws, _) = connect_async(format!("ws://{proxy}/ws?dt_workspace=custom_ws"))
        .await
        .unwrap();
    scoped_ws
        .send(TungMsg::Text("scoped-frame".into()))
        .await
        .unwrap();
    let scoped_reply = tokio::time::timeout(Duration::from_secs(5), scoped_ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(scoped_reply, TungMsg::Text("echo:scoped-frame".into()));
    let _ = scoped_ws.close(None).await;

    // 3. KB progress WS
    let (mut kb_ws, _) = connect_async(format!(
        "ws://{proxy}/api/v1/knowledge-bases/math-kb/progress?v=1"
    ))
    .await
    .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), kb_ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        first,
        TungMsg::Text("progress:/api/v1/knowledge-bases/math-kb/progress?v=1".into())
    );

    // 4. Upstream HTTP 401 auth rejection propagates faithfully
    let mut reject_req = format!("ws://{proxy}/api/v1/partners/p1")
        .into_client_request()
        .unwrap();
    reject_req
        .headers_mut()
        .insert("x-reject-auth", "1".parse().unwrap());
    let err = connect_async(reject_req).await.unwrap_err();
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status().as_u16(), 401);
        }
        other => panic!("expected HTTP 401 rejection, got: {other:?}"),
    }
}

#[tokio::test]
async fn serves_phase1_native_routes_with_cors_and_without_hitting_upstream() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    // Intentionally point to an unused closed port so any accidental proxy fallback fails with 502!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Native GET / with CORS Origin header from Next.js frontend
    let root_resp = client
        .get(format!("http://{server}/"))
        .header(header::ORIGIN, "http://localhost:3782")
        .send()
        .await
        .unwrap();
    assert_eq!(root_resp.status(), StatusCode::OK);
    assert_eq!(
        root_resp
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "http://localhost:3782"
    );
    let root: Value = root_resp.json().await.unwrap();
    assert_eq!(root["message"], "Welcome to DeepTutor API");

    // Native GET /health/live & /health/ready
    let live: Value = client
        .get(format!("http://{server}/health/live"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(live["status"], "alive");

    let ready: Value = client
        .get(format!("http://{server}/health/ready"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ready["status"], "ready");

    // Native GET /api/modules (all 25 manifests)
    let mods: Value = client
        .get(format!("http://{server}/api/modules"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mods["modules"].as_array().unwrap().len(), 25);

    // Native GET /api/system/memory (local admin mode -> available: true)
    let mem: Value = client
        .get(format!("http://{server}/api/system/memory"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mem["available"], true);
    assert!(mem["total_rss_bytes"].as_u64().unwrap() > 0);

    // Native GET /api/system/update/job -> null
    let job: Value = client
        .get(format!("http://{server}/api/system/update/job"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(job.is_null());
}

#[tokio::test]
async fn enforces_jwt_auth_and_admin_masking_on_native_routes() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let settings = RuntimeSettingsService::new(paths.settings_dir());
    let auth_cfg = AuthSettings {
        enabled: true,
        ..Default::default()
    };
    settings.save_auth(&auth_cfg).unwrap();

    fs::create_dir_all(paths.auth_dir()).unwrap();
    fs::write(paths.auth_secret_file(), "integration-test-jwt-secret-key!").unwrap();
    fs::write(
        paths.users_file(),
        r#"{
            "alice": {"id": "u_alice", "hash": "$2b$12$x", "role": "admin", "disabled": false, "preset": "standard"},
            "bob": {"id": "u_bob", "hash": "$2b$12$y", "role": "user", "disabled": false, "preset": "standard"}
        }"#,
    )
    .unwrap();

    let auth_svc = AuthService::new(paths.clone(), settings);
    let admin_tok = auth_svc
        .create_hs256_token("alice", Role::Admin, "u_alice", 24)
        .unwrap();
    let bob_tok = auth_svc
        .create_hs256_token("bob", Role::User, "u_bob", 24)
        .unwrap();

    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Unauthenticated /api/modules -> 401
    let unauth = client
        .get(format!("http://{server}/api/modules"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // Authenticated bob via dt_token cookie -> 200 on /api/modules
    let bob_mods = client
        .get(format!("http://{server}/api/modules"))
        .header(header::COOKIE, format!("dt_token={bob_tok}"))
        .send()
        .await
        .unwrap();
    assert_eq!(bob_mods.status(), StatusCode::OK);

    // Non-admin bob on /api/system/memory -> {"available": false} (parity with system.py:417)
    let bob_mem: Value = client
        .get(format!("http://{server}/api/system/memory"))
        .header(header::AUTHORIZATION, format!("Bearer {bob_tok}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bob_mem, json!({ "available": false }));

    // Admin alice on /api/system/memory -> real RSS snapshot
    let admin_mem: Value = client
        .get(format!("http://{server}/api/system/memory"))
        .header(header::AUTHORIZATION, format!("Bearer {admin_tok}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(admin_mem["available"], true);
}

#[tokio::test]
async fn exposes_front_door_status_and_dual_mode_boundaries() {
    let dir = tempdir().unwrap();
    let upstream = start_mock_upstream().await;
    let proxy = start_front_door(upstream, RuntimePaths::with_home(dir.path())).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    let status: Value = client
        .get(format!("http://{proxy}/_front_door/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["service"], "deeptutor-server");
    assert_eq!(status["phase"], "phase-6b-runtime-depth-parity");
    assert_eq!(status["mode"], "external_upstream");
    assert_eq!(status["permanent_boundaries"], 4);
    assert_eq!(status["replaceable_modules"], 15);
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/partner-groups")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/video-learning/materials/resolve")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "WS /ws/questions/generate")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/knowledge-bases/{kb_name}/graph")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/documents/actions/edit-react")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/memory/runs/start")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/space/mcp/servers")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/reading/materials")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/books/confirm-spine")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "WS /ws/books")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/mastery-paths/topics")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/question-notebook/practice/questions/{entry_id}/review")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "WS /ws/questions/judge")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /files/library")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/settings/fetch-models")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/multi-user/users")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/capabilities/registered")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/calendar/export.ics")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/task-board")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/modules")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "WS /ws")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/imports/chat-history")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/memory/overview")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/notebooks")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/auth/login")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/learning-journal")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/voice/tts")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/question-notebook/entries")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/settings/catalog")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/settings/web-fetch")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "PUT /api/settings/catalog")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/marginnote4/pair")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "GET /api/knowledge-bases/health")
    );
    assert!(
        status["native_routes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "POST /api/knowledge-bases/{kb_name}/search")
    );
    for route in [
        "GET /api/subagents/detect",
        "GET /api/subagents/settings",
        "PUT /api/subagents/settings",
        "GET /api/subagents/connections",
        "POST /api/subagents/connections",
        "DELETE /api/subagents/connections/{name}",
        "GET /api/knowledge-bases",
        "POST /api/knowledge-bases",
        "POST /api/knowledge-bases/{kb_name}/upload",
        "GET /api/partners/channels/schema",
        "GET /api/partners",
        "POST /api/partners",
        "GET /api/documents",
        "POST /api/documents/export/docx",
        "POST /api/documents/import/docx",
        "GET /api/mastery-paths/topics/index",
        "GET /api/reading/workspaces/index",
        "GET /api/visualizers/list",
    ] {
        assert!(
            status["native_routes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r == route),
            "missing native route {route}"
        );
    }

    let boundaries: Vec<Value> = client
        .get(format!("http://{proxy}/_front_door/boundaries"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(boundaries.len(), 19);

    for dual_id in ["M-02", "M-03", "M-07"] {
        let entry = boundaries.iter().find(|b| b["id"] == dual_id).unwrap();
        assert_eq!(entry["supports_external_http"], true, "{dual_id}");
        assert_eq!(
            entry["execution"]["mode"], "dual_mode_compatible",
            "{dual_id}"
        );
        assert_eq!(entry["execution"]["active"], "built_in_rust", "{dual_id}");
    }

    for native_id in [
        "M-01", "M-04", "M-05", "M-06", "M-08", "M-09", "M-10", "M-11", "M-12", "M-13", "M-14",
        "M-15",
    ] {
        let entry = boundaries.iter().find(|b| b["id"] == native_id).unwrap();
        assert_eq!(entry["execution"]["mode"], "native_rust", "{native_id}");
    }
    // Zero remaining `python_worker_fallback` modules across all M-01..M-15!
    assert!(
        !boundaries
            .iter()
            .any(|b| b["execution"]["mode"] == "python_worker_fallback")
    );
}

#[tokio::test]
async fn serves_phase14_native_sessions_and_proxies_unported_delete_method() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let db_path = db_path_for_user(&paths, "local-admin", true);
    let store = SqliteSessionStore::open(&db_path).unwrap();

    store
        .create_session(Some("sess_native_1"), Some("Rust Migration Plan"), None)
        .unwrap();
    let u_id = store
        .add_message(
            "sess_native_1",
            "user",
            "How does SQLite WAL sharing work?",
            "chat",
            &[],
            &[],
            &json!({"provider_response_state": {"hidden": true}}),
            None,
            true,
        )
        .unwrap();
    let a_id = store
        .add_message(
            "sess_native_1",
            "assistant",
            "WAL lets concurrent readers and writers share chat_history.db safely.",
            "chat",
            &[],
            &[],
            &json!({}),
            Some(u_id),
            false,
        )
        .unwrap();
    let turn = store
        .create_turn("sess_native_1", "chat", Some("turn_s1"), "rust")
        .unwrap();
    store
        .append_turn_event(&turn.id, "token", "chat", "responding", "WAL", &json!({}))
        .unwrap();
    store
        .finish_turn(&turn.id, "completed", "", Some(a_id))
        .unwrap();

    let upstream = start_mock_upstream().await;
    let server = start_front_door(upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Capabilities
    let caps: Value = client
        .get(format!("http://{server}/api/sessions/capabilities"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(caps["submission_replacement"], true);

    // 2. List sessions
    let listed: Value = client
        .get(format!("http://{server}/api/sessions?limit=20&offset=0"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(listed["sessions"][0]["session_id"], "sess_native_1");

    // 3. Search sessions
    let searched: Value = client
        .get(format!("http://{server}/api/sessions/search?q=WAL"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(searched["total"], 1);
    assert_eq!(searched["sessions"][0]["search_match"]["field"], "message");

    // 4. Get full session with messages (private metadata redacted)
    let detail: Value = client
        .get(format!("http://{server}/api/sessions/sess_native_1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail["messages"].as_array().unwrap().len(), 2);
    assert!(
        detail["messages"][0]["metadata"]
            .get("provider_response_state")
            .is_none()
    );

    // 5. Get canonical message events
    let evs: Value = client
        .get(format!(
            "http://{server}/api/sessions/sess_native_1/messages/{a_id}/events"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(evs["turn_id"], "turn_s1");
    assert_eq!(evs["total"], 1);

    // 6. PUT branch-selection
    let branch: Value = client
        .put(format!(
            "http://{server}/api/sessions/sess_native_1/branch-selection"
        ))
        .json(&json!({"selected_branches": {u_id.to_string(): a_id}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(branch["selected_branches"][u_id.to_string()], a_id);

    // 7. Phase 2.2 native PATCH rename, reply-language, organization (pin/archive + self-parent 400 + workspace move fallback)
    let renamed: Value = client
        .patch(format!("http://{server}/api/sessions/sess_native_1"))
        .json(&json!({"title": "Renamed in Rust"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(renamed["session"]["title"], "Renamed in Rust");

    let lang: Value = client
        .patch(format!(
            "http://{server}/api/sessions/sess_native_1/reply-language"
        ))
        .json(&json!({"language": "zh"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        lang["session"]["preferences"]["reply_language_override"],
        "zh"
    );

    let org: Value = client
        .patch(format!(
            "http://{server}/api/sessions/sess_native_1/organization"
        ))
        .json(&json!({"pinned": true, "archived": false}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(org["session"]["preferences"]["pinned"], true);

    let self_parent = client
        .patch(format!(
            "http://{server}/api/sessions/sess_native_1/organization"
        ))
        .json(&json!({"parent_session_id": "sess_native_1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(self_parent.status(), StatusCode::BAD_REQUEST);

    // Cross-workspace move transparently falls back to Python upstream
    let moved: Value = client
        .patch(format!(
            "http://{server}/api/sessions/sess_native_1/organization"
        ))
        .json(&json!({"workspace_id": "ws_target"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(moved["via"], "python_fallback");

    // 8. Native DELETE message pair
    let del_msg: Value = client
        .delete(format!(
            "http://{server}/api/sessions/sess_native_1/messages/{a_id}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_msg["deleted"], true);

    // 9. Native soft-DELETE -> recycle-bin -> restore -> soft-DELETE -> purge
    let deleted: Value = client
        .delete(format!("http://{server}/api/sessions/sess_native_1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(deleted["deleted"], true);
    assert_eq!(deleted["session_id"], "sess_native_1");

    let restored: Value = client
        .post(format!(
            "http://{server}/api/sessions/sess_native_1/restore"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(restored["restored"], true);

    let _ = client
        .delete(format!("http://{server}/api/sessions/sess_native_1"))
        .send()
        .await
        .unwrap();
    let purged: Value = client
        .delete(format!("http://{server}/api/sessions/sess_native_1/purge"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(purged["purged"], true);

    // 10. Unported sub-route under /api/sessions still proxies cleanly to Python in hybrid mode
    // (Note: POST /api/sessions/{id}/migrate-watching was promoted to native Rust in Phase 6A.)
    let mig: Value = client
        .post(format!(
            "http://{server}/api/sessions/sess_native_1/_unported_probe"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mig["via"], "python_fallback");
}

#[tokio::test]
async fn serves_phase13b_native_settings_and_proxies_unported_catalog() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let upstream = start_mock_upstream().await;
    let server = start_front_door(upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Public GET /api/settings/ui
    let pub_ui: Value = client
        .get(format!("http://{server}/api/settings/ui"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        pub_ui,
        json!({"theme": "system", "language": "en", "response_language": "en"})
    );

    // 2. Partial PUT /api/settings/ui merges only supplied keys
    let merged: Value = client
        .put(format!("http://{server}/api/settings/ui"))
        .json(&json!({"theme": "dark", "language": "zh", "content_font_scale": 125}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(merged["theme"], "dark");
    assert_eq!(merged["language"], "zh");
    assert_eq!(merged["response_language"], "zh");
    assert_eq!(merged["content_font_scale"], 125);

    // 3. GET /api/settings/display reflects saved typography
    let display: Value = client
        .get(format!("http://{server}/api/settings/display"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        display,
        json!({"content_font_scale": 125, "content_line_spacing": "normal"})
    );

    // 4. PUT /api/settings/enabled-tools sanitizes unknown tools
    let tools: Value = client
        .put(format!("http://{server}/api/settings/enabled-tools"))
        .json(&json!({"enabled_tools": ["web_search", "nonexistent_tool", "reason"]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        tools["enabled_optional_tools"],
        json!(["web_search", "reason"])
    );

    // 5. GET/PUT /api/settings/chat-attachments updates caps and derives ws_max_size
    let attach: Value = client
        .put(format!("http://{server}/api/settings/chat-attachments"))
        .json(&json!({
            "max_file_mb": 30,
            "max_total_mb": 40,
            "max_chars_per_doc": 250000,
            "max_chars_total": 300000
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(attach["settings"]["max_file_mb"], 30);
    assert_eq!(attach["settings"]["max_total_mb"], 40);
    assert!(attach["effective"]["ws_max_size"].as_u64().unwrap() > 40 * 1024 * 1024);

    // 6. PUT /api/settings/network rejects invalid CIDR with 422, accepts valid CIDR with 200
    let bad_cidr = client
        .put(format!("http://{server}/api/settings/network"))
        .json(&json!({
            "backend_port": 8001,
            "frontend_port": 3782,
            "network_synthetic_ranges": ["not-a-cidr"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_cidr.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let ok_net: Value = client
        .put(format!("http://{server}/api/settings/network"))
        .json(&json!({
            "backend_port": 8001,
            "frontend_port": 3782,
            "cors_origins": ["https://tutor.example.com/"],
            "network_synthetic_ranges": ["198.18.0.0/15"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        ok_net["settings"]["cors_origins"],
        json!(["https://tutor.example.com"])
    );
    assert_eq!(
        ok_net["settings"]["network_synthetic_ranges"],
        json!(["198.18.0.0/15"])
    );

    // 7. Unported /api/settings/catalog proxies cleanly to Python upstream
    let cat: Value = client
        .get(format!("http://{server}/api/settings/catalog"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cat["via"], "python_fallback");
}

async fn start_mock_openai_sse_server() -> String {
    let app = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            let events = vec![
                Ok::<Event, Infallible>(Event::default().data(
                    r#"{"choices":[{"delta":{"content":"<think>plan</think>"}}]}"#,
                )),
                Ok(Event::default().data(
                    r#"{"choices":[{"delta":{"content":"Hello from "}}]}"#,
                )),
                Ok(Event::default().data(r#"{"choices":[{"delta":{"content":"Rust!"}}]}"#)),
                Ok(Event::default().data(
                    r#"{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":8,"total_tokens":18}}"#,
                )),
                Ok(Event::default().data("[DONE]")),
            ];
            Sse::new(futures_util::stream::iter(events))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });
    format!("http://{addr}/v1")
}

async fn recv_ws_json<S>(ws: &mut S) -> Value
where
    S: StreamExt<Item = Result<TungMsg, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("ws frame timeout")
        .expect("ws stream ended")
        .expect("ws frame error");
    match frame {
        TungMsg::Text(t) => serde_json::from_str(t.as_str()).expect("valid JSON frame"),
        other => panic!("expected text JSON frame, got {other:?}"),
    }
}

#[tokio::test]
async fn handles_phase2_native_unified_ws_and_hybrid_python_fallback() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let mock_llm_url = start_mock_openai_sse_server().await;

    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p_mock",
                    "active_model_id": "m_mock",
                    "profiles": [{
                        "id": "p_mock",
                        "binding": "openai",
                        "api_format": "openai",
                        "base_url": mock_llm_url,
                        "api_key": "sk-mock",
                        "models": [{"id": "m_mock", "model": "mock-gpt-4"}]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let upstream = start_mock_upstream().await;
    let server = start_front_door(upstream, paths).await;

    let (mut ws, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();

    // 1. Ping -> Pong (protocol v2.0)
    ws.send(TungMsg::Text(
        json!({"type": "ping", "protocol_version": "2.0"})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let pong = recv_ws_json(&mut ws).await;
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["protocol_version"], "2.0");

    // 2. Invalid JSON -> protocol_error(invalid_json)
    ws.send(TungMsg::Text("{bad-json".into())).await.unwrap();
    let err1 = recv_ws_json(&mut ws).await;
    assert_eq!(err1["type"], "protocol_error");
    assert_eq!(err1["error_code"], "invalid_json");

    // 3. Missing protocol_version -> protocol_error(unsupported_protocol_version)
    ws.send(TungMsg::Text(json!({"type": "ping"}).to_string().into()))
        .await
        .unwrap();
    let err2 = recv_ws_json(&mut ws).await;
    assert_eq!(err2["type"], "protocol_error");
    assert_eq!(err2["error_code"], "unsupported_protocol_version");

    // 4. Native Rust chat turn via Mock OpenAI SSE
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "Explain ownership in Rust",
            "capability": "chat"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut session_id = String::new();
    let mut turn_id = String::new();
    let mut thinking = String::new();
    let mut content = String::new();
    let mut saw_done = false;
    while !saw_done {
        let ev = recv_ws_json(&mut ws).await;
        assert_eq!(ev["protocol_version"], "2.0");
        match ev["type"].as_str().unwrap_or("") {
            "session" => {
                session_id = ev["session_id"].as_str().unwrap().to_string();
                turn_id = ev["turn_id"].as_str().unwrap().to_string();
                assert_eq!(ev["metadata"]["execution_runtime"], "rust-native");
            }
            "thinking" => thinking.push_str(ev["content"].as_str().unwrap_or("")),
            "content" => content.push_str(ev["content"].as_str().unwrap_or("")),
            "done" => {
                saw_done = true;
                assert_eq!(ev["metadata"]["status"], "completed");
                assert_eq!(ev["metadata"]["cost_summary"]["total_tokens"], 18);
                assert_eq!(ev["metadata"]["execution_runtime"], "rust-native");
            }
            _ => {}
        }
    }
    assert!(!session_id.is_empty());
    assert!(!turn_id.is_empty());
    assert_eq!(thinking, "plan");
    assert_eq!(content, "Hello from Rust!");

    // 5. Verify persisted session + assistant reply via native GET /api/sessions/{session_id}
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let detail: Value = client
        .get(format!("http://{server}/api/sessions/{session_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail["messages"].as_array().unwrap().len(), 2);
    assert_eq!(detail["messages"][1]["content"], "Hello from Rust!");

    // 6. resume_from replays persisted events with seq > 2
    ws.send(TungMsg::Text(
        json!({
            "type": "resume_from",
            "protocol_version": "2.0",
            "turn_id": turn_id,
            "seq": 2
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut replayed_seqs = Vec::new();
    loop {
        let ev = recv_ws_json(&mut ws).await;
        let seq = ev["seq"].as_i64().unwrap_or(0);
        replayed_seqs.push(seq);
        if ev["type"] == "done" {
            break;
        }
    }
    assert!(!replayed_seqs.is_empty());
    assert!(replayed_seqs.iter().all(|&s| s > 2));

    // 7. check_active_turn returns status: "none" once finished
    ws.send(TungMsg::Text(
        json!({
            "type": "check_active_turn",
            "protocol_version": "2.0",
            "session_id": session_id
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let active_info = recv_ws_json(&mut ws).await;
    assert_eq!(active_info["type"], "active_turn_info");
    assert_eq!(active_info["status"], "none");

    // 8. Hybrid fallback on the SAME socket: Manim `render_mode=manim_video` (B-01 boundary) relays transparently to Python upstream
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "Animate a Fourier transform in Manim",
            "capability": "visualize",
            "config": {"render_mode": "manim_video"}
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let relayed = recv_ws_json(&mut ws).await;
    assert_eq!(relayed["type"], "content");
    assert_eq!(relayed["content"], "python-upstream:visualize");
    assert_eq!(relayed["metadata"]["execution_runtime"], "python-upstream");

    let _ = ws.close(None).await;
}

#[tokio::test]
async fn enforces_jwt_auth_on_native_unified_ws() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let settings = RuntimeSettingsService::new(paths.settings_dir());
    settings
        .save_auth(&AuthSettings {
            enabled: true,
            ..Default::default()
        })
        .unwrap();

    fs::create_dir_all(paths.auth_dir()).unwrap();
    fs::write(paths.auth_secret_file(), "ws-auth-integration-secret-key!").unwrap();
    fs::write(
        paths.users_file(),
        r#"{"alice": {"id": "u_alice", "hash": "$2b$12$x", "role": "admin", "disabled": false, "preset": "standard"}}"#,
    )
    .unwrap();

    let auth_svc = AuthService::new(paths.clone(), settings);
    let token = auth_svc
        .create_hs256_token("alice", Role::Admin, "u_alice", 24)
        .unwrap();

    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;

    // 1. Unauthenticated /ws handshake rejected with HTTP 401 before upgrade
    let err = connect_async(format!("ws://{server}/ws"))
        .await
        .unwrap_err();
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status().as_u16(), 401);
        }
        other => panic!("expected HTTP 401 on unauthenticated /ws, got {other:?}"),
    }

    // 2. Authenticated /ws?token=<jwt> succeeds and answers ping -> pong
    let (mut ws, _) = connect_async(format!("ws://{server}/ws?token={token}"))
        .await
        .unwrap();
    ws.send(TungMsg::Text(
        json!({"type": "ping", "protocol_version": "2.0"})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let pong = recv_ws_json(&mut ws).await;
    assert_eq!(pong["type"], "pong");
    let _ = ws.close(None).await;
}

#[tokio::test]
async fn handles_phase22_tool_calling_ask_user_and_regenerate_over_ws() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let counter = Arc::new(AtomicUsize::new(0));
    let counter_srv = counter.clone();
    let mock_llm_app = Router::new().route(
        "/v1/chat/completions",
        post(move |axum::extract::Json(body): axum::extract::Json<Value>| {
            let c = counter_srv.clone();
            async move {
                let n = c.fetch_add(1, Ordering::SeqCst);
                let msgs = body["messages"].as_array().cloned().unwrap_or_default();
                let is_brainstorm_inner = msgs
                    .first()
                    .and_then(|m| m["content"].as_str())
                    .is_some_and(|s| s.contains("creative brainstorming specialist"));

                let events = if is_brainstorm_inner {
                    vec![
                        Ok::<Event, Infallible>(Event::default().data(
                            r#"{"choices":[{"delta":{"content":"Angle 1: Ownership\nAngle 2: Borrowing"},"finish_reason":"stop"}]}"#,
                        )),
                        Ok(Event::default().data("[DONE]")),
                    ]
                } else if n == 0 {
                    // Round 1: emit BOTH ask_user and brainstorm in one batch (ask_user must run last!)
                    vec![
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c_ask","type":"function","function":{"name":"ask_user","arguments":"{\"questions\":[{\"id\":\"q1\",\"prompt\":\"Depth?\",\"options\":[{\"label\":\"Overview\"},{\"label\":\"Deep dive\"}]}]}"}},{"index":1,"id":"c_brain","type":"function","function":{"name":"brainstorm","arguments":"{\"topic\":\"Rust memory\"}"}}]}}]}"#,
                        )),
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"#,
                        )),
                        Ok(Event::default().data("[DONE]")),
                    ]
                } else if msgs.iter().any(|m| {
                    m["role"] == "tool"
                        && m["content"]
                            .as_str()
                            .is_some_and(|s| s.contains("Deep dive"))
                }) {
                    // Round 2 after ask_user reply arrived
                    vec![
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{"content":"Deep dive Rust guide ready!"},"finish_reason":"stop"}]}"#,
                        )),
                        Ok(Event::default().data("[DONE]")),
                    ]
                } else {
                    // Regenerate call
                    vec![
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{"content":"Second sibling take on Rust!"},"finish_reason":"stop"}]}"#,
                        )),
                        Ok(Event::default().data("[DONE]")),
                    ]
                };
                Sse::new(futures_util::stream::iter(events))
            }
        }),
    );
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, mock_llm_app).await;
    });

    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p_mock",
                    "active_model_id": "m_mock",
                    "profiles": [{
                        "id": "p_mock",
                        "binding": "openai",
                        "api_format": "openai",
                        "base_url": format!("http://{llm_addr}/v1"),
                        "api_key": "sk-mock",
                        "models": [{"id": "m_mock", "model": "mock-gpt"}]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Dead upstream proves the entire tool-calling + ask_user + regenerate flow runs 100% in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;

    let (mut ws, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();

    // 1. Start ask_questions turn with native `brainstorm` tool mounted
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "Help me learn Rust memory safety",
            "capability": "ask_questions",
            "tools": ["brainstorm"]
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut session_id = String::new();
    let mut turn_id = String::new();
    let mut tool_order: Vec<String> = Vec::new();
    let mut saw_wait = false;
    let mut saw_ack = false;
    let mut answer_text = String::new();

    loop {
        let ev = recv_ws_json(&mut ws).await;
        match ev["type"].as_str().unwrap_or("") {
            "session" => {
                session_id = ev["session_id"].as_str().unwrap().to_string();
                turn_id = ev["turn_id"].as_str().unwrap().to_string();
            }
            "tool_call" => {
                tool_order.push(ev["content"].as_str().unwrap_or("").to_string());
            }
            "wait_for_input" => {
                saw_wait = true;
                assert_eq!(ev["metadata"]["tool_call_id"], "c_ask");
                ws.send(TungMsg::Text(
                    json!({
                        "type": "submit_user_reply",
                        "protocol_version": "2.0",
                        "turn_id": turn_id,
                        "command_id": "reply_cmd_1",
                        "answers": [{"questionId": "q1", "text": "Deep dive"}]
                    })
                    .to_string()
                    .into(),
                ))
                .await
                .unwrap();
            }
            "command_ack" => {
                assert_eq!(ev["accepted"], true);
                assert_eq!(ev["command_id"], "reply_cmd_1");
                saw_ack = true;
            }
            "content" => answer_text.push_str(ev["content"].as_str().unwrap_or("")),
            "done" => break,
            _ => {}
        }
    }

    assert!(saw_wait);
    assert!(saw_ack);
    // brainstorm MUST have executed before ask_user (PAUSE_LAST_TOOLS parity)
    assert_eq!(tool_order, vec!["brainstorm", "ask_user"]);
    assert_eq!(answer_text, "Deep dive Rust guide ready!");

    // 2. Native regenerate over /ws creates a sibling branch
    ws.send(TungMsg::Text(
        json!({
            "type": "regenerate",
            "protocol_version": "2.0",
            "session_id": session_id
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut regen_text = String::new();
    loop {
        let ev = recv_ws_json(&mut ws).await;
        if ev["type"] == "content" {
            regen_text.push_str(ev["content"].as_str().unwrap_or(""));
        }
        if ev["type"] == "done" {
            break;
        }
    }
    assert_eq!(regen_text, "Second sibling take on Rust!");
    let _ = ws.close(None).await;

    // 3. Verify 1 user + 2 sibling assistant branches via native GET /api/sessions/{session_id}
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let detail: Value = client
        .get(format!("http://{server}/api/sessions/{session_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let msgs = detail["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 3);
    assert_eq!(msgs[1]["parent_message_id"], msgs[0]["id"]);
    assert_eq!(msgs[2]["parent_message_id"], msgs[0]["id"]);
}

#[tokio::test]
async fn handles_phase22_native_chat_history_imports_idempotent_and_backfill() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Initial import
    let first: Value = client
        .post(format!("http://{server}/api/imports/chat-history"))
        .json(&json!({
            "source": "claude_code",
            "sessions": [{
                "external_id": "conv-001",
                "title": "Imported Rust Debug",
                "source_cwd": "/work/app",
                "created_at": 1700000000.0,
                "updated_at": 1700000100.0,
                "messages": [
                    {"role": "user", "content": "Why borrow error?"},
                    {"role": "assistant", "content": "Split borrows across fields."}
                ]
            }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first["imported"], 1);
    assert_eq!(first["skipped"], 0);
    assert_eq!(
        first["sessions"][0]["session_id"],
        "imported_claude_code_conv-001"
    );

    // 2. Re-import same session with new agent attribution -> idempotent + metadata backfill
    let second: Value = client
        .post(format!("http://{server}/api/imports/chat-history"))
        .json(&json!({
            "source": "claude_code",
            "agent_id": "agent_1",
            "agent_name": "Rust Mentor",
            "sessions": [{
                "external_id": "conv-001",
                "title": "Ignored Overwrite",
                "created_at": 1700000000.0,
                "updated_at": 1700000100.0,
                "messages": [{"role": "user", "content": "Duplicate"}]
            }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(second["imported"], 0);
    assert_eq!(second["skipped"], 1);
    assert_eq!(second["sessions"][0]["updated"], true);

    // 3. List imported sessions reflects backfilled agent_name & original title
    let listed: Value = client
        .get(format!("http://{server}/api/imports/chat-history"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let arr = listed["sessions"].as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["title"], "Imported Rust Debug");
    assert_eq!(arr[0]["preferences"]["import"]["agent_name"], "Rust Mentor");
}

#[tokio::test]
async fn handles_phase23_native_memory_v3_and_chat_prompt_injection() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Mock OpenAI server echoes back whether `<user_memory>` was injected into system prompt!
    let mock_llm_app = Router::new().route(
        "/v1/chat/completions",
        post(
            |axum::extract::Json(body): axum::extract::Json<Value>| async move {
                let sys = body["messages"][0]["content"].as_str().unwrap_or("");
                let saw_mem = sys.contains("<user_memory>") && sys.contains("concise proofs");
                let reply = if saw_mem {
                    "Memory injected ok!"
                } else {
                    "No memory seen"
                };
                let events = vec![
                Ok::<Event, Infallible>(Event::default().data(format!(
                    r#"{{"choices":[{{"delta":{{"content":"{reply}"}},"finish_reason":"stop"}}]}}"#
                ))),
                Ok(Event::default().data("[DONE]")),
            ];
                Sse::new(futures_util::stream::iter(events))
            },
        ),
    );
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, mock_llm_app).await;
    });

    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p_mem",
                    "active_model_id": "m_mem",
                    "profiles": [{
                        "id": "p_mem",
                        "binding": "openai",
                        "api_format": "openai",
                        "base_url": format!("http://{llm_addr}/v1"),
                        "api_key": "sk-mock",
                        "models": [{"id": "m_mem", "model": "mock-gpt"}]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Save L3/preferences (auto-anchors bullets) and L2/chat
    let saved_l3: Value = client
        .put(format!("http://{server}/api/memory/doc/L3/preferences"))
        .json(
            &json!({"content": "# Preferences\n\n## Preferences\n- Always give concise proofs\n"}),
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(saved_l3["saved"], true);

    let _ = client
        .put(format!("http://{server}/api/memory/doc/L2/chat"))
        .json(&json!({"content": "# chat memory\n\n## Topics\n- Studied linear algebra\n"}))
        .send()
        .await
        .unwrap();

    // 2. GET L2/chat and extract auto-generated <!--m_...--> entry id
    let l2_doc: Value = client
        .get(format!("http://{server}/api/memory/doc/L2/chat"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let l2_text = l2_doc["content"].as_str().unwrap();
    let start = l2_text.find("<!--m_").expect("auto-anchored entry id");
    let entry_id = &l2_text[start + 4..start + 4 + 28];

    // 3. Overview lists all 11 docs with accurate entry counts
    let overview: Value = client
        .get(format!("http://{server}/api/memory/overview"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(overview["docs"].as_array().unwrap().len(), 11);

    // 4. resolve_entry locates L2/chat
    let resolved: Value = client
        .get(format!(
            "http://{server}/api/memory/resolve_entry/{entry_id}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resolved["layer"], "L2");
    assert_eq!(resolved["key"], "chat");

    // 5. Delete entry removes it cleanly
    let del: Value = client
        .delete(format!(
            "http://{server}/api/memory/doc/L2/chat/entry/{entry_id}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del["deleted"], entry_id);

    // 6. Native /ws chat automatically injects L3/preferences into system prompt!
    let (mut ws, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "Prove sqrt(2) is irrational",
            "capability": "chat"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut reply = String::new();
    loop {
        let ev = recv_ws_json(&mut ws).await;
        if ev["type"] == "content" {
            reply.push_str(ev["content"].as_str().unwrap_or(""));
        }
        if ev["type"] == "done" {
            break;
        }
    }
    assert_eq!(reply, "Memory injected ok!");
    let _ = ws.close(None).await;
}

#[tokio::test]
async fn handles_phase23_native_notebooks_crud_records_copy_move_export_and_409() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let nb_dir = paths.notebook_dir_for_user("local-admin", true);
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Health + create two notebooks
    let health: Value = client
        .get(format!("http://{server}/api/notebooks/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "healthy");

    let nb1: Value = client
        .post(format!("http://{server}/api/notebooks"))
        .json(&json!({"name": "Calculus", "description": "Core notes"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let nb1_id = nb1["notebook"]["id"].as_str().unwrap().to_string();

    let nb2: Value = client
        .post(format!("http://{server}/api/notebooks"))
        .json(&json!({"name": "Archive"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let nb2_id = nb2["notebook"]["id"].as_str().unwrap().to_string();

    // 2. Add record with explicit summary (runs 100% natively)
    let added: Value = client
        .post(format!("http://{server}/api/notebooks/actions/add-record"))
        .json(&json!({
            "notebook_ids": [nb1_id],
            "record_type": "solve",
            "title": "Integration by parts",
            "summary": "Formula uv - integral v du",
            "user_query": "Integrate x e^x",
            "output": "x e^x - e^x + C",
            "kb_name": "calc-kb"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rec_id = added["record"]["id"].as_str().unwrap().to_string();

    // 3. Reject editing immutable `output` (400), accept partial title rename preserving `kb_name`
    let bad_edit = client
        .put(format!(
            "http://{server}/api/notebooks/{nb1_id}/records/{rec_id}"
        ))
        .json(&json!({"output": "mutated"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_edit.status(), StatusCode::BAD_REQUEST);

    let renamed: Value = client
        .put(format!(
            "http://{server}/api/notebooks/{nb1_id}/records/{rec_id}"
        ))
        .json(&json!({"title": "IBP Formula"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(renamed["record"]["title"], "IBP Formula");
    assert_eq!(renamed["record"]["kb_name"], "calc-kb");

    // 4. Move record from nb1 -> nb2 & locate it
    let moved: Value = client
        .post(format!(
            "http://{server}/api/notebooks/{nb1_id}/records/{rec_id}/actions/move"
        ))
        .json(&json!({"target_notebook_id": nb2_id}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(moved["success"], true);

    let loc: Value = client
        .get(format!(
            "http://{server}/api/notebooks/records/{rec_id}/location"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(loc["notebook_id"], nb2_id);

    // 5. Statistics + Markdown export
    let stats: Value = client
        .get(format!("http://{server}/api/notebooks/statistics"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["total_notebooks"], 2);
    assert_eq!(stats["total_records"], 1);
    assert_eq!(stats["records_by_type"]["solve"], 1);

    let md = client
        .get(format!("http://{server}/api/notebooks/{nb2_id}/export"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(md.contains("# Archive"));
    assert!(md.contains("## IBP Formula"));

    // 6. Corrupted notebook JSON returns HTTP 409 notebook_unreadable
    fs::write(nb_dir.join("broken99.json"), "{not-valid-json").unwrap();
    let corrupt_resp = client
        .get(format!("http://{server}/api/notebooks/broken99"))
        .send()
        .await
        .unwrap();
    assert_eq!(corrupt_resp.status(), StatusCode::CONFLICT);
    let corrupt_body: Value = corrupt_resp.json().await.unwrap();
    assert_eq!(corrupt_body["detail"]["code"], "notebook_unreadable");
}

#[tokio::test]
async fn handles_phase23_native_deep_solve_deep_question_and_two_stage_deep_research() {
    let mock_llm_app = Router::new().route(
        "/v1/chat/completions",
        post(|axum::extract::Json(body): axum::extract::Json<Value>| async move {
            let msgs = body["messages"].as_array().cloned().unwrap_or_default();
            let sys = msgs
                .first()
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let last_user = msgs
                .iter()
                .rev()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");

            let events = if sys.contains("Deep Solve mode") {
                let has_plan = msgs
                    .iter()
                    .any(|m| m["role"] == "tool" && m["name"] == "solve_plan");
                let has_finish = msgs
                    .iter()
                    .any(|m| m["role"] == "tool" && m["name"] == "solve_finish_step");
                if !has_plan {
                    vec![
                        Ok::<Event, Infallible>(Event::default().data(
                            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c_sp","type":"function","function":{"name":"solve_plan","arguments":"{\"analysis\":\"Factor quadratic\",\"steps\":[{\"goal\":\"Find roots of x^2=4\"}]}"}}]}}]}"#,
                        )),
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"#,
                        )),
                        Ok(Event::default().data("[DONE]")),
                    ]
                } else if !has_finish {
                    vec![
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c_sf","type":"function","function":{"name":"solve_finish_step","arguments":"{\"step_id\":\"S1\",\"summary\":\"x = 2 or x = -2\"}"}}]}}]}"#,
                        )),
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"#,
                        )),
                        Ok(Event::default().data("[DONE]")),
                    ]
                } else {
                    vec![
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{"content":"Solved: x = 2 or x = -2"},"finish_reason":"stop"}]}"#,
                        )),
                        Ok(Event::default().data("[DONE]")),
                    ]
                }
            } else if sys.contains("educational assessment designer") {
                vec![
                    Ok(Event::default().data(
                        r#"{"choices":[{"delta":{"content":"{\"analysis\":\"Core Rust ownership quiz\",\"templates\":[{\"id\":\"T1\",\"question_type\":\"choice\",\"difficulty\":\"easy\",\"focus\":\"Move semantics\"}]}"},"finish_reason":"stop"}]}"#,
                    )),
                    Ok(Event::default().data("[DONE]")),
                ]
            } else if sys.contains("generate clear, accurate quiz items") {
                vec![
                    Ok(Event::default().data(
                        r#"{"choices":[{"delta":{"content":"{\"question\":\"What happens on move?\",\"question_type\":\"choice\",\"options\":{\"A\":\"Ownership transfers\",\"B\":\"Deep copy\"},\"correct_answer\":\"A\",\"explanation\":\"Move transfers ownership.\",\"difficulty\":\"easy\",\"knowledge_point\":\"Move semantics\"}"},"finish_reason":"stop"}]}"#,
                    )),
                    Ok(Event::default().data("[DONE]")),
                ]
            } else if sys.contains("single crisp, scoped research topic") {
                vec![
                    Ok(Event::default().data(
                        r#"{"choices":[{"delta":{"content":"KV-Cache Compression in Large Language Models"},"finish_reason":"stop"}]}"#,
                    )),
                    Ok(Event::default().data("[DONE]")),
                ]
            } else if sys.contains("research planner") {
                vec![
                    Ok(Event::default().data(
                        r#"{"choices":[{"delta":{"content":"{\"sub_topics\":[{\"title\":\"Quantization\",\"overview\":\"INT4/FP8 KV quantization\"},{\"title\":\"Eviction\",\"overview\":\"Attention-sink eviction policies\"}]}"},"finish_reason":"stop"}]}"#,
                    )),
                    Ok(Event::default().data("[DONE]")),
                ]
            } else if sys.contains("analytical research specialist") {
                let note = format!("Key findings for: {}", &last_user[..last_user.len().min(40)]);
                vec![
                    Ok(Event::default().data(format!(
                        r#"{{"choices":[{{"delta":{{"content":"{note}"}},"finish_reason":"stop"}}]}}"#
                    ))),
                    Ok(Event::default().data("[DONE]")),
                ]
            } else {
                vec![
                    Ok(Event::default().data(
                        r##"{"choices":[{"delta":{"content":"# KV-Cache Compression Report\n\nComprehensive findings."},"finish_reason":"stop"}]}"##,
                    )),
                    Ok(Event::default().data("[DONE]")),
                ]
            };
            Sse::new(futures_util::stream::iter(events))
        }),
    );
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, mock_llm_app).await;
    });

    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p_cap",
                    "active_model_id": "m_cap",
                    "profiles": [{
                        "id": "p_cap",
                        "binding": "openai",
                        "api_format": "openai",
                        "base_url": format!("http://{llm_addr}/v1"),
                        "api_key": "sk-mock",
                        "models": [{"id": "m_cap", "model": "mock-gpt"}]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Dead upstream proves all 3 capabilities execute 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let (mut ws, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();

    // 1. Native deep_solve
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "Solve x^2 = 4",
            "capability": "deep_solve"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut solve_tools = Vec::new();
    let mut solve_content = String::new();
    loop {
        let ev = recv_ws_json(&mut ws).await;
        match ev["type"].as_str().unwrap_or("") {
            "tool_call" => solve_tools.push(ev["content"].as_str().unwrap_or("").to_string()),
            "content" => solve_content.push_str(ev["content"].as_str().unwrap_or("")),
            "done" => break,
            _ => {}
        }
    }
    assert_eq!(solve_tools, vec!["solve_plan", "solve_finish_step"]);
    assert_eq!(solve_content, "Solved: x = 2 or x = -2");

    // 2. Native deep_question (custom mode)
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "Rust Ownership",
            "capability": "deep_question",
            "config": {"num_questions": 1, "difficulty": "easy"}
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut quiz_result = Value::Null;
    loop {
        let ev = recv_ws_json(&mut ws).await;
        if ev["type"] == "result" {
            quiz_result = ev["metadata"].clone();
        }
        if ev["type"] == "done" {
            break;
        }
    }
    assert_eq!(quiz_result["mode"], "custom");
    assert_eq!(quiz_result["summary"]["completed"], 1);
    assert_eq!(
        quiz_result["summary"]["results"][0]["qa_pair"]["correct_answer"],
        "A"
    );

    // 3. Native deep_research Call 1 -> outline_preview
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "KV cache compression",
            "capability": "deep_research"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut preview_meta = Value::Null;
    loop {
        let ev = recv_ws_json(&mut ws).await;
        if ev["type"] == "result" {
            preview_meta = ev["metadata"].clone();
        }
        if ev["type"] == "done" {
            break;
        }
    }
    assert_eq!(preview_meta["outline_preview"], true);
    assert_eq!(preview_meta["sub_topics"].as_array().unwrap().len(), 2);

    // 4. Native deep_research Call 2 -> confirmed_outline -> researching + reporting
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "KV-Cache Compression in Large Language Models",
            "capability": "deep_research",
            "config": {
                "confirmed_outline": preview_meta["sub_topics"]
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut report_meta = Value::Null;
    let mut report_content = String::new();
    loop {
        let ev = recv_ws_json(&mut ws).await;
        match ev["type"].as_str().unwrap_or("") {
            "content" => report_content.push_str(ev["content"].as_str().unwrap_or("")),
            "result" => report_meta = ev["metadata"].clone(),
            "done" => break,
            _ => {}
        }
    }
    assert!(report_content.contains("# KV-Cache Compression Report"));
    assert_eq!(report_meta["metadata"]["mode"], "agentic_research");
    assert_eq!(report_meta["metadata"]["block_count"], 2);
    let _ = ws.close(None).await;
}

#[tokio::test]
async fn handles_phase31_native_auth_bootstrap_register_login_status_logout() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let settings = RuntimeSettingsService::new(paths.settings_dir());
    let auth_cfg = AuthSettings {
        enabled: true,
        cookie_secure: false,
        ..AuthSettings::default()
    };
    settings.save_auth(&auth_cfg).unwrap();

    // Dead upstream proves all 5 /api/auth/* routes run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Fresh install -> is_first_user=true, status authenticated=false
    let first: Value = client
        .get(format!("http://{server}/api/auth/is_first_user"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first["is_first_user"], true);

    let unauth: Value = client
        .get(format!("http://{server}/api/auth/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unauth["enabled"], true);
    assert_eq!(unauth["authenticated"], false);

    // 2. Weak password rejected with 422
    let weak = client
        .post(format!("http://{server}/api/auth/register"))
        .json(&json!({"username": "alice_admin", "password": "short"}))
        .send()
        .await
        .unwrap();
    assert_eq!(weak.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 3. First admin bootstrap succeeds with 201
    let reg = client
        .post(format!("http://{server}/api/auth/register"))
        .json(&json!({"username": "alice_admin", "password": "StrongPassword!1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reg.status(), StatusCode::CREATED);
    let reg_body: Value = reg.json().await.unwrap();
    assert_eq!(reg_body["ok"], true);
    assert_eq!(reg_body["is_admin"], true);
    assert_eq!(reg_body["is_first_user"], true);

    // 4. Second registration closed with 403
    let reg2 = client
        .post(format!("http://{server}/api/auth/register"))
        .json(&json!({"username": "bob_second", "password": "StrongPassword!2"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reg2.status(), StatusCode::FORBIDDEN);

    // 5. Wrong password -> 401 + Cache-Control: no-store
    let bad_login = client
        .post(format!("http://{server}/api/auth/login"))
        .json(&json!({"username": "alice_admin", "password": "WrongPassword!9"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_login.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        bad_login
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );

    // 6. Correct password -> 200 + Set-Cookie: dt_token=...; HttpOnly
    let login = client
        .post(format!("http://{server}/api/auth/login"))
        .json(&json!({"username": "alice_admin", "password": "StrongPassword!1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(login.status(), StatusCode::OK);
    assert_eq!(
        login
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let set_cookie = login
        .headers()
        .get(header::SET_COOKIE)
        .and_then(|v| v.to_str().ok())
        .unwrap()
        .to_string();
    assert!(set_cookie.starts_with("dt_token="));
    assert!(set_cookie.contains("HttpOnly"));
    let cookie_pair = set_cookie.split(';').next().unwrap().to_string();
    let login_body: Value = login.json().await.unwrap();
    assert_eq!(login_body["username"], "alice_admin");
    assert_eq!(login_body["is_admin"], true);

    // 7. GET /api/auth/status with dt_token cookie -> authenticated=true
    let authed: Value = client
        .get(format!("http://{server}/api/auth/status"))
        .header(header::COOKIE, &cookie_pair)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(authed["authenticated"], true);
    assert_eq!(authed["username"], "alice_admin");
    assert_eq!(authed["is_admin"], true);

    // 8. POST /api/auth/logout clears dt_token cookie
    let logout = client
        .post(format!("http://{server}/api/auth/logout"))
        .send()
        .await
        .unwrap();
    assert_eq!(logout.status(), StatusCode::OK);
    let clear_cookie = logout
        .headers()
        .get(header::SET_COOKIE)
        .and_then(|v| v.to_str().ok())
        .unwrap();
    assert!(clear_cookie.contains("dt_token="));
    assert!(clear_cookie.contains("Max-Age=0"));
}

#[tokio::test]
async fn handles_phase31_native_learning_journal_and_corruption_409() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Dead upstream proves GET /api/learning-journal runs 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Missing journal.json -> empty default payload
    let empty: Value = client
        .get(format!("http://{server}/api/learning-journal"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(empty["version"], 1);
    assert_eq!(empty["records"].as_array().unwrap().len(), 0);
    assert_eq!(empty["injected_context"], "");

    // 2. Populated journal.json -> reversed records + rendered injected_context
    let journal_dir = paths.data_root().join("learning_journal");
    fs::create_dir_all(&journal_dir).unwrap();
    let journal_path = journal_dir.join("journal.json");
    fs::write(
        &journal_path,
        json!({
            "version": 1,
            "updated_at": "2026-06-01T10:00:00Z",
            "mission": {
                "topic": "Rust Async Internals",
                "why": "Migrate DeepTutor backend",
                "level": "intermediate",
                "updated_at": "2026-06-01T09:00:00Z"
            },
            "last_session": {
                "summary": "Implemented StreamBus and TurnCoordinator",
                "next_focus": "Build deeptutor-media and CLI",
                "updated_at": "2026-06-01T10:00:00Z"
            },
            "records": [
                {"id": "r1", "title": "Older note", "insight": "First insight", "created_at": "2026-06-01T08:00:00Z"},
                {"id": "r2", "title": "Newer note", "insight": "Second insight", "created_at": "2026-06-01T10:00:00Z"}
            ]
        })
        .to_string(),
    )
    .unwrap();

    let populated: Value = client
        .get(format!("http://{server}/api/learning-journal"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let recs = populated["records"].as_array().unwrap();
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0]["id"], "r2"); // newest-first
    assert_eq!(recs[1]["id"], "r1");
    let injected = populated["injected_context"].as_str().unwrap();
    assert!(injected.contains("# Learning journal"));
    assert!(injected.contains("Rust Async Internals"));
    assert!(injected.contains("Build deeptutor-media and CLI"));

    // 3. Corrupted journal.json -> HTTP 409 Conflict
    fs::write(&journal_path, "{ not valid json").unwrap();
    let corrupt = client
        .get(format!("http://{server}/api/learning-journal"))
        .send()
        .await
        .unwrap();
    assert_eq!(corrupt.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn handles_phase31_native_m12_edge_tts_route_and_non_edge_fallback() {
    // Mock Edge TTS WSS server
    let edge_app = Router::new().route(
        "/edge-tts",
        get(|ws: WebSocketUpgrade| async move {
            ws.on_upgrade(|mut socket| async move {
                let mut saw_cfg = false;
                let mut saw_ssml = false;
                while let Some(Ok(msg)) = socket.recv().await {
                    if let AxumWsMsg::Text(t) = msg {
                        if t.contains("Path:speech.config") {
                            saw_cfg = true;
                        } else if t.contains("Path:ssml") && t.contains("Hello Edge Rust") {
                            saw_ssml = true;
                        }
                        if saw_cfg && saw_ssml {
                            let hdr = b"X-RequestId:1\r\nContent-Type:audio/mpeg\r\nPath:audio\r\n";
                            let mut bin = Vec::new();
                            bin.extend_from_slice(&(hdr.len() as u16).to_be_bytes());
                            bin.extend_from_slice(hdr);
                            bin.extend_from_slice(b"ID3-PHASE31-MP3");
                            let _ = socket.send(AxumWsMsg::Binary(bin.into())).await;
                            let _ = socket
                                .send(AxumWsMsg::Text("Path:turn.end\r\n\r\n".into()))
                                .await;
                            break;
                        }
                    }
                }
            })
        }),
    );
    let edge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let edge_addr = edge_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(edge_listener, edge_app).await;
    });

    // Mock Python upstream for non-Edge TTS fallback verification
    let py_app = Router::new().route(
        "/api/voice/tts",
        post(|| async {
            let mut resp = (StatusCode::OK, b"PYTHON-OPENAI-TTS".to_vec()).into_response();
            resp.headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static("audio/wav"));
            resp
        }),
    );
    let py_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let py_addr = py_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(py_listener, py_app).await;
    });

    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    fs::create_dir_all(paths.settings_dir()).unwrap();
    let catalog_path = paths.settings_dir().join("model_catalog.json");

    // Part A: active TTS binding = "edge" -> synthesized natively in Rust (M-12)
    fs::write(
        &catalog_path,
        json!({
            "services": {
                "tts": {
                    "active_profile_id": "p_edge",
                    "active_model_id": "edge-tts",
                    "profiles": [{
                        "id": "p_edge",
                        "binding": "edge",
                        "models": [{
                            "id": "edge-tts",
                            "model": "edge-tts",
                            "voice": "en-US-AriaNeural",
                            "speed": 1.1,
                            "response_format": "mp3"
                        }]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let server = start_front_door(py_addr, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // SAFETY: only this test reads DEEPTUTOR_EDGE_TTS_WSS_URL in the integration binary.
    unsafe {
        std::env::set_var(
            "DEEPTUTOR_EDGE_TTS_WSS_URL",
            format!("ws://{edge_addr}/edge-tts"),
        );
    }
    let edge_resp = client
        .post(format!("http://{server}/api/voice/tts"))
        .json(&json!({"text": "Hello Edge Rust"}))
        .send()
        .await
        .unwrap();
    unsafe {
        std::env::remove_var("DEEPTUTOR_EDGE_TTS_WSS_URL");
    }
    assert_eq!(edge_resp.status(), StatusCode::OK);
    assert_eq!(
        edge_resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("audio/mpeg")
    );
    assert_eq!(
        edge_resp
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        edge_resp.bytes().await.unwrap().as_ref(),
        b"ID3-PHASE31-MP3"
    );

    // Part B: active TTS binding = "openai" -> falls back cleanly to Python upstream
    fs::write(
        &catalog_path,
        json!({
            "services": {
                "tts": {
                    "active_profile_id": "p_oai",
                    "active_model_id": "tts-1",
                    "profiles": [{
                        "id": "p_oai",
                        "binding": "openai",
                        "models": [{"id": "tts-1", "model": "tts-1"}]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let py_resp = client
        .post(format!("http://{server}/api/voice/tts"))
        .json(&json!({"text": "Hello OpenAI"}))
        .send()
        .await
        .unwrap();
    assert_eq!(py_resp.status(), StatusCode::OK);
    assert_eq!(
        py_resp.bytes().await.unwrap().as_ref(),
        b"PYTHON-OPENAI-TTS"
    );
}

#[tokio::test]
async fn handles_phase32_security_guard_waf_cidr_rate_limit_and_cors_on_429() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let settings = RuntimeSettingsService::new(paths.settings_dir());
    let sys = SystemSettings {
        security_guard: SecurityGuardSettings {
            enabled: true,
            rate_limit: 2,
            rate_limit_window: 60,
            trusted_proxies: vec!["127.0.0.1".to_string()],
            exempt_ips: vec!["10.0.0.1".to_string()],
            whitelist: vec![],
            blacklist: vec!["198.51.100.0/24".to_string()],
        },
        ..SystemSettings::default()
    };
    settings.save_system(&sys).unwrap();

    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Blacklisted CIDR -> 403
    let bl = client
        .get(format!("http://{server}/health/live"))
        .header("x-forwarded-for", "198.51.100.77")
        .send()
        .await
        .unwrap();
    assert_eq!(bl.status(), StatusCode::FORBIDDEN);

    // 2. Scanner probe & SQLi -> 400 with category
    let probe = client
        .get(format!("http://{server}/.env"))
        .header("x-forwarded-for", "203.0.113.50")
        .send()
        .await
        .unwrap();
    assert_eq!(probe.status(), StatusCode::BAD_REQUEST);
    let probe_body: Value = probe.json().await.unwrap();
    assert_eq!(probe_body["category"], "scanner_probe");

    let sqli = client
        .get(format!(
            "http://{server}/health/live?q=1+UNION+SELECT+password"
        ))
        .header("x-forwarded-for", "203.0.113.51")
        .send()
        .await
        .unwrap();
    assert_eq!(sqli.status(), StatusCode::BAD_REQUEST);
    let sqli_body: Value = sqli.json().await.unwrap();
    assert_eq!(sqli_body["category"], "sqli");

    // 3. Sliding-window rate limit (2 ok, 3rd -> 429 with Retry-After AND CORS header)
    for _ in 0..2 {
        let ok = client
            .get(format!("http://{server}/health/live"))
            .header("x-forwarded-for", "203.0.113.10")
            .header(header::ORIGIN, "http://localhost:3782")
            .send()
            .await
            .unwrap();
        assert_eq!(ok.status(), StatusCode::OK);
    }
    let limited = client
        .get(format!("http://{server}/health/live"))
        .header("x-forwarded-for", "203.0.113.10")
        .header(header::ORIGIN, "http://localhost:3782")
        .send()
        .await
        .unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(limited.headers().contains_key(header::RETRY_AFTER));
    assert_eq!(
        limited
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some("http://localhost:3782")
    );

    // 4. Exempt IP bypasses rate limits
    for _ in 0..4 {
        let ex = client
            .get(format!("http://{server}/health/live"))
            .header("x-forwarded-for", "10.0.0.1")
            .send()
            .await
            .unwrap();
        assert_eq!(ex.status(), StatusCode::OK);
    }
}

#[tokio::test]
async fn handles_phase32_native_question_notebook_full_lifecycle() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let db_path = db_path_for_user(&paths, "local-admin", true);
    let store = SqliteSessionStore::open(&db_path).unwrap();
    store
        .create_session(Some("sess_qb_1"), Some("Calculus Review"), None)
        .unwrap();

    // Dead upstream proves all 15 /api/question-notebook/* routes run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Category CRUD + case-insensitive duplicate -> 409
    let cat_resp = client
        .post(format!("http://{server}/api/question-notebook/categories"))
        .json(&json!({"name": "Calculus"}))
        .send()
        .await
        .unwrap();
    assert_eq!(cat_resp.status(), StatusCode::CREATED);
    let cat: Value = cat_resp.json().await.unwrap();
    let cat_id = cat["id"].as_i64().unwrap();

    let dup_cat = client
        .post(format!("http://{server}/api/question-notebook/categories"))
        .json(&json!({"name": "calculus"}))
        .send()
        .await
        .unwrap();
    assert_eq!(dup_cat.status(), StatusCode::CONFLICT);

    let rename_resp = client
        .patch(format!(
            "http://{server}/api/question-notebook/categories/{cat_id}"
        ))
        .json(&json!({"name": "Single-Var Calculus"}))
        .send()
        .await
        .unwrap();
    assert_eq!(rename_resp.status(), StatusCode::OK);

    // 2. Lookup missing_ok=true -> 204 No Content
    let miss = client
        .get(format!(
            "http://{server}/api/question-notebook/entries/lookup/by-question?session_id=sess_qb_1&question_id=q_99&missing_ok=true"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(miss.status(), StatusCode::NO_CONTENT);

    // 3. Upsert entry (incorrect -> wrong/unresolved)
    let entry: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/entries/upsert"
        ))
        .json(&json!({
            "session_id": "sess_qb_1",
            "turn_id": "turn_1",
            "question_id": "q_1",
            "question": "What is d/dx (x^3)?",
            "correct_answer": "3x^2",
            "user_answer": "2x^2",
            "is_correct": false,
            "material_id": "calc-ch2",
            "material_title": "Derivatives"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let entry_id = entry["id"].as_i64().unwrap();
    assert_eq!(entry["score_trend"], "new");
    assert_eq!(entry["is_correct"], false);

    // 4. Bulk link entry to category
    let bulk: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/entries/categories/bulk"
        ))
        .json(&json!({"entry_ids": [entry_id], "category_id": cat_id, "link": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bulk["changed"], 1);

    // 5. Patch entry (bookmark + verdict), and reject contradicting grade (422)
    let bad_patch = client
        .patch(format!(
            "http://{server}/api/question-notebook/entries/{entry_id}"
        ))
        .json(&json!({"result": "correct", "is_correct": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_patch.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let ok_patch = client
        .patch(format!(
            "http://{server}/api/question-notebook/entries/{entry_id}"
        ))
        .json(&json!({
            "bookmarked": true,
            "ai_verdict": {"result": "incorrect", "final": true, "feedback": "Power rule gives 3x^2"}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_patch.status(), StatusCode::OK);

    // 6. List entries with filter + stats + materials + get by id
    let listed: Value = client
        .get(format!(
            "http://{server}/api/question-notebook/entries?category_id={cat_id}&bookmarked=true&search=x%5E3"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["total"], 1);
    assert_eq!(listed["items"][0]["id"], entry_id);
    assert_eq!(
        listed["items"][0]["categories"][0]["name"],
        "Single-Var Calculus"
    );

    let stats: Value = client
        .get(format!("http://{server}/api/question-notebook/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["total"], 1);
    assert_eq!(stats["wrong"], 1);
    assert_eq!(stats["unresolved"], 1);
    assert_eq!(stats["bookmarked"], 1);
    assert_eq!(stats["uncategorized"], 0);

    let mats: Value = client
        .get(format!("http://{server}/api/question-notebook/materials"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mats.as_array().unwrap().len(), 1);
    assert_eq!(mats[0]["material_title"], "Derivatives");

    // 7. Unlink, delete entry, delete category
    let unlink = client
        .delete(format!(
            "http://{server}/api/question-notebook/entries/{entry_id}/categories/{cat_id}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(unlink.status(), StatusCode::OK);

    let del_entry = client
        .delete(format!(
            "http://{server}/api/question-notebook/entries/{entry_id}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(del_entry.status(), StatusCode::OK);

    let del_cat = client
        .delete(format!(
            "http://{server}/api/question-notebook/categories/{cat_id}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(del_cat.status(), StatusCode::OK);
}

#[tokio::test]
async fn handles_phase32_native_settings_catalog_redaction_and_web_fetch() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "connections": [{
                "id": "conn_1",
                "binding": "openai",
                "base_url": "https://api.openai.com/v1",
                "api_key": "sk-super-secret-123",
                "extra_headers": {"X-Api-Token": "tok-hidden"}
            }],
            "services": {
                "llm": {
                    "active_profile_id": "p1",
                    "profiles": [{
                        "id": "p1",
                        "binding": "openai",
                        "base_url": "https://api.openai.com/v1",
                        "api_key": "sk-profile-secret",
                        "models": [{"id": "m1", "model": "gpt-4o-mini"}]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Dead upstream proves GET /api/settings/catalog & GET/PUT /api/settings/web-fetch run natively!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    let cat: Value = client
        .get(format!("http://{server}/api/settings/catalog"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cat["catalog"]["connections"][0]["api_key"], "***");
    assert_eq!(
        cat["catalog"]["connections"][0]["extra_headers"]["X-Api-Token"],
        "***"
    );
    assert_eq!(
        cat["catalog"]["connections"][0]["base_url"],
        "https://api.openai.com/v1"
    );
    assert_eq!(
        cat["catalog"]["services"]["llm"]["profiles"][0]["api_key"],
        "***"
    );

    let wf: Value = client
        .get(format!("http://{server}/api/settings/web-fetch"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wf["settings"]["backend"], "local");
    assert_eq!(wf["choices"].as_array().unwrap().len(), 3);

    let wf_updated: Value = client
        .put(format!("http://{server}/api/settings/web-fetch"))
        .json(&json!({"backend": "webrouter"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wf_updated["settings"]["backend"], "webrouter");
    assert_eq!(wf_updated["effective"]["backend"], "webrouter");

    let bad_wf = client
        .put(format!("http://{server}/api/settings/web-fetch"))
        .json(&json!({"backend": "invalid-engine"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_wf.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn handles_phase33_put_settings_catalog_restores_masked_secrets() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    fs::create_dir_all(paths.settings_dir()).unwrap();
    let catalog_path = paths.settings_dir().join("model_catalog.json");
    fs::write(
        &catalog_path,
        json!({
            "connections": [{
                "id": "conn_oai",
                "binding": "openai",
                "base_url": "https://api.openai.com/v1",
                "api_key": "sk-original-999",
                "extra_headers": {"X-Custom-Token": "hdr-secret-77"}
            }],
            "services": {
                "llm": {
                    "active_profile_id": "p_oai",
                    "profiles": [{
                        "id": "p_oai",
                        "binding": "openai",
                        "api_key": "sk-profile-888",
                        "models": [{"id": "m1", "model": "gpt-4o-mini"}]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Dead upstream proves PUT /api/settings/catalog runs 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Submit edited catalog keeping `"***"` placeholders for unchanged secrets
    let resp = client
        .put(format!("http://{server}/api/settings/catalog"))
        .json(&json!({
            "catalog": {
                "connections": [{
                    "id": "conn_oai",
                    "binding": "openai",
                    "base_url": "https://api.openai.com/v1",
                    "api_key": "***",
                    "extra_headers": {"X-Custom-Token": "***"}
                }],
                "services": {
                    "llm": {
                        "active_profile_id": "p_oai",
                        "profiles": [{
                            "id": "p_oai",
                            "binding": "openai",
                            "api_key": "***",
                            "models": [{"id": "m1", "model": "gpt-4.1"}]
                        }]
                    }
                }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    // Response remains redacted
    assert_eq!(body["catalog"]["connections"][0]["api_key"], "***");
    assert_eq!(
        body["catalog"]["services"]["llm"]["profiles"][0]["models"][0]["model"],
        "gpt-4.1"
    );

    // Persisted disk file restored real secrets verbatim!
    let saved: Value = serde_json::from_str(&fs::read_to_string(&catalog_path).unwrap()).unwrap();
    assert_eq!(saved["connections"][0]["api_key"], "sk-original-999");
    assert_eq!(
        saved["connections"][0]["extra_headers"]["X-Custom-Token"],
        "hdr-secret-77"
    );
    assert_eq!(
        saved["services"]["llm"]["profiles"][0]["api_key"],
        "sk-profile-888"
    );
    assert_eq!(
        saved["services"]["llm"]["profiles"][0]["models"][0]["model"],
        "gpt-4.1"
    );
}

#[tokio::test]
async fn handles_phase33_native_marginnote4_bridge_pair_sync_heartbeat_revoke() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Dead upstream proves all 6 /api/marginnote4/* routes run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Pair device
    let paired: Value = client
        .post(format!("http://{server}/api/marginnote4/pair"))
        .json(&json!({"device_name": "iPad Pro", "device_kind": "ipados"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let dev_id = paired["device_id"].as_str().unwrap().to_string();
    let token = paired["token"].as_str().unwrap().to_string();
    assert_eq!(paired["device_name"], "iPad Pro");

    // 2. Sync objects with MarginNote device-token header
    let auth_hdr = format!("MarginNote {dev_id}:{token}");
    let sync1: Value = client
        .post(format!("http://{server}/api/marginnote4/sync"))
        .header(header::AUTHORIZATION, &auth_hdr)
        .json(&json!({
            "cursor": "cur_1",
            "objects": [
                {"object_id": "mn_1", "object_type": "note", "title": "Green's Theorem", "content": "Line integral equals double integral."},
                {"object_id": "mn_2", "object_type": "card", "title": "Stokes", "content": "Generalized curl theorem."}
            ],
            "deleted_ids": []
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sync1["stored"], 2);
    assert_eq!(sync1["new_cursor"], "cur_1");

    // 3. Heartbeat reports object_count=2; wrong token rejected with 403
    let hb: Value = client
        .post(format!("http://{server}/api/marginnote4/heartbeat"))
        .header(header::AUTHORIZATION, &auth_hdr)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hb["status"], "ok");
    assert_eq!(hb["object_count"], 2);

    let bad_hb = client
        .post(format!("http://{server}/api/marginnote4/heartbeat"))
        .header(header::AUTHORIZATION, format!("MarginNote {dev_id}:wrong"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_hb.status(), StatusCode::FORBIDDEN);

    // 4. Status & devices list
    let st: Value = client
        .get(format!("http://{server}/api/marginnote4/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st["devices"], 1);
    assert_eq!(st["objects"], 2);

    // 5. Revoke device -> subsequent heartbeat returns 403
    let rev = client
        .delete(format!("http://{server}/api/marginnote4/devices/{dev_id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(rev.status(), StatusCode::OK);

    let after_rev = client
        .post(format!("http://{server}/api/marginnote4/heartbeat"))
        .header(header::AUTHORIZATION, &auth_hdr)
        .send()
        .await
        .unwrap();
    assert_eq!(after_rev.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn handles_phase33_native_kb_health_configs_defaults_and_embedding_409() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Dead upstream proves all 6 /api/knowledge-bases/* routes run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Initial health
    let health: Value = client
        .get(format!("http://{server}/api/knowledge-bases/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["knowledge_bases_count"], 0);

    // 2. PUT config creates KB entry & marks needs_reindex on provider switch
    let put_cfg: Value = client
        .put(format!(
            "http://{server}/api/knowledge-bases/physics/config"
        ))
        .json(&json!({
            "rag_provider": "graphrag",
            "search_mode": "global",
            "embedding_model": "text-embedding-3-small"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(put_cfg["status"], "success");
    assert_eq!(put_cfg["config"]["rag_provider"], "graphrag");
    assert_eq!(put_cfg["config"]["needs_reindex"], true);

    // 3. Silent embedding_* change rejected with HTTP 409 Conflict
    let bad_emb = client
        .put(format!(
            "http://{server}/api/knowledge-bases/physics/config"
        ))
        .json(&json!({"embedding_model": "text-embedding-3-large"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_emb.status(), StatusCode::CONFLICT);

    // 4. GET configs & default KB roundtrip
    let all_cfgs: Value = client
        .get(format!("http://{server}/api/knowledge-bases/configs"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(all_cfgs["knowledge_bases"]["physics"].is_object());

    let missing_def = client
        .put(format!("http://{server}/api/knowledge-bases/default/nope"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_def.status(), StatusCode::NOT_FOUND);

    let set_def: Value = client
        .put(format!(
            "http://{server}/api/knowledge-bases/default/physics"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(set_def["default_kb"], "physics");

    let got_def: Value = client
        .get(format!("http://{server}/api/knowledge-bases/default"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(got_def["default_kb"], "physics");
}

#[tokio::test]
async fn handles_phase34_native_kb_hybrid_search_and_ws_rag_tool_with_doc_attachment() {
    use base64::Engine as _;

    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // 1. Seed a standard local knowledge base with a raw markdown note
    let kb_raw = paths
        .knowledge_bases_dir_for_user("local-admin", true)
        .join("signals")
        .join("raw");
    fs::create_dir_all(&kb_raw).unwrap();
    fs::write(
        kb_raw.join("fourier.md"),
        "# Fourier Transform\n\nParseval's theorem states that the total energy in the time domain equals the total energy in the frequency domain.",
    )
    .unwrap();

    // 2. Mock OpenAI SSE server verifying:
    //    - Turn 1 receives `<knowledge_bases>` in system prompt, `<attached_documents>` (extracted from base64 DOCX!) in user message, and `rag` tool in tools[]
    //    - Turn 1 emits a `rag` tool call against `signals`
    //    - Turn 2 receives the KB tool result containing Parseval's theorem and streams the grounded final answer
    let mock_llm_app = Router::new().route(
        "/v1/chat/completions",
        post(
            |axum::extract::Json(body): axum::extract::Json<Value>| async move {
                let msgs = body["messages"].as_array().cloned().unwrap_or_default();
                let saw_rag_result = msgs.iter().any(|m| {
                    m["role"] == "tool"
                        && m["content"]
                            .as_str()
                            .is_some_and(|s| s.contains("Parseval"))
                });
                let events = if !saw_rag_result {
                    let sys = msgs
                        .first()
                        .and_then(|m| m["content"].as_str())
                        .unwrap_or("");
                    let user_msg = msgs
                        .iter()
                        .find(|m| m["role"] == "user")
                        .and_then(|m| m["content"].as_str())
                        .unwrap_or("");
                    let has_rag_tool = body["tools"]
                        .as_array()
                        .is_some_and(|arr| arr.iter().any(|t| t["function"]["name"] == "rag"));
                    assert!(
                        sys.contains("<knowledge_bases>") && sys.contains("signals"),
                        "system prompt missing <knowledge_bases>: {sys}"
                    );
                    assert!(
                        user_msg.contains("<attached_documents>")
                            && user_msg.contains("Nyquist sampling theorem"),
                        "user prompt missing extracted DOCX attachment: {user_msg}"
                    );
                    assert!(has_rag_tool, "rag tool should be auto-mounted");
                    vec![
                        Ok::<Event, Infallible>(Event::default().data(
                            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_rag_1","type":"function","function":{"name":"rag","arguments":"{\"query\":\"Parseval energy theorem\",\"kb_name\":\"signals\",\"top_k\":3}"}}]}}]}"#,
                        )),
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"#,
                        )),
                        Ok(Event::default().data("[DONE]")),
                    ]
                } else {
                    vec![
                        Ok(Event::default().data(
                            r#"{"choices":[{"delta":{"content":"Grounded via native Rust RAG: Parseval + Nyquist verified!"},"finish_reason":"stop"}]}"#,
                        )),
                        Ok(Event::default().data("[DONE]")),
                    ]
                };
                Sse::new(futures_util::stream::iter(events))
            },
        ),
    );
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, mock_llm_app).await;
    });

    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p_rag",
                    "active_model_id": "m_rag",
                    "profiles": [{
                        "id": "p_rag",
                        "binding": "openai",
                        "api_format": "openai",
                        "base_url": format!("http://{llm_addr}/v1"),
                        "api_key": "sk-mock",
                        "models": [{"id": "m_rag", "model": "mock-gpt"}]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Dead upstream proves BOTH REST KB search AND WS KB+DOCX turn run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 3. Direct REST POST /api/knowledge-bases/signals/search
    let search_res: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/signals/search"
        ))
        .json(&json!({"query": "Parseval energy frequency domain", "mode": "hybrid", "top_k": 3}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(search_res["provider"], "rust_hybrid");
    assert_eq!(search_res["kb_name"], "signals");
    let hits = search_res["hits"].as_array().unwrap();
    assert!(!hits.is_empty());
    assert!(hits[0]["filename"].as_str().unwrap().contains("fourier.md"));

    // 4. Generate a real in-memory `.docx` via `deeptutor-docs` and send it as base64 WS attachment + KB `signals`
    let docx_bytes = deeptutor_docs::office::markdown_to_docx_bytes(
        "# Lecture Notes\n\nThe Nyquist sampling theorem requires sampling at twice the maximum frequency.",
        Some("DSP Notes"),
    )
    .unwrap();
    let docx_b64 = base64::engine::general_purpose::STANDARD.encode(&docx_bytes);

    let (mut ws, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "Relate my attached notes to Parseval's theorem.",
            "capability": "chat",
            "knowledge_bases": ["signals"],
            "attachments": [{
                "type": "document",
                "filename": "dsp_notes.docx",
                "mime_type": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "base64": docx_b64
            }]
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut reply = String::new();
    let mut saw_kb_source = false;
    let mut session_id = String::new();
    loop {
        let ev = recv_ws_json(&mut ws).await;
        if ev["type"] == "session" {
            session_id = ev["session_id"].as_str().unwrap_or("").to_string();
        }
        if ev["type"] == "content" {
            reply.push_str(ev["content"].as_str().unwrap_or(""));
        }
        if ev["type"] == "sources"
            && let Some(sources) = ev["metadata"]["sources"].as_array()
            && sources.iter().any(|s| s["type"] == "kb")
        {
            saw_kb_source = true;
        }
        if ev["type"] == "done" {
            break;
        }
    }
    assert_eq!(
        reply,
        "Grounded via native Rust RAG: Parseval + Nyquist verified!"
    );
    assert!(
        saw_kb_source,
        "expected KB source event from native rag tool"
    );
    let _ = ws.close(None).await;

    // 5. Verify persisted SQLite user message cleared raw base64 and stored extracted_chars!
    let db_path = db_path_for_user(&paths, "local-admin", true);
    let store = SqliteSessionStore::open(&db_path).unwrap();
    let session = store
        .get_session_with_messages(&session_id)
        .unwrap()
        .unwrap();
    let user_msg = session
        .messages
        .iter()
        .find(|m| m.role == "user")
        .expect("persisted user message");
    assert_eq!(
        user_msg.content,
        "Relate my attached notes to Parseval's theorem."
    );
    assert_eq!(user_msg.attachments.len(), 1);
    assert_eq!(user_msg.attachments[0]["base64"], "");
    assert!(user_msg.attachments[0]["extracted_chars"].as_u64().unwrap() > 30);
}

#[tokio::test]
async fn handles_phase34_native_subagents_settings_detect_and_connections() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Seed two subagent-type KB folders: one real subagent connection + one partner (must be skipped!)
    let kb_root = paths.knowledge_bases_dir_for_user("local-admin", true);
    let conn_dir = kb_root.join("my_claude_workspace");
    fs::create_dir_all(&conn_dir).unwrap();
    fs::write(
        conn_dir.join("metadata.json"),
        json!({
            "type": "subagent",
            "agent_kind": "claude_code",
            "description": "Local Claude Code workspace",
            "cwd": "/workspace/research"
        })
        .to_string(),
    )
    .unwrap();

    let partner_dir = kb_root.join("partner_skip_me");
    fs::create_dir_all(&partner_dir).unwrap();
    fs::write(
        partner_dir.join("metadata.json"),
        json!({
            "type": "subagent",
            "agent_kind": "partner",
            "description": "Partner Bot"
        })
        .to_string(),
    )
    .unwrap();

    // Dead upstream proves all 4 /api/subagents/* routes run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. GET /api/subagents/detect returns all 12 registered backends
    let detected: Value = client
        .get(format!("http://{server}/api/subagents/detect"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let backends = detected["backends"].as_array().unwrap();
    assert_eq!(backends.len(), 12);
    assert!(backends.iter().any(|b| b["kind"] == "claude_code"));
    assert!(backends.iter().any(|b| b["kind"] == "grok"));

    // 2. GET /api/subagents/settings returns defaults (consult_budget=5)
    let init_cfg: Value = client
        .get(format!("http://{server}/api/subagents/settings"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(init_cfg["consult_budget"], 5);

    // 3. PUT /api/subagents/settings partial merge preserves earlier backend fields
    let upd1: Value = client
        .put(format!("http://{server}/api/subagents/settings"))
        .json(&json!({
            "consult_budget": 9,
            "backends": {
                "grok": {"model": "grok-4", "idle_timeout_seconds": 180}
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(upd1["consult_budget"], 9);
    assert_eq!(upd1["backends"]["grok"]["model"], "grok-4");
    assert_eq!(upd1["backends"]["grok"]["idle_timeout_seconds"], 180);

    let upd2: Value = client
        .put(format!("http://{server}/api/subagents/settings"))
        .json(&json!({
            "backends": {
                "grok": {"idle_timeout_seconds": 240}
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(upd2["consult_budget"], 9);
    assert_eq!(upd2["backends"]["grok"]["model"], "grok-4");
    assert_eq!(upd2["backends"]["grok"]["idle_timeout_seconds"], 240);

    // 4. GET /api/subagents/connections lists `my_claude_workspace` and excludes `partner`
    let conns: Value = client
        .get(format!("http://{server}/api/subagents/connections"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let arr = conns["connections"].as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["name"], "my_claude_workspace");
    assert_eq!(arr[0]["agent_kind"], "claude_code");
    assert_eq!(arr[0]["cwd"], "/workspace/research");
    assert_eq!(arr[0]["description"], "Local Claude Code workspace");
}

#[tokio::test]
async fn handles_phase35_native_kb_crud_upload_lightrag_pageindex_and_rerank() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Dead upstream proves all 16 /api/knowledge-bases/* routes run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Multipart POST /api/knowledge-bases creating KB with initial markdown doc
    let form = reqwest::multipart::Form::new()
        .text("name", "electrodynamics")
        .text("rag_provider", "lightrag")
        .part(
            "files",
            reqwest::multipart::Part::bytes(
                b"# Vector Calculus\n\n## Stokes Theorem\n\nStokes Theorem connects curl on a surface to line integrals around its boundary.\n".to_vec(),
            )
            .file_name("stokes.md"),
        );
    let created: Value = client
        .post(format!("http://{server}/api/knowledge-bases"))
        .multipart(form)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["name"], "electrodynamics");
    assert_eq!(created["files"], json!(["stokes.md"]));

    // 2. GET /api/knowledge-bases + detail + folder creation + multipart upload
    let listed: Vec<Value> = client
        .get(format!("http://{server}/api/knowledge-bases"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["name"], "electrodynamics");
    assert_eq!(listed[0]["statistics"]["raw_documents"], 1);

    let folder_res: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/electrodynamics/folders"
        ))
        .json(&json!({"path": "lectures"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(folder_res["path"], "lectures");

    let up_form = reqwest::multipart::Form::new()
        .text("dest_subdir", "lectures")
        .part(
            "files",
            reqwest::multipart::Part::bytes(
                b"# Electromagnetism\n\n## Maxwell Equations\n\n### Faraday Law\n\nMaxwell Equations apply Stokes Theorem and Gauss Divergence Theorem to electric and magnetic fields.\n".to_vec(),
            )
            .file_name("maxwell.md"),
        );
    let uploaded: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/electrodynamics/upload"
        ))
        .multipart(up_form)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(uploaded["files"], json!(["lectures/maxwell.md"]));

    let files_list: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/electrodynamics/files"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let f_arr = files_list["files"].as_array().unwrap();
    assert!(
        f_arr
            .iter()
            .any(|f| f["name"] == "lectures" && f["type"] == "folder")
    );
    assert!(
        f_arr
            .iter()
            .any(|f| f["name"] == "lectures/maxwell.md" && f["type"] == "file")
    );

    // 3. Multi-engine search: M-01 + M-04 rerank, M-02 LightRAG, M-04 PageIndex, M-03 GraphRAG
    let hybrid_rr: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/electrodynamics/search"
        ))
        .json(&json!({
            "query": "Stokes Theorem Maxwell Equations",
            "provider": "rust_hybrid",
            "rerank": true,
            "top_k": 3
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hybrid_rr["rerank_engine"], "rust_lexical_rerank");
    assert!(!hybrid_rr["hits"].as_array().unwrap().is_empty());

    let lightrag_res: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/electrodynamics/search"
        ))
        .json(&json!({
            "query": "How do Maxwell Equations use Stokes Theorem?",
            "provider": "lightrag",
            "mode": "hybrid",
            "top_k": 3
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lightrag_res["provider"], "lightrag");
    assert_eq!(lightrag_res["engine"], "built_in_rust");
    assert!(
        !lightrag_res["matched_entities"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(!lightrag_res["hits"].as_array().unwrap().is_empty());

    let pageindex_res: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/electrodynamics/search"
        ))
        .json(&json!({
            "query": "Faraday Law Maxwell",
            "provider": "pageindex",
            "top_k": 3
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pageindex_res["provider"], "pageindex");
    assert!(
        pageindex_res["hits"][0]["snippet"]
            .as_str()
            .unwrap()
            .contains("Electromagnetism > Maxwell Equations > Faraday Law")
    );

    let graphrag_res: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/electrodynamics/search"
        ))
        .json(&json!({
            "query": "Stokes Theorem",
            "provider": "graphrag",
            "mode": "local",
            "top_k": 3
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(graphrag_res["provider"], "graphrag");
    assert!(
        graphrag_res["engine"]
            .as_str()
            .unwrap()
            .contains("bm25-graph")
    );

    // 4. Delete single file (prunes Rust index) + delete whole KB
    let del_file: Value = client
        .delete(format!(
            "http://{server}/api/knowledge-bases/electrodynamics/files/lectures/maxwell.md"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_file["status"], "ok");
    assert_eq!(del_file["was_indexed"], true);

    let del_kb: Value = client
        .delete(format!(
            "http://{server}/api/knowledge-bases/electrodynamics"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(del_kb["message"].as_str().unwrap().contains("deleted"));

    let after_del = client
        .get(format!(
            "http://{server}/api/knowledge-bases/electrodynamics"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(after_del.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn handles_phase35_native_partners_crud_souls_secret_masking_and_channel_schema() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Dead upstream proves all 13 /api/partners/* routes run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Channel schema returns all 18 native channels (11 M-11/OneBot + 6 domestic incl. agent_wechat + 1 M-10 Matrix)
    let schemas: Value = client
        .get(format!("http://{server}/api/partners/channels/schema"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ch_map = schemas["channels"].as_object().unwrap();
    assert_eq!(ch_map.len(), 18);
    for ch in [
        "telegram",
        "discord",
        "slack",
        "feishu",
        "dingtalk",
        "wecom",
        "qq",
        "weixin",
        "agent_wechat",
        "matrix",
        "napcat",
    ] {
        assert!(ch_map.contains_key(ch), "missing channel schema {ch}");
    }

    // 2. Soul library CRUD
    let souls: Vec<Value> = client
        .get(format!("http://{server}/api/partners/souls"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(souls.len() >= 3);

    let new_soul: Value = client
        .post(format!("http://{server}/api/partners/souls"))
        .json(&json!({"name": "Rust Coach", "content": "# Rust Coach\nTeach ownership clearly."}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(new_soul["id"], "rust-coach");

    let upd_soul: Value = client
        .put(format!("http://{server}/api/partners/souls/rust-coach"))
        .json(&json!({"content": "# Rust Coach v2\nLifetimes and Pin."}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(upd_soul["content"].as_str().unwrap().contains("Lifetimes"));

    // 3. Create partner with Telegram token -> default response masks secret; include_secrets=true reveals it
    let created: Value = client
        .post(format!("http://{server}/api/partners"))
        .json(&json!({
            "name": "Study Buddy",
            "description": "Telegram & Slack companion",
            "soul": {"source": "library", "id": "rust-coach"},
            "channels": {
                "telegram": {"enabled": true, "token": "99999:SECRET-TG-TOKEN"}
            },
            "start": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["partner_id"], "study-buddy");
    assert_eq!(created["channels"]["telegram"]["token"], "***");

    let revealed: Value = client
        .get(format!(
            "http://{server}/api/partners/study-buddy?include_secrets=true"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        revealed["channels"]["telegram"]["token"],
        "99999:SECRET-TG-TOKEN"
    );

    // 4. PATCH preserving "***" secret placeholder keeps real token on disk
    let patched: Value = client
        .patch(format!("http://{server}/api/partners/study-buddy"))
        .json(&json!({
            "description": "Updated buddy",
            "channels": {
                "telegram": {"enabled": false, "token": "***"}
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patched["description"], "Updated buddy");
    assert_eq!(patched["channels"]["telegram"]["token"], "***");

    let revealed2: Value = client
        .get(format!(
            "http://{server}/api/partners/study-buddy?include_secrets=true"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        revealed2["channels"]["telegram"]["token"],
        "99999:SECRET-TG-TOKEN"
    );
    assert_eq!(revealed2["channels"]["telegram"]["enabled"], false);

    // 5. Partner SOUL.md GET/PUT & DELETE partner
    let soul_md: Value = client
        .get(format!("http://{server}/api/partners/study-buddy/soul"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(soul_md["content"].as_str().unwrap().contains("Lifetimes"));

    let put_soul: Value = client
        .put(format!("http://{server}/api/partners/study-buddy/soul"))
        .json(&json!({"content": "# Custom Soul\nStay concise."}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(put_soul["saved"], true);

    let destroyed: Value = client
        .delete(format!("http://{server}/api/partners/study-buddy"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(destroyed["destroyed"], true);
}

#[tokio::test]
async fn handles_phase35_native_cowriter_documents_revision_cas_and_docx_roundtrip() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Dead upstream proves all 7 Co-Writer /api/documents/* routes run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Create parent & child documents
    let parent: Value = client
        .post(format!("http://{server}/api/documents"))
        .json(&json!({
            "title": "Linear Algebra Notes",
            "content": "# Linear Algebra Notes\n\nEvery real symmetric matrix is orthogonally diagonalizable."
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let parent_id = parent["id"].as_str().unwrap().to_string();
    assert_eq!(parent["revision"], 0);

    let child: Value = client
        .post(format!("http://{server}/api/documents"))
        .json(&json!({
            "title": "Eigenvalues",
            "content": "Spectral theorem details.",
            "parent_id": parent_id
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let child_id = child["id"].as_str().unwrap().to_string();

    // 2. Optimistic revision CAS: valid update increments revision; stale revision returns 409; self-parent returns 400
    let upd: Value = client
        .put(format!("http://{server}/api/documents/{parent_id}"))
        .json(&json!({
            "expected_revision": 0,
            "content": "# Linear Algebra Notes\n\nUpdated with SVD decomposition."
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(upd["revision"], 1);

    let stale = client
        .put(format!("http://{server}/api/documents/{parent_id}"))
        .json(&json!({"expected_revision": 0, "title": "Stale"}))
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::CONFLICT);

    let self_loop = client
        .put(format!("http://{server}/api/documents/{parent_id}"))
        .json(&json!({"parent_id": parent_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(self_loop.status(), StatusCode::BAD_REQUEST);

    // 3. Pure-Rust DOCX export -> pure-Rust DOCX multipart import roundtrip!
    let export_resp = client
        .post(format!("http://{server}/api/documents/export/docx"))
        .json(&json!({
            "title": "线性代数笔记",
            "content": "# Spectral Theorem\n\nEigenvalues of Hermitian matrices are always real."
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(export_resp.status(), StatusCode::OK);
    let cd = export_resp
        .headers()
        .get(header::CONTENT_DISPOSITION)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(cd.contains("filename*=UTF-8''"));
    let docx_bytes = export_resp.bytes().await.unwrap().to_vec();
    assert!(docx_bytes.starts_with(b"PK\x03\x04"));

    let import_form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(docx_bytes).file_name("spectral.docx"),
    );
    let imported: Value = client
        .post(format!("http://{server}/api/documents/import/docx"))
        .multipart(import_form)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(imported["title"], "spectral");
    assert!(
        imported["content"]
            .as_str()
            .unwrap()
            .contains("Eigenvalues of Hermitian matrices")
    );

    // 4. Delete parent promotes child's parent_id to null
    let del_parent: Value = client
        .delete(format!("http://{server}/api/documents/{parent_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_parent["deleted"], true);

    let promoted_child: Value = client
        .get(format!("http://{server}/api/documents/{child_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(promoted_child["parent_id"].is_null());
}

#[tokio::test]
async fn handles_phase35_native_subagent_connections_create_and_delete() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Dead upstream proves POST/DELETE /api/subagents/connections run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    let bad = client
        .post(format!("http://{server}/api/subagents/connections"))
        .json(&json!({"name": "bad_one", "agent_kind": "partner"}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

    let created: Value = client
        .post(format!("http://{server}/api/subagents/connections"))
        .json(&json!({"name": "codex_lab", "agent_kind": "codex", "cwd": "/tmp/lab"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["status"], "connected");
    assert_eq!(created["name"], "codex_lab");
    assert_eq!(created["agent_kind"], "codex");

    let list: Value = client
        .get(format!("http://{server}/api/subagents/connections"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["connections"].as_array().unwrap().len(), 1);

    let del: Value = client
        .delete(format!(
            "http://{server}/api/subagents/connections/codex_lab"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del["status"], "disconnected");
}

#[tokio::test]
async fn handles_phase36_native_visualize_svg_over_ws() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    let mock_llm_app = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            let viz_json = json!({
                "render_type": "svg",
                "title": "Unit Circle",
                "description": "Cosine and sine projections on the unit circle.",
                "alt_text": "SVG diagram of the unit circle.",
                "payload": "<svg viewBox=\"0 0 100 100\" xmlns=\"http://www.w3.org/2000/svg\"><circle cx=\"50\" cy=\"50\" r=\"40\"/></svg>"
            })
            .to_string();
            let chunk = json!({
                "choices": [{
                    "delta": { "content": viz_json },
                    "finish_reason": "stop"
                }],
                "usage": { "prompt_tokens": 25, "completion_tokens": 45, "total_tokens": 70 }
            })
            .to_string();
            let events = vec![
                Ok::<Event, Infallible>(Event::default().data(chunk)),
                Ok(Event::default().data("[DONE]")),
            ];
            Sse::new(futures_util::stream::iter(events))
        }),
    );
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, mock_llm_app).await;
    });

    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p_viz",
                    "active_model_id": "m_viz",
                    "profiles": [{
                        "id": "p_viz",
                        "binding": "openai",
                        "api_format": "openai",
                        "base_url": format!("http://{llm_addr}/v1"),
                        "api_key": "sk-mock",
                        "models": [{"id": "m_viz", "model": "mock-gpt"}]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Dead upstream proves non-Manim `visualize` executes 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;

    let (mut ws, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "Draw an SVG of the unit circle",
            "capability": "visualize",
            "config": {"render_mode": "svg"}
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut saw_stages = Vec::new();
    let mut result_meta: Option<Value> = None;
    loop {
        let ev = recv_ws_json(&mut ws).await;
        if ev["type"] == "stage_start" {
            saw_stages.push(ev["stage"].as_str().unwrap_or("").to_string());
        }
        if ev["type"] == "result" {
            result_meta = Some(ev["metadata"].clone());
        }
        if ev["type"] == "done" {
            break;
        }
    }
    assert!(saw_stages.contains(&"analyzing".to_string()));
    assert!(saw_stages.contains(&"generating".to_string()));
    assert!(saw_stages.contains(&"reviewing".to_string()));
    let meta = result_meta.expect("expected visualization result event");
    assert_eq!(meta["schema_version"], "deeptutor.visualization/v1");
    assert_eq!(meta["render_type"], "svg");
    assert_eq!(meta["presentation"]["title"], "Unit Circle");
    assert!(
        meta["payload"]["data"]
            .as_str()
            .unwrap()
            .contains("<circle cx=\"50\"")
    );
    let _ = ws.close(None).await;
}

#[tokio::test]
async fn handles_phase36_native_mastery_reading_and_visualizers_catalog() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Seed Python-compatible `mastery.sqlite3` under `<home>/data/user/workspace/learning/mastery/`
    let mastery_dir = paths.mastery_dir_for_user("local-admin", true);
    fs::create_dir_all(&mastery_dir).unwrap();
    {
        let conn = rusqlite::Connection::open(mastery_dir.join("mastery.sqlite3")).unwrap();
        conn.execute_batch(
            "CREATE TABLE mastery_paths (path_id TEXT PRIMARY KEY, state_json TEXT NOT NULL, revision INTEGER NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL, owner_session_id TEXT NOT NULL DEFAULT '');
             CREATE TABLE mastery_topic_meta (path_id TEXT PRIMARY KEY, goal TEXT NOT NULL DEFAULT '', description TEXT NOT NULL DEFAULT '', emoji TEXT NOT NULL DEFAULT '🧭', map_seed INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'active', created_at REAL NOT NULL, updated_at REAL NOT NULL);
             CREATE TABLE reading_progress (material_id TEXT PRIMARY KEY, latest_locator INTEGER NOT NULL, latest_percentage REAL NOT NULL, furthest_locator INTEGER NOT NULL, furthest_percentage REAL NOT NULL, updated_at REAL NOT NULL);
             CREATE TABLE reading_activities (activity_id TEXT PRIMARY KEY, material_id TEXT NOT NULL, extension_id TEXT NOT NULL, action TEXT NOT NULL, locator INTEGER NOT NULL, result_type TEXT NOT NULL, created_at REAL NOT NULL);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mastery_paths VALUES ('mp_calc', '{\"book_id\":\"mp_calc\",\"book_title\":\"Real Analysis\",\"modules\":[]}', 3, 100.0, 200.0, '')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO mastery_topic_meta VALUES ('mp_calc', 'Master metric spaces', 'Topology & limits', '📐', 1, 'active', 100.0, 200.0)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO reading_progress VALUES ('mat_1', 12, 0.4, 15, 0.5, 250.0)",
            [],
        )
        .unwrap();
    }

    // Dead upstream proves all 14 Mastery, Reading & Visualizer routes run 100% natively in Rust!
    let dead_upstream: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let server = start_front_door(dead_upstream, paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Visualizers catalog
    let viz: Value = client
        .get(format!("http://{server}/api/visualizers/list"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(viz["schema_version"], "deeptutor.visualizer-catalog/v1");
    assert_eq!(viz["visualizers"].as_array().unwrap().len(), 4);

    // 2. Mastery Path reads from exact Python SQLite schema
    let idx: Value = client
        .get(format!("http://{server}/api/mastery-paths/topics/index"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(idx["topics"][0]["path_id"], "mp_calc");
    assert_eq!(idx["topics"][0]["name"], "Real Analysis");
    assert_eq!(idx["topics"][0]["emoji"], "📐");

    let prog: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/progress/mp_calc"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prog["book_title"], "Real Analysis");

    let recs: Value = client
        .get(format!("http://{server}/api/mastery-paths/reading/records"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(recs["progress"][0]["material_id"], "mat_1");

    // 3. Reading Workspaces CRUD + sidebar index + supported formats
    let fmts: Value = client
        .get(format!("http://{server}/api/reading/supported-formats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        fmts["formats"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "epub")
    );

    let create_resp = client
        .post(format!("http://{server}/api/reading/workspaces"))
        .json(&json!({"title": "Quantum Papers", "description": "arXiv reading group", "color": "teal"}))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let created: Value = create_resp.json().await.unwrap();
    let ws_id = created["workspace"]["workspace_id"]
        .as_str()
        .unwrap()
        .to_string();

    let ws_idx: Value = client
        .get(format!("http://{server}/api/reading/workspaces/index"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws_idx["collections"][0]["title"], "Quantum Papers");

    let patched: Value = client
        .patch(format!("http://{server}/api/reading/workspaces/{ws_id}"))
        .json(&json!({"title": "Quantum & QFT", "color": "violet"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patched["workspace"]["title"], "Quantum & QFT");
    assert_eq!(patched["workspace"]["color"], "violet");

    let deleted: Value = client
        .delete(format!("http://{server}/api/reading/workspaces/{ws_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(deleted["deleted"], true);
}

#[tokio::test]
async fn handles_phase36_standalone_rust_mode_without_python_process() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let app = build_app_with_paths(Original::standalone_rust(), paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Front-door status reports standalone_rust mode
    let st: Value = client
        .get(format!("http://{server}/_front_door/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st["mode"], "standalone_rust");

    // 2. Native routes return 200 OK with zero Python process
    let ready = client
        .get(format!("http://{server}/health/ready"))
        .send()
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);

    // 3. Unported routes return clean JSON 501 Not Implemented with CORS headers intact
    let unported = client
        .get(format!("http://{server}/api/some-unported-python-route"))
        .header(header::ORIGIN, "http://localhost:3782")
        .send()
        .await
        .unwrap();
    assert_eq!(unported.status(), StatusCode::NOT_IMPLEMENTED);
    assert_eq!(
        unported
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "http://localhost:3782"
    );
    let body: Value = unported.json().await.unwrap();
    assert_eq!(body["standalone_rust"], true);
}

#[tokio::test]
async fn handles_phase4a_standalone_workbench_capabilities_tools_personas_skills_mcp() {
    let dir = tempdir().unwrap();
    // Use standalone_rust() with a non-checkout package_root to prove embedded 25 manifests + zero Python!
    let paths = RuntimePaths::with_home_and_package_root(dir.path(), dir.path());
    let app = build_app_with_paths(Original::standalone_rust(), paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Embedded module catalog & registered capabilities (11 capabilities, zero Python tree!)
    let mods: Value = client
        .get(format!("http://{server}/api/modules"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mods["modules"].as_array().unwrap().len(), 25);

    let caps: Value = client
        .get(format!("http://{server}/api/capabilities/registered"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(caps["capabilities"].as_array().unwrap().len(), 11);

    // 2. Built-in tools & plugins introspection
    let tools: Value = client
        .get(format!("http://{server}/api/tools"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tools_arr = tools["tools"].as_array().unwrap();
    assert!(
        tools_arr
            .iter()
            .any(|t| t["name"] == "web_search" && t["toggleable"] == true)
    );
    assert!(
        tools_arr
            .iter()
            .any(|t| t["name"] == "rag" && t["enabled"] == true)
    );

    for path in [
        "/api/plugins/catalog",
        "/api/plugins/state",
        "/api/plugins/extensions",
    ] {
        let r = client
            .get(format!("http://{server}{path}"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK, "failed on {path}");
    }

    // 3. Personas CRUD + rename + 409 duplicate
    let p_create = client
        .post(format!("http://{server}/api/personas"))
        .json(&json!({
            "name": "socratic-coach",
            "description": "Guides via questions",
            "content": "Always ask one clear follow-up question."
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(p_create.status(), StatusCode::OK);

    let p_dup = client
        .post(format!("http://{server}/api/personas"))
        .json(&json!({
            "name": "socratic-coach",
            "description": "Dup",
            "content": "Dup"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(p_dup.status(), StatusCode::CONFLICT);

    let p_put = client
        .put(format!("http://{server}/api/personas/socratic-coach"))
        .json(&json!({
            "rename_to": "euler-mentor",
            "description": "Updated math mentor",
            "content": "Derive step by step."
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(p_put.status(), StatusCode::OK);

    let p_get: Value = client
        .get(format!("http://{server}/api/personas/euler-mentor"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p_get["name"], "euler-mentor");
    assert!(
        p_get["content"]
            .as_str()
            .unwrap()
            .contains("Derive step by step")
    );

    let p_del = client
        .delete(format!("http://{server}/api/personas/euler-mentor"))
        .send()
        .await
        .unwrap();
    assert_eq!(p_del.status(), StatusCode::OK);

    // 4. Skills Tags & Skills CRUD
    let tags0: Value = client
        .get(format!("http://{server}/api/skills/tags/list"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(tags0["tags"].as_array().unwrap().len() >= 2);

    let t_create = client
        .post(format!("http://{server}/api/skills/tags/create"))
        .json(&json!({ "name": "physics" }))
        .send()
        .await
        .unwrap();
    assert_eq!(t_create.status(), StatusCode::OK);

    let t_rename = client
        .put(format!("http://{server}/api/skills/tags/physics"))
        .json(&json!({ "rename_to": "quantum" }))
        .send()
        .await
        .unwrap();
    assert_eq!(t_rename.status(), StatusCode::OK);

    let s_create = client
        .post(format!("http://{server}/api/skills/create"))
        .json(&json!({
            "name": "proof-checker",
            "description": "Checks mathematical proofs",
            "tags": ["quantum"],
            "content": "Verify every quantifier and boundary condition."
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(s_create.status(), StatusCode::OK);

    let s_list: Value = client
        .get(format!("http://{server}/api/skills/list"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        s_list["skills"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["name"] == "proof-checker")
    );

    let s_del = client
        .delete(format!("http://{server}/api/skills/proof-checker"))
        .send()
        .await
        .unwrap();
    assert_eq!(s_del.status(), StatusCode::OK);

    // 5. MCP Settings CRUD
    let mcp_put = client
        .put(format!("http://{server}/api/settings/mcp/servers/github"))
        .json(&json!({
            "transport": "stdio",
            "command": "npx",
            "args": ["-y", "@modelcontextprotocol/server-github"],
            "enabled": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_put.status(), StatusCode::OK);

    let mcp_get: Value = client
        .get(format!("http://{server}/api/settings/mcp"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mcp_get["servers"]["github"]["command"], "npx");

    let mcp_del = client
        .delete(format!("http://{server}/api/settings/mcp/servers/github"))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_del.status(), StatusCode::OK);
}

#[tokio::test]
async fn handles_phase4a_standalone_dashboard_task_board_calendar_ics_and_workspaces() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home_and_package_root(dir.path(), dir.path());

    // Seed one session so Dashboard recent + layers footprints have real data
    let db_path = db_path_for_user(&paths, "local-admin", true);
    let store = SqliteSessionStore::open(&db_path).unwrap();
    store
        .create_session(Some("sess_dash_1"), Some("Linear Algebra Review"), None)
        .unwrap();

    let app = build_app_with_paths(Original::standalone_rust(), paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Dashboard endpoints
    let recent: Value = client
        .get(format!("http://{server}/api/dashboard/recent?limit=10"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(recent.as_array().unwrap().len(), 1);
    assert_eq!(recent[0]["id"], "sess_dash_1");

    let sugg: Value = client
        .get(format!("http://{server}/api/dashboard/suggestions"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sugg["stale"], false);

    let sugg_ref: Value = client
        .post(format!("http://{server}/api/dashboard/suggestions/refresh"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(sugg_ref["generated_at"].is_string());

    let lidx: Value = client
        .get(format!("http://{server}/api/dashboard/learning-index"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(lidx["sources"]["mastery"].is_array());
    assert!(lidx["sources"]["reading"].is_array());

    let src_lib: Value = client
        .get(format!(
            "http://{server}/api/dashboard/source-library/chats"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(src_lib["items"].as_array().unwrap().len(), 1);

    // 2. Task Board CRUD + colors + session links
    let tb0: Value = client
        .get(format!("http://{server}/api/task-board"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tb0["revision"], 0);

    let tb_create = client
        .post(format!("http://{server}/api/task-board/cards"))
        .json(&json!({
            "title": "Finish Eigenvalues Problem Set",
            "note": "Chapter 5",
            "due_date": "2026-12-20"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(tb_create.status(), StatusCode::CREATED);
    let tb1: Value = tb_create.json().await.unwrap();
    let card_id = tb1["cards"][0]["id"].as_str().unwrap().to_string();
    assert_eq!(tb1["revision"], 1);

    let tb2: Value = client
        .patch(format!("http://{server}/api/task-board/cards/{card_id}"))
        .json(&json!({ "status": "doing", "due_date": null }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tb2["cards"][0]["status"], "doing");
    assert!(tb2["cards"][0]["due_date"].is_null());

    let tb3: Value = client
        .put(format!("http://{server}/api/task-board/colors"))
        .json(&json!({ "todo": "#111111", "doing": "#222222", "done": "#333333" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tb3["colors"]["doing"], "#222222");

    let tb4: Value = client
        .put(format!(
            "http://{server}/api/task-board/sessions/sess_dash_1"
        ))
        .json(&json!({ "workspace_id": "", "task_ids": [card_id.clone()] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tb4["session_links"][0]["task_ids"][0], card_id);

    let tb5: Value = client
        .patch(format!(
            "http://{server}/api/task-board/sessions/sess_dash_1/status"
        ))
        .json(&json!({ "workspace_id": "", "enabled": false }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tb5["session_links"][0]["status_link_enabled"], false);

    // 3. Calendar CRUD + Events + Undo + Search + Layers + RFC 5545 ICS + Task Blocks
    let cals0: Value = client
        .get(format!("http://{server}/api/calendar/calendars"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cals0["calendars"][0]["id"], "default");
    assert_eq!(cals0["calendars"][0]["is_default"], true);

    let cal_new = client
        .post(format!("http://{server}/api/calendar/calendars"))
        .json(&json!({ "name": "Math Exams", "color": "#e11d48" }))
        .send()
        .await
        .unwrap();
    assert_eq!(cal_new.status(), StatusCode::CREATED);
    let cal_new_body: Value = cal_new.json().await.unwrap();
    let cal_id = cal_new_body["calendar"]["id"].as_str().unwrap().to_string();

    let ev_create = client
        .post(format!("http://{server}/api/calendar/events"))
        .json(&json!({
            "calendar_id": cal_id,
            "title": "Linear Algebra Midterm",
            "notes": "Bring calculator",
            "location": "Hall B",
            "start": "2026-12-18T09:00:00Z",
            "end": "2026-12-18T11:00:00Z",
            "task_id": card_id
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ev_create.status(), StatusCode::CREATED);
    let ev_body: Value = ev_create.json().await.unwrap();
    let ev_id = ev_body["event"]["id"].as_str().unwrap().to_string();

    let ev_list: Value = client
        .get(format!(
            "http://{server}/api/calendar/events?start=2026-12-01T00:00:00Z&end=2026-12-31T23:59:59Z&tz=UTC"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ev_list["occurrences"].as_array().unwrap().len(), 1);
    assert_eq!(ev_list["occurrences"][0]["title"], "Linear Algebra Midterm");

    // Task blocks count
    let blocks: Value = client
        .get(format!("http://{server}/api/calendar/task-blocks"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(blocks[&card_id], 1);

    // Search + Layers
    let search_res: Value = client
        .get(format!("http://{server}/api/calendar/search?q=Midterm"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(search_res["events"].as_array().unwrap().len(), 1);

    let layers: Value = client
        .get(format!(
            "http://{server}/api/calendar/layers?start=2026-12-01T00:00:00Z&end=2026-12-31T23:59:59Z&tz=UTC"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!layers["footprints"].as_array().unwrap().is_empty());

    // RFC 5545 export.ics
    let ics_resp = client
        .get(format!("http://{server}/api/calendar/export.ics"))
        .send()
        .await
        .unwrap();
    assert_eq!(ics_resp.status(), StatusCode::OK);
    assert!(
        ics_resp
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("text/calendar")
    );
    let ics_text = ics_resp.text().await.unwrap();
    assert!(ics_text.contains("BEGIN:VCALENDAR"));
    assert!(ics_text.contains("BEGIN:VEVENT"));
    assert!(ics_text.contains("SUMMARY:Linear Algebra Midterm"));

    // Delete + Undo restores event
    let del_ev: Value = client
        .delete(format!("http://{server}/api/calendar/events/{ev_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let undo_tok = del_ev["undo_token"].as_str().unwrap().to_string();

    let undo_resp = client
        .post(format!("http://{server}/api/calendar/undo/{undo_tok}"))
        .send()
        .await
        .unwrap();
    assert_eq!(undo_resp.status(), StatusCode::OK);

    let after_undo: Value = client
        .get(format!("http://{server}/api/calendar/search?q=Midterm"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_undo["events"].as_array().unwrap().len(), 1);

    // 4. Workspace Registrations
    let ws_reg: Value = client
        .get(format!(
            "http://{server}/api/settings/workspace/registrations"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws_reg["workspaces"][0]["workspace_id"], "");
    assert_eq!(ws_reg["workspaces"][0]["display_name"], "General");
    assert_eq!(ws_reg["workspaces"][0]["status"], "ready");
}

#[tokio::test]
async fn handles_phase5a_standalone_outputs_attachments_file_library_creations_and_ws_files() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home_and_package_root(dir.path(), dir.path());

    // Seed output artifact (incl. video_lesson HTML for CSP check), chat attachment, and a creation draft
    let out_file = paths
        .user_root()
        .join("outputs")
        .join("video_lesson")
        .join("demo.html");
    fs::create_dir_all(out_file.parent().unwrap()).unwrap();
    fs::write(&out_file, "<html><body>Lesson</body></html>").unwrap();

    let att_file = paths
        .user_root()
        .join("attachments")
        .join("s1")
        .join("a1")
        .join("notes.txt");
    fs::create_dir_all(att_file.parent().unwrap()).unwrap();
    fs::write(&att_file, "Attachment text payload").unwrap();

    let draft_file = paths
        .runtime_state_dir_for_user("local-admin", true)
        .join("creations")
        .join("draft_1.json");
    fs::create_dir_all(draft_file.parent().unwrap()).unwrap();
    fs::write(
        &draft_file,
        json!({
            "id": "draft_1",
            "kind": "persona",
            "session_id": "s1",
            "name": "calculus-coach",
            "description": "Step by step calculus helper",
            "content": "Guide derivations clearly.",
            "status": "pending"
        })
        .to_string(),
    )
    .unwrap();

    let app = build_app_with_paths(Original::standalone_rust(), paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Outputs delivery with video_lesson CSP sandbox + traversal rejection
    let out_resp = client
        .get(format!(
            "http://{server}/files/outputs/video_lesson/demo.html"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(out_resp.status(), StatusCode::OK);
    assert_eq!(
        out_resp
            .headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .unwrap(),
        "sandbox allow-scripts allow-popups"
    );
    assert!(out_resp.text().await.unwrap().contains("Lesson"));

    let trav = client
        .get(format!(
            "http://{server}/files/outputs/..%2Fsettings/system.json"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(trav.status(), StatusCode::NOT_FOUND);

    // 2. Chat attachments delivery
    let att_resp = client
        .get(format!("http://{server}/files/attachments/s1/a1/notes.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(att_resp.status(), StatusCode::OK);
    assert!(
        att_resp
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("inline")
    );
    assert_eq!(att_resp.text().await.unwrap(), "Attachment text payload");

    // 3. Persistent File Library upload + SHA-256 deduplication + search + download + delete + restore
    let form1 = reqwest::multipart::Form::new()
        .text("filename", "calculus_notes.md")
        .part(
            "file",
            reqwest::multipart::Part::bytes(b"# Integration by Parts".to_vec())
                .file_name("calculus_notes.md"),
        );
    let lib1: Value = client
        .post(format!("http://{server}/files/library/"))
        .multipart(form1)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let fid = lib1["id"].as_str().unwrap().to_string();

    // Duplicate bytes upload returns identical id (SHA-256 dedup!)
    let form2 = reqwest::multipart::Form::new()
        .text("filename", "duplicate_copy.md")
        .part(
            "file",
            reqwest::multipart::Part::bytes(b"# Integration by Parts".to_vec())
                .file_name("duplicate_copy.md"),
        );
    let lib2: Value = client
        .post(format!("http://{server}/files/library/"))
        .multipart(form2)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lib2["id"], fid);

    let search: Value = client
        .get(format!("http://{server}/files/library/search?q=CALCULUS"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(search.as_array().unwrap().len(), 1);

    let dl = client
        .get(format!("http://{server}/files/library/{fid}/download"))
        .send()
        .await
        .unwrap();
    assert_eq!(dl.status(), StatusCode::OK);
    assert_eq!(dl.text().await.unwrap(), "# Integration by Parts");

    let del_lib: Value = client
        .delete(format!("http://{server}/files/library/{fid}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_lib["deleted"], true);

    let restore_lib: Value = client
        .post(format!("http://{server}/files/library/{fid}/restore"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(restore_lib["restored"], true);

    // 4. Creations draft read + approve publishes real persona
    let dr: Value = client
        .get(format!("http://{server}/api/creations/drafts/draft_1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dr["approval"], "create");

    let appr: Value = client
        .post(format!(
            "http://{server}/api/creations/drafts/draft_1/approve"
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(appr["saved_name"], "calculus-coach");
    assert_eq!(appr["href"], "/personas");

    let persona_check: Value = client
        .get(format!("http://{server}/api/personas/calculus-coach"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(persona_check["name"], "calculus-coach");

    // 5. Admin Workspace File Manager (grant enforcement -> create folder -> upload -> preview -> rename -> delete -> trash -> restore)
    let no_grant = client
        .post(format!(
            "http://{server}/api/settings/workspace/files/folders"
        ))
        .json(&json!({ "path": "study" }))
        .send()
        .await
        .unwrap();
    assert_eq!(no_grant.status(), StatusCode::FORBIDDEN);

    let grant_ok: Value = client
        .post(format!(
            "http://{server}/api/settings/workspace/files/grant"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(grant_ok["granted"], true);

    let mk = client
        .post(format!(
            "http://{server}/api/settings/workspace/files/folders"
        ))
        .json(&json!({ "path": "study" }))
        .send()
        .await
        .unwrap();
    assert_eq!(mk.status(), StatusCode::OK);

    let up_form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(b"Hello Workspace".to_vec()).file_name("hello.txt"),
    );
    let up = client
        .post(format!(
            "http://{server}/api/settings/workspace/files/upload?path=study&overwrite=false"
        ))
        .multipart(up_form)
        .send()
        .await
        .unwrap();
    assert_eq!(up.status(), StatusCode::OK);

    let prev: Value = client
        .get(format!(
            "http://{server}/api/settings/workspace/files/preview?path=study/hello.txt"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prev["content"], "Hello Workspace");

    let ren = client
        .patch(format!(
            "http://{server}/api/settings/workspace/files/rename"
        ))
        .json(&json!({ "path": "study/hello.txt", "new_name": "renamed.txt" }))
        .send()
        .await
        .unwrap();
    assert_eq!(ren.status(), StatusCode::OK);

    let trashed: Value = client
        .delete(format!("http://{server}/api/settings/workspace/files"))
        .json(&json!({ "path": "study/renamed.txt" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let batch = trashed["trashed"]["batch"].as_str().unwrap().to_string();
    let slot = trashed["trashed"]["slot"].as_str().unwrap().to_string();

    let trash_list: Value = client
        .get(format!(
            "http://{server}/api/settings/workspace/files/trash"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(trash_list["items"].as_array().unwrap().len(), 1);

    let rest = client
        .post(format!(
            "http://{server}/api/settings/workspace/files/restore"
        ))
        .json(&json!({ "batch": batch, "slot": slot, "destination": "" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rest.status(), StatusCode::OK);
}

#[tokio::test]
async fn handles_phase5a_standalone_workspace_crud_capabilities_yaml_and_live_model_probes() {
    // Spawn a lightweight mock OpenAI provider for live test-provider / fetch-models / test-llm / test-embeddings
    let mock_provider = Router::new()
        .route(
            "/v1/models",
            get(|headers: HeaderMap| async move {
                let auth = headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if auth != "Bearer sk-real-probe-key" {
                    return (StatusCode::UNAUTHORIZED, "bad key").into_response();
                }
                Json(json!({
                    "data": [
                        { "id": "gpt-4o-mini" },
                        { "id": "text-embedding-3-small" }
                    ]
                }))
                .into_response()
            }),
        )
        .route(
            "/v1/chat/completions",
            post(|| async {
                Json(json!({
                    "choices": [{ "message": { "role": "assistant", "content": "OK" } }]
                }))
            }),
        )
        .route(
            "/v1/embeddings",
            post(|| async {
                Json(json!({
                    "data": [
                        { "index": 0, "embedding": [0.1, 0.2] },
                        { "index": 1, "embedding": [0.3, 0.4] }
                    ]
                }))
            }),
        );
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_provider).await;
    });

    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home_and_package_root(dir.path(), dir.path());
    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "connections": [{
                "id": "conn_mock",
                "binding": "openai",
                "base_url": format!("http://{mock_addr}/v1"),
                "api_key": "sk-real-probe-key"
            }],
            "services": {
                "llm": {
                    "active_profile_id": "p_llm",
                    "profiles": [{
                        "id": "p_llm",
                        "name": "Mock LLM",
                        "connection_id": "conn_mock",
                        "binding": "openai",
                        "base_url": format!("http://{mock_addr}/v1"),
                        "api_key": "sk-real-probe-key",
                        "models": [{ "id": "m1", "model": "gpt-4o-mini" }]
                    }]
                },
                "embedding": {
                    "active_profile_id": "p_emb",
                    "profiles": [{
                        "id": "p_emb",
                        "binding": "openai",
                        "base_url": format!("http://{mock_addr}/v1"),
                        "api_key": "sk-real-probe-key",
                        "models": [{ "id": "e1", "model": "text-embedding-3-small" }]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let app = build_app_with_paths(Original::standalone_rust(), paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Workspace settings + create/patch registration + resource-usage
    let ws_cur: Value = client
        .get(format!("http://{server}/api/settings/workspace"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws_cur["is_default"], true);

    let ws_new: Value = client
        .post(format!(
            "http://{server}/api/settings/workspace/registrations"
        ))
        .json(&json!({
            "name": "Physics Lab",
            "instructions": "Use SI units.",
            "resources": { "skills": ["proof-checker"], "mcp": null, "knowledge_bases": null }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_id = ws_new["workspace"]["workspace_id"]
        .as_str()
        .unwrap()
        .to_string();

    let ws_patch: Value = client
        .patch(format!(
            "http://{server}/api/settings/workspace/registrations/{ws_id}"
        ))
        .json(&json!({ "name": "Quantum Lab", "archived": false }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ws_patch["workspace"]["display_name"], "Quantum Lab");

    let usage: Value = client
        .get(format!(
            "http://{server}/api/settings/workspace/resource-usage?kind=skills&resource_id=proof-checker"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(usage["workspaces"][0]["workspace_id"], ws_id);

    // 2. Agent Config & Capabilities YAML settings roundtrip
    let agents: Value = client
        .get(format!("http://{server}/api/agent-config/agents"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(agents["solve"]["color"], "blue");

    let cap_put: Value = client
        .put(format!("http://{server}/api/capabilities/settings"))
        .json(&json!({ "solve": { "temperature": 0.15, "max_rounds": 18 } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cap_put["solve"]["temperature"], 0.15);
    assert_eq!(cap_put["solve"]["max_rounds"], 18);

    // 3. System Status, Update & Live LLM/Embedding Probes
    let sys_st: Value = client
        .get(format!("http://{server}/api/system/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sys_st["backend"]["status"], "online");
    assert_eq!(sys_st["llm"]["status"], "configured");
    assert_eq!(sys_st["llm"]["model"], "gpt-4o-mini");

    let test_llm: Value = client
        .post(format!("http://{server}/api/system/test/llm"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(test_llm["success"], true);

    let test_emb: Value = client
        .post(format!("http://{server}/api/system/test/embeddings"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(test_emb["success"], true);

    // 4. Settings test-provider & fetch-models with `***` masked secret restoration!
    let probe: Value = client
        .post(format!("http://{server}/api/settings/test-provider"))
        .json(&json!({
            "service": "llm",
            "binding": "openai",
            "connection_id": "conn_mock",
            "base_url": format!("http://{mock_addr}/v1"),
            "api_key": "***"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(probe["success"], true);

    let fetched: Value = client
        .post(format!("http://{server}/api/settings/fetch-models"))
        .json(&json!({
            "service": "llm",
            "binding": "openai",
            "profile_id": "p_llm",
            "base_url": format!("http://{mock_addr}/v1"),
            "api_key": "***"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched["models"].as_array().unwrap().len(), 2);

    // 5. Readiness, LLM options, chat starters, page customization, tour complete & usage
    let ready: Value = client
        .get(format!("http://{server}/api/settings/readiness"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ready["ready"], true);

    let starters: Value = client
        .put(format!("http://{server}/api/settings/chat-starters"))
        .json(&json!({ "starters": ["Explain Stokes' theorem"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(starters["starters"][0], "Explain Stokes' theorem");

    let tour: Value = client
        .post(format!("http://{server}/api/settings/tour/complete"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tour["completed"], true);

    let usage_st: Value = client
        .get(format!("http://{server}/api/settings/usage"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(usage_st["total_sessions"].is_number());
}

#[tokio::test]
async fn handles_phase5a_standalone_auth_profile_avatar_users_and_multi_user_grants_guardians() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home_and_package_root(dir.path(), dir.path());
    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("auth.json"),
        json!({ "enabled": true, "allow_registration": true }).to_string(),
    )
    .unwrap();

    let app = build_app_with_paths(Original::standalone_rust(), paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Bootstrap first admin via /api/auth/register, then login for JWT cookie
    let reg = client
        .post(format!("http://{server}/api/auth/register"))
        .json(&json!({ "username": "alice_admin", "password": "StrongPassword!1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg.status(), StatusCode::CREATED);

    let login = client
        .post(format!("http://{server}/api/auth/login"))
        .json(&json!({ "username": "alice_admin", "password": "StrongPassword!1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(login.status(), StatusCode::OK);
    let set_cookie = login
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let admin_token = set_cookie
        .split(';')
        .next()
        .unwrap()
        .strip_prefix("dt_token=")
        .unwrap()
        .to_string();

    // 2. Profile GET + PNG Avatar upload/GET/DELETE + password change
    let prof: Value = client
        .get(format!("http://{server}/api/auth/profile"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prof["username"], "alice_admin");
    let admin_uid = prof["id"].as_str().unwrap().to_string();

    let png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR".to_vec();
    let av_form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(png_bytes.clone()).file_name("avatar.png"),
    );
    let av_up: Value = client
        .put(format!("http://{server}/api/auth/profile/avatar"))
        .bearer_auth(&admin_token)
        .multipart(av_form)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(av_up["avatar"], "img:1");

    let av_get = client
        .get(format!("http://{server}/api/auth/avatar/{admin_uid}"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(av_get.status(), StatusCode::OK);
    assert_eq!(
        av_get.headers().get(header::CONTENT_TYPE).unwrap(),
        "image/png"
    );
    assert_eq!(av_get.bytes().await.unwrap().as_ref(), png_bytes.as_slice());

    let pw_chg = client
        .put(format!("http://{server}/api/auth/profile/password"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "current_password": "StrongPassword!1",
            "new_password": "StrongPassword!2"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(pw_chg.status(), StatusCode::OK);

    // 3. Admin creates 2 ordinary users (guardian + learner), tests role change, self-delete guard & grants/guardians
    let u_bob = client
        .post(format!("http://{server}/api/auth/users"))
        .bearer_auth(&admin_token)
        .json(&json!({ "username": "bob_parent", "password": "pw1234", "role": "user", "preset": "standard" }))
        .send()
        .await
        .unwrap();
    assert_eq!(u_bob.status(), StatusCode::CREATED);
    let bob_id = u_bob.json::<Value>().await.unwrap()["user_id"]
        .as_str()
        .unwrap()
        .to_string();

    let u_kid = client
        .post(format!("http://{server}/api/auth/users"))
        .bearer_auth(&admin_token)
        .json(&json!({ "username": "kid_learner", "password": "pw1234", "role": "student", "preset": "learner" }))
        .send()
        .await
        .unwrap();
    assert_eq!(u_kid.status(), StatusCode::CREATED);
    let kid_id = u_kid.json::<Value>().await.unwrap()["user_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Admin cannot delete themselves (400)
    let self_del = client
        .delete(format!("http://{server}/api/auth/users/alice_admin"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(self_del.status(), StatusCode::BAD_REQUEST);

    // Learner profile set & get by admin
    let lp_put: Value = client
        .put(format!(
            "http://{server}/api/auth/users/kid_learner/learner-profile"
        ))
        .bearer_auth(&admin_token)
        .json(&json!({ "grade": "Grade 10", "goals": ["AP Calculus"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lp_put["learner_profile"]["grade"], "Grade 10");

    // Multi-user grants & guardianships
    let grant_put: Value = client
        .put(format!(
            "http://{server}/api/multi-user/users/{kid_id}/grants"
        ))
        .bearer_auth(&admin_token)
        .json(&json!({
            "grant": {
                "knowledge_bases": ["math-101"],
                "learning_policy": { "surfaces": ["chat"] }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(grant_put["grant"]["knowledge_bases"][0], "math-101");

    let g_create = client
        .post(format!("http://{server}/api/multi-user/guardians"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "guardian_user_id": bob_id,
            "learner_user_id": kid_id,
            "permissions": ["view_report"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(g_create.status(), StatusCode::CREATED);
    let rel_id = g_create.json::<Value>().await.unwrap()["relationship"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let g_list: Value = client
        .get(format!("http://{server}/api/multi-user/guardians"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(g_list["relationships"].as_array().unwrap().len(), 1);

    let g_del = client
        .delete(format!("http://{server}/api/multi-user/guardians/{rel_id}"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(g_del.status(), StatusCode::OK);

    // Role change + admin batch delete
    let role_put: Value = client
        .put(format!("http://{server}/api/auth/users/bob_parent/role"))
        .bearer_auth(&admin_token)
        .json(&json!({ "role": "teacher" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(role_put["role"], "teacher");

    let batch_del: Value = client
        .post(format!("http://{server}/api/auth/users/batch-delete"))
        .bearer_auth(&admin_token)
        .json(&json!({ "usernames": ["bob_parent", "kid_learner"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(batch_del["deleted_count"], 2);
}

async fn start_standalone_server(paths: RuntimePaths) -> SocketAddr {
    let app = build_app_with_paths(Original::standalone_rust(), paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    addr
}

#[tokio::test]
async fn handles_phase5b_standalone_mastery_topics_strategies_map_board_override_and_redo() {
    let dir = tempdir().unwrap();
    let server = start_standalone_server(RuntimePaths::with_home(dir.path())).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Draft a topic outline
    let draft: Value = client
        .post(format!("http://{server}/api/mastery-paths/topics/draft"))
        .json(&json!({
            "name": "Eigenvalues and SVD",
            "goal": "Master Eigenvalues and Singular Value Decomposition"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(draft["draft"]["name"], "Eigenvalues and SVD");
    assert!(!draft["draft"]["modules"].as_array().unwrap().is_empty());

    // 2. Create a topic with initial modules & sources
    let created: Value = client
        .post(format!("http://{server}/api/mastery-paths/topics"))
        .json(&json!({
            "name": "Linear Algebra Mastery",
            "goal": "Understand eigenvalues and SVD deeply",
            "description": "Core matrix decompositions",
            "emoji": "📐",
            "modules": [{
                "id": "m1",
                "name": "Spectral Theory",
                "knowledge_points": [
                    { "id": "kp_eig", "name": "Eigenvalues & Eigenvectors", "status": "new", "mastery": 0.0 },
                    { "id": "kp_svd", "name": "Singular Value Decomposition", "status": "new", "mastery": 0.0 }
                ]
            }],
            "sources": [{ "kind": "kb", "source_id": "src_1", "external_id": "linalg_kb", "label": "Linear Algebra Notes" }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let path_id = created["topic"]["path_id"].as_str().unwrap().to_string();
    assert_eq!(created["topic"]["revision"], 1);

    // 3. Get topic & update sources
    let fetched: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/topics/{path_id}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched["topic"]["name"], "Linear Algebra Mastery");
    assert_eq!(fetched["topic"]["sources"].as_array().unwrap().len(), 1);

    let updated_sources: Value = client
        .put(format!("http://{server}/api/mastery-paths/topics/{path_id}/sources"))
        .json(&json!({
            "sources": [
                { "kind": "kb", "source_id": "src_1", "external_id": "linalg_kb", "label": "Linear Algebra Notes" },
                { "kind": "url", "source_id": "src_2", "external_id": "https://example.edu/svd", "label": "SVD Lecture" }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(updated_sources["sources"].as_array().unwrap().len(), 2);

    // 4. Review settings GET + PUT
    let rs_get: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/topics/{path_id}/review-settings"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rs_get["review_settings"]["enabled"], true);

    let rs_put: Value = client
        .put(format!(
            "http://{server}/api/mastery-paths/topics/{path_id}/review-settings"
        ))
        .json(&json!({ "enabled": true, "daily_limit": 15, "strategy_id": "balanced" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rs_put["review_settings"]["daily_limit"], 15);

    // 5. Review strategies CRUD + 403 built-in guard + duplicate + bind
    let strat_list: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/review-strategies"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(strat_list["strategies"].as_array().unwrap().len() >= 4);

    let builtin_del = client
        .delete(format!(
            "http://{server}/api/mastery-paths/review-strategies/balanced"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(builtin_del.status(), StatusCode::FORBIDDEN);

    let custom_strat: Value = client
        .post(format!(
            "http://{server}/api/mastery-paths/review-strategies"
        ))
        .json(&json!({
            "name": "Exam Sprint",
            "description": "Tight review intervals before finals",
            "desired_retention": 0.92,
            "intervals": [1.0, 2.0, 4.0, 7.0]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let strat_id = custom_strat["template_id"].as_str().unwrap().to_string();

    let strat_dup: Value = client
        .post(format!(
            "http://{server}/api/mastery-paths/review-strategies/{strat_id}/duplicate"
        ))
        .json(&json!({ "name": "Exam Sprint Copy" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let dup_id = strat_dup["template_id"].as_str().unwrap().to_string();
    assert_ne!(dup_id, strat_id);

    let bind_resp: Value = client
        .put(format!(
            "http://{server}/api/mastery-paths/topics/{path_id}/review-strategy"
        ))
        .json(&json!({ "template_id": strat_id }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bind_resp["review_strategy"]["template_id"], strat_id);

    let del_dup = client
        .delete(format!(
            "http://{server}/api/mastery-paths/review-strategies/{dup_id}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(del_dup.status(), StatusCode::OK);

    // 6. Map, Board, Objective detail & Override
    let board_before: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/progress/{path_id}/board"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(board_before["modules"][0]["total"], 2);
    assert_eq!(board_before["modules"][0]["mastered"], 0);

    let override_resp: Value = client
        .post(format!(
            "http://{server}/api/mastery-paths/topics/{path_id}/objectives/kp_eig/override"
        ))
        .json(&json!({ "status": "mastered", "mastery": 1.0 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(override_resp["knowledge_point_id"], "kp_eig");
    assert_eq!(override_resp["map"]["mastered"], 1);

    let board_after: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/progress/{path_id}/board"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(board_after["modules"][0]["mastered"], 1);

    let obj_detail: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/progress/{path_id}/objectives/kp_eig"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(obj_detail["objective"]["status"], "mastered");

    // 7. Sessions mode, ask-hint, events, patch, skip-question, redo, delete
    let mode_resp: Value = client
        .put(format!(
            "http://{server}/api/mastery-paths/topics/{path_id}/sessions/sess_m1/mode"
        ))
        .json(&json!({ "mode": "quiz" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mode_resp["mode"], "quiz");

    let sessions_list: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/topics/{path_id}/sessions"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sessions_list["sessions"].as_array().unwrap().len(), 1);

    let hint: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/topics/{path_id}/ask-hint"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        hint["hint"]
            .as_str()
            .unwrap()
            .contains("Singular Value Decomposition")
    );

    let events: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/progress/{path_id}/events"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(events["events"].as_array().unwrap().len() >= 3);

    let patched: Value = client
        .patch(format!(
            "http://{server}/api/mastery-paths/progress/{path_id}"
        ))
        .json(&json!({ "goal": "Updated SVD goal" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patched["progress"]["goal"], "Updated SVD goal");

    let skipped: Value = client
        .post(format!(
            "http://{server}/api/mastery-paths/progress/{path_id}/skip-question"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(skipped["skipped"], true);

    let redone: Value = client
        .post(format!(
            "http://{server}/api/mastery-paths/progress/{path_id}/redo"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(redone["book_id"], path_id);

    let board_redone: Value = client
        .get(format!(
            "http://{server}/api/mastery-paths/progress/{path_id}/board"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(board_redone["modules"][0]["mastered"], 0);

    let del_path: Value = client
        .delete(format!(
            "http://{server}/api/mastery-paths/progress/{path_id}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_path["deleted"], true);
}

#[tokio::test]
async fn handles_phase5b_standalone_practice_sm2_review_idempotency_conflict_and_csv_import() {
    let dir = tempdir().unwrap();
    let server = start_standalone_server(RuntimePaths::with_home(dir.path())).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Download CSV template
    let tpl_resp = client
        .get(format!(
            "http://{server}/api/question-notebook/practice/import/template"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(tpl_resp.status(), StatusCode::OK);
    let tpl_text = tpl_resp.text().await.unwrap();
    assert!(tpl_text.contains("question,question_type"));

    // 2. Preview CSV upload via multipart
    let csv_body = "question,question_type,A,B,C,D,correct_answer,explanation,tags,user_answer\n\
\"What is the derivative of sin(x)?\",single_choice,cos(x),-cos(x),sin(x),-sin(x),A,\"d/dx sin(x) = cos(x)\",Calculus,\"\"\n\
\"Compute det([[2,0],[0,3]])\",short_answer,,,,,6,\"Product of diagonal entries\",LinearAlgebra,\"\"\n";
    let form = reqwest::multipart::Form::new()
        .text("target", "practice")
        .part(
            "file",
            reqwest::multipart::Part::bytes(csv_body.as_bytes().to_vec())
                .file_name("quiz.csv")
                .mime_str("text/csv")
                .unwrap(),
        );
    let preview: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/practice/import/preview"
        ))
        .multipart(form)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = preview["token"].as_str().unwrap().to_string();
    assert_eq!(token.len(), 32);
    assert_eq!(preview["valid_count"], 2);

    // 3. Commit import (+ verify idempotent re-commit)
    let commit1: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/practice/import/commit"
        ))
        .json(&json!({ "token": token }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(commit1["imported"], 2);
    let entry_id = commit1["entry_ids"][0].as_i64().unwrap();

    let commit2: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/practice/import/commit"
        ))
        .json(&json!({ "token": token }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(commit2, commit1);

    // 4. Summary, Queue, Analytics (+ 422 guard for invalid days)
    let summary: Value = client
        .get(format!(
            "http://{server}/api/question-notebook/practice/summary?timezone=UTC"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(summary["total"], 2);
    assert_eq!(summary["due"], 2);

    let queue: Value = client
        .get(format!(
            "http://{server}/api/question-notebook/practice/queue?limit=10"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(queue.as_array().unwrap().len(), 2);

    let bad_days = client
        .get(format!(
            "http://{server}/api/question-notebook/practice/analytics?days=14"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_days.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let analytics: Value = client
        .get(format!(
            "http://{server}/api/question-notebook/practice/analytics?days=30"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(analytics["days"], 30);

    // 5. Question detail & exact answer check
    let detail: Value = client
        .get(format!(
            "http://{server}/api/question-notebook/practice/questions/{entry_id}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail["state"]["version"], 0);

    let check_ok: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/practice/questions/{entry_id}/check"
        ))
        .json(&json!({ "answer": "A" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(check_ok["correct"], true);

    let check_bad: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/practice/questions/{entry_id}/check"
        ))
        .json(&json!({ "answer": "B" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(check_bad["correct"], false);

    // 6. SM-2 Review: good -> idempotent replay -> stale version 409 -> again (mistake + lapse)
    let rev1: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/practice/questions/{entry_id}/review"
        ))
        .json(&json!({
            "answer": "A",
            "self_report": false,
            "request_id": "req_phase5b_review_0001",
            "version": 0,
            "rating": "good"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rev1["correct"], true);
    assert_eq!(rev1["state"]["version"], 1);
    assert_eq!(rev1["state"]["streak"], 1);
    assert_eq!(rev1["state"]["interval_days"], 3.0);

    let rev1_replay: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/practice/questions/{entry_id}/review"
        ))
        .json(&json!({
            "answer": "A",
            "self_report": false,
            "request_id": "req_phase5b_review_0001",
            "version": 0,
            "rating": "good"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rev1_replay, rev1);

    let stale_conflict = client
        .post(format!(
            "http://{server}/api/question-notebook/practice/questions/{entry_id}/review"
        ))
        .json(&json!({
            "answer": "A",
            "self_report": false,
            "request_id": "req_phase5b_review_0002",
            "version": 0,
            "rating": "good"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(stale_conflict.status(), StatusCode::CONFLICT);

    let rev2_again: Value = client
        .post(format!(
            "http://{server}/api/question-notebook/practice/questions/{entry_id}/review"
        ))
        .json(&json!({
            "answer": "B",
            "self_report": false,
            "request_id": "req_phase5b_review_0003",
            "version": 1,
            "rating": "again"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rev2_again["state"]["version"], 2);
    assert_eq!(rev2_again["state"]["streak"], 0);
    assert_eq!(rev2_again["state"]["lapses"], 1);
    assert_eq!(rev2_again["state"]["is_mistake"], true);
}

#[tokio::test]
async fn handles_phase5b_standalone_quiz_judge_ws_mastery_turn_and_audio_overview_ws() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Mock OpenAI-compatible SSE LLM that dispatches by system prompt content.
    let llm_app = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(body): Json<Value>| async move {
            let sys = body["messages"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let events: Vec<Result<Event, Infallible>> = if sys.contains("<verdict>") {
                // Quiz Judge streaming with split `<ver` + `dict>` tag
                vec![
                    Ok(Event::default().data(
                        r#"{"choices":[{"delta":{"content":"✅ Correct! Clean derivative.<ver"}}]}"#,
                    )),
                    Ok(Event::default().data(
                        r#"{"choices":[{"delta":{"content":"dict>{\"result\":\"correct\",\"confidence\":0.95,\"feedback\":\"Exact match!\",\"steps\":[{\"label\":\"Derivative rule\",\"ok\":true,\"comment\":\"cos(x) is right\"}]}</verdict>"},"finish_reason":"stop"}]}"#,
                    )),
                    Ok(Event::default().data("[DONE]")),
                ]
            } else if sys.contains("<mastery_context>") {
                let has_topic = sys.contains("Fourier Mastery");
                let reply = if has_topic {
                    "Let us start with Fourier Series intuition from your mastery path!"
                } else {
                    "Missing mastery context"
                };
                vec![
                    Ok(Event::default().data(format!(
                        r#"{{"choices":[{{"delta":{{"content":"{reply}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":20,"completion_tokens":12,"total_tokens":32}}}}"#
                    ))),
                    Ok(Event::default().data("[DONE]")),
                ]
            } else if sys.contains("podcast scriptwriter") {
                let script = json!({
                    "title": "Fourier Transform Overview",
                    "segments": [
                        { "speaker": "host", "text": "Welcome to our deep dive on Fourier transforms." },
                        { "speaker": "expert", "text": "A Fourier transform decomposes signals into sinusoids." }
                    ]
                })
                .to_string();
                let payload = json!({
                    "choices": [{ "delta": { "content": script }, "finish_reason": "stop" }],
                    "usage": { "prompt_tokens": 30, "completion_tokens": 25, "total_tokens": 55 }
                })
                .to_string();
                vec![
                    Ok(Event::default().data(payload)),
                    Ok(Event::default().data("[DONE]")),
                ]
            } else {
                vec![
                    Ok(Event::default().data(
                        r#"{"choices":[{"delta":{"content":"Default reply"},"finish_reason":"stop"}]}"#,
                    )),
                    Ok(Event::default().data("[DONE]")),
                ]
            };
            Sse::new(futures_util::stream::iter(events))
        }),
    );
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, llm_app).await;
    });

    std::fs::create_dir_all(paths.settings_dir()).unwrap();
    std::fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p_5b",
                    "active_model_id": "m_5b",
                    "profiles": [{
                        "id": "p_5b",
                        "binding": "openai",
                        "api_format": "openai",
                        "base_url": format!("http://{llm_addr}/v1"),
                        "api_key": "sk-mock",
                        "models": [{ "id": "m_5b", "model": "mock-5b" }]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Seed a local KB with a markdown document for audio_overview RAG retrieval
    let kb_raw_dir = paths
        .knowledge_bases_dir_for_user("local-admin", true)
        .join("signals_kb")
        .join("raw");
    std::fs::create_dir_all(&kb_raw_dir).unwrap();
    std::fs::write(
        kb_raw_dir.join("fourier.md"),
        "# Fourier Transform\nThe Fourier transform decomposes time-domain signals into frequency components.\n",
    )
    .unwrap();

    let server = start_standalone_server(paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Create a mastery topic first so mastery_path WS turn injects `<mastery_context>`
    let topic: Value = client
        .post(format!("http://{server}/api/mastery-paths/topics"))
        .json(&json!({
            "name": "Fourier Mastery",
            "goal": "Understand frequency domain transforms",
            "modules": [{
                "id": "m1",
                "name": "Core Transforms",
                "knowledge_points": [
                    { "id": "kp1", "name": "Fourier Series", "status": "new", "mastery": 0.0 }
                ]
            }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let path_id = topic["topic"]["path_id"].as_str().unwrap().to_string();

    // 1. Test WS /ws/questions/judge
    let (mut judge_ws, _) = connect_async(format!("ws://{server}/ws/questions/judge"))
        .await
        .unwrap();
    judge_ws
        .send(TungMsg::Text(
            json!({
                "question": "What is the derivative of sin(x)?",
                "question_type": "short_answer",
                "correct_answer": "cos(x)",
                "explanation": "Basic trigonometric derivative",
                "user_answer": "cos(x)",
                "language": "en"
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let mut saw_started = false;
    let mut judge_prose = String::new();
    let mut judge_verdict: Option<Value> = None;
    let mut saw_done = false;
    while let Some(Ok(TungMsg::Text(txt))) = judge_ws.next().await {
        let frame: Value = serde_json::from_str(txt.as_str()).unwrap();
        match frame["type"].as_str() {
            Some("started") => saw_started = true,
            Some("text") => judge_prose.push_str(frame["content"].as_str().unwrap_or("")),
            Some("verdict") => judge_verdict = Some(frame["verdict"].clone()),
            Some("done") => {
                saw_done = true;
                break;
            }
            Some("error") => panic!("unexpected quiz judge error: {frame}"),
            _ => {}
        }
    }
    assert!(saw_started);
    assert!(saw_done);
    assert!(!judge_prose.contains("<verdict>"));
    assert!(judge_prose.contains("Correct!"));
    let v = judge_verdict.expect("verdict frame");
    assert_eq!(v["result"], "correct");
    assert_eq!(v["final"], true);
    assert_eq!(v["is_correct"], true);
    assert_eq!(v["steps"].as_array().unwrap().len(), 1);

    // 2. Test WS /ws mastery_path Guided Learning turn with <mastery_context> injection
    let (mut ws, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "capability": "mastery_path",
            "workspace_mode": "mastery",
            "mastery_path_id": path_id,
            "content": "Let's start my next objective!"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut mastery_reply = String::new();
    loop {
        let ev = recv_ws_json(&mut ws).await;
        match ev["type"].as_str() {
            Some("content") => mastery_reply.push_str(ev["content"].as_str().unwrap_or("")),
            Some("done") => break,
            Some("error") | Some("protocol_error") => {
                panic!("unexpected mastery_path error: {ev}")
            }
            _ => {}
        }
    }
    assert!(mastery_reply.contains("Fourier Series intuition"));

    // 3. Test WS /ws audio_overview 4-stage pipeline + verify output MP3 & MD delivery
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "capability": "audio_overview",
            "knowledge_bases": ["signals_kb"],
            "config": { "mock_tts": true },
            "content": "Create a podcast overview of Fourier Transform"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut stages_seen: Vec<String> = Vec::new();
    let mut audio_result: Option<Value> = None;
    loop {
        let ev = recv_ws_json(&mut ws).await;
        match ev["type"].as_str() {
            Some("stage_start") => {
                if let Some(st) = ev["stage"].as_str() {
                    stages_seen.push(st.to_string());
                }
            }
            Some("result") => audio_result = Some(ev["metadata"].clone()),
            Some("done") => break,
            Some("error") | Some("protocol_error") => {
                panic!("unexpected audio_overview error: {ev}")
            }
            _ => {}
        }
    }
    assert_eq!(
        stages_seen,
        vec![
            "retrieving",
            "script_writing",
            "voice_generation",
            "publishing"
        ]
    );
    let meta = audio_result.expect("audio_overview result metadata");
    let audio_url = meta["audio_url"].as_str().unwrap();
    let transcript_url = meta["transcript_url"].as_str().unwrap();
    assert!(audio_url.starts_with("/files/outputs/audio_overview/"));
    assert!(transcript_url.starts_with("/files/outputs/audio_overview/"));

    let mp3_resp = client
        .get(format!("http://{server}{audio_url}"))
        .send()
        .await
        .unwrap();
    assert_eq!(mp3_resp.status(), StatusCode::OK);
    assert_eq!(
        mp3_resp.headers().get("content-type").unwrap(),
        "audio/mpeg"
    );
    assert!(mp3_resp.bytes().await.unwrap().starts_with(b"ID3"));

    let md_resp = client
        .get(format!("http://{server}{transcript_url}"))
        .send()
        .await
        .unwrap();
    assert_eq!(md_resp.status(), StatusCode::OK);
    let md_text = md_resp.text().await.unwrap();
    assert!(md_text.contains("Fourier Transform Overview"));
    assert!(md_text.contains("**Host:**"));
    assert!(md_text.contains("**Expert:**"));
}

#[tokio::test]
async fn handles_phase5c_standalone_immersive_reading_upload_units_annotations_workspaces_and_extensions()
 {
    let dir = tempdir().unwrap();
    let server = start_standalone_server(RuntimePaths::with_home(dir.path())).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Multipart upload a Markdown reading material (segmented via migrated SemanticChunker)
    let doc_body = "# Attention Is All You Need\n\n\
        Transformers replace recurrent layers with multi-head self-attention mechanisms.\n\n\
        ## Positional Encoding\n\n\
        Sinusoidal positional encodings inject sequence order information into token embeddings.\n";
    let form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(doc_body.as_bytes().to_vec())
            .file_name("attention_notes.md")
            .mime_str("text/markdown")
            .unwrap(),
    );
    let uploaded: Value = client
        .post(format!("http://{server}/api/reading/materials?reuse=true"))
        .multipart(form)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mat_id = uploaded["material_id"].as_str().unwrap().to_string();
    assert!(uploaded["unit_count"].as_u64().unwrap() >= 1);
    assert_eq!(uploaded["content_format"], "web_markdown");

    // 2. Duplicate check, Library list, Unit text, Raw download, Transcript
    let dup: Value = client
        .post(format!(
            "http://{server}/api/reading/library/duplicate-check"
        ))
        .json(&json!({ "filename": "attention_notes.md" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dup["duplicate"], true);

    let lib: Value = client
        .get(format!(
            "http://{server}/api/reading/library/materials?q=attention"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lib["total"], 1);

    let unit1: Value = client
        .get(format!(
            "http://{server}/api/reading/materials/{mat_id}/units/1"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        unit1["text"]
            .as_str()
            .unwrap()
            .contains("multi-head self-attention")
    );

    let raw_resp = client
        .get(format!(
            "http://{server}/api/reading/materials/{mat_id}/raw"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(raw_resp.status(), StatusCode::OK);
    assert!(
        raw_resp
            .text()
            .await
            .unwrap()
            .contains("Positional Encoding")
    );

    let tr: Value = client
        .get(format!(
            "http://{server}/api/reading/materials/{mat_id}/transcript"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!tr["segments"].as_array().unwrap().is_empty());

    // 3. Annotations, Position, Bookmarks, Markdown Export
    let ann: Value = client
        .put(format!(
            "http://{server}/api/reading/materials/{mat_id}/annotations"
        ))
        .json(&json!({
            "locator": 1,
            "kind": "highlight",
            "color": "blue",
            "quote": "multi-head self-attention mechanisms",
            "note": "Core transformer innovation"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ann_id = ann["id"].as_str().unwrap().to_string();
    assert_eq!(ann["color"], "blue");

    let pos: Value = client
        .put(format!(
            "http://{server}/api/reading/materials/{mat_id}/position"
        ))
        .json(&json!({ "locator": 1, "source_anchor": "p1", "percentage": 55.0 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pos["percentage"], 55.0);

    let bm: Value = client
        .post(format!(
            "http://{server}/api/reading/materials/{mat_id}/bookmarks"
        ))
        .json(&json!({ "locator": 1, "label": "Self-Attention intro" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let bm_id = bm["bookmark_id"].as_str().unwrap().to_string();

    let exp = client
        .get(format!(
            "http://{server}/api/reading/materials/{mat_id}/export?fmt=markdown"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(exp.status(), StatusCode::OK);
    let exp_text = exp.text().await.unwrap();
    assert!(exp_text.contains("Core transformer innovation"));

    // 4. Workspace tabs, ask-hint, sessions & links, organize notes, export notebook
    let ws_created: Value = client
        .post(format!("http://{server}/api/reading/workspaces"))
        .json(&json!({ "title": "Transformer Reading Table", "color": "blue" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_id = ws_created["workspace"]["workspace_id"]
        .as_str()
        .unwrap()
        .to_string();

    let add_tab: Value = client
        .post(format!(
            "http://{server}/api/reading/workspaces/{ws_id}/materials"
        ))
        .json(&json!({ "material_id": mat_id, "pinned": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(add_tab["ok"], true);

    let set_act: Value = client
        .put(format!(
            "http://{server}/api/reading/workspaces/{ws_id}/materials/{mat_id}/active"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(set_act["active_material_id"], mat_id);

    let hint: Value = client
        .get(format!(
            "http://{server}/api/reading/workspaces/{ws_id}/ask-hint"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(hint["hint"].as_str().unwrap().contains("attention_notes"));

    let s1: Value = client
        .post(format!(
            "http://{server}/api/reading/workspaces/{ws_id}/sessions"
        ))
        .json(&json!({ "title": "Discussion 1", "active_material_id": mat_id }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sid1 = s1["session_id"].as_str().unwrap().to_string();

    let s2: Value = client
        .post(format!(
            "http://{server}/api/reading/workspaces/{ws_id}/sessions"
        ))
        .json(&json!({ "title": "Discussion 2" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sid2 = s2["session_id"].as_str().unwrap().to_string();

    let linked: Value = client
        .post(format!(
            "http://{server}/api/reading/workspaces/{ws_id}/sessions/{sid1}/links"
        ))
        .json(&json!({ "target_session_id": sid2, "relation": "follow_up" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(linked["relation"], "follow_up");

    let organized: Value = client
        .post(format!(
            "http://{server}/api/reading/workspaces/{ws_id}/notes/organize"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(organized["note_count"], 1);
    assert!(
        organized["markdown"]
            .as_str()
            .unwrap()
            .contains("Core transformer innovation")
    );

    let nb_out: Value = client
        .post(format!(
            "http://{server}/api/reading/workspaces/{ws_id}/notebook"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        nb_out["notebook_id"]
            .as_str()
            .unwrap()
            .starts_with("nb_reading_")
    );

    // 5. Reading Extensions: list, read-aloud, vocabulary extract, quiz answer + rewards
    let exts: Value = client
        .get(format!("http://{server}/api/reading/extensions"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(exts.as_array().unwrap().len(), 5);

    let tts_resp = client
        .post(format!(
            "http://{server}/api/reading/materials/{mat_id}/read-aloud"
        ))
        .json(&json!({ "locator": 1, "mock_tts": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(tts_resp.status(), StatusCode::OK);
    assert_eq!(
        tts_resp.headers().get("content-type").unwrap(),
        "audio/mpeg"
    );

    let vocab: Value = client
        .post(format!(
            "http://{server}/api/reading/materials/{mat_id}/extensions/vocabulary/actions/extract"
        ))
        .json(&json!({ "locator": 1 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!vocab["terms"].as_array().unwrap().is_empty());

    let q_ans: Value = client
        .post(format!(
            "http://{server}/api/reading/materials/{mat_id}/extensions/quiz/answers"
        ))
        .json(&json!({ "question_id": "rq_1_1", "is_correct": true, "locator": 1 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_ans["earned_xp"], 15);

    let rewards: Value = client
        .get(format!(
            "http://{server}/api/reading/materials/{mat_id}/quiz/rewards"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rewards["xp"], 15);
    assert_eq!(rewards["streak"], 1);

    // 6. Clean up annotation, bookmark, and material
    assert_eq!(
        client
            .delete(format!(
                "http://{server}/api/reading/materials/{mat_id}/annotations/{ann_id}"
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .delete(format!(
                "http://{server}/api/reading/materials/{mat_id}/bookmarks/{bm_id}"
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let del_mat: Value = client
        .delete(format!("http://{server}/api/reading/materials/{mat_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_mat["deleted"], true);
}

#[tokio::test]
async fn handles_phase5c_standalone_book_studio_full_lifecycle_blocks_chapters_captures_and_edits()
{
    let dir = tempdir().unwrap();
    let server = start_standalone_server(RuntimePaths::with_home(dir.path())).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Health, Estimate Basis, Block Types
    let health: Value = client
        .get(format!("http://{server}/api/books/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "healthy");

    let basis: Value = client
        .get(format!(
            "http://{server}/api/books/estimate-basis?depth=deep"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(basis["depth"], "deep");

    let btypes: Value = client
        .get(format!("http://{server}/api/books/block-types"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(btypes["block_types"].as_array().unwrap().len() >= 10);

    // 2. Stage 1 Create -> Stage 2 Confirm Proposal (+ 409 CAS check) -> Stage 3 Confirm Spine -> Compile Page
    let created: Value = client
        .post(format!("http://{server}/api/books"))
        .json(&json!({
            "user_intent": "Quantum Mechanics Primer",
            "language": "en",
            "depth": "standard"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let book_id = created["book"]["id"].as_str().unwrap().to_string();
    assert_eq!(created["book"]["status"], "draft");

    // Stale expected_revision must return 409 Conflict
    let conflict = client
        .post(format!("http://{server}/api/books/confirm-proposal"))
        .json(&json!({ "book_id": book_id, "expected_revision": 99 }))
        .send()
        .await
        .unwrap();
    assert_eq!(conflict.status(), StatusCode::CONFLICT);

    let prop_ok: Value = client
        .post(format!("http://{server}/api/books/confirm-proposal"))
        .json(&json!({ "book_id": book_id, "expected_revision": 1 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prop_ok["spine"]["chapters"].as_array().unwrap().len(), 3);
    let rev = prop_ok["book_revision"].as_i64().unwrap();

    let spine_ok: Value = client
        .post(format!("http://{server}/api/books/confirm-spine"))
        .json(&json!({ "book_id": book_id, "auto_compile": false, "expected_revision": rev }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let page_id = spine_ok["pages"][0]["id"].as_str().unwrap().to_string();
    assert_eq!(spine_ok["pages"][0]["status"], "pending");

    let compiled: Value = client
        .post(format!("http://{server}/api/books/compile-page"))
        .json(&json!({ "book_id": book_id, "page_id": page_id, "force": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(compiled["page"]["status"], "ready");
    let first_block_id = compiled["page"]["blocks"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // 3. Block mutations: insert, update, move, change-type, regenerate, delete
    let ins: Value = client
        .post(format!("http://{server}/api/books/insert-block"))
        .json(&json!({
            "book_id": book_id,
            "page_id": page_id,
            "block_type": "user_note",
            "params": { "title": "My Note", "body": "Wave-particle duality" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let new_blk_id = ins["block"]["id"].as_str().unwrap().to_string();

    let upd: Value = client
        .post(format!("http://{server}/api/books/update-block"))
        .json(&json!({
            "book_id": book_id,
            "page_id": page_id,
            "block_id": new_blk_id,
            "body": "Updated duality note"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(upd["block"]["body"], "Updated duality note");

    let changed: Value = client
        .post(format!("http://{server}/api/books/change-block-type"))
        .json(&json!({
            "book_id": book_id,
            "page_id": page_id,
            "block_id": new_blk_id,
            "new_type": "callout"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(changed["block"]["type"], "callout");

    assert_eq!(
        client
            .post(format!("http://{server}/api/books/move-block"))
            .json(&json!({
                "book_id": book_id,
                "page_id": page_id,
                "block_id": new_blk_id,
                "new_position": 0
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    assert_eq!(
        client
            .post(format!("http://{server}/api/books/delete-block"))
            .json(&json!({
                "book_id": book_id,
                "page_id": page_id,
                "block_id": new_blk_id
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 4. Chapters CRUD + move
    let ch_add: Value = client
        .post(format!("http://{server}/api/books/{book_id}/chapters"))
        .json(&json!({ "title": "Quantum Entanglement", "content_type": "theory" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ch_id = ch_add["chapter"]["id"].as_str().unwrap().to_string();

    let ch_patch: Value = client
        .patch(format!(
            "http://{server}/api/books/{book_id}/chapters/{ch_id}"
        ))
        .json(&json!({ "title": "Bell Inequalities & Entanglement" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        ch_patch["chapter"]["title"],
        "Bell Inequalities & Entanglement"
    );

    assert_eq!(
        client
            .post(format!(
                "http://{server}/api/books/{book_id}/chapters/{ch_id}/move"
            ))
            .json(&json!({ "new_position": 0 }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .delete(format!(
                "http://{server}/api/books/{book_id}/chapters/{ch_id}"
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 5. Learning captures, deep-dive, quiz-attempt, progress/visit, progress/bookmark, supplement
    let cap: Value = client
        .post(format!(
            "http://{server}/api/books/{book_id}/learning-captures"
        ))
        .json(&json!({
            "page_id": page_id,
            "block_id": first_block_id,
            "source_text": "Superposition principle",
            "user_note": "Review Hilbert space"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cap_id = cap["capture"]["id"].as_str().unwrap().to_string();

    let cap_upd: Value = client
        .patch(format!(
            "http://{server}/api/books/{book_id}/learning-captures/{cap_id}"
        ))
        .json(&json!({ "status": "resolved" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cap_upd["capture"]["version"], 2);

    let dd: Value = client
        .post(format!("http://{server}/api/books/deep-dive"))
        .json(&json!({
            "book_id": book_id,
            "parent_page_id": page_id,
            "topic": "Dirac Bra-Ket Notation"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        dd["page"]["title"]
            .as_str()
            .unwrap()
            .contains("Dirac Bra-Ket")
    );

    let visit: Value = client
        .post(format!("http://{server}/api/books/progress/visit"))
        .json(&json!({ "book_id": book_id, "page_id": page_id }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(visit["progress"]["last_page_id"], page_id);

    let bmark: Value = client
        .post(format!("http://{server}/api/books/progress/bookmark"))
        .json(&json!({ "book_id": book_id, "page_id": page_id }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bmark["progress"]["bookmarks"].as_array().unwrap().len(), 1);

    // 6. Proposal-only Edits: preview -> list -> apply -> undo
    let preview: Value = client
        .post(format!("http://{server}/api/books/{book_id}/edits/preview"))
        .json(&json!({
            "page_id": page_id,
            "block_id": first_block_id,
            "body": "Proposed clearer derivation."
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let edit_id = preview["edit"]["edit_id"].as_str().unwrap().to_string();
    let cur_rev = preview["book_revision"].as_i64().unwrap();

    let applied: Value = client
        .post(format!(
            "http://{server}/api/books/{book_id}/edits/{edit_id}/apply"
        ))
        .json(&json!({ "expected_revision": cur_rev }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(applied["edit"]["status"], "applied");
    assert_eq!(
        applied["page"]["blocks"][0]["body"],
        "Proposed clearer derivation."
    );
    let next_rev = applied["book_revision"].as_i64().unwrap();

    let undone: Value = client
        .post(format!(
            "http://{server}/api/books/{book_id}/edits/{edit_id}/undo"
        ))
        .json(&json!({ "expected_revision": next_rev }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(undone["edit"]["status"], "reverted");
    assert_ne!(
        undone["page"]["blocks"][0]["body"],
        "Proposed clearer derivation."
    );

    // 7. Export, Health, Pause, Resume, Delete
    let exp = client
        .get(format!("http://{server}/api/books/{book_id}/export"))
        .send()
        .await
        .unwrap();
    assert_eq!(exp.status(), StatusCode::OK);
    assert!(
        exp.text()
            .await
            .unwrap()
            .contains("# Quantum Mechanics Primer")
    );

    let bhealth: Value = client
        .get(format!("http://{server}/api/books/{book_id}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bhealth["log_health"]["healthy"], true);

    assert_eq!(
        client
            .post(format!("http://{server}/api/books/pause"))
            .json(&json!({ "book_id": book_id }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .post(format!("http://{server}/api/books/resume"))
            .json(&json!({ "book_id": book_id }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let del: Value = client
        .delete(format!("http://{server}/api/books/{book_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del["deleted"], true);
}

#[tokio::test]
async fn handles_phase5c_standalone_ws_books_and_immersive_reading_capability_turn() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Mock LLM verifying `<reading_context>` injection for `immersive_reading`
    let llm_app = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(body): Json<Value>| async move {
            let sys = body["messages"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let ok = sys.contains("<reading_context>")
                && sys.contains("Bayesian Inference Notes")
                && sys.contains("posterior probability");
            let reply = if ok {
                "According to section 1 of Bayesian Inference Notes, posterior probability updates the prior with likelihood."
            } else {
                "Missing reading context"
            };
            let events: Vec<Result<Event, Infallible>> = vec![
                Ok(Event::default().data(format!(
                    r#"{{"choices":[{{"delta":{{"content":"{reply}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":22,"completion_tokens":16,"total_tokens":38}}}}"#
                ))),
                Ok(Event::default().data("[DONE]")),
            ];
            Sse::new(futures_util::stream::iter(events))
        }),
    );
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, llm_app).await;
    });

    std::fs::create_dir_all(paths.settings_dir()).unwrap();
    std::fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p_5c",
                    "active_model_id": "m_5c",
                    "profiles": [{
                        "id": "p_5c",
                        "binding": "openai",
                        "api_format": "openai",
                        "base_url": format!("http://{llm_addr}/v1"),
                        "api_key": "sk-mock",
                        "models": [{ "id": "m_5c", "model": "mock-5c" }]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let server = start_standalone_server(paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Test WS /ws/books end-to-end (ping, create, subscribe, confirm_proposal, confirm_spine)
    let (mut bws, _) = connect_async(format!("ws://{server}/ws/books"))
        .await
        .unwrap();
    bws.send(TungMsg::Text(json!({ "type": "ping" }).to_string().into()))
        .await
        .unwrap();
    assert_eq!(recv_ws_json(&mut bws).await["type"], "pong");

    bws.send(TungMsg::Text(
        json!({ "type": "create", "user_intent": "Graph Theory Guide" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let st1 = recv_ws_json(&mut bws).await;
    assert_eq!(st1["type"], "stage_start");
    let res1 = recv_ws_json(&mut bws).await;
    assert_eq!(res1["type"], "result");
    assert_eq!(res1["action"], "create");
    let ws_book_id = res1["data"]["book"]["id"].as_str().unwrap().to_string();

    bws.send(TungMsg::Text(
        json!({ "type": "subscribe", "book_id": ws_book_id })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    assert_eq!(recv_ws_json(&mut bws).await["type"], "subscribed");

    bws.send(TungMsg::Text(
        json!({ "type": "confirm_proposal", "book_id": ws_book_id })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let _ = recv_ws_json(&mut bws).await; // stage_start
    let prop_res = recv_ws_json(&mut bws).await;
    assert_eq!(prop_res["action"], "confirm_proposal");

    bws.send(TungMsg::Text(
        json!({ "type": "confirm_spine", "book_id": ws_book_id, "auto_compile": true })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let _ = recv_ws_json(&mut bws).await; // stage_start
    let sp_res = recv_ws_json(&mut bws).await;
    assert_eq!(sp_res["action"], "confirm_spine");
    assert_eq!(sp_res["data"]["pages"][0]["status"], "ready");

    // 2. Import a reading material via ZIM endpoint and run native `immersive_reading` on WS /ws
    let mat: Value = client
        .post(format!("http://{server}/api/reading/library/import-zim-article"))
        .json(&json!({
            "title": "Bayesian Inference Notes",
            "markdown": "# Bayes Theorem\nBayes theorem computes the posterior probability from the prior and likelihood."
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mat_id = mat["material_id"].as_str().unwrap().to_string();

    let (mut ws, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "capability": "immersive_reading",
            "workspace_mode": "reading",
            "reading_material_id": mat_id,
            "config": { "reading_viewport": { "locator": 1, "selection": "posterior probability" } },
            "content": "Explain Bayes theorem from this section."
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let mut reply = String::new();
    loop {
        let ev = recv_ws_json(&mut ws).await;
        match ev["type"].as_str() {
            Some("content") => reply.push_str(ev["content"].as_str().unwrap_or("")),
            Some("done") => break,
            Some("error") | Some("protocol_error") => {
                panic!("unexpected immersive_reading error: {ev}")
            }
            _ => {}
        }
    }
    assert!(reply.contains("posterior probability updates the prior"));
}

#[tokio::test]
async fn handles_phase5d_standalone_kb_petgraph_chunks_3way_hybrid_pipelines_and_connectors() {
    let home = tempdir().unwrap();
    let paths = RuntimePaths::with_home(home.path());
    let server = start_standalone_server(paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Create a KB and upload rich technical Markdown for petgraph & 3-way hybrid retrieval
    let form = reqwest::multipart::Form::new()
        .text("name", "ml-graph-kb")
        .text("description", "Transformer & Attention Notes")
        .part(
            "files",
            reqwest::multipart::Part::bytes(
                b"# Transformer Architecture\n\n\
                  The \"Transformer\" architecture uses \"Self-Attention\" and \"Positional Encoding\" to model sequence dependencies.\n\n\
                  ## Attention Mechanism\n\n\
                  \"Self-Attention\" computes scaled dot-product weights over Query, Key, and Value matrices, then applies \"LayerNorm\" and residual connections.\n\n\
                  ## Training\n\n\
                  \"LayerNorm\" stabilizes gradients during \"Backpropagation\" in deep neural networks.\n"
                    .to_vec(),
            )
            .file_name("transformer.md")
            .mime_str("text/markdown")
            .unwrap(),
        );
    let created = client
        .post(format!("http://{server}/api/knowledge-bases"))
        .multipart(form)
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);

    // 2. Proxy-safe KB list alias
    let list_alias: Value = client
        .get(format!("http://{server}/api/knowledge-bases/list"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        list_alias
            .as_array()
            .unwrap()
            .iter()
            .any(|k| k["name"] == "ml-graph-kb")
    );

    // 3. Reindex -> syncs HybridRagIndex AND builds petgraph KnowledgeGraph
    let reindex: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/reindex"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reindex["status"], "completed");
    assert!(reindex["chunks"].as_u64().unwrap() >= 1);
    assert!(reindex["entities"].as_u64().unwrap() >= 3);

    // 4. petgraph Knowledge Graph endpoints: graph, search, neighbors, BFS shortest path
    let graph: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/graph"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(graph["entity_count"].as_u64().unwrap() >= 3);
    assert!(graph["relationship_count"].as_u64().unwrap() >= 1);

    let gsearch: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/graph/search?q=Transformer"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(gsearch["count"].as_u64().unwrap() >= 1);

    let neighbors: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/graph/neighbors/Self-Attention"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!neighbors["neighbors"].as_array().unwrap().is_empty());

    let path_res: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/graph/path?from=Transformer&to=LayerNorm"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(path_res["found"].as_bool().unwrap());

    // 5. Semantic chunks & 3-way hybrid-search (BM25 + TF-IDF cosine + petgraph expansion)
    let chunks: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/chunks?q=Attention"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(chunks["total"].as_u64().unwrap() >= 1);

    let hybrid: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/hybrid-search"
        ))
        .json(&json!({ "query": "Transformer Self-Attention LayerNorm", "top_k": 5 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(hybrid["count"].as_u64().unwrap() >= 1);
    assert_eq!(hybrid["engine"], "rust_3way_hybrid_bm25_tfidf_petgraph");

    // 6. File preview-text, download, and move
    let preview: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/file-preview-text/transformer.md"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(preview["text"].as_str().unwrap().contains("Self-Attention"));

    let dl = client
        .get(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/files/transformer.md"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(dl.status(), StatusCode::OK);
    assert!(
        dl.text()
            .await
            .unwrap()
            .contains("Transformer Architecture")
    );

    let mv = client
        .post(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/files/move"
        ))
        .json(&json!({ "source_path": "transformer.md", "target_folder": "chapters" }))
        .send()
        .await
        .unwrap();
    assert_eq!(mv.status(), StatusCode::OK);

    // 7. RAG providers, pipeline config, external connector, linked folders, GitHub & Web sources
    let providers: Value = client
        .get(format!("http://{server}/api/knowledge-bases/rag-providers"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!providers["providers"].as_array().unwrap().is_empty());

    let put_cfg = client
        .put(format!(
            "http://{server}/api/knowledge-bases/rag-pipelines/lightrag/config"
        ))
        .json(&json!({ "top_k": 12, "chunk_size": 800 }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_cfg.status(), StatusCode::OK);

    let ext_kb: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/connect-obsidian"
        ))
        .json(&json!({ "name": "my-vault", "vault_path": "/tmp/vault" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ext_kb["ok"], true);
    assert_eq!(ext_kb["name"], "my-vault");

    let gh: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/github-source"
        ))
        .json(&json!({ "repo_url": "https://github.com/HKUDS/DeepTutor", "branch": "main" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let gh_id = gh["id"].as_str().unwrap().to_string();
    assert_eq!(gh["repo"], "HKUDS/DeepTutor");
    let gh_list: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/github-sources"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(gh_list.as_array().unwrap().len(), 1);
    let gh_preview_bad = client
        .post(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/github-source/preview"
        ))
        .json(&json!({ "repo": "invalid-repo" }))
        .send()
        .await
        .unwrap();
    assert_eq!(gh_preview_bad.status(), StatusCode::BAD_REQUEST);
    let gh_batch_missing = client
        .post(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/github-source/gh_missing/import-batch"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(gh_batch_missing.status(), StatusCode::NOT_FOUND);
    let gh_del = client
        .delete(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/github-source/{gh_id}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(gh_del.status(), StatusCode::OK);

    let web_src: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/web-source"
        ))
        .json(&json!({ "url": "https://docs.rs/petgraph" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let web_id = web_src["id"].as_str().unwrap().to_string();
    let sched: Value = client
        .put(format!(
            "http://{server}/api/knowledge-bases/ml-graph-kb/web-source/{web_id}/schedule"
        ))
        .json(&json!({ "auto_sync_enabled": true, "sync_interval_hours": 12 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sched["sync_interval_hours"], 12);

    // 8. Native WS /ws/knowledge-bases/{kb_name}/progress
    let (mut pws, _) = connect_async(format!(
        "ws://{server}/ws/knowledge-bases/ml-graph-kb/progress"
    ))
    .await
    .unwrap();
    let snap = recv_ws_json(&mut pws).await;
    assert_eq!(snap["kb_name"], "ml-graph-kb");
}

#[tokio::test]
async fn handles_phase5d_standalone_cowriter_ai_suggestions_backlinks_clips_review_and_memory_consolidator()
 {
    let home = tempdir().unwrap();
    let paths = RuntimePaths::with_home(home.path());
    let server = start_standalone_server(paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Create two Co-Writer documents (doc1 with flashcards, doc2 linking to doc1)
    let doc1: Value = client
        .post(format!("http://{server}/api/documents"))
        .json(&json!({
            "title": "Linear Algebra Cards",
            "content": "# Linear Algebra\nEigenvalue :: Scalar lambda satisfying Av = lambda v\nQ: What is a basis?\nA: A linearly independent spanning set."
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let doc1_id = doc1["id"].as_str().unwrap().to_string();

    let doc2: Value = client
        .post(format!("http://{server}/api/documents"))
        .json(&json!({
            "title": "Study Index",
            "content": format!("See notes at /co-writer/{doc1_id} for details.")
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let doc2_id = doc2["id"].as_str().unwrap().to_string();

    // 2. Co-Writer AI actions: edit, edit-react, edit-react/stream (SSE), automark, history
    let edit_res: Value = client
        .post(format!("http://{server}/api/documents/actions/edit"))
        .json(&json!({
            "text": "First sentence here. Second sentence here. Third sentence here.",
            "instruction": "Make it concise",
            "action": "shorten"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let op_id = edit_res["operation_id"].as_str().unwrap().to_string();
    assert!(!edit_res["edited_text"].as_str().unwrap().is_empty());

    let react_stream = client
        .post(format!(
            "http://{server}/api/documents/actions/edit-react/stream"
        ))
        .json(&json!({
            "selected_text": "Gradient descent optimizes loss functions.",
            "instruction": "Polish this line",
            "mode": "rewrite"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(react_stream.status(), StatusCode::OK);
    let sse_text = react_stream.text().await.unwrap();
    assert!(sse_text.contains("event: result"));

    let automark: Value = client
        .post(format!("http://{server}/api/documents/actions/automark"))
        .json(&json!({ "text": "Entropy: measure of uncertainty\n**KL Divergence** measures distance" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(automark["marked_text"].as_str().unwrap().contains("<mark>"));

    let hist: Value = client
        .get(format!("http://{server}/api/documents/history"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(hist["total"].as_u64().unwrap() >= 3);

    let single_op: Value = client
        .get(format!("http://{server}/api/documents/history/{op_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(single_op["id"], op_id);

    // 3. Suggestions create -> list -> accept -> verify applied
    let sug: Value = client
        .post(format!("http://{server}/api/documents/{doc1_id}/suggestions"))
        .json(&json!({
            "operation": "insert",
            "markdown": "## Spectral Theorem\nEvery symmetric matrix is orthogonally diagonalizable.",
            "explanation": "Add key theorem"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sug_id = sug["id"].as_str().unwrap().to_string();
    let accepted: Value = client
        .post(format!(
            "http://{server}/api/documents/{doc1_id}/suggestions/{sug_id}"
        ))
        .json(&json!({ "accept": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        accepted["content"]
            .as_str()
            .unwrap()
            .contains("Spectral Theorem")
    );

    // 4. Backlinks, Clips, Asset Upload/Fetch, Flashcards Export & SM-2 Review, Threads
    let backlinks: Value = client
        .get(format!("http://{server}/api/documents/{doc1_id}/backlinks"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        backlinks["pages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["id"] == doc2_id)
    );

    let clipped: Value = client
        .post(format!("http://{server}/api/documents/{doc1_id}/clips"))
        .json(&json!({
            "title": "SVD Clip",
            "markdown": "A = U Sigma V^T",
            "source_url": "https://example.org/svd"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(clipped["content"].as_str().unwrap().contains("SVD Clip"));

    let asset_form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A])
            .file_name("diagram.png")
            .mime_str("image/png")
            .unwrap(),
    );
    let asset_up: Value = client
        .post(format!("http://{server}/api/documents/{doc1_id}/assets"))
        .multipart(asset_form)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let asset_url = asset_up["url"].as_str().unwrap();
    let asset_get = client
        .get(format!("http://{server}{asset_url}"))
        .send()
        .await
        .unwrap();
    assert_eq!(asset_get.status(), StatusCode::OK);

    let anki = client
        .get(format!(
            "http://{server}/api/documents/{doc1_id}/flashcards/export"
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(anki.contains("Eigenvalue\tScalar lambda"));

    let due: Value = client
        .get(format!("http://{server}/api/documents/review/due"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(due["cards"].as_array().unwrap().len() >= 2);
    let first_card_id = due["cards"][0]["card_id"].as_str().unwrap().to_string();
    let graded: Value = client
        .post(format!("http://{server}/api/documents/{doc1_id}/review"))
        .json(&json!({ "card_id": first_card_id, "remembered": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(graded["repetitions"], 1);

    let thr = client
        .post(format!("http://{server}/api/documents/{doc1_id}/threads"))
        .json(&json!({
            "session_id": "sess_cw_01",
            "block_id": "blk_1",
            "quote": "Eigenvalue",
            "origin": "ask"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(thr.status(), StatusCode::OK);
    let thr_del: Value = client
        .delete(format!(
            "http://{server}/api/documents/{doc1_id}/threads/sess_cw_01"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(thr_del["deleted"], true);

    // 5. Memory Consolidator: apply ops, lines, dedup run, SSE events, undo, settings, snapshots
    let apply: Value = client
        .post(format!("http://{server}/api/memory/doc/L2/chat/apply"))
        .json(&json!({
            "ops": [
                { "op": "add", "text": "Prefers visual proofs" },
                { "op": "add", "text": "Prefers visual proofs" },
                { "op": "add", "text": "Studying linear algebra" }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(apply["accepted"], true);

    let lines: Value = client
        .get(format!("http://{server}/api/memory/doc/L2/chat/lines"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(lines["lines"].as_array().unwrap().len() >= 3);

    let run: Value = client
        .post(format!("http://{server}/api/memory/runs/start"))
        .json(&json!({ "layer": "L2", "key": "chat", "mode": "dedup" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = run["run_id"].as_str().unwrap().to_string();
    assert_eq!(run["status"], "completed");
    assert_eq!(run["undo_count"], 1);

    let run_sse = client
        .get(format!(
            "http://{server}/api/memory/runs/{run_id}/events?since=0"
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(run_sse.contains("dedup_result"));

    let undo: Value = client
        .post(format!("http://{server}/api/memory/runs/{run_id}/undo"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(undo["undone"], true);
    assert_eq!(undo["undo_count"], 0);

    let put_ms: Value = client
        .put(format!("http://{server}/api/memory/settings"))
        .json(&json!({ "auto_consolidate": true, "default_budget": 30 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(put_ms["auto_consolidate"], true);
    assert_eq!(put_ms["default_budget"], 30);

    let snap_ref: Value = client
        .post(format!(
            "http://{server}/api/memory/snapshot/cowriter/refresh"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snap_ref["changes"].as_array().unwrap().len(), 2);

    let snap_changes: Value = client
        .get(format!(
            "http://{server}/api/memory/snapshot/cowriter/changes"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(snap_changes["changes"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn handles_phase5d_standalone_plugins_lifecycle_skills_hub_space_mcp_and_cli_apps() {
    let home = tempdir().unwrap();
    let paths = RuntimePaths::with_home(home.path());
    let server = start_standalone_server(paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Plugins full lifecycle: install v1.0.0 -> upgrade v1.1.0 -> approve -> enable -> serve sandboxed page -> rollback -> uninstall
    let p_cat: Value = client
        .get(format!("http://{server}/api/plugins/catalog"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!p_cat["entries"].as_array().unwrap().is_empty());

    let inst1: Value = client
        .post(format!(
            "http://{server}/api/plugins/deeptutor-math-workbench/install"
        ))
        .json(&json!({ "version": "1.0.0" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inst1["version"], "1.0.0");

    let inst2: Value = client
        .post(format!(
            "http://{server}/api/plugins/deeptutor-math-workbench/install"
        ))
        .json(&json!({ "version": "1.1.0" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inst2["action"], "upgrade");
    let digest = inst2["snapshot_digest"].as_str().unwrap().to_string();

    let appr: Value = client
        .post(format!(
            "http://{server}/api/plugins/deeptutor-math-workbench/approve"
        ))
        .json(&json!({ "snapshot_digest": digest }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(appr["approved"], true);

    let en: Value = client
        .post(format!(
            "http://{server}/api/plugins/deeptutor-math-workbench/enable"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(en["status"], "enabled");

    let page_resp = client
        .get(format!(
            "http://{server}/api/plugins/deeptutor-math-workbench/pages/scratchpad/"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(page_resp.status(), StatusCode::OK);
    assert!(page_resp.headers().contains_key("content-security-policy"));
    assert!(page_resp.text().await.unwrap().contains("Math Scratchpad"));

    let rb: Value = client
        .post(format!(
            "http://{server}/api/plugins/deeptutor-math-workbench/rollback"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rb["version"], "1.0.0");

    let uninst: Value = client
        .delete(format!(
            "http://{server}/api/plugins/deeptutor-math-workbench/installation"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(uninst["action"], "uninstall");

    // 2. Skills Hub browse, detail, install -> verify readable via GET /api/skills/{name}
    let hub_cat: Value = client
        .get(format!("http://{server}/api/skills/hub/catalog?q=socratic"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hub_cat["skills"][0]["slug"], "socratic-tutor");

    let hub_det: Value = client
        .get(format!(
            "http://{server}/api/skills/hub/detail?slug=socratic-tutor"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        hub_det["content"]
            .as_str()
            .unwrap()
            .contains("Socratic Tutor")
    );

    let sk_inst: Value = client
        .post(format!("http://{server}/api/skills/install"))
        .json(&json!({ "ref": "eduhub:socratic-tutor" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sk_inst["verdict"]["status"], "clean");

    let sk_read: Value = client
        .get(format!("http://{server}/api/skills/socratic-tutor"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sk_read["name"], "socratic-tutor");

    // 3. Space MCP: catalog, stdio security rejection, catalog install, OAuth authorize & callback
    let mcp_cat: Value = client
        .get(format!("http://{server}/api/space/mcp/catalog"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(mcp_cat["total"].as_u64().unwrap() >= 3);

    let stdio_reject = client
        .put(format!("http://{server}/api/space/mcp/servers/bad-stdio"))
        .json(&json!({ "config": { "transport": "stdio", "command": "sh" } }))
        .send()
        .await
        .unwrap();
    assert_eq!(stdio_reject.status(), StatusCode::BAD_REQUEST);

    let mcp_inst: Value = client
        .post(format!(
            "http://{server}/api/space/mcp/catalog/notion-remote/install"
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(mcp_inst["servers"].get("notion-remote").is_some());

    let auth_start: Value = client
        .post(format!(
            "http://{server}/api/space/mcp/servers/notion-remote/authorize"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let oauth_state = auth_start["state"].as_str().unwrap().to_string();

    let cb = client
        .get(format!(
            "http://{server}/api/space/mcp/oauth/callback?code=ok_code&state={oauth_state}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(cb.status(), StatusCode::OK);

    let mcp_after: Value = client
        .get(format!("http://{server}/api/space/mcp/servers"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mcp_after["oauth"]["notion-remote"]["authorized"], true);

    let mcp_del = client
        .delete(format!(
            "http://{server}/api/space/mcp/servers/notion-remote"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(mcp_del.status(), StatusCode::OK);

    // 4. Space CLI Apps: catalog, install, toggle enabled, uninstall
    let cli_cat: Value = client
        .get(format!("http://{server}/api/space/cli-apps/catalog"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(cli_cat["total"].as_u64().unwrap() >= 3);

    let cli_inst: Value = client
        .post(format!(
            "http://{server}/api/space/cli-apps/catalog/typst/install"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cli_inst["apps"][0]["id"], "typst");
    assert_eq!(cli_inst["apps"][0]["enabled"], true);

    let cli_off: Value = client
        .put(format!(
            "http://{server}/api/space/cli-apps/apps/typst/enabled"
        ))
        .json(&json!({ "enabled": false }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cli_off["apps"][0]["enabled"], false);

    let cli_del: Value = client
        .delete(format!("http://{server}/api/space/cli-apps/apps/typst"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(cli_del["apps"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn handles_phase5e_standalone_partners_runtime_and_partner_groups_with_websockets() {
    let home = tempdir().unwrap();
    let paths = RuntimePaths::with_home(home.path());
    let server = start_standalone_server(paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Create two Partners (alice & bob) and capture their IDs
    let alice_created: Value = client
        .post(format!("http://{server}/api/partners"))
        .json(&json!({ "partner_id": "alice", "name": "Alice", "emoji": "🤖" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let alice_id = alice_created["partner_id"]
        .as_str()
        .or_else(|| alice_created["id"].as_str())
        .unwrap()
        .to_string();
    assert_eq!(alice_id, "alice");

    let bob_created: Value = client
        .post(format!("http://{server}/api/partners"))
        .json(&json!({ "partner_id": "bob", "name": "Bob", "emoji": "🤖" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let bob_id = bob_created["partner_id"]
        .as_str()
        .or_else(|| bob_created["id"].as_str())
        .unwrap()
        .to_string();
    assert_eq!(bob_id, "bob");

    // 2. Partner Supervisor start/status/reload/stop + QR + Onboarding + Assets + Links + Tasks + Sessions + Chat
    let started: Value = client
        .post(format!("http://{server}/api/partners/alice/start"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(started["running"], true);

    let ch_status: Value = client
        .get(format!(
            "http://{server}/api/partners/alice/channels/status"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ch_status["running"], true);

    let qr: Value = client
        .post(format!(
            "http://{server}/api/partners/alice/channels/weixin/qr"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let qr_sid = qr["session_id"].as_str().unwrap();
    let qr_poll: Value = client
        .get(format!(
            "http://{server}/api/partners/alice/channels/weixin/qr/{qr_sid}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(qr_poll["status"], "pending_scan");

    let onb: Value = client
        .post(format!(
            "http://{server}/api/partners/alice/channel-onboarding/start"
        ))
        .json(&json!({ "channel": "webhook" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let onb_sid = onb["session_id"].as_str().unwrap();
    let onb_apply: Value = client
        .post(format!(
            "http://{server}/api/partners/alice/channel-onboarding/{onb_sid}/apply"
        ))
        .json(&json!({ "url": "https://example.org/hook" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(onb_apply["applied"], true);

    let link: Value = client
        .post(format!("http://{server}/api/partners/alice/links/code"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let link_key = link["key"].as_str().unwrap();
    let del_link = client
        .delete(format!(
            "http://{server}/api/partners/alice/links/{link_key}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(del_link.status(), StatusCode::OK);

    let chat_res: Value = client
        .post(format!("http://{server}/api/partners/alice/chat"))
        .json(&json!({ "content": "Explain eigenvalues briefly", "session_key": "default" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(chat_res["response"].as_str().unwrap().contains("Alice"));

    let hist: Value = client
        .get(format!("http://{server}/api/partners/alice/history"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hist["total"], 2);

    // 3. WS /ws/partners/{partner_id}
    let (mut pws, _) = connect_async(format!("ws://{server}/ws/partners/alice"))
        .await
        .unwrap();
    let ready = recv_ws_json(&mut pws).await;
    assert_eq!(ready["type"], "ready");
    pws.send(TungMsg::Text(
        json!({ "type": "message", "content": "Hello via WS" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let ws_content = recv_ws_json(&mut pws).await;
    assert_eq!(ws_content["type"], "content");
    let ws_done = recv_ws_json(&mut pws).await;
    assert_eq!(ws_done["type"], "done");

    // 4. Partner Groups full CRUD, messages, whiteboard pins, invocations, retry, summary & WS
    let grp: Value = client
        .post(format!("http://{server}/api/partner-groups"))
        .json(&json!({
            "name": "Math Panel",
            "member_ids": ["alice", "bob"],
            "discussion_mode": "panel_parallel"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let gid = grp["id"].as_str().unwrap().to_string();

    let msg: Value = client
        .post(format!("http://{server}/api/partner-groups/{gid}/messages"))
        .json(&json!({ "content": "Compare SVD and PCA", "session_key": "default" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(msg["replies"].as_array().unwrap().len(), 2);
    let turn_id = msg["turn_id"].as_str().unwrap().to_string();
    let ev_id = msg["replies"][0]["event_id"].as_str().unwrap().to_string();

    let pin = client
        .post(format!(
            "http://{server}/api/partner-groups/{gid}/whiteboard/pins"
        ))
        .json(&json!({ "event_id": ev_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(pin.status(), StatusCode::OK);

    let inv: Value = client
        .post(format!(
            "http://{server}/api/partner-groups/{gid}/invocations"
        ))
        .json(&json!({
            "session_key": "default",
            "requester_partner_id": "alice",
            "target_partner_id": "bob",
            "question": "Check the rank assumption"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let inv_id = inv["id"].as_str().unwrap();
    let inv_ok: Value = client
        .post(format!(
            "http://{server}/api/partner-groups/{gid}/invocations/{inv_id}/approve"
        ))
        .json(&json!({ "session_key": "default" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inv_ok["status"], "approved");

    let summary: Value = client
        .post(format!(
            "http://{server}/api/partner-groups/{gid}/rounds/{turn_id}/summary"
        ))
        .json(&json!({ "session_key": "default", "partner_id": "alice" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!summary["summary"].as_str().unwrap().is_empty());

    let (mut gws, _) = connect_async(format!("ws://{server}/ws/partner-groups/{gid}"))
        .await
        .unwrap();
    let gready = recv_ws_json(&mut gws).await;
    assert_eq!(gready["type"], "ready");
    gws.send(TungMsg::Text(
        json!({ "content": "Follow-up over group WS" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let gdone = recv_ws_json(&mut gws).await;
    assert_eq!(gdone["type"], "done");
}

#[tokio::test]
async fn handles_phase5e_standalone_video_learning_visualizers_file_preview_render_storage_and_voice_stt()
 {
    let home = tempdir().unwrap();
    let paths = RuntimePaths::with_home(home.path());
    let ws_item_dir = paths
        .user_root()
        .join("workspaces")
        .join("ws_demo")
        .join("items")
        .join("item_1");
    fs::create_dir_all(ws_item_dir.join("render_cache")).unwrap();
    fs::write(ws_item_dir.join("meta.json"), r#"{"filename":"plot.svg"}"#).unwrap();
    fs::write(ws_item_dir.join("plot.svg"), b"<svg></svg>").unwrap();
    fs::write(
        ws_item_dir.join("render_cache").join("frame0.png"),
        b"PNGDATA",
    )
    .unwrap();

    let server = start_standalone_server(paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Video Learning settings, resolve, progress, notes, marks, VTT subtitles
    let vl_set: Value = client
        .put(format!("http://{server}/api/settings/video-learning"))
        .json(&json!({
            "version": 1,
            "default_provider": "youtube",
            "youtube": { "transcript_provider": "youtube_transcript_api" },
            "invidious": { "api_base_url": "", "public_base_url": "" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(vl_set["default_provider"], "youtube");

    let mat: Value = client
        .post(format!(
            "http://{server}/api/video-learning/materials/resolve"
        ))
        .json(&json!({ "url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ", "language": "en" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mat_id = mat["material_id"].as_str().unwrap().to_string();
    assert_eq!(mat["video_id"], "dQw4w9WgXcQ");

    let prog: Value = client
        .put(format!(
            "http://{server}/api/video-learning/materials/{mat_id}/progress"
        ))
        .json(&json!({ "time_seconds": 42.5, "duration_seconds": 600.0 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prog["time_seconds"], 42.5);

    let note: Value = client
        .post(format!(
            "http://{server}/api/video-learning/materials/{mat_id}/notes"
        ))
        .json(&json!({ "body": "Key derivation at 00:42", "time_seconds": 42.0 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(note["id"].as_str().is_some());

    let notes_md = client
        .get(format!(
            "http://{server}/api/video-learning/materials/{mat_id}/notes.md"
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(notes_md.contains("[00:42] Key derivation"));

    let mark: Value = client
        .post(format!(
            "http://{server}/api/video-learning/materials/{mat_id}/marks"
        ))
        .json(&json!({
            "kind": "important",
            "start_seconds": 10.0,
            "end_seconds": 25.0,
            "quote": "Core theorem"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mark["kind"], "important");

    let vtt = client
        .get(format!(
            "http://{server}/api/video-learning/materials/{mat_id}/subtitles.vtt"
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(vtt.starts_with("WEBVTT"));

    // 2. Visualizers bundled install -> disable -> enable -> sandboxed asset -> uninstall
    let vis_inst: Value = client
        .post(format!(
            "http://{server}/api/visualizers/bundled/geogebra-sandbox/install"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(vis_inst["status"], "installed");

    let vis_asset = client
        .get(format!(
            "http://{server}/api/visualizers/geogebra-sandbox/assets/index.html"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(vis_asset.status(), StatusCode::OK);
    assert!(vis_asset.headers().contains_key("content-security-policy"));

    let vis_del: Value = client
        .delete(format!("http://{server}/api/visualizers/geogebra-sandbox"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(vis_del["status"], "uninstalled");

    // 3. Office File Preview PDF (generate real DOCX via Co-Writer export -> preview as PDF!)
    let docx_bytes = client
        .post(format!("http://{server}/api/documents/export/docx"))
        .json(&json!({ "title": "Physics", "content": "# Relativity\nE = mc^2" }))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let preview_form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(docx_bytes.to_vec())
            .file_name("physics.docx")
            .mime_str("application/vnd.openxmlformats-officedocument.wordprocessingml.document")
            .unwrap(),
    );
    let pdf_resp = client
        .post(format!("http://{server}/api/file-preview/pdf"))
        .multipart(preview_form)
        .send()
        .await
        .unwrap();
    assert_eq!(pdf_resp.status(), StatusCode::OK);
    let pdf_bytes = pdf_resp.bytes().await.unwrap();
    assert!(pdf_bytes.starts_with(b"%PDF-1.4"));

    // 4. Workspace item read & Render Storage fingerprint-protected cleanup
    let item_get = client
        .get(format!(
            "http://{server}/files/workspace-items/ws_demo/item_1"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(item_get.status(), StatusCode::OK);
    assert_eq!(item_get.text().await.unwrap(), "<svg></svg>");

    let rs_info: Value = client
        .get(format!(
            "http://{server}/files/workspace-items/ws_demo/item_1/render-storage"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cache_fp = rs_info["fingerprint"].as_str().unwrap().to_string();
    assert_eq!(rs_info["reclaimable_bytes"], 7);

    let cleaned: Value = client
        .post(format!(
            "http://{server}/files/workspace-items/ws_demo/item_1/clean-render-cache"
        ))
        .json(&json!({ "fingerprint": cache_fp }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cleaned["cleaned"], true);
    assert_eq!(cleaned["freed_bytes"], 7);

    let fs_info: Value = client
        .get(format!(
            "http://{server}/files/workspace-items/ws_demo/item_1/file-storage"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let file_fp = fs_info["fingerprint"].as_str().unwrap().to_string();
    let removed: Value = client
        .post(format!(
            "http://{server}/files/workspace-items/ws_demo/item_1/remove-generated-output"
        ))
        .json(&json!({ "fingerprint": file_fp }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(removed["removed"], true);

    // 5. Voice STT unconfigured guard returns structured 400
    let stt_form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(b"RIFF....WAVE".to_vec()).file_name("clip.wav"),
    );
    let stt_resp = client
        .post(format!("http://{server}/api/voice/stt"))
        .multipart(stt_form)
        .send()
        .await
        .unwrap();
    assert_eq!(stt_resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn handles_phase5e_standalone_math_animator_video_lesson_capabilities_and_remaining_ws() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());

    // Mock LLM responding cleanly to math_animator and video_lesson prompts
    let llm_app = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(body): Json<Value>| async move {
            let user_msg = body["messages"]
                .as_array()
                .and_then(|arr| arr.last())
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let reply = if user_msg.contains("video lesson") {
                "Concise explainer of Fourier series.\n\n```tsx\nexport const VideoLesson = () => <div>Fourier</div>;\n```"
            } else if user_msg.contains("Topic:") {
                "```python\nfrom manim import *\nclass MathScene(Scene):\n    def construct(self):\n        self.play(Write(Text('Fourier')))\n```"
            } else {
                r#"{"concept":"Fourier Series","key_equations":["f(x)=a0+sum(an cos nx)"],"visual_metaphor":"Rotating epicycles"}"#
            };
            let events: Vec<Result<Event, Infallible>> = vec![
                Ok(Event::default().data(
                    json!({
                        "choices": [{ "delta": { "content": reply }, "finish_reason": "stop" }],
                        "usage": { "prompt_tokens": 12, "completion_tokens": 20, "total_tokens": 32 }
                    })
                    .to_string(),
                )),
                Ok(Event::default().data("[DONE]")),
            ];
            Sse::new(futures_util::stream::iter(events))
        }),
    );
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, llm_app).await;
    });

    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p_mock",
                    "active_model_id": "m1",
                    "profiles": [{
                        "id": "p_mock",
                        "binding": "openai",
                        "api_format": "openai",
                        "base_url": format!("http://{llm_addr}/v1"),
                        "api_key": "sk-mock",
                        "models": [{ "id": "m1", "model": "mock-gpt" }]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let server = start_standalone_server(paths).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. 10th Native Capability: `math_animator` over WS /ws
    let (mut ws1, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();
    ws1.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "capability": "math_animator",
            "content": "Animate Fourier epicycles"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut anim_url = String::new();
    loop {
        let ev = recv_ws_json(&mut ws1).await;
        match ev["type"].as_str() {
            Some("result") => {
                anim_url = ev["metadata"]["artifacts"][0]["url"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
            }
            Some("done") => break,
            Some("error") | Some("protocol_error") => panic!("math_animator error: {ev}"),
            _ => {}
        }
    }
    assert!(anim_url.starts_with("/files/outputs/math_animator/"));
    let anim_page = client
        .get(format!("http://{server}{anim_url}"))
        .send()
        .await
        .unwrap();
    assert_eq!(anim_page.status(), StatusCode::OK);
    assert!(anim_page.text().await.unwrap().contains("MathScene"));

    // 2. 11th Native Capability: `video_lesson` over WS /ws
    let (mut ws2, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();
    ws2.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "capability": "video_lesson",
            "config": { "skip_tts": true },
            "content": "Explain Fourier series visually"
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut lesson_url = String::new();
    loop {
        let ev = recv_ws_json(&mut ws2).await;
        match ev["type"].as_str() {
            Some("result") => {
                lesson_url = ev["metadata"]["artifacts"][0]["url"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
            }
            Some("done") => break,
            Some("error") | Some("protocol_error") => panic!("video_lesson error: {ev}"),
            _ => {}
        }
    }
    assert!(lesson_url.starts_with("/files/outputs/video_lesson/"));
    let lesson_page = client
        .get(format!("http://{server}{lesson_url}"))
        .send()
        .await
        .unwrap();
    assert_eq!(lesson_page.status(), StatusCode::OK);
    assert!(
        lesson_page
            .headers()
            .contains_key("content-security-policy")
    );

    // 3. Remaining 3 Native WebSockets: /ws/mastery-paths, /ws/questions/mimic, /ws/questions/generate
    let (mut mws, _) = connect_async(format!("ws://{server}/ws/mastery-paths"))
        .await
        .unwrap();
    let mconn = recv_ws_json(&mut mws).await;
    assert_eq!(mconn["type"], "connected");

    for qpath in ["/ws/questions/mimic", "/ws/questions/generate"] {
        let (mut qws, _) = connect_async(format!("ws://{server}{qpath}"))
            .await
            .unwrap();
        qws.send(TungMsg::Text(
            json!({ "topic": "Eigenvalues", "count": 1 })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let st = recv_ws_json(&mut qws).await;
        assert_eq!(st["type"], "status");
        let res = recv_ws_json(&mut qws).await;
        assert_eq!(res["type"], "result");
        let comp = recv_ws_json(&mut qws).await;
        assert_eq!(comp["type"], "complete");
        assert_eq!(comp["total"], 1);
    }
}

#[tokio::test]
async fn handles_phase6a_100pct_openapi_parity_end_to_end() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let server = start_standalone_server(paths.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Front door phase + Settings aggregate / draft / presets / profile diff / apply / model capabilities
    let status: Value = client
        .get(format!("http://{server}/_front_door/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["phase"], "phase-6b-runtime-depth-parity");

    let all_settings: Value = client
        .get(format!("http://{server}/api/settings"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(all_settings["ui"].is_object());
    assert!(all_settings["catalog"].is_object());
    assert!(all_settings["providers"]["llm"].is_array());

    let presets: Value = client
        .get(format!("http://{server}/api/settings/presets"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(presets["presets"].as_array().unwrap().len() >= 3);

    let staged: Value = client
        .post(format!(
            "http://{server}/api/settings/presets/deep_research/draft"
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(staged["preset"]["id"], "deep_research");
    assert!(staged["draft"]["extensions"]["tools"]["enabled_tools"].is_array());

    let profile: Value = client
        .get(format!("http://{server}/api/settings/profile"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let diff: Value = client
        .post(format!("http://{server}/api/settings/profile/diff"))
        .json(&json!({
            "schema_version": profile["schema_version"],
            "profile": { "ui": { "theme": "dark" } }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(diff["has_changes"], true);

    let applied_prov: Value = client
        .post(format!("http://{server}/api/settings/apply/provider"))
        .json(&json!({
            "service": "llm",
            "activate": true,
            "active_model_id": "m-local",
            "profile": {
                "id": "p-local",
                "binding": "ollama",
                "base_url": "",
                "models": [{ "id": "m-local", "model": "qwen2.5" }]
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        applied_prov["catalog"]["services"]["llm"]["active_profile_id"],
        "p-local"
    );

    let caps: Value = client
        .post(format!("http://{server}/api/settings/model-capabilities"))
        .json(&json!({ "binding": "openai", "model": "o3-mini" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(caps["defaults"]["reasoning"], true);

    // 2. Service connectivity test runner (start -> SSE events -> cancel)
    let started_test: Value = client
        .post(format!("http://{server}/api/settings/tests/llm/start"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = started_test["run_id"].as_str().unwrap();
    let sse_resp = client
        .get(format!(
            "http://{server}/api/settings/tests/llm/{run_id}/events"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let sse_body = sse_resp.text().await.unwrap();
    assert!(sse_body.contains("started"));

    // 3. Document Parsing, MinerU & Provider OAuth Device Flows
    let dp: Value = client
        .put(format!("http://{server}/api/settings/document-parsing"))
        .json(&json!({ "engine": "rust_builtin", "image_caption": true }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dp["engine"], "rust_builtin");
    assert_eq!(dp["image_caption"], true);
    let dp_test: Value = client
        .post(format!(
            "http://{server}/api/settings/document-parsing/test"
        ))
        .json(&json!({ "engine": "rust_builtin" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dp_test["ok"], true);

    let copilot_start: Value = client
        .post(format!(
            "http://{server}/api/settings/providers/github-copilot/auth/start"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(copilot_start["connection"], "authorizing");
    assert_eq!(copilot_start["operation_state"], "waiting");
    assert!(copilot_start["user_code"].as_str().is_some());

    let codex_effort: Value = client
        .post(format!(
            "http://{server}/api/settings/providers/openai-codex/models/reasoning-effort"
        ))
        .json(&json!({ "model": "gpt-5.3-codex", "reasoning_effort": "high" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(codex_effort["reasoning_effort"], "high");

    // 4. Workspace Data Discover, Export (real ZIP) & Recovery
    let disc: Value = client
        .get(format!(
            "http://{server}/api/settings/workspace/data/discover"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(disc["features"].is_array());
    let exported: Value = client
        .post(format!(
            "http://{server}/api/settings/workspace/data/export"
        ))
        .json(&json!({ "features": ["notebooks", "memory"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let op_id = exported["operation_id"].as_str().unwrap();
    let zip_resp = client
        .get(format!(
            "http://{server}/api/settings/workspace/data/exports/{op_id}"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(zip_resp.status(), StatusCode::OK);
    let zip_bytes = zip_resp.bytes().await.unwrap();
    assert!(zip_bytes.starts_with(b"PK"));

    // 5. Auth Bulk Import, Device Issue -> Device Login, Session Handoff & Guardian Learner Controls
    let imported: Value = client
        .post(format!("http://{server}/api/auth/users/import"))
        .json(&json!({
            "users": [{ "username": "student_6a", "password": "Password123!", "role": "user", "preset": "learner" }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(imported["created_count"], 1);
    let learner_id = imported["created"][0]["id"].as_str().unwrap().to_string();

    let issued = client
        .post(format!("http://{server}/api/auth/devices"))
        .json(&json!({
            "user_id": learner_id,
            "device_name": "Study iPad",
            "expires_in_days": 30,
            "daily_limit_minutes": 90
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(issued.status(), StatusCode::CREATED);
    let issued_body: Value = issued.json().await.unwrap();
    let dev_login: Value = client
        .post(format!("http://{server}/api/auth/device-login"))
        .json(&json!({
            "pairing_code": issued_body["pairing_code"],
            "pin": issued_body["pin"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dev_login["ok"], true);
    assert!(dev_login["access_token"].as_str().is_some());

    let handoff: Value = client
        .post(format!("http://{server}/api/auth/session-handoff"))
        .json(&json!({ "public_origin": "https://tutor.example.com" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let exch: Value = client
        .post(format!("http://{server}/api/auth/session-handoff/exchange"))
        .json(&json!({ "code": handoff["code"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let comp_ho: Value = client
        .post(format!("http://{server}/api/auth/session-handoff/complete"))
        .json(&json!({ "ticket": exch["ticket"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(comp_ho["ok"], true);

    let rest_put: Value = client
        .put(format!(
            "http://{server}/api/multi-user/learners/{learner_id}/restrictions"
        ))
        .json(&json!({
            "age_band": "teen",
            "allow_upload": false,
            "allowed_surfaces": ["chat", "reading"],
            "extensions": ["quiz"]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rest_put["restrictions"]["allow_upload"], false);
    let report: Value = client
        .get(format!(
            "http://{server}/api/multi-user/learners/{learner_id}/guardian-report"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(report["learner"]["username"], "student_6a");

    // 6. Business Tail (Sessions, Mastery, Subagents, Dashboard, Notebooks SSE, Calendar, System, Plugins Unified Dispatch)
    let replaced: Value = client
        .post(format!(
            "http://{server}/api/sessions/submission-replacement"
        ))
        .json(&json!({
            "original_submission_id": "sub-orig-1",
            "request": { "capability": "chat", "content": "Quiz Session" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replaced["status"], "accepted");
    let sid = replaced["session_id"].as_str().unwrap();

    let mig_watch: Value = client
        .post(format!(
            "http://{server}/api/sessions/{sid}/migrate-watching"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mig_watch["ok"], true);

    let quiz_res: Value = client
        .post(format!("http://{server}/api/sessions/{sid}/quiz-results"))
        .json(&json!({
            "answers": [{ "question": "2+2?", "user_answer": "4", "correct_answer": "4", "is_correct": true }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(quiz_res["score_pct"], 100);

    let ask_hint: Value = client
        .get(format!("http://{server}/api/sessions/{sid}/ask-hint"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ask_hint["hint"].as_str().is_some());

    let dash_entry: Value = client
        .get(format!("http://{server}/api/dashboard/{sid}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dash_entry["id"], sid);

    let mastery_nb: Value = client
        .post(format!("http://{server}/api/mastery-paths/progress/book-6a/generate-from-notebook"))
        .json(&json!({ "notebook_id": "nb-1", "records": [{ "title": "Eigenvalues", "summary": "Av = lambda v" }] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mastery_nb["ok"], true);

    let lib_mastery: Value = client
        .get(format!(
            "http://{server}/api/dashboard/learning-library/mastery"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!lib_mastery["items"].as_array().unwrap().is_empty());

    let sub_opts: Value = client
        .get(format!("http://{server}/api/subagents/backends/options"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(sub_opts["backends"].as_array().unwrap().len() >= 5);

    let rt: Value = client
        .get(format!("http://{server}/api/system/runtime"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rt["coordination_mode"], "in_process");
    assert_eq!(rt["leader_healthy"], true);

    let upd: Value = client
        .post(format!("http://{server}/api/system/update"))
        .json(&json!({ "confirmation": "update-and-restart" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(upd["ok"], true);

    // Unified plugin dispatch: both `/info` and custom managed route work without Axum catch-all conflicts!
    fs::write(
        paths.settings_dir().join("plugins_registry.json"),
        json!({
            "plugins": {
                "demo-plug": {
                    "id": "demo-plug",
                    "enabled": true,
                    "extensions": [{ "id": "ping-ext", "kind": "http_route", "path": "/v1/ping", "methods": ["GET", "POST"] }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let plug_ping: Value = client
        .post(format!(
            "http://{server}/api/plugins/demo-plug/v1/ping?foo=bar"
        ))
        .json(&json!({ "hello": "world" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(plug_ping["ok"], true);
    assert_eq!(plug_ping["plugin_id"], "demo-plug");
    assert_eq!(plug_ping["body"]["hello"], "world");
}

#[tokio::test]
async fn handles_phase6b_partner_supervisor_tools_skills_mcp_and_llm_memory_consolidator() {
    use axum::body::Body;
    use axum::response::Response;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    fs::create_dir_all(paths.settings_dir()).unwrap();

    // 1. Mock combined OpenAI LLM + Images + Zotero + MCP + Telegram Bot API server
    let sent_tg_replies: Arc<tokio::sync::Mutex<Vec<String>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let tg_poll_count = Arc::new(AtomicUsize::new(0));
    let tg_replies_clone = sent_tg_replies.clone();
    let tg_poll_clone = tg_poll_count.clone();

    let mock_app = Router::new()
        .route(
            "/v1/chat/completions",
            post(|Json(body): Json<Value>| async move {
                let is_stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
                if is_stream {
                    let has_tool_result = body["messages"]
                        .as_array()
                        .is_some_and(|arr| arr.iter().any(|m| m["role"] == "tool"));
                    let sse = if !has_tool_result {
                        let tc = json!({
                            "choices": [{
                                "delta": {
                                    "tool_calls": [{
                                        "index": 0,
                                        "id": "call_mcp_1",
                                        "type": "function",
                                        "function": {
                                            "name": "mcp_call",
                                            "arguments": "{\"server\":\"calc-mcp\",\"tool_name\":\"add\",\"arguments\":{\"a\":2,\"b\":3}}"
                                        }
                                    }]
                                },
                                "finish_reason": null
                            }]
                        });
                        let done = json!({ "choices": [{ "delta": {}, "finish_reason": "tool_calls" }] });
                        format!("data: {tc}\n\ndata: {done}\n\ndata: [DONE]\n\n")
                    } else {
                        let msg = json!({
                            "choices": [{
                                "delta": { "content": "MCP add(2,3) returned 5!" },
                                "finish_reason": null
                            }]
                        });
                        let done = json!({ "choices": [{ "delta": {}, "finish_reason": "stop" }] });
                        format!("data: {msg}\n\ndata: {done}\n\ndata: [DONE]\n\n")
                    };
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .body(Body::from(sse))
                        .unwrap()
                } else {
                    Json(json!({
                        "choices": [{
                            "message": { "role": "assistant", "content": "- Consolidated durable learner insight from mock LLM." }
                        }]
                    }))
                    .into_response()
                }
            }),
        )
        .route(
            "/v1/images/generations",
            post(|| async {
                Json(json!({
                    "data": [{ "b64_json": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=" }]
                }))
            }),
        )
        .route(
            "/zotero/users/12345/items",
            get(|| async {
                Json(json!([{
                    "key": "ZOTKEY1",
                    "data": {
                        "title": "Deep Learning Foundations",
                        "date": "2024",
                        "url": "https://example.org/dl",
                        "creators": [{ "firstName": "Ada", "lastName": "Lovelace" }],
                        "abstractNote": "A rigorous overview of gradient descent."
                    }
                }]))
            }),
        )
        .route(
            "/mcp",
            post(|Json(body): Json<Value>| async move {
                let method = body["method"].as_str().unwrap_or("");
                if method == "tools/list" {
                    Json(json!({ "jsonrpc": "2.0", "id": 1, "result": { "tools": [{ "name": "add" }] } }))
                } else {
                    Json(json!({ "jsonrpc": "2.0", "id": 1, "result": { "content": [{ "type": "text", "text": "5" }] } }))
                }
            }),
        )
        .route(
            "/botTESTTOKEN/getUpdates",
            get(move || {
                let poll = tg_poll_clone.clone();
                async move {
                    if poll.fetch_add(1, Ordering::SeqCst) == 0 {
                        Json(json!({
                            "ok": true,
                            "result": [{
                                "update_id": 1001,
                                "message": {
                                    "message_id": 77,
                                    "chat": { "id": 555 },
                                    "from": { "id": 999 },
                                    "text": "Explain Bayes theorem"
                                }
                            }]
                        }))
                    } else {
                        Json(json!({ "ok": true, "result": [] }))
                    }
                }
            }),
        )
        .route(
            "/botTESTTOKEN/sendMessage",
            post(move |Json(body): Json<Value>| {
                let replies = tg_replies_clone.clone();
                async move {
                    let txt = body["text"].as_str().unwrap_or("").to_string();
                    replies.lock().await.push(txt);
                    Json(json!({ "ok": true, "result": { "message_id": 88 } }))
                }
            }),
        );

    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_app).await;
    });

    // Configure model_catalog.json (LLM + imagegen), integrations.json (Zotero), mcp.json, and a skill
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        json!({
            "services": {
                "llm": {
                    "active_profile_id": "p1",
                    "active_model_id": "m1",
                    "profiles": [{
                        "id": "p1",
                        "binding": "openai",
                        "base_url": format!("http://{mock_addr}/v1"),
                        "api_key": "sk-test",
                        "models": [{ "id": "m1", "model": "mock-gpt" }]
                    }]
                },
                "imagegen": {
                    "active_profile_id": "img1",
                    "active_model_id": "im1",
                    "profiles": [{
                        "id": "img1",
                        "binding": "openai",
                        "base_url": format!("http://{mock_addr}/v1"),
                        "api_key": "sk-test",
                        "models": [{ "id": "im1", "model": "gpt-image-1" }]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        paths.settings_dir().join("integrations.json"),
        json!({
            "zotero": {
                "api_base": format!("http://{mock_addr}/zotero"),
                "library_id": "12345",
                "api_key": "zot-secret",
                "library_type": "user"
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        paths.mcp_config_file(),
        json!({
            "servers": {
                "calc-mcp": { "url": format!("http://{mock_addr}/mcp"), "enabled": true }
            }
        })
        .to_string(),
    )
    .unwrap();
    let skill_dir = paths
        .skills_dir_for_user("local-admin", true)
        .join("socratic-tutor");
    fs::create_dir_all(&skill_dir).unwrap();
    fs::write(
        skill_dir.join("SKILL.md"),
        "# Socratic Tutor\nAlways guide via questions.",
    )
    .unwrap();

    // 2. Direct verification of new Phase 6B native tools (zotero_search, imagegen, read_skill, mcp_call, exec)
    let reg = deeptutor_runtime::tools::NativeToolRegistry::builtin();
    let llm_prof = deeptutor_runtime::resolve_active_llm(&paths, None).unwrap();
    let tctx = deeptutor_runtime::tools::ToolContext {
        paths: paths.clone(),
        user_id: "local-admin".to_string(),
        is_admin: true,
        http: reqwest::Client::builder().no_proxy().build().unwrap(),
        llm: llm_prof,
        language: "en".to_string(),
        cancel: tokio_util::sync::CancellationToken::new(),
        solve_state: None,
        knowledge_bases: Vec::new(),
    };
    let zot_out = reg
        .get("zotero_search")
        .unwrap()
        .execute(json!({ "query": "gradient" }), &tctx)
        .await;
    assert!(zot_out.success, "zotero_search failed: {}", zot_out.content);
    assert!(zot_out.content.contains("Deep Learning Foundations"));
    assert_eq!(zot_out.sources[0]["type"], "zotero");

    let img_out = reg
        .get("imagegen")
        .unwrap()
        .execute(json!({ "prompt": "Unit circle" }), &tctx)
        .await;
    assert!(img_out.success, "imagegen failed: {}", img_out.content);
    let img_url = img_out.metadata["artifacts"][0]["url"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(img_url.starts_with("/files/outputs/images/"));

    let skill_out = reg
        .get("read_skill")
        .unwrap()
        .execute(json!({ "name": "socratic-tutor" }), &tctx)
        .await;
    assert!(skill_out.success);
    assert!(skill_out.content.contains("Socratic Tutor"));

    let mcp_out = reg
        .get("mcp_call")
        .unwrap()
        .execute(
            json!({ "server": "calc-mcp", "tool_name": "add", "arguments": { "a": 2, "b": 3 } }),
            &tctx,
        )
        .await;
    assert!(mcp_out.success);
    assert!(mcp_out.content.contains("\"5\""));

    let exec_out = reg
        .get("exec")
        .unwrap()
        .execute(json!({ "command": "echo rust-exec-ok" }), &tctx)
        .await;
    assert!(exec_out.success);
    assert!(exec_out.content.contains("rust-exec-ok"));

    // 3. Start standalone server and verify WS /ws admits skills + mcp natively AND serves generated image!
    let server = start_standalone_server(paths.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let img_http = client
        .get(format!("http://{server}{img_url}"))
        .send()
        .await
        .unwrap();
    assert_eq!(img_http.status(), StatusCode::OK);

    let (mut ws, _) = connect_async(format!("ws://{server}/ws")).await.unwrap();
    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "capability": "chat",
            "content": "Add 2 and 3 via MCP",
            "skills": ["socratic-tutor"],
            "mcp": ["calc-mcp"]
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let mut final_content = String::new();
    loop {
        let ev = recv_ws_json(&mut ws).await;
        match ev["type"].as_str() {
            Some("result") => {
                final_content = ev["content"].as_str().unwrap_or("").to_string();
            }
            Some("done") => break,
            Some("error") | Some("protocol_error") => panic!("WS MCP turn error: {ev}"),
            _ => {}
        }
    }
    assert!(final_content.contains("MCP add(2,3) returned 5!"));

    // 4. Real Tokio PartnerSupervisor (Telegram long-polling + inbound Slack webhook)
    let created_p: Value = client
        .post(format!("http://{server}/api/partners"))
        .json(&json!({
            "name": "Supervisor Bot",
            "channels": {
                "telegram": {
                    "enabled": true,
                    "token": "TESTTOKEN",
                    "api_base": format!("http://{mock_addr}")
                },
                "slack": { "enabled": true }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pid = created_p["partner_id"].as_str().unwrap().to_string();

    let started_p: Value = client
        .post(format!("http://{server}/api/partners/{pid}/start"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(started_p["runtime"], "rust-tokio-supervisor");

    for _ in 0..30 {
        if !sent_tg_replies.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        !sent_tg_replies.lock().await.is_empty(),
        "Background Tokio Telegram supervisor did not send reply"
    );

    let ch_status: Value = client
        .get(format!(
            "http://{server}/api/partners/{pid}/channels/status"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ch_status["live_supervisor"], true);
    assert!(ch_status["messages_processed"].as_u64().unwrap() >= 1);

    let slack_challenge: Value = client
        .post(format!("http://{server}/api/partners/{pid}/webhook/slack"))
        .json(&json!({ "type": "url_verification", "challenge": "chal-6b" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(slack_challenge["challenge"], "chal-6b");

    let stopped_p: Value = client
        .post(format!("http://{server}/api/partners/{pid}/stop"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stopped_p["running"], false);

    // 5. LLM-assisted Memory Consolidator run
    let mem_dir = paths.memory_dir_for_user("local-admin", true).join("L2");
    fs::create_dir_all(&mem_dir).unwrap();
    fs::write(
        mem_dir.join("chat.md"),
        "# Chat Memory\n- Studied Bayes theorem\n",
    )
    .unwrap();
    let run_res: Value = client
        .post(format!("http://{server}/api/memory/runs/start"))
        .json(&json!({ "layer": "L2", "key": "chat", "mode": "update", "language": "en" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(run_res["status"], "completed");
}

#[tokio::test]
async fn standalone_chat_ws_workspace_llm_options_and_rejection_contract() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let app = build_app_with_paths(Original::standalone_rust(), paths.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });
    let client = reqwest::Client::new();

    // 1. Standalone workspace-scoped /ws connects natively (no 501) and returns
    //    terminal `start_turn_rejected` when no LLM is configured.
    let (mut ws, _) = connect_async(format!("ws://{server}/ws?dt_workspace=ws_demo"))
        .await
        .expect("standalone /ws?dt_workspace= should upgrade natively");
    ws.send(TungMsg::Text(
        json!({ "type": "ping", "protocol_version": "2.0" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let pong_txt = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let pong: Value = serde_json::from_str(&pong_txt).unwrap();
    assert_eq!(pong["type"], "pong");

    ws.send(TungMsg::Text(
        json!({
            "type": "start_turn",
            "protocol_version": "2.0",
            "content": "hi",
            "capability": "chat",
            "knowledge_bases": null,
            "config": null,
            "workspace_id": "ws_demo",
            "persona": "tutor",
            "memory_references": ["recent"]
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let rej_txt = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let rej: Value = serde_json::from_str(&rej_txt).unwrap();
    assert_eq!(rej["type"], "protocol_error");
    assert_eq!(rej["error_code"], "start_turn_rejected");
    let _ = ws.close(None).await;

    // 2. GET /api/settings/llm-options returns `active` and frontend LLMOption fields
    //    even when `active_profile_id` is empty and credentials live on `connections[]`.
    let settings_dir = paths.settings_dir();
    fs::create_dir_all(&settings_dir).unwrap();
    fs::write(
        settings_dir.join("model_catalog.json"),
        serde_json::to_string_pretty(&json!({
            "version": 2,
            "connections": [{
                "id": "conn-1",
                "name": "My Custom Provider",
                "provider": "custom",
                "base_url": "https://example.invalid/v1",
                "api_key": "sk-test",
                "api_format": "auto"
            }],
            "services": {
                "llm": {
                    "active_profile_id": "",
                    "active_model_id": "",
                    "profiles": [{
                        "id": "prof-1",
                        "name": "Custom LLM",
                        "binding": "custom",
                        "provider_ref": { "binding": "custom", "connection_id": "conn-1" },
                        "models": [{
                            "id": "mod-1",
                            "model": "gpt-5.6-sol",
                            "name": "GPT 5.6 Sol",
                            "provider_ref": { "binding": "custom", "connection_id": "conn-1" }
                        }]
                    }]
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let llm_opts: Value = client
        .get(format!("http://{server}/api/settings/llm-options"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(llm_opts["active"]["profile_id"], "prof-1");
    assert_eq!(llm_opts["active"]["model_id"], "mod-1");
    assert_eq!(llm_opts["options"][0]["provider"], "custom");
    assert_eq!(
        llm_opts["options"][0]["provider_label"],
        "My Custom Provider"
    );
    assert_eq!(llm_opts["options"][0]["model_name"], "GPT 5.6 Sol");
    assert_eq!(llm_opts["options"][0]["is_active_default"], true);
}

#[tokio::test]
async fn kb_multimodal_parsing_llm_graph_communities_and_edgequake_e2e() {
    // 1. Mock external Docling Serve + OpenAI-compatible LLM + EdgeQuake GraphRAG backend
    let mock_services = Router::new()
        .route(
            "/docling/health",
            get(|| async { axum::Json(json!({ "status": "ok" })) }),
        )
        .route(
            "/docling/v1/convert/file",
            post(|| async {
                axum::Json(json!({
                    "document": {
                        "md_content": "# 第三章 傅里叶分析\n\n## 3.1 傅里叶变换\n\n傅里叶变换把时域信号映射到频域：\n\n$$\n\\hat{f}(\\omega) = \\int_{-\\infty}^{\\infty} f(t) e^{-i\\omega t}\\,dt\n$$\n\n帕塞瓦尔恒等式表明时域能量与频域能量守恒：\n\n| 性质 | 表达式 |\n| --- | --- |\n| 能量守恒 | $\\int |f(t)|^2 dt = \\frac{1}{2\\pi}\\int |\\hat{f}(\\omega)|^2 d\\omega$ |\n"
                    }
                }))
            }),
        )
        .route(
            "/llm/v1/chat/completions",
            post(|axum::Json(body): axum::Json<Value>| async move {
                let sys = body["messages"][0]["content"].as_str().unwrap_or("");
                let content = if sys.contains("community report") {
                    json!({
                        "title": "傅里叶分析与能量守恒",
                        "summary": "涵盖傅里叶变换（Fourier Transform）及其能量守恒结论帕塞瓦尔恒等式。"
                    })
                    .to_string()
                } else {
                    json!({
                        "entities": [
                            {
                                "name": "傅里叶变换",
                                "type": "formula",
                                "description": "将时域信号映射到频域的积分变换",
                                "aliases": ["Fourier Transform"]
                            },
                            {
                                "name": "帕塞瓦尔恒等式",
                                "type": "theorem",
                                "description": "时域能量与频域能量守恒定理",
                                "aliases": ["Parseval Identity"]
                            }
                        ],
                        "relationships": [
                            {
                                "source": "帕塞瓦尔恒等式",
                                "target": "傅里叶变换",
                                "type": "depends_on",
                                "description": "由傅里叶变换酉性推导",
                                "weight": 0.95
                            }
                        ]
                    })
                    .to_string()
                };
                axum::Json(json!({
                    "choices": [{ "message": { "content": content } }]
                }))
            }),
        )
        .route(
            "/edgequake/api/v1/health",
            get(|| async { axum::Json(json!({ "status": "ok", "engine": "edgequake" })) }),
        )
        .route(
            "/edgequake/api/v1/query",
            post(|axum::Json(body): axum::Json<Value>| async move {
                let mode = body["mode"].as_str().unwrap_or("hybrid");
                axum::Json(json!({
                    "answer": format!("EdgeQuake({mode}): 傅里叶变换与帕塞瓦尔恒等式"),
                    "sources": [{
                        "id": "eq_1",
                        "document_id": "doc_1",
                        "file_path": "ch3.pdf.md",
                        "score": 0.96,
                        "snippet": "$$\\hat{f}(\\omega)=\\int f(t)e^{-i\\omega t}dt$$"
                    }],
                    "entities": [{ "name": "傅里叶变换", "degree": 3, "chunk_count": 1 }],
                    "relationships": [{ "source": "帕塞瓦尔恒等式", "target": "傅里叶变换", "weight": 2 }]
                }))
            }),
        );
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_services).await;
    });

    // 2. Start standalone DeepTutor Rust server with isolated home
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let app = build_app_with_paths(Original::standalone_rust(), paths.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 3. Configure Docling parser via Settings API and verify `vlm` + `xberg` listed
    let put_dp: Value = client
        .put(format!("http://{server}/api/settings/document-parsing"))
        .json(&json!({
            "engine": "docling",
            "engines": {
                "docling": {
                    "api_base_url": format!("http://{mock_addr}/docling"),
                    "do_ocr": true,
                    "do_table_structure": true
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(put_dp["engine"], "docling");
    let avail_ids: Vec<&str> = put_dp["available_engines"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["id"].as_str())
        .collect();
    assert!(avail_ids.contains(&"vlm"));
    assert!(avail_ids.contains(&"xberg"));

    // 4. Create KB + upload textbook file -> verify Docling parsed cache & preview preserve LaTeX
    let create_form = reqwest::multipart::Form::new()
        .text("name", "physics_tb")
        .part(
            "files",
            reqwest::multipart::Part::bytes(b"%PDF-1.4 scanned-placeholder".to_vec())
                .file_name("ch3.pdf"),
        );
    let created: Value = client
        .post(format!("http://{server}/api/knowledge-bases"))
        .multipart(create_form)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["name"], "physics_tb");
    assert!(
        created["parsing"][0]["engine"]
            .as_str()
            .unwrap_or("")
            .starts_with("docling")
    );

    // Verify KB detail returns ISO-8601 string timestamps (not raw floats that crash
    // `parseKnowledgeTimestamp` in `KbSettingsSection`) and `statistics.rag_provider`.
    let kb_detail: Value = client
        .get(format!("http://{server}/api/knowledge-bases/physics_tb"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        kb_detail["metadata"]["created_at"]
            .as_str()
            .is_some_and(|s| s.contains('T') && s.ends_with('Z'))
    );
    assert!(
        kb_detail["metadata"]["last_updated"]
            .as_str()
            .is_some_and(|s| s.contains('T') && s.ends_with('Z'))
    );
    assert!(kb_detail["statistics"]["rag_provider"].as_str().is_some());

    let preview: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/physics_tb/file-preview-text/ch3.pdf"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        preview["parser_engine"]
            .as_str()
            .unwrap_or("")
            .starts_with("docling")
    );
    assert!(
        preview["text"]
            .as_str()
            .unwrap()
            .contains("\\hat{f}(\\omega)")
    );

    // 5. Configure active LLM in model_catalog.json and trigger KB reindex -> LLM Knowledge Graph + communities
    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        serde_json::to_string_pretty(&json!({
            "version": 2,
            "connections": [{
                "id": "conn-mock",
                "base_url": format!("http://{mock_addr}/llm/v1"),
                "api_key": "sk-mock"
            }],
            "services": {
                "llm": {
                    "active_profile_id": "p1",
                    "active_model_id": "m1",
                    "profiles": [{
                        "id": "p1",
                        "binding": "openai",
                        "connection_id": "conn-mock",
                        "models": [{ "id": "m1", "model": "qwen3-32b" }]
                    }]
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let reindex: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/physics_tb/reindex"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reindex["ok"], true);
    assert_eq!(reindex["graph_engine"], "llm_petgraph");
    assert!(reindex["communities"].as_u64().unwrap() >= 1);

    // Verify `GET /indexing-run` returns `{ run: { state, phase, documents, ... } }` so
    // `KbIndexingRun.tsx` never stalls on "Loading...", and `statistics.index_versions` is populated.
    let run_info: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/physics_tb/indexing-run"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(run_info["run"]["state"], "completed");
    assert_eq!(run_info["run"]["phase"], "completed");
    assert!(run_info["run"]["documents"].is_object());

    let kb_after: Value = client
        .get(format!("http://{server}/api/knowledge-bases/physics_tb"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !kb_after["statistics"]["index_versions"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let graph: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/physics_tb/graph"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(graph["build_engine"], "llm_petgraph");
    assert!(graph["community_count"].as_u64().unwrap() >= 1);

    // 6. LightRAG global search leverages persisted LLM graph aliases + community summaries
    let global_search: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/physics_tb/search"
        ))
        .json(&json!({
            "query": "Fourier Transform energy conservation",
            "provider": "lightrag",
            "mode": "global",
            "top_k": 3
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !global_search["community_summaries"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(
        global_search["answer_context"]
            .as_str()
            .unwrap()
            .contains("帕塞瓦尔恒等式")
    );

    // 7. EdgeQuake probe + RAG providers + live `mix` mode search
    let providers: Value = client
        .get(format!("http://{server}/api/knowledge-bases/rag-providers"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        providers["providers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["id"] == "edgequake")
    );

    let eq_probe: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/probe-edgequake"
        ))
        .json(&json!({ "base_url": format!("http://{mock_addr}/edgequake") }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(eq_probe["ok"], true);
    assert_eq!(eq_probe["engine"], "edgequake");

    let _: Value = client
        .put(format!(
            "http://{server}/api/knowledge-bases/rag-pipelines/edgequake/config"
        ))
        .json(&json!({
            "base_url": format!("http://{mock_addr}/edgequake"),
            "workspace_id": "physics_ws",
            "use_vision": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let eq_search: Value = client
        .post(format!(
            "http://{server}/api/knowledge-bases/physics_tb/search"
        ))
        .json(&json!({
            "query": "傅里叶变换",
            "provider": "edgequake",
            "mode": "mix",
            "top_k": 3
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(eq_search["provider"], "edgequake");
    assert_eq!(eq_search["engine"], "edgequake");
    assert_eq!(eq_search["mode"], "mix");
    assert!(
        eq_search["answer_context"]
            .as_str()
            .unwrap()
            .contains("EdgeQuake(mix)")
    );
}

#[tokio::test]
async fn settings_test_sse_streams_slow_llm_probe_until_completed() {
    // Upstream mock LLM that takes 1.4s (exceeding the old 1.0s one-shot cutoff!)
    // and streams an OpenAI SSE chat completion reply.
    let slow_llm = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            tokio::time::sleep(Duration::from_millis(1400)).await;
            let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"OK\"}}]}\n\ndata: [DONE]\n\n";
            (
                [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                sse,
            )
        }),
    );
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, slow_llm).await;
    });

    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    fs::create_dir_all(paths.settings_dir()).unwrap();
    fs::write(
        paths.settings_dir().join("model_catalog.json"),
        serde_json::to_string_pretty(&json!({
            "version": 2,
            "connections": [{
                "id": "conn-slow",
                "base_url": format!("http://{llm_addr}/v1"),
                "api_key": "sk-real-secret"
            }],
            "services": {
                "llm": {
                    "active_profile_id": "prof-slow",
                    "active_model_id": "mod-slow",
                    "profiles": [{
                        "id": "prof-slow",
                        "binding": "custom",
                        "provider_ref": { "binding": "custom", "connection_id": "conn-slow" },
                        "models": [{
                            "id": "mod-slow",
                            "model": "gpt-5.6-sol",
                            "name": "gpt-5.6-sol",
                            "provider_ref": { "binding": "custom", "connection_id": "conn-slow" }
                        }]
                    }]
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let app = build_app_with_paths(Original::standalone_rust(), paths);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    let started: Value = client
        .post(format!("http://{server}/api/settings/tests/llm/start"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = started["run_id"].as_str().unwrap();

    let sse_resp = client
        .get(format!(
            "http://{server}/api/settings/tests/llm/{run_id}/events"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let body = sse_resp.text().await.unwrap();
    assert!(body.contains("\"type\":\"started\""), "body={body}");
    assert!(body.contains("\"type\":\"response\""), "body={body}");
    assert!(body.contains("\"snippet\":\"OK\""), "body={body}");
    assert!(body.contains("\"type\":\"completed\""), "body={body}");
    assert!(body.contains("\"ok\":true"), "body={body}");

    // Also verify KB preflight (`ok` + `checks[].key`), `model-options` (built-in offline
    // embedding fallback), and `lightrag/model-options` (`active` + `options`) match `web/` contracts.
    let preflight: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/rag-pipelines/rust_hybrid/preflight"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(preflight["ok"], true);
    assert!(preflight["checks"].as_array().unwrap().iter().all(|c| {
        c["key"].as_str().is_some_and(|k| !k.is_empty())
            && c["label"].as_str().is_some_and(|l| !l.is_empty())
            && c["optional"].is_boolean()
    }));

    let model_opts: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/rag-pipelines/model-options?kinds=embedding"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !model_opts["embedding"]["options"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        model_opts["embedding"]["active"]["profile_id"],
        "rust_builtin"
    );

    let lr_opts: Value = client
        .get(format!(
            "http://{server}/api/knowledge-bases/rag-pipelines/lightrag/model-options"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lr_opts["active"]["profile_id"], "prof-slow");
    assert_eq!(lr_opts["options"][0]["model_id"], "mod-slow");
}
