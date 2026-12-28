use std::collections::HashMap;
use std::fs;
use std::sync::Arc;

use axum::Router;
use axum::extract::State;
use axum::http::header;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::post;
use deeptutor_config::RuntimePaths;
use deeptutor_rag::index::{HybridRagIndex, normalize_kb_ref_name};
use deeptutor_runtime::llm_config::{
    AdmissionDecision, ResolvedLlmProfile, check_native_admission_for_user,
};
use deeptutor_runtime::protocol::{StartTurnPayload, StreamEventType};
use deeptutor_runtime::{RegenerateOutcome, TurnCoordinator};
use deeptutor_store::{SqliteSessionStore, db_path_for_user};
use serde_json::{Map, Value, json};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

#[derive(Clone, Default)]
struct MockLlmCapture {
    requests: Arc<Mutex<Vec<Value>>>,
}

async fn mock_chat_completions(
    State(cap): State<MockLlmCapture>,
    Json(body): Json<Value>,
) -> Response {
    cap.requests.lock().await.push(body);
    let sse = concat!(
        "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"已检测到教材：【1】人教版·高中英语必修+第一册.pdf\"},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":180,\"completion_tokens\":25,\"total_tokens\":205}}\n\n",
        "data: [DONE]\n\n"
    );
    (
        [(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")],
        sse,
    )
        .into_response()
}

async fn spawn_mock_openai() -> (String, MockLlmCapture) {
    let cap = MockLlmCapture::default();
    let app = Router::new()
        .route("/v1/chat/completions", post(mock_chat_completions))
        .with_state(cap.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/v1"), cap)
}

#[test]
fn normalizes_qualified_kb_reference_prefixes() {
    assert_eq!(normalize_kb_ref_name("英语教材"), "英语教材");
    assert_eq!(normalize_kb_ref_name("admin:kb:英语教材"), "英语教材");
    assert_eq!(normalize_kb_ref_name("user:kb:英语教材"), "英语教材");
    assert_eq!(normalize_kb_ref_name("account:kb:英语教材"), "英语教材");
    assert_eq!(
        normalize_kb_ref_name("workspace:ws_math:kb:高等数学"),
        "高等数学"
    );
}

#[tokio::test]
async fn kb_chat_auto_rag_persists_kb_prefs_and_regenerates_natively() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let user_id = "local-admin";
    let is_admin = true;

    // 1. Build a real Chinese-named KB with indexed content in SQLite.
    let kb_name = "英语教材";
    let kb_dir = paths
        .knowledge_bases_dir_for_user(user_id, is_admin)
        .join(kb_name);
    fs::create_dir_all(kb_dir.join("raw")).unwrap();
    fs::write(
        kb_dir.join("metadata.json"),
        json!({ "name": kb_name, "type": "standard", "rag_provider": "rust_hybrid" }).to_string(),
    )
    .unwrap();
    let pdf_md = "# 普通高中教科书 英语 必修 第一册\n\nUnit 1 Teenage Life: freshman challenge and high school English study guide.\n";
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let index = HybridRagIndex::open_for_kb(&kb_dir).unwrap();
    index
        .ingest_text(
            "raw/【1】人教版·高中英语必修+第一册.pdf",
            "【1】人教版·高中英语必修+第一册.pdf",
            "hash_demo_001",
            "parsed:deeptutor-docs/pdf_oxide",
            pdf_md,
            &http,
            None,
        )
        .await
        .unwrap();

    // 2. Write active LLM model_catalog.json pointing to local non-tool-calling OpenAI mock.
    let (base_url, capture) = spawn_mock_openai().await;
    let settings_dir = paths.settings_dir();
    fs::create_dir_all(&settings_dir).unwrap();
    fs::write(
        settings_dir.join("model_catalog.json"),
        json!({
            "version": 2,
            "services": {
                "llm": {
                    "active_profile_id": "p1",
                    "active_model_id": "m1",
                    "profiles": [{
                        "id": "p1",
                        "binding": "custom",
                        "base_url": base_url,
                        "api_key": "sk-test",
                        "models": [{ "id": "m1", "model": "gpt-5.6-sol" }]
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let profile = ResolvedLlmProfile {
        binding: "custom".to_string(),
        api_format: "auto".to_string(),
        base_url,
        api_key: "sk-test".to_string(),
        model: "gpt-5.6-sol".to_string(),
        extra_headers: HashMap::new(),
    };

    // 3. Admission accepts qualified KB ref `admin:kb:英语教材`.
    let payload = StartTurnPayload {
        content: "目前上传了几个教材？教材具体名称是什么？".to_string(),
        capability: Some("chat".to_string()),
        knowledge_bases: vec!["admin:kb:英语教材".to_string()],
        persist_user_message: true,
        ..Default::default()
    };
    assert_eq!(
        check_native_admission_for_user(&payload, Some(&profile), &paths, user_id, is_admin),
        AdmissionDecision::NativeRust
    );

    // 4. Execute native turn and verify Auto-RAG context + Sources + preference persistence.
    let coordinator = TurnCoordinator::new();
    let (session_id, turn_id) = coordinator
        .start_native_chat_turn(
            paths.clone(),
            user_id.to_string(),
            is_admin,
            payload,
            profile,
        )
        .await
        .unwrap();

    let mut rx = coordinator
        .subscribe_turn(paths.clone(), user_id.to_string(), is_admin, turn_id, 0)
        .await;
    let mut saw_sources = false;
    let mut saw_done = false;
    while let Some(ev) = rx.recv().await {
        if ev.event_type == StreamEventType::Sources {
            let sources = ev.metadata["sources"].as_array().unwrap();
            assert!(!sources.is_empty());
            assert_eq!(sources[0]["kb_name"], kb_name);
            saw_sources = true;
        }
        if ev.event_type == StreamEventType::Done {
            saw_done = true;
            break;
        }
    }
    assert!(saw_sources, "Auto-RAG should emit KB citation sources");
    assert!(saw_done, "Turn should complete cleanly");

    // Verify system prompt sent to the non-tool-calling LLM contained exact filename + passage!
    let reqs = capture.requests.lock().await;
    assert_eq!(reqs.len(), 1);
    let sys_prompt = reqs[0]["messages"][0]["content"].as_str().unwrap();
    assert!(sys_prompt.contains("<knowledge_base_context>"));
    assert!(sys_prompt.contains("【1】人教版·高中英语必修+第一册.pdf"));
    assert!(sys_prompt.contains("Teenage Life"));
    drop(reqs);

    // Verify `knowledge_bases` was persisted into session.preferences!
    let db_path = db_path_for_user(&paths, user_id, is_admin);
    let store = SqliteSessionStore::open(&db_path).unwrap();
    let sess = store.get_session(&session_id).unwrap().unwrap();
    assert_eq!(
        sess.preferences["knowledge_bases"],
        json!(["admin:kb:英语教材"])
    );

    // 5. Regenerating a KB-attached turn stays native in Rust (does not reject to Python!).
    let regen = coordinator
        .regenerate_last_turn(
            paths.clone(),
            user_id.to_string(),
            is_admin,
            session_id,
            &Map::new(),
        )
        .await
        .unwrap();
    let regen_turn_id = match regen {
        RegenerateOutcome::Native { turn_id, .. } => turn_id,
        RegenerateOutcome::FallbackPython => {
            panic!("regenerate_last_turn should stay native when KB is attached")
        }
    };
    let mut rx2 = coordinator
        .subscribe_turn(
            paths.clone(),
            user_id.to_string(),
            is_admin,
            regen_turn_id,
            0,
        )
        .await;
    while let Some(ev) = rx2.recv().await {
        if ev.event_type == StreamEventType::Done {
            break;
        }
    }
    assert_eq!(capture.requests.lock().await.len(), 2);
}

#[tokio::test]
async fn stale_zombie_running_turn_is_healed_on_check_active_turn() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let user_id = "local-admin";
    let is_admin = true;
    let db_path = db_path_for_user(&paths, user_id, is_admin);
    let store = SqliteSessionStore::open(&db_path).unwrap();
    let sess = store
        .create_session(Some("sess_zombie"), Some("zombie"), None)
        .unwrap();
    let turn = store
        .create_turn(&sess.id, "chat", Some("turn_zombie_1"), "rust-worker-dead")
        .unwrap();

    // Backdate updated_at to 10 minutes ago to simulate a dead worker's stalled turn.
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute(
        "UPDATE turns SET updated_at = updated_at - 600 WHERE id = ?1",
        [&turn.id],
    )
    .unwrap();
    drop(conn);

    let coordinator = TurnCoordinator::new();
    let info = coordinator
        .check_active_turn(&paths, user_id, is_admin, &sess.id)
        .await;
    assert_eq!(
        info.status, "none",
        "Stale zombie turn should not report active"
    );
    assert!(info.turn_id.is_empty());

    let updated = store.get_turn(&turn.id).unwrap().unwrap();
    assert_eq!(updated.status, "failed");
    assert_eq!(updated.failure_code, "interrupted");
    assert!(updated.retryable);
}
