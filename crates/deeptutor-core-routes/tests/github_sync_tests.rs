use std::collections::HashMap;
use std::fs;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::get;
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_core_routes::kb_github_sync::{
    AddGithubSourcePayload, GithubEndpoints, ImportGithubBatchPayload, PreviewGithubSourcePayload,
    SyncGithubSourcesPayload, kb_add_github_source_handler, kb_import_github_batch_with_endpoints,
    kb_list_github_sources_handler, kb_preview_github_source_with_endpoints,
    kb_sync_github_sources_with_endpoints,
};
use deeptutor_rag::index::HybridRagIndex;
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::net::TcpListener;

#[derive(Clone)]
struct MockFile {
    path: String,
    sha: String,
    content: Vec<u8>,
}

#[derive(Clone)]
struct MockGithubState {
    default_branch: String,
    truncated_tree: bool,
    files: Arc<Vec<MockFile>>,
}

async fn mock_repo_info(State(st): State<MockGithubState>) -> Json<Value> {
    Json(json!({ "default_branch": st.default_branch }))
}

async fn mock_git_tree(
    State(st): State<MockGithubState>,
    AxumPath((_owner, _repo, branch)): AxumPath<(String, String, String)>,
) -> Response {
    if branch != st.default_branch {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "message": "Not Found" })),
        )
            .into_response();
    }
    let tree: Vec<Value> = if st.truncated_tree {
        Vec::new()
    } else {
        st.files
            .iter()
            .map(|f| {
                json!({
                    "path": f.path,
                    "type": "blob",
                    "size": f.content.len() as u64,
                    "sha": f.sha,
                })
            })
            .collect()
    };
    Json(json!({
        "sha": "root_tree_sha_001",
        "truncated": st.truncated_tree,
        "tree": tree,
    }))
    .into_response()
}

async fn mock_contents_root(
    State(st): State<MockGithubState>,
    AxumPath((_owner, _repo)): AxumPath<(String, String)>,
    Query(_q): Query<HashMap<String, String>>,
) -> Response {
    build_contents_listing(&st.files, "")
}

async fn mock_contents_path(
    State(st): State<MockGithubState>,
    AxumPath((_owner, _repo, sub_path)): AxumPath<(String, String, String)>,
    Query(_q): Query<HashMap<String, String>>,
) -> Response {
    build_contents_listing(&st.files, sub_path.trim_matches('/'))
}

fn build_contents_listing(files: &[MockFile], prefix: &str) -> Response {
    let mut dirs = std::collections::BTreeSet::new();
    let mut entries = Vec::new();
    for f in files {
        let rel = if prefix.is_empty() {
            f.path.as_str()
        } else if let Some(rest) = f.path.strip_prefix(&format!("{prefix}/")) {
            rest
        } else {
            continue;
        };
        if let Some((first_dir, _)) = rel.split_once('/') {
            let full_dir = if prefix.is_empty() {
                first_dir.to_string()
            } else {
                format!("{prefix}/{first_dir}")
            };
            dirs.insert((first_dir.to_string(), full_dir));
        } else {
            entries.push(json!({
                "name": rel,
                "path": f.path,
                "sha": f.sha,
                "size": f.content.len() as u64,
                "type": "file",
            }));
        }
    }
    for (name, path) in dirs {
        entries.push(json!({
            "name": name,
            "path": path,
            "sha": "dir_sha",
            "size": 0,
            "type": "dir",
        }));
    }
    Json(Value::Array(entries)).into_response()
}

async fn mock_raw_file(
    State(st): State<MockGithubState>,
    AxumPath((_owner, _repo, branch, rel_path)): AxumPath<(String, String, String, String)>,
) -> Response {
    if branch != st.default_branch {
        return StatusCode::NOT_FOUND.into_response();
    }
    let clean = rel_path.trim_start_matches('/');
    if let Some(file) = st.files.iter().find(|f| f.path == clean) {
        (StatusCode::OK, file.content.clone()).into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

async fn spawn_mock_github(
    default_branch: &str,
    truncated_tree: bool,
    files: Vec<MockFile>,
) -> GithubEndpoints {
    let state = MockGithubState {
        default_branch: default_branch.to_string(),
        truncated_tree,
        files: Arc::new(files),
    };
    let app = Router::new()
        .route("/api/repos/{owner}/{repo}", get(mock_repo_info))
        .route(
            "/api/repos/{owner}/{repo}/git/trees/{branch}",
            get(mock_git_tree),
        )
        .route(
            "/api/repos/{owner}/{repo}/contents",
            get(mock_contents_root),
        )
        .route(
            "/api/repos/{owner}/{repo}/contents/{*sub_path}",
            get(mock_contents_path),
        )
        .route(
            "/raw/{owner}/{repo}/{branch}/{*rel_path}",
            get(mock_raw_file),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    GithubEndpoints::with_bases(
        format!("http://{addr}/api"),
        format!("http://{addr}/raw"),
        None,
    )
}

async fn read_json_response(resp: Response) -> (StatusCode, Value) {
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

#[tokio::test]
async fn preview_guardrail_and_selective_batch_import_with_chinese_paths() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let user = CurrentUser::local_admin();
    let kb_name = "英语教材";
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(kb_name);
    fs::create_dir_all(kb_dir.join("raw")).unwrap();

    let mock_files = vec![
        MockFile {
            path: "高中/英语/必修一.md".to_string(),
            sha: "sha_en_1".to_string(),
            content: "# 高中英语必修一\n\nUnit 1 Teenage Life: vocabulary and grammar notes for Chinese high school students.\n".as_bytes().to_vec(),
        },
        MockFile {
            path: "高中/英语/必修二.md".to_string(),
            sha: "sha_en_2".to_string(),
            content: "# 高中英语必修二\n\nUnit 2 Wildlife Protection: reading comprehension and key phrases.\n".as_bytes().to_vec(),
        },
        MockFile {
            path: "高中/英语/超大合集.md".to_string(),
            sha: "sha_en_big".to_string(),
            content: format!("# 超大合集\n\n{}", "English reading passage. ".repeat(300)).into_bytes(),
        },
        MockFile {
            path: "初中/英语/七年级上册.md".to_string(),
            sha: "sha_jr_1".to_string(),
            content: "# 七年级上册\n\nStarter Unit 1 Good Morning.\n".as_bytes().to_vec(),
        },
    ];
    let endpoints = spawn_mock_github("master", false, mock_files).await;

    // 1. Add source using full GitHub .git URL (normalizes to TapXWorld/ChinaTextbook)
    let (st, added) = read_json_response(
        kb_add_github_source_handler(
            paths.clone(),
            user.clone(),
            kb_name.to_string(),
            AddGithubSourcePayload {
                repo: "https://github.com/TapXWorld/ChinaTextbook.git".to_string(),
                branch: Some("master".to_string()),
                path: "".to_string(),
                glob: "*.md".to_string(),
                max_single_file_bytes: Some(2048),
                max_batch_bytes: Some(4096),
                max_batch_files: Some(2),
            },
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(added["repo"], "TapXWorld/ChinaTextbook");
    let source_id = added["id"].as_str().unwrap().to_string();

    // 2. Preview without branch (tests auto-fallback from main -> master) + directory breakdown
    let (st, preview) = read_json_response(
        kb_preview_github_source_with_endpoints(
            paths.clone(),
            user.clone(),
            kb_name.to_string(),
            PreviewGithubSourcePayload {
                repo: Some("https://github.com/TapXWorld/ChinaTextbook.git".to_string()),
                glob: Some("*.md".to_string()),
                max_single_file_bytes: Some(2048),
                max_batch_bytes: Some(4096),
                max_batch_files: Some(2),
                ..Default::default()
            },
            endpoints.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(preview["branch"], "master");
    assert_eq!(preview["total_files"], 4);
    assert_eq!(preview["pending_files"], 4);
    assert_eq!(preview["oversized_files_count"], 1);
    assert_eq!(preview["exceeds_batch_limits"], true);
    assert_eq!(preview["requires_selection"], true);
    let dirs = preview["directories"].as_array().unwrap();
    assert_eq!(dirs.len(), 2);
    assert_eq!(dirs[0]["path"], "高中/");
    assert_eq!(dirs[0]["file_count"], 3);

    // 3. One-shot sync-github (empty payload like WebUI "Sync now") blocks oversized blind download!
    let (st, sync_blocked) = read_json_response(
        kb_sync_github_sources_with_endpoints(
            paths.clone(),
            user.clone(),
            kb_name.to_string(),
            SyncGithubSourcesPayload::default(),
            endpoints.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let res0 = &sync_blocked["results"][0];
    assert_eq!(res0["ok"], false);
    assert_eq!(res0["requires_selection"], true);
    assert!(
        res0["error"]
            .as_str()
            .unwrap()
            .contains("Scope too large for one-shot sync")
    );
    assert!(res0["error"].as_str().unwrap().contains("高中/"));

    // 4. Batch 1: explicitly import ONLY 高中/英语/必修一.md
    let (st, batch1) = read_json_response(
        kb_import_github_batch_with_endpoints(
            paths.clone(),
            user.clone(),
            kb_name.to_string(),
            source_id.clone(),
            ImportGithubBatchPayload {
                selected_paths: vec!["高中/英语/必修一.md".to_string()],
                reindex: true,
                ..Default::default()
            },
            endpoints.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(batch1["ok"], true);
    assert_eq!(batch1["files_added"], 1);
    assert_eq!(batch1["remaining_files"], 3);
    assert_eq!(batch1["has_more"], true);
    assert_eq!(batch1["indexing_mode"], "sync");
    assert!(
        kb_dir
            .join("raw/github/TapXWorld__ChinaTextbook/高中/英语/必修一.md")
            .is_file()
    );

    // Verify downloaded file is actually searchable in HybridRagIndex!
    let index = HybridRagIndex::open_for_kb(&kb_dir).unwrap();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let hits = index
        .search(kb_name, "Teenage Life", "bm25", 5, &http, None)
        .await
        .unwrap();
    assert!(!hits.hits.is_empty());

    // 5. Batch 2: auto-batch import (limit 2) skips already-synced 必修一.md and oversized 超大合集.md
    let (st, batch2) = read_json_response(
        kb_import_github_batch_with_endpoints(
            paths.clone(),
            user.clone(),
            kb_name.to_string(),
            source_id.clone(),
            ImportGithubBatchPayload {
                batch_limit: Some(2),
                reindex: true,
                ..Default::default()
            },
            endpoints.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(batch2["ok"], true);
    assert_eq!(batch2["files_added"], 2);
    assert_eq!(batch2["files_skipped"], 1);
    assert_eq!(batch2["skipped_oversized"].as_array().unwrap().len(), 1);
    assert_eq!(
        batch2["skipped_oversized"][0]["path"],
        "高中/英语/超大合集.md"
    );
    assert_eq!(batch2["remaining_files"], 1);

    // 6. Batch 3: explicitly import the oversized file (allowed up to hard 200MB ceiling)
    let (st, batch3) = read_json_response(
        kb_import_github_batch_with_endpoints(
            paths.clone(),
            user.clone(),
            kb_name.to_string(),
            source_id.clone(),
            ImportGithubBatchPayload {
                selected_paths: vec!["高中/英语/超大合集.md".to_string()],
                reindex: true,
                ..Default::default()
            },
            endpoints.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(batch3["ok"], true);
    assert_eq!(batch3["files_added"], 1);
    assert_eq!(batch3["remaining_files"], 0);
    assert_eq!(batch3["has_more"], false);

    // Verify persisted source summary reflects all 4 synced files
    let (st, list) =
        read_json_response(kb_list_github_sources_handler(paths, user, kb_name.to_string()).await)
            .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list[0]["files_synced"], 4);
    assert_eq!(list[0]["last_sync_status"], "success");
    assert_eq!(list[0]["pending_files"], 0);
}

#[tokio::test]
async fn small_repo_one_shot_sync_and_truncated_tree_contents_fallback() {
    let dir = tempdir().unwrap();
    let paths = RuntimePaths::with_home(dir.path());
    let user = CurrentUser::local_admin();
    let kb_name = "small-docs";
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(kb_name);
    fs::create_dir_all(kb_dir.join("raw")).unwrap();

    let mock_files = vec![
        MockFile {
            path: "docs/intro.md".to_string(),
            sha: "sha_intro".to_string(),
            content: b"# Intro\n\nDeepTutor Rust GraphRAG documentation.\n".to_vec(),
        },
        MockFile {
            path: "docs/guide/math.md".to_string(),
            sha: "sha_math".to_string(),
            content: b"# Math\n\nEuler identity e^(i*pi) + 1 = 0.\n".to_vec(),
        },
    ];

    // 1. Small repo sync via Git Trees API
    let endpoints = spawn_mock_github("main", false, mock_files.clone()).await;
    let (st, _) = read_json_response(
        kb_add_github_source_handler(
            paths.clone(),
            user.clone(),
            kb_name.to_string(),
            AddGithubSourcePayload {
                repo: "https://github.com/HKUDS/DeepTutor/tree/main/docs".to_string(),
                branch: None,
                path: "".to_string(),
                glob: "*.md".to_string(),
                max_single_file_bytes: None,
                max_batch_bytes: None,
                max_batch_files: None,
            },
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, sync1) = read_json_response(
        kb_sync_github_sources_with_endpoints(
            paths.clone(),
            user.clone(),
            kb_name.to_string(),
            SyncGithubSourcesPayload::default(),
            endpoints.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sync1["results"][0]["ok"], true);
    assert_eq!(sync1["results"][0]["files_added"], 2);
    assert_eq!(sync1["results"][0]["skipped"], false);

    // Second sync is idempotent (SHA unchanged -> skipped: true)
    let (st, sync2) = read_json_response(
        kb_sync_github_sources_with_endpoints(
            paths.clone(),
            user.clone(),
            kb_name.to_string(),
            SyncGithubSourcesPayload::default(),
            endpoints,
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sync2["results"][0]["ok"], true);
    assert_eq!(sync2["results"][0]["files_added"], 0);
    assert_eq!(sync2["results"][0]["skipped"], true);

    // 2. Truncated Git tree triggers automatic fallback to Contents API
    let trunc_endpoints = spawn_mock_github("main", true, mock_files).await;
    let (st, preview) = read_json_response(
        kb_preview_github_source_with_endpoints(
            paths,
            user,
            kb_name.to_string(),
            PreviewGithubSourcePayload {
                repo: Some("HKUDS/DeepTutor".to_string()),
                branch: Some("main".to_string()),
                path: Some("docs".to_string()),
                glob: Some("*.md".to_string()),
                ..Default::default()
            },
            trunc_endpoints,
        )
        .await,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(preview["total_files"], 2);
    assert!(
        preview["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str().unwrap_or("").contains("truncated"))
    );
}
