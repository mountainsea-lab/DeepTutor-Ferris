#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::fs::{self, OpenOptions};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::serve::ListenerExt;
use deeptutor_config::RuntimePaths;
use deeptutor_server::build_app_with_paths;
use deeptutor_server::original::Original;
use serde_json::{Value, json};
use tauri::menu::{Menu, MenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Manager, RunEvent, WindowEvent};
use tracing_subscriber::EnvFilter;
use url::Url;

const API_BASE_PLACEHOLDER: &str = "__NEXT_PUBLIC_API_BASE_PLACEHOLDER__";
const AUTH_ENABLED_PLACEHOLDER: &str = "__NEXT_PUBLIC_AUTH_ENABLED_PLACEHOLDER__";

struct DesktopRuntimeState {
    data_home: PathBuf,
    web_url: Mutex<Option<String>>,
    web_child: Mutex<Option<Child>>,
    server_tasks: Mutex<Vec<tauri::async_runtime::JoinHandle<()>>>,
}

impl DesktopRuntimeState {
    fn new(data_home: PathBuf) -> Self {
        Self {
            data_home,
            web_url: Mutex::new(None),
            web_child: Mutex::new(None),
            server_tasks: Mutex::new(Vec::new()),
        }
    }

    fn shutdown(&self) {
        if let Ok(mut guard) = self.web_child.lock()
            && let Some(mut child) = guard.take()
        {
            terminate_child_tree(&mut child);
        }
        if let Ok(mut tasks) = self.server_tasks.lock() {
            for handle in tasks.drain(..) {
                handle.abort();
            }
        }
    }
}

fn terminate_child_tree(child: &mut Child) {
    let pid = child.id();
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let _ = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .creation_flags(CREATE_NO_WINDOW)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    #[cfg(unix)]
    {
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn pick_free_port(preferred: u16, exclude: Option<u16>) -> Result<u16, String> {
    if preferred > 0
        && exclude != Some(preferred)
        && let Ok(l) = TcpListener::bind((Ipv4Addr::LOCALHOST, preferred))
    {
        let port = l.local_addr().map_err(|e| e.to_string())?.port();
        drop(l);
        return Ok(port);
    }
    for _ in 0..8 {
        let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(|e| e.to_string())?;
        let port = l.local_addr().map_err(|e| e.to_string())?.port();
        drop(l);
        if exclude != Some(port) {
            return Ok(port);
        }
    }
    Err("Failed to allocate a free loopback TCP port".to_string())
}

fn resolve_desktop_home(app: &AppHandle) -> PathBuf {
    if let Ok(raw) = std::env::var("DEEPTUTOR_HOME") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    if let Ok(local_dir) = app.path().app_local_data_dir() {
        if let Some(parent) = local_dir.parent() {
            return parent.join("DeepTutor-Ferris");
        }
        return local_dir;
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

fn read_auth_enabled(home: &Path) -> bool {
    let path = home
        .join("data")
        .join("user")
        .join("settings")
        .join("auth.json");
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.get("enabled").and_then(Value::as_bool))
        .unwrap_or(false)
}

fn locate_bundled_web(app: &AppHandle) -> Option<PathBuf> {
    if let Ok(res_dir) = app.path().resource_dir() {
        for cand in [res_dir.join("resources").join("web"), res_dir.join("web")] {
            if cand.join("server.js").is_file() {
                return Some(cand);
            }
        }
    }
    // Development fallback when running `cargo run` from `apps/desktop-tauri`
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    [
        manifest_dir.join("resources").join("web"),
        manifest_dir
            .join("..")
            .join("..")
            .join("web")
            .join(".next")
            .join("standalone"),
    ]
    .into_iter()
    .find(|cand| cand.join("server.js").is_file())
}

fn locate_node_binary(app: &AppHandle) -> PathBuf {
    let exe = if cfg!(windows) { "node.exe" } else { "node" };
    if let Ok(res_dir) = app.path().resource_dir() {
        for cand in [
            res_dir.join("resources").join("runtime").join(exe),
            res_dir.join("runtime").join(exe),
        ] {
            if cand.is_file() {
                return cand;
            }
        }
    }
    let dev_cand = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("resources")
        .join("runtime")
        .join(exe);
    if dev_cand.is_file() {
        return dev_cand;
    }
    PathBuf::from(exe)
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<(), String> {
    fs::create_dir_all(dst).map_err(|e| format!("mkdir {}: {e}", dst.display()))?;
    for entry in fs::read_dir(src).map_err(|e| format!("read_dir {}: {e}", src.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        let ft = entry.file_type().map_err(|e| e.to_string())?;
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if ft.is_dir() {
            copy_dir_recursive(&from, &to)?;
        } else if ft.is_file() {
            fs::copy(&from, &to)
                .map_err(|e| format!("copy {} -> {}: {e}", from.display(), to.display()))?;
        }
    }
    Ok(())
}

fn patch_placeholders_in_file(
    path: &Path,
    api_base: &str,
    auth_enabled: &str,
) -> Result<(), String> {
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    if !matches!(ext.as_str(), "js" | "mjs" | "cjs" | "json" | "html" | "txt") {
        return Ok(());
    }
    let Ok(text) = fs::read_to_string(path) else {
        return Ok(());
    };
    if !text.contains(API_BASE_PLACEHOLDER) && !text.contains(AUTH_ENABLED_PLACEHOLDER) {
        return Ok(());
    }
    let patched = text
        .replace(API_BASE_PLACEHOLDER, api_base)
        .replace(AUTH_ENABLED_PLACEHOLDER, auth_enabled);
    fs::write(path, patched).map_err(|e| format!("patch {}: {e}", path.display()))
}

fn patch_placeholders_recursive(
    dir: &Path,
    api_base: &str,
    auth_enabled: &str,
) -> Result<(), String> {
    if !dir.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(dir).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let path = entry.path();
        let ft = entry.file_type().map_err(|e| e.to_string())?;
        if ft.is_dir() {
            patch_placeholders_recursive(&path, api_base, auth_enabled)?;
        } else if ft.is_file() {
            patch_placeholders_in_file(&path, api_base, auth_enabled)?;
        }
    }
    Ok(())
}

fn stage_bundled_web(
    source_web: &Path,
    cache_root: &Path,
    app_version: &str,
    api_base: &str,
    auth_enabled: bool,
) -> Result<PathBuf, String> {
    let target = cache_root.join("web");
    let auth_str = if auth_enabled { "true" } else { "false" };
    let marker = json!({
        "source": source_web.display().to_string(),
        "version": app_version,
        "api_base": api_base,
        "auth_enabled": auth_str,
    })
    .to_string();
    let marker_path = target.join(".desktop-config");
    if let Ok(existing) = fs::read_to_string(&marker_path)
        && existing == marker
        && target.join("server.js").is_file()
    {
        return Ok(target);
    }
    if target.exists() {
        let _ = fs::remove_dir_all(&target);
    }
    copy_dir_recursive(source_web, &target)?;
    patch_placeholders_recursive(&target.join(".next"), api_base, auth_str)?;
    patch_placeholders_in_file(&target.join("server.js"), api_base, auth_str)?;
    fs::write(&marker_path, marker).map_err(|e| format!("write marker: {e}"))?;
    Ok(target)
}

fn spawn_web_server(
    node_bin: &Path,
    staged_web: &Path,
    web_port: u16,
    api_port: u16,
    data_home: &Path,
    log_path: &Path,
) -> Result<Child, String> {
    if let Some(parent) = log_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let log_out = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .map_err(|e| format!("open web log {}: {e}", log_path.display()))?;
    let log_err = log_out.try_clone().map_err(|e| e.to_string())?;

    let api_base = format!("http://127.0.0.1:{api_port}");
    let mut cmd = Command::new(node_bin);
    cmd.arg(staged_web.join("server.js"))
        .current_dir(staged_web)
        .env("PORT", web_port.to_string())
        .env("HOSTNAME", "127.0.0.1")
        .env("BACKEND_PORT", api_port.to_string())
        .env("NEXT_PUBLIC_API_BASE", &api_base)
        .env("NEXT_PUBLIC_API_BASE_EXTERNAL", &api_base)
        .env("DEEPTUTOR_API_BASE_URL", &api_base)
        .env("DEEPTUTOR_HOME", data_home)
        .env("NODE_ENV", "production")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_out))
        .stderr(Stdio::from(log_err));

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    cmd.spawn().map_err(|e| {
        format!(
            "Failed to launch Node.js web server ({}): {e}",
            node_bin.display()
        )
    })
}

async fn wait_http_ready(url: &str, timeout: Duration) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .map_err(|e| e.to_string())?;
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(resp) = client.get(url).send().await
            && resp.status().as_u16() < 500
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err(format!("Timed out waiting for {url}"))
}

fn update_splash_status(app: &AppHandle, msg: &str) {
    if let Some(win) = app.get_webview_window("main") {
        let encoded = serde_json::to_string(msg).unwrap_or_else(|_| "\"Starting...\"".to_string());
        let _ = win.eval(format!(
            "if (window.__dtSetStatus) window.__dtSetStatus({encoded});"
        ));
    }
}

fn show_splash_error(app: &AppHandle, msg: &str) {
    if let Some(win) = app.get_webview_window("main") {
        let encoded =
            serde_json::to_string(msg).unwrap_or_else(|_| "\"Startup error\"".to_string());
        let _ = win.eval(format!(
            "if (window.__dtSetError) window.__dtSetError({encoded});"
        ));
    }
}

fn open_external_target(target: &str) {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let _ = Command::new("cmd")
            .args(["/C", "start", "", target])
            .creation_flags(CREATE_NO_WINDOW)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn();
    }
    #[cfg(target_os = "macos")]
    {
        let _ = Command::new("open").arg(target).spawn();
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = Command::new("xdg-open").arg(target).spawn();
    }
}

fn reveal_main_window(app: &AppHandle) {
    if let Some(win) = app.get_webview_window("main") {
        let _ = win.show();
        let _ = win.unminimize();
        let _ = win.set_focus();
    }
}

fn setup_tray(app: &AppHandle, runtime_state: Arc<DesktopRuntimeState>) -> tauri::Result<()> {
    let show_item = MenuItem::with_id(app, "show", "显示主窗口 / Show Window", true, None::<&str>)?;
    let browser_item = MenuItem::with_id(
        app,
        "browser",
        "在浏览器中打开 / Open in Browser",
        true,
        None::<&str>,
    )?;
    let data_item = MenuItem::with_id(
        app,
        "data_dir",
        "打开数据目录 / Open Data Folder",
        true,
        None::<&str>,
    )?;
    let quit_item = MenuItem::with_id(
        app,
        "quit",
        "退出 / Quit DeepTutor-Ferris",
        true,
        None::<&str>,
    )?;

    let menu = Menu::with_items(app, &[&show_item, &browser_item, &data_item, &quit_item])?;

    let mut builder = TrayIconBuilder::new()
        .menu(&menu)
        .tooltip("DeepTutor-Ferris")
        .show_menu_on_left_click(false)
        .on_menu_event(move |app_handle, event| match event.id.as_ref() {
            "show" => reveal_main_window(app_handle),
            "browser" => {
                if let Ok(guard) = runtime_state.web_url.lock()
                    && let Some(ref url) = *guard
                {
                    open_external_target(url);
                }
            }
            "data_dir" => {
                let data_dir = runtime_state.data_home.join("data");
                let _ = fs::create_dir_all(&data_dir);
                open_external_target(&data_dir.display().to_string());
            }
            "quit" => {
                runtime_state.shutdown();
                app_handle.exit(0);
            }
            _ => {}
        })
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                reveal_main_window(tray.app_handle());
            }
        });

    if let Some(icon) = app.default_window_icon() {
        builder = builder.icon(icon.clone());
    }
    let _tray = builder.build(app)?;
    Ok(())
}

async fn boot_embedded_services(
    app: AppHandle,
    state: Arc<DesktopRuntimeState>,
) -> Result<String, String> {
    let data_home = state.data_home.clone();
    fs::create_dir_all(data_home.join("data"))
        .map_err(|e| format!("Failed creating data directory: {e}"))?;
    fs::create_dir_all(data_home.join("logs"))
        .map_err(|e| format!("Failed creating logs directory: {e}"))?;

    let api_port = pick_free_port(18801, None)?;
    let web_port = pick_free_port(18802, Some(api_port))?;
    let api_base = format!("http://127.0.0.1:{api_port}");
    let web_url = format!("http://127.0.0.1:{web_port}");

    update_splash_status(&app, "正在启动内置 Rust RAG 后端引擎…");

    // 1. Start in-process pure-Rust `deeptutor-server` (zero backend subprocess!).
    let paths = RuntimePaths::with_home(&data_home);
    let router = build_app_with_paths(Original::standalone_rust(), paths);
    let listener =
        tokio::net::TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), api_port))
            .await
            .map_err(|e| format!("Failed binding Rust API on 127.0.0.1:{api_port}: {e}"))?;
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });

    let ipv6_listener =
        tokio::net::TcpListener::bind(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), api_port))
            .await
            .ok()
            .map(|l| {
                l.tap_io(|tcp| {
                    let _ = tcp.set_nodelay(true);
                })
            });

    let router_v4 = router.clone();
    let v4_task = tauri::async_runtime::spawn(async move {
        let _ = axum::serve(
            listener,
            router_v4.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });
    let mut tasks = vec![v4_task];
    if let Some(l6) = ipv6_listener {
        let v6_task = tauri::async_runtime::spawn(async move {
            let _ = axum::serve(
                l6,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        tasks.push(v6_task);
    }
    if let Ok(mut guard) = state.server_tasks.lock() {
        *guard = tasks;
    }

    wait_http_ready(&format!("{api_base}/health/live"), Duration::from_secs(15)).await?;
    tracing::info!(api_base = %api_base, "In-process DeepTutor Rust backend ready");

    // 2. Stage bundled Next.js standalone UI with dynamic loopback port placeholders.
    let Some(bundled_web) = locate_bundled_web(&app) else {
        return Err("Bundled Web UI (resources/web/server.js) was not found. \
             Run `node scripts/release/prepare_tauri_resources.mjs` before launching."
            .to_string());
    };
    update_splash_status(&app, "正在准备本地学习工作台界面…");

    let app_version = app.package_info().version.to_string();
    let auth_enabled = read_auth_enabled(&data_home);
    let cache_root = data_home.join("cache");
    let api_base_stage = api_base.clone();
    let staged_web = tokio::task::spawn_blocking(move || {
        stage_bundled_web(
            &bundled_web,
            &cache_root,
            &app_version,
            &api_base_stage,
            auth_enabled,
        )
    })
    .await
    .map_err(|e| format!("Web staging task failed: {e}"))??;

    // 3. Spawn bundled portable Node.js running Next.js standalone `server.js`.
    let node_bin = locate_node_binary(&app);
    let log_path = data_home.join("logs").join("web.log");
    let child = spawn_web_server(
        &node_bin,
        &staged_web,
        web_port,
        api_port,
        &data_home,
        &log_path,
    )?;
    if let Ok(mut guard) = state.web_child.lock() {
        *guard = Some(child);
    }

    update_splash_status(&app, "正在连接工作台服务…");
    wait_http_ready(&web_url, Duration::from_secs(30))
        .await
        .map_err(|e| format!("{e}\n请查看日志：{}", log_path.display()))?;

    if let Ok(mut guard) = state.web_url.lock() {
        *guard = Some(web_url.clone());
    }
    tracing::info!(web_url = %web_url, "DeepTutor-Ferris desktop Web UI ready");
    Ok(web_url)
}

fn main() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("deeptutor_desktop=info,deeptutor_server=info,warn"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();

    let runtime_holder: Arc<Mutex<Option<Arc<DesktopRuntimeState>>>> = Arc::new(Mutex::new(None));
    let runtime_holder_setup = runtime_holder.clone();
    let runtime_holder_exit = runtime_holder.clone();

    let app = tauri::Builder::default()
        .setup(move |app| {
            let handle = app.handle().clone();
            let home = resolve_desktop_home(&handle);
            let runtime_state = Arc::new(DesktopRuntimeState::new(home));
            if let Ok(mut slot) = runtime_holder_setup.lock() {
                *slot = Some(runtime_state.clone());
            }

            if let Err(err) = setup_tray(&handle, runtime_state.clone()) {
                tracing::warn!(error = %err, "Failed to initialize system tray icon");
            }

            // Close button hides to system tray so background IM channels & indexing keep running.
            if let Some(main_win) = handle.get_webview_window("main") {
                let win_ref = main_win.clone();
                main_win.on_window_event(move |event| {
                    if let WindowEvent::CloseRequested { api, .. } = event {
                        api.prevent_close();
                        let _ = win_ref.hide();
                    }
                });
            }

            let boot_handle = handle.clone();
            let boot_state = runtime_state.clone();
            tauri::async_runtime::spawn(async move {
                match boot_embedded_services(boot_handle.clone(), boot_state).await {
                    Ok(web_url) => {
                        if let (Some(win), Ok(parsed)) =
                            (boot_handle.get_webview_window("main"), Url::parse(&web_url))
                        {
                            let _ = win.navigate(parsed);
                        }
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "Desktop startup failed");
                        show_splash_error(&boot_handle, &err);
                    }
                }
            });

            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("error while building DeepTutor-Ferris desktop app");

    app.run(move |_app_handle, event| {
        if let RunEvent::Exit = event
            && let Ok(slot) = runtime_holder_exit.lock()
            && let Some(ref rt) = *slot
        {
            rt.shutdown();
        }
    });
}
