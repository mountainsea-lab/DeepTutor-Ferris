use std::net::{IpAddr, SocketAddr};

use axum::serve::ListenerExt;
use deeptutor_config::{RuntimePaths, RuntimeSettingsService};
use deeptutor_server::build_app_with_paths;
use deeptutor_server::original::{self, shutdown_signal};
use tracing_subscriber::EnvFilter;

fn resolve_listen_port(settings: &RuntimeSettingsService) -> u16 {
    if let Ok(raw) = std::env::var("PORT")
        && let Ok(port) = raw.trim().parse::<u16>()
        && port > 0
    {
        return port;
    }
    settings.load_system(true).backend_port
}

fn resolve_bind_host() -> IpAddr {
    std::env::var("DEEPTUTOR_BIND_HOST")
        .ok()
        .and_then(|raw| raw.trim().parse::<IpAddr>().ok())
        .unwrap_or(IpAddr::from([0, 0, 0, 0]))
}

#[tokio::main]
async fn main() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("deeptutor_server=info,warn"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();

    original::report_fallbacks();
    let paths = RuntimePaths::from_env();
    let settings = RuntimeSettingsService::new(paths.settings_dir());

    let original = original::Original::start().await;
    let app = build_app_with_paths(original.clone(), paths);

    let host = resolve_bind_host();
    let port = resolve_listen_port(&settings);
    let addr = SocketAddr::new(host, port);

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("binding the port");
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });

    tracing::info!(
        listen = %addr,
        mode = original.mode_label(),
        upstream = original.upstream_base(),
        "DeepTutor Rust server listening"
    );

    let serving = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal());
    tokio::select! {
        served = std::future::IntoFuture::into_future(serving) => served.expect("serving"),
        () = async {
            shutdown_signal().await;
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        } => {}
    }
    original.stop();
}
