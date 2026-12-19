use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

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

    // When binding IPv4 wildcard/loopback (`0.0.0.0` or `127.0.0.1`), also try
    // binding IPv6 loopback (`[::1]`) so `http://localhost:<port>` (which Next.js
    // resolves to `::1` first on Windows/macOS) never stalls on `ECONNREFUSED`.
    let ipv6_loopback_listener =
        if host == IpAddr::V4(Ipv4Addr::UNSPECIFIED) || host == IpAddr::V4(Ipv4Addr::LOCALHOST) {
            tokio::net::TcpListener::bind(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), port))
                .await
                .ok()
                .map(|l| {
                    l.tap_io(|tcp| {
                        let _ = tcp.set_nodelay(true);
                    })
                })
        } else {
            None
        };

    tracing::info!(
        listen = %addr,
        ipv6_loopback = ipv6_loopback_listener.is_some(),
        mode = original.mode_label(),
        upstream = original.upstream_base(),
        "DeepTutor Rust server listening"
    );

    let ipv6_task = ipv6_loopback_listener.map(|l6| {
        let app6 = app.clone();
        tokio::spawn(async move {
            let _ = axum::serve(l6, app6.into_make_service_with_connect_info::<SocketAddr>())
                .with_graceful_shutdown(shutdown_signal())
                .await;
        })
    });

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
    if let Some(handle) = ipv6_task {
        handle.abort();
    }
    original.stop();
}
