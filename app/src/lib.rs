pub mod native_routes;
pub mod original;
pub mod phase5a_routes;
pub mod phase5b_routes;
pub mod phase5c_routes;
pub mod phase5d_routes;
pub mod phase5e_routes;
pub mod phase6a_routes;
pub mod ports;
pub mod security_guard;
pub mod units;
pub mod ws_books;
pub mod ws_proxy;
pub mod ws_quiz_judge;
pub mod ws_unified;

use axum::Router;
use axum::extract::State;
use axum::middleware;
use axum::response::Json;
use axum::routing::get;
use deeptutor_config::RuntimePaths;
use deeptutor_core_routes::CoreRoutesState;
use deeptutor_runtime::TurnCoordinator;
use serde::Serialize;

use crate::native_routes::{AppState, active_native_routes, native_cors_middleware};
use crate::original::Original;
use crate::ports::{BoundaryDescriptor, boundary_registry};
use crate::security_guard::{SecurityGuardState, security_guard_middleware};

#[derive(Debug, Serialize)]
pub struct FrontDoorStatus {
    pub service: &'static str,
    pub phase: &'static str,
    pub mode: &'static str,
    pub upstream_base: String,
    pub runtime_home: String,
    pub auth_enabled: bool,
    pub native_routes: Vec<&'static str>,
    pub contracts: ContractPaths,
    pub permanent_boundaries: usize,
    pub replaceable_modules: usize,
    pub dual_mode_modules: usize,
}

#[derive(Debug, Serialize)]
pub struct ContractPaths {
    pub openapi: &'static str,
    pub turn_protocol: &'static str,
    pub frontend_policy: &'static str,
}

async fn front_door_status(State(state): State<AppState>) -> Json<FrontDoorStatus> {
    let entries = boundary_registry();
    let permanent_boundaries = entries
        .iter()
        .filter(|e| matches!(e.category, ports::BoundaryCategory::PermanentExternal))
        .count();
    let replaceable_modules = entries
        .iter()
        .filter(|e| matches!(e.category, ports::BoundaryCategory::ReplaceableBacklog))
        .count();
    let dual_mode_modules = entries.iter().filter(|e| e.supports_external_http).count();

    Json(FrontDoorStatus {
        service: "deeptutor-server",
        phase: "phase-6a-100pct-openapi-parity",
        mode: state.original.mode_label(),
        upstream_base: state.original.upstream_base().to_string(),
        runtime_home: state.core.paths.home.display().to_string(),
        auth_enabled: state.core.auth.auth_enabled(),
        native_routes: active_native_routes(),
        contracts: ContractPaths {
            openapi: "web/contracts/schema/openapi.json",
            turn_protocol: "web/contracts/schema/turn-protocol.json",
            frontend_policy: "web/ remains untouched",
        },
        permanent_boundaries,
        replaceable_modules,
        dual_mode_modules,
    })
}

async fn front_door_boundaries() -> Json<Vec<BoundaryDescriptor>> {
    Json(boundary_registry())
}

/// Assemble the Strangler-Fig router using runtime paths resolved from `DEEPTUTOR_HOME` / CWD.
pub fn build_app(original: Original) -> Router {
    build_app_with_paths(original, RuntimePaths::from_env())
}

/// Assemble the Strangler-Fig router with an explicit `RuntimePaths` (used by tests & multi-home runs):
/// 1. Internal observability endpoints (`/_front_door/*`)
/// 2. Phase 1 native Rust routes (each guarded by `RUST_ANYTHING_UNIT_<NAME>=original` kill switches)
/// 3. `units::router()` (owned by `rust-anything app wire`, with `.fallback(original::proxy)`)
pub fn build_app_with_paths(original: Original, paths: RuntimePaths) -> Router {
    let core = CoreRoutesState::from_paths(paths);
    let state = AppState {
        original: original.clone(),
        core,
        coordinator: TurnCoordinator::new(),
        security_guard: SecurityGuardState::new(),
    };

    let internal = Router::new()
        .route("/_front_door/status", get(front_door_status))
        .route("/_front_door/boundaries", get(front_door_boundaries));

    let native = native_routes::router();
    let fallback_units = units::router().with_state(original);

    // Layer order: CORS is outermost (matching security_guard.py:70) so 400/403/429
    // guard blocks still carry CORS headers, while security_guard screens both native
    // and fallback HTTP routes.
    internal
        .merge(native)
        .with_state(state.clone())
        .fallback_service(fallback_units)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            security_guard_middleware,
        ))
        .layer(middleware::from_fn_with_state(
            state,
            native_cors_middleware,
        ))
}
