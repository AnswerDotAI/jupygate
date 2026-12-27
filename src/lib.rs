//! jupygate: standalone open-source Jupyter server (contents, sessions, kernels, kernelspecs, terminals) with a thin MCP layer, structured as reusable building blocks plus a single static CLI binary.

pub mod api;
pub mod bootstrap;
pub mod channels;
pub mod contents;
pub mod gateway;
pub mod kernelspec;
pub mod mcp;
pub mod mux_core;
pub mod openapi;
pub mod paths;
pub mod proc;
pub mod server;
pub mod service;
pub mod session;
pub mod sessions;
pub mod term;

#[doc(hidden)] pub use axum as __axum;

pub use api::err;
pub use server::{cull_cutoff, should_cull};

use api::{Body, Reply, bad_request};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Json;
use gateway::{KernelBackend, KernelModel, Kernels, LaunchInput, no_kernel};
use mcp::{Mcp, McpBackend};
use serde_json::Value;
use sessions::Sessions;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use term::Terminals;

/// The gateway's own base URL, for its children: set once at bind, read at kernel spawn.
pub static SELF_URL: OnceLock<String> = OnceLock::new();

#[derive(Clone)]
pub struct AppState { pub kernels: Arc<Kernels>, pub sessions: Arc<Sessions>, pub terminals: Arc<Terminals>, pub root: Arc<PathBuf>, pub mcp: Arc<Mcp> }

impl AppState {
    async fn forget_kernel(&self, kid: &str) {
        self.mcp.clear_kernel(kid);
        self.sessions.remove_by_kernel(kid).await;
    }
}

impl KernelBackend for AppState {
    type Entry = gateway::KernelMux;
    type Model = KernelModel;
    fn version(&self) -> &'static str { env!("CARGO_PKG_VERSION") }
    fn pool(&self) -> &Arc<Kernels> { &self.kernels }

    async fn kernel_model(&self, kid: &str) -> Option<KernelModel> {
        let mut m = self.kernels.get(kid).await?.model().await;
        self.mcp.add_connections([&mut m]);
        Some(m)
    }

    async fn delete_kernel(&self, kid: &str) -> bool {
        let ok = self.kernels.delete(kid).await.is_some();
        if ok { self.forget_kernel(kid).await; }
        ok
    }

    async fn restart_kernel(&self, kid: &str) -> Reply<KernelModel> {
        if let Err(e) = self.kernels.restart(kid).await { self.forget_kernel(kid).await; return Err(e); }
        self.kernel_model(kid).await.ok_or_else(no_kernel)
    }
}

impl McpBackend for AppState {
    fn mcp(&self) -> &Mcp { &self.mcp }
    async fn create_kernel(&self, input: LaunchInput) -> Reply<KernelModel> { self.kernels.launch(input, None).await }
}

impl term::TermBackend for AppState { fn terminals(&self) -> &Terminals { &self.terminals } }

async fn list_kernels(State(app): State<AppState>) -> Json<Vec<KernelModel>> { Json(app.mcp.kernel_models(&app.kernels).await) }

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct CreateKernelBody {
    name: Option<String>, path: Option<String>, argv: Option<Vec<String>>, env: Option<HashMap<String, String>>, appendenv: Option<HashMap<String, String>>,
    cwd: Option<String>, cull_idle: Option<f64>
}

async fn create_kernel(State(app): State<AppState>, Body(b): Body<CreateKernelBody>) -> Reply<(StatusCode, Json<KernelModel>)> {
    if b.cull_idle.is_some_and(|s| !s.is_finite() || s < 0.0) { return Err(bad_request("cull_idle must be a non-negative number of seconds")); }
    if let Some(p) = b.path.as_deref() { paths::canonical_rel(&app.root, p).map_err(bad_request)?; }
    let input = LaunchInput { name: b.name, argv: b.argv, env: b.env, appendenv: b.appendenv, cwd: b.cwd, cull_idle: b.cull_idle, ..LaunchInput::default() };
    Ok((StatusCode::CREATED, Json(app.kernels.launch(input, b.path).await?)))
}

crate::routes! {
    pub get "/api/kernels" => list_kernels ret(Vec<KernelModel>),
    pub post "/api/kernels" => create_kernel body(CreateKernelBody) ret(KernelModel),
}

fn base_routes() -> openapi::RouteSet<AppState> {
    routes().merge(gateway::routes()).merge(contents::routes()).merge(sessions::routes()).merge(kernelspec::routes()).merge(mcp::routes()).merge(term::routes())
}

fn all_routes() -> openapi::RouteSet<AppState> {
    let base = base_routes();
    let public_doc = openapi::spec("jupygate", env!("CARGO_PKG_VERSION"), &base.routes, false);
    base.merge(openapi::openapi_routes(public_doc))
}

/// The OpenAPI document: with `full`, every route; otherwise the public ones only.
pub fn spec(full: bool) -> Value { let all = all_routes(); openapi::spec("jupygate", env!("CARGO_PKG_VERSION"), &all.routes, full) }

pub fn main() {
    server::Server::from_cli(&bootstrap::JUPYGATE).run(|ctx| async move {
        let kernels = Arc::new(Kernels::new(ctx.root.clone(), "jupygate"));
        let sessions = Arc::new(Sessions::new());
        let terminals = Arc::new(Terminals::new(ctx.root.clone()));
        let app = AppState { kernels, sessions, terminals, mcp: Arc::new(Mcp::default()), root: Arc::new(ctx.root.clone()) };
        ctx.serve(&app, all_routes().router.with_state(app.clone()), |_, _, _| false).await;
        app.kernels.shutdown().await;
        app.terminals.shutdown().await;
    });
}
