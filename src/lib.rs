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
use gateway::{CancellationToken, GatewayKernel, KernelBackend, KernelModel, Kernels, LaunchInput};
use mcp::{Mcp, McpBackend};
use serde_json::Value;
use sessions::Sessions;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use term::Terminals;

/// The gateway's own base URL, for its children: set once at bind, read at kernel spawn.
pub static SELF_URL: OnceLock<String> = OnceLock::new();

#[derive(Clone)]
pub struct AppState { pub kernels: Arc<Kernels>, pub sessions: Arc<Sessions>, pub terminals: Arc<Terminals>, pub root: Arc<PathBuf>, pub mcp: Arc<Mcp> }

impl AppState {
    fn forget_kernel(&self, kid: &str) {
        self.mcp.clear_kernel(kid);
        self.sessions.remove_by_kernel(kid);
    }
}

impl KernelBackend for AppState {
    type Entry = gateway::KernelMux;
    type Model = KernelModel;
    fn version(&self) -> &'static str { env!("CARGO_PKG_VERSION") }
    fn pool(&self) -> &Arc<Kernels> { &self.kernels }

    fn model_of(&self, gk: &GatewayKernel) -> KernelModel {
        let mut m = gk.model();
        m.connections += self.mcp.connections(&m.id);
        m
    }

    async fn delete_kernel(&self, kid: &str) -> bool {
        let ok = self.kernels.delete(kid).await.is_some();
        if ok { self.forget_kernel(kid); }
        ok
    }

    async fn restart_kernel(&self, kid: &str) -> Reply<KernelModel> {
        match self.kernels.restart(kid).await { Ok(gk) => Ok(self.model_of(&gk)), Err(e) => { self.forget_kernel(kid); Err(e) } }
    }
}

impl McpBackend for AppState {
    fn mcp(&self) -> &Mcp { &self.mcp }
    async fn create_kernel(&self, input: LaunchInput, cancel: &CancellationToken) -> Reply<KernelModel> {
        self.kernels.launch(input, Some(cancel)).await.map(|gk| self.model_of(&gk))
    }
}

impl term::TermBackend for AppState { fn terminals(&self) -> &Terminals { &self.terminals } }

async fn list_kernels(State(app): State<AppState>) -> Json<Vec<KernelModel>> { Json(app.kernel_models().await) }

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct CreateKernelBody { #[serde(flatten)] launch: LaunchInput }

async fn create_kernel(State(app): State<AppState>, Body(b): Body<CreateKernelBody>) -> Reply<(StatusCode, Json<KernelModel>)> {
    if let Some(p) = b.launch.path.as_deref() { paths::canonical_rel(&app.root, p).map_err(bad_request)?; }
    app.kernels.launch(b.launch, None).await.map(|gk| (StatusCode::CREATED, Json(app.model_of(&gk))))
}

async fn openapi_json() -> ([(axum::http::header::HeaderName, &'static str); 1], &'static str) {
    static DOC: OnceLock<String> = OnceLock::new();
    ([(axum::http::header::CONTENT_TYPE, "application/json")], DOC.get_or_init(|| spec(false).to_string()).as_str())
}

crate::routes! {
    get "/openapi.json" => openapi_json,
    pub get "/api/kernels" => list_kernels ret(Vec<KernelModel>),
    pub post "/api/kernels" => create_kernel body(CreateKernelBody) ret(KernelModel),
}

fn all_routes() -> openapi::RouteSet<AppState> {
    routes().merge(gateway::routes()).merge(contents::routes()).merge(sessions::routes()).merge(kernelspec::routes()).merge(mcp::routes()).merge(term::routes())
}

/// The OpenAPI document: with `full`, every route; otherwise the public ones only.
pub fn spec(full: bool) -> Value { openapi::spec("jupygate", env!("CARGO_PKG_VERSION"), &all_routes().routes, full) }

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
