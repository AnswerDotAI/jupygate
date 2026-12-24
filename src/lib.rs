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

use api::{Body, Qry, Reply, bad_request, fail};
use axum::Router;
use axum::extract::ws::{WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Json;
use gateway::{GatewayKernel, KernelModel, Kernels, LaunchInput, no_kernel};
use mcp::{Mcp, McpBackend};
use serde_json::Value;
use sessions::Sessions;
use std::collections::HashMap;
use std::path::PathBuf;
use std::process;
use std::sync::{Arc, OnceLock};
use term::Terminals;

const USAGE: &str = "usage: jupygate [--host H] [--port N] [--port-file PATH] [--unix-socket PATH] [--token T | --token-file PATH] [--trust-loopback] [--root DIR] [--tls] [--cull-idle SECONDS] [--exit-with-parent] [--myenv] [--env-dir DIR] [--base PREFIX]";

/// The gateway's own base URL, for its children: set once at bind, read at kernel spawn.
pub static SELF_URL: OnceLock<String> = OnceLock::new();

#[derive(Clone)]
pub struct AppState {
    pub kernels: Arc<Kernels>, pub sessions: Arc<Sessions>, pub terminals: Arc<Terminals>, token: Option<String>, trust_loopback: bool, pub root: Arc<PathBuf>,
    pub mcp: Arc<Mcp>
}

impl AppState {
    pub(crate) async fn kernel_model(&self, kid: &str) -> Option<KernelModel> {
        let mut m = self.kernels.get(kid).await?.model().await;
        self.mcp.add_connections([&mut m]).await;
        Some(m)
    }

    async fn forget_kernel(&self, kid: &str) {
        self.mcp.clear_kernel(kid).await;
        self.sessions.remove_by_kernel(kid).await;
    }
}

impl McpBackend for AppState {
    type Entry = gateway::KernelMux;
    fn mcp(&self) -> &Mcp { &self.mcp }
    fn pool(&self) -> &Arc<Kernels> { &self.kernels }

    async fn kernel_models(&self) -> Vec<KernelModel> {
        let mut ms = vec![];
        for gk in self.kernels.list().await { ms.push(gk.model().await); }
        self.mcp.add_connections(&mut ms).await;
        ms
    }

    async fn create_kernel(&self, input: LaunchInput) -> Reply<KernelModel> { self.kernels.launch(input, None).await }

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

#[derive(serde::Serialize, schemars::JsonSchema)]
struct Status { version: &'static str, cwd: String }

async fn status(State(app): State<AppState>) -> Json<Status> { Json(Status { version: env!("CARGO_PKG_VERSION"), cwd: app.root.display().to_string() }) }

async fn list_kernels(State(app): State<AppState>) -> Json<Vec<KernelModel>> { Json(app.kernel_models().await) }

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

async fn get_kernel(State(app): State<AppState>, Path(kid): Path<String>) -> Reply<Json<KernelModel>> {
    app.kernel_model(&kid).await.map(Json).ok_or_else(no_kernel)
}

async fn delete_kernel(State(app): State<AppState>, Path(kid): Path<String>) -> Reply<StatusCode> {
    if app.delete_kernel(&kid).await { Ok(StatusCode::NO_CONTENT) } else { Err(no_kernel()) }
}

async fn interrupt(State(app): State<AppState>, Path(kid): Path<String>) -> Reply<StatusCode> {
    app.kernels.interrupt(&kid).await.map(|()| StatusCode::NO_CONTENT)
}

async fn restart(State(app): State<AppState>, Path(kid): Path<String>) -> Reply<Json<KernelModel>> { app.restart_kernel(&kid).await.map(Json) }

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct ChannelsQ { session_id: Option<String> }

async fn channels_ws(ws: WebSocketUpgrade, headers: HeaderMap, State(app): State<AppState>, Path(kid): Path<String>, Qry(q): Qry<ChannelsQ>) -> Reply {
    if !server::origin_ok(&headers) { return Err(fail(StatusCode::FORBIDDEN, "Origin does not match Host")); }
    let gk = app.kernels.get(&kid).await.ok_or_else(no_kernel)?;
    Ok(ws.on_upgrade(move |socket| kernel_client(socket, app.kernels, gk, q.session_id)))
}

async fn kernel_client(socket: WebSocket, kernels: Arc<Kernels>, gk: Arc<GatewayKernel>, sid: Option<String>) {
    let kid = gk.kid().to_string();
    mux_core::serve_ws(socket, gk.core().clone(), sid, move |session_id, msg| {
        let (kernels, kid) = (kernels.clone(), kid.clone());
        async move { kernels.handle_msg(&kid, &session_id, msg).await }
    }).await;
}

crate::routes! {
    get "/" => status ret(Status),
    pub get "/api/kernels" => list_kernels ret(Vec<KernelModel>),
    pub post "/api/kernels" => create_kernel body(CreateKernelBody) ret(KernelModel),
    pub get "/api/kernels/{kid}" => get_kernel ret(KernelModel),
    pub delete "/api/kernels/{kid}" => delete_kernel,
    pub post "/api/kernels/{kid}/interrupt" => interrupt,
    pub post "/api/kernels/{kid}/restart" => restart ret(KernelModel),
    pub get "/api/kernels/{kid}/channels" => channels_ws query(ChannelsQ),
}

fn base_routes() -> openapi::RouteSet<AppState> {
    routes().merge(contents::routes()).merge(sessions::routes()).merge(kernelspec::routes()).merge(mcp::routes()).merge(term::routes())
}

fn all_routes() -> openapi::RouteSet<AppState> {
    let base = base_routes();
    let public_doc = openapi::spec("jupygate", env!("CARGO_PKG_VERSION"), &base.routes, false);
    base.merge(openapi::openapi_routes(public_doc))
}

/// The OpenAPI document: with `full`, every route; otherwise the public ones only.
pub fn spec(full: bool) -> Value { let all = all_routes(); openapi::spec("jupygate", env!("CARGO_PKG_VERSION"), &all.routes, full) }

fn router(app: AppState) -> Router {
    let inner = all_routes().router.layer(axum::extract::DefaultBodyLimit::disable()).with_state(app.clone());
    server::with_auth(inner, app.token.clone(), app.trust_loopback)
}

pub fn main() {
    let args = server::cli_args(&service::JUPYGATE, &bootstrap::JUPYGATE, |a| server::ServerOpts::parse(a.iter().cloned(), USAGE).map(|_| ()));
    let o = server::ServerOpts::parse(args, USAGE).unwrap_or_else(|e| { eprintln!("{e}"); process::exit(2) });
    let token = o.load_token().unwrap_or_else(|e| { eprintln!("{e}"); process::exit(2) });
    let root = std::path::absolute(&o.root).expect("absolute served root");
    // Safety: main() is still single-threaded before starting the Tokio runtime.
    unsafe { bootstrap::init_cli(&bootstrap::JUPYGATE, &o.bootstrap); }
    tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("tokio runtime").block_on(async move {
        let kernels = Arc::new(Kernels::new(root.clone(), "jupygate"));
        let sessions = Arc::new(Sessions::new());
        let terminals = Arc::new(Terminals::new(root.clone()));
        let app = AppState { kernels, sessions, terminals, mcp: Arc::new(Mcp::default()), token, trust_loopback: o.trust_loopback, root: Arc::new(root) };
        let (listener, self_url) = o.bind().unwrap_or_else(|e| { eprintln!("bind failed: {e}"); process::exit(2) });
        SELF_URL.set(self_url).expect("set once");
        let cull_idle = o.cull_idle;
        server::spawn_cull(app.clone(), move |a| async move { for kid in a.kernels.idle(cull_idle, |_, _| false).await { a.delete_kernel(&kid).await; } });
        let signal = server::shutdown_with_mcp(o.exit_with_parent, app.mcp.clone());
        server::serve_router(listener, o.tls, o.host(), router(app.clone()), signal).await;
        app.kernels.shutdown().await;
        app.terminals.shutdown().await;
    });
}
