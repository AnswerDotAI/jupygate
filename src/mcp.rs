//! Thin stateful workbench MCP frontend for kernel lifecycle and execution.

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Json, Response};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::env;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::api::{Body, Reply};
use crate::gateway::{KernelEntry, KernelModel, KernelPool, LaunchInput, ManagedKernel};
use crate::kernelspec;
use crate::server::origin_ok;
use crate::session::{Msg, iopub};
use aihist::output as render;

const PROTOCOLS: [&str; 2] = ["2025-11-25", "2025-06-18"];

fn env_bin_dir(prefix: &Path) -> PathBuf { prefix.join(if cfg!(windows) { "Scripts" } else { "bin" }) }

fn strip_caller_key(k: &str) -> bool {
    matches!(k, "PATH" | "VIRTUAL_ENV" | "_CE_CONDA" | "_CE_M") || ["CONDA_", "PYTHON", "PIP_", "UV_"].iter().any(|p| k.starts_with(p))
        || (k != "JUPYGATE_AGENT" && k.starts_with("JUPYGATE_"))
}

/// Merge local MCP caller defaults into the gateway's environment, preserving gateway Python/venv/constraints while keeping caller exports and non-env `PATH` entries.
pub fn merge_caller_env(caller_env: Option<&HashMap<String, String>>) -> Option<HashMap<String, String>> {
    let caller = caller_env.filter(|e| !e.is_empty())?;
    let caller_bins: Vec<PathBuf> =
        ["VIRTUAL_ENV", "CONDA_PREFIX"].into_iter().filter_map(|k| caller.get(k)).filter(|v| !v.is_empty()).map(|v| env_bin_dir(Path::new(v))).collect();
    let mut out: HashMap<String, String> = caller.iter().filter(|(k, _)| !strip_caller_key(k)).map(|(k, v)| (k.clone(), v.clone())).collect();
    if let Some(caller_path) = caller.get("PATH") {
        let mut dirs: Vec<PathBuf> = Vec::new();
        let mut push = |d: PathBuf| { if !d.as_os_str().is_empty() && !dirs.contains(&d) { dirs.push(d); } };
        for k in ["VIRTUAL_ENV", "CONDA_PREFIX"] { if let Some(p) = env::var_os(k).filter(|v| !v.is_empty()) { push(env_bin_dir(Path::new(&p))); } }
        for d in env::split_paths(caller_path) { if !caller_bins.contains(&d) { push(d); } }
        if let Some(gw_path) = env::var_os("PATH") { for d in env::split_paths(&gw_path) { push(d); } }
        if let Ok(joined) = env::join_paths(&dirs) { out.insert("PATH".into(), joined.to_string_lossy().into_owned()); }
    }
    Some(out)
}

/// What the shared `/mcp` routes need from a gateway, `jupygate` or `rustygate`.
pub trait McpBackend: Clone + Send + Sync + 'static {
    type Entry: KernelEntry;
    fn mcp(&self) -> &Mcp;
    fn pool(&self) -> &Arc<KernelPool<Self::Entry>>;
    fn create_kernel(&self, input: LaunchInput) -> impl Future<Output = Reply<KernelModel>> + Send;
    /// Delete a kernel, and forget it in every MCP session.
    fn delete_kernel(&self, kid: &str) -> impl Future<Output = bool> + Send;
    /// Restart a kernel. One that fails to restart is deleted.
    fn restart_kernel(&self, kid: &str) -> impl Future<Output = Reply<KernelModel>> + Send;
}

/// One client's session. `cancel` ends all its requests, and `inflight` holds a child token for each. `made` maps each kernel the session created to its autoclose setting.
#[derive(Default)]
struct McpSession {
    defaults: Defaults, protocol: &'static str, cancel: CancellationToken, inflight: HashMap<String, CancellationToken>, current: Option<String>,
    made: HashMap<String, bool>
}

/// Per-session kernel-creation defaults, sent by the client as a `jupygate` extension field in the initialize params. `env` merges over the kernel's inherited environment.
#[derive(Default, Clone, serde::Deserialize)]
#[serde(default)]
struct Defaults { cwd: Option<String>, env: Option<HashMap<String, String>>, startup: Option<String>, quiet: bool, cull_idle: Option<f64> }

/// MCP transport sessions. The current-kernel pointer lives here, never in model-visible tool arguments.
pub struct Mcp { sessions: Mutex<HashMap<String, McpSession>>, server_name: &'static str, server_version: &'static str }

struct InflightGuard<'a> { mcp: &'a Mcp, sid: &'a str, request: String }
impl Drop for InflightGuard<'_> { fn drop(&mut self) { self.mcp.session(self.sid, |s| s.inflight.remove(&self.request)); } }

impl Default for Mcp { fn default() -> Self { Self::new("jupygate", env!("CARGO_PKG_VERSION")) } }
fn rpc_result(id: Value, result: Value) -> Value { json!({"jsonrpc": "2.0", "id": id, "result": result}) }

fn rpc_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message.into()}})
}

fn refuse(status: StatusCode, id: Value, code: i64, message: &str) -> Response { (status, Json(rpc_error(id, code, message))).into_response() }

fn text_block(text: impl Into<String>) -> Value { json!({"type": "text", "text": text.into()}) }

fn tool_result(content: Vec<Value>, is_error: bool) -> Value { json!({"content": content, "isError": is_error}) }

fn text_result(text: impl Into<String>) -> Value { tool_result(vec![text_block(text)], false) }

fn error_result(text: impl Into<String>) -> Value { tool_result(vec![text_block(text)], true) }

fn tools(kernels: &[String]) -> Vec<Value> {
    let kernel = |description: &str| json!({"kernel": {"type": "string", "description": description}});
    let target = kernel("Kernel id or unique id prefix; omit for current");
    let tools = [
        ("list_kernels", "List gateway kernels and which kernel is current for this MCP session.", json!({}), None), ("create",
            "Create a new kernel and make it current for this MCP session. Returns kernel-specific usage guidance. Kernels this session creates stop at session end unless autoclose=false.",
            json!({
                "kernel": {"type": "string", "enum": kernels, "description": "Kernel implementation"},
                "autoclose": {"type": "boolean", "description": "Stop the new kernel at session end (default true)"},
            }), Some("kernel")), ("use_kernel", "Select an already-running kernel as current for this MCP session, without changing or restarting it.",
            kernel("Kernel id or unique id prefix"), Some("kernel")),
        ("delete_kernel", "Stop a kernel permanently and forget it. With no argument, stops this MCP session's current kernel.", target.clone(), None), ("exec",
            "Execute code exactly as written in the current kernel, preserving state across calls. Call create or use_kernel first; execution never creates or switches kernels (except subagent sessions, which auto-create a kernel of the parent session's implementation on first exec).",
            json!({"code": {"type": "string", "description": "Code to execute"}}), Some("code")), ("restart",
            "Restart a kernel under the same id with a fresh interpreter. Python startup reruns on kernels this MCP session created.", target.clone(), None),
        ("interrupt", "Interrupt a kernel, normally to interrupt a concurrently running exec call.", target, None),
    ];
    tools.into_iter().map(|(name, description, properties, required)| {
        let schema = json!({"type": "object", "additionalProperties": false, "properties": properties, "required": required.as_slice()});
        json!({"name": name, "description": description, "inputSchema": schema})
    }).collect()
}

fn arg<'a>(args: &'a Map<String, Value>, name: &str) -> Result<Option<&'a str>, String> {
    match args.get(name) { None | Some(Value::Null) => Ok(None), Some(Value::String(v)) => Ok(Some(v)), Some(_) => Err(format!("{name} must be a string")) }
}

fn bool_arg(args: &Map<String, Value>, name: &str) -> Result<Option<bool>, String> {
    match args.get(name) { None | Some(Value::Null) => Ok(None), Some(Value::Bool(v)) => Ok(Some(*v)), Some(_) => Err(format!("{name} must be a boolean")) }
}

fn required_arg<'a>(args: &'a Map<String, Value>, name: &str) -> Result<&'a str, String> {
    arg(args, name)?.ok_or_else(|| format!("missing required argument {name}"))
}

fn kernel_reply(action: &str, model: &KernelModel) -> String {
    let path = model.path.as_deref().map(|p| format!(" for {p}")).unwrap_or_default();
    let guide = match model.language.as_str() {
        "python" => "\nExec runs Python/IPython cells; magics such as %%bash work as written.",
        "bpl" => "\nExec runs BPL. Names persist across calls; separate statements with ⋄ or newlines. Python startup/inspectors do not run.", _ => ""
    };
    format!("{action} kernel {}{path} kernel={} language={}{guide}", model.id, model.name, model.language)
}

/// A tool result with `reply`, then any startup output. Text blocks before the last end their own line.
fn started_result(reply: String, startup: Vec<Value>) -> Value {
    let mut blocks = vec![text_block(reply)];
    blocks.extend(startup);
    let last = blocks.len() - 1;
    for b in &mut blocks[..last] {
        if let Some(t) = b["text"].as_str().filter(|t| !t.is_empty() && !t.ends_with('\n')).map(|t| format!("{t}\n")) { b["text"] = t.into(); }
    }
    tool_result(blocks, false)
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> { headers.get(name).and_then(|v| v.to_str().ok()).filter(|v| !v.is_empty()) }

async fn resolve_kernel<B: McpBackend>(backend: &B, selector: &str) -> Result<Arc<ManagedKernel<B::Entry>>, String> {
    if selector.is_empty() { return Err("kernel selector must not be empty".into()); }
    let mut found: Vec<_> = backend.pool().list().await.into_iter().filter(|gk| gk.kid().starts_with(selector)).collect();
    match found.len() {
        0 => Err(format!("no kernel matching {selector:?}")), 1 => Ok(found.remove(0)), _ => Err(format!("kernel selector {selector:?} is ambiguous"))
    }
}

/// Run a session's startup code if `m` is a Python kernel. Returns its output, unless the session is quiet.
async fn run_startup<B: McpBackend>(backend: &B, m: &KernelModel, d: &Defaults, cancel: &CancellationToken) -> Result<Vec<Value>, String> {
    let Some(src) = d.startup.as_deref().filter(|_| m.language == "python") else { return Ok(vec![]) };
    let msgs = backend.pool().mcp_execute(&m.id, src, cancel).await?;
    let failed = msgs.iter().any(|m| m.msg_type() == "error");
    let output = if msgs.is_empty() || (d.quiet && !failed) { vec![] } else { render_output(&msgs) };
    if failed {
        return Err(format!("startup failed:\n{}", output.iter().filter_map(|b| b["text"].as_str()).collect::<Vec<_>>().join("\n")));
    }
    Ok(output)
}

const NO_CURRENT: &str = "no current kernel: call create or use_kernel first";

impl Mcp {
    pub fn new(server_name: &'static str, server_version: &'static str) -> Self { Self { sessions: Mutex::new(HashMap::new()), server_name, server_version } }

    /// Count each session as a connection to its current kernel.
    pub fn add_connections<'a>(&self, models: impl IntoIterator<Item = &'a mut KernelModel>) {
        let sessions = self.sessions.lock().unwrap();
        for m in models { m.connections += sessions.values().filter(|s| s.current.as_ref() == Some(&m.id)).count(); }
    }

    /// Build base `KernelModel`s for every kernel in `pool`, including MCP session connections.
    pub async fn kernel_models<E: KernelEntry>(&self, pool: &KernelPool<E>) -> Vec<KernelModel> {
        let mut ms = Vec::new();
        for gk in pool.list().await { ms.push(gk.model().await); }
        self.add_connections(&mut ms);
        ms
    }

    fn initialize_session(&self, known: Option<&str>, protocol: &'static str, defaults: Defaults) -> String {
        let mut sessions = self.sessions.lock().unwrap();
        let sid = known.filter(|sid| sessions.contains_key(*sid)).map_or_else(|| Uuid::new_v4().simple().to_string(), String::from);
        let session = sessions.entry(sid.clone()).or_default();
        (session.protocol, session.defaults) = (protocol, defaults);
        sid
    }

    /// Read or change session `sid`. None if there's no such session.
    fn session<T>(&self, sid: &str, f: impl FnOnce(&mut McpSession) -> T) -> Option<T> { self.sessions.lock().unwrap().get_mut(sid).map(f) }

    /// Cancel every MCP request so gateway shutdown drains immediately.
    pub fn cancel_all(&self) { for s in self.sessions.lock().unwrap().values() { s.cancel.cancel(); } }

    pub fn clear_kernel(&self, kid: &str) {
        for s in self.sessions.lock().unwrap().values_mut() {
            if s.current.as_deref() == Some(kid) { s.current = None; }
            s.made.remove(kid);
        }
    }

    /// The session's current kernel, if it still exists
    async fn current<B: McpBackend>(&self, backend: &B, sid: &str) -> Option<String> {
        let kid = self.session(sid, |s| s.current.clone()).flatten()?;
        if backend.pool().get(&kid).await.is_none() { self.clear_kernel(&kid); return None; }
        Some(kid)
    }

    /// The kernel that a tool's optional `kernel` argument selects, or else the session's current one
    async fn target<B: McpBackend>(&self, backend: &B, sid: &str, args: &Map<String, Value>) -> Result<String, String> {
        match arg(args, "kernel")? {
            Some(selector) => resolve_kernel(backend, selector).await.map(|gk| gk.kid().to_string()),
            None => self.current(backend, sid).await.ok_or_else(|| NO_CURRENT.into()),
        }
    }

    /// Create a kernel for `sid`, run any startup code, then select it.
    async fn open<B: McpBackend>(&self, backend: &B, sid: &str, args: &Map<String, Value>, cancel: &CancellationToken) -> Result<Value, String> {
        let kernel = required_arg(args, "kernel")?;
        let autoclose = bool_arg(args, "autoclose")?.unwrap_or(true);
        let d = self.session(sid, |s| s.defaults.clone()).unwrap_or_default();
        let cwd = arg(args, "cwd")?.filter(|c| !c.is_empty()).map(String::from).or_else(|| d.cwd.clone());
        let input = LaunchInput { name: Some(kernel.into()), cwd, appendenv: merge_caller_env(d.env.as_ref()),
            cull_idle: autoclose.then_some(d.cull_idle).flatten(), launcher: Some("mcp".into()), ..Default::default() };
        let m = backend.create_kernel(input).await.map_err(|e| e.1)?;
        let startup = match run_startup(backend, &m, &d, cancel).await {
            Ok(output) => output, Err(e) => { backend.delete_kernel(&m.id).await; return Err(format!("{e}\nThe kernel was stopped.")); }
        };
        // `DELETE /mcp` may have ended the session meanwhile.
        let selected = self.session(sid, |s| {
            s.made.insert(m.id.clone(), autoclose);
            s.current = Some(m.id.clone());
        });
        if selected.is_none() { if autoclose { backend.delete_kernel(&m.id).await; } return Err("MCP session ended".into()); }
        Ok(started_result(kernel_reply("created", &m), startup))
    }

    async fn call_tool<B: McpBackend>(
        &self, backend: &B, sid: &str, name: &str, args: &Map<String, Value>, cancel: &CancellationToken) -> Result<Value, String> {
        match name {
            "list_kernels" => {
                let current = self.current(backend, sid).await;
                let mut ms = self.kernel_models(backend.pool()).await;
                ms.sort_by(|a, b| a.id.cmp(&b.id));
                let is_current = |m: &&KernelModel| current.as_ref() == Some(&m.id);
                let lines = ms.iter().map(|m| {
                    let path = m.path.as_deref().map(|p| format!("  path={p}")).unwrap_or_default();
                    let cur = if is_current(&m) { "  <- current" } else { "" };
                    format!("{}  {}  kernel={}  language={}  connections={}{path}{cur}", m.id, m.execution_state, m.name, m.language, m.connections)
                }).collect::<Vec<_>>();
                let mut result = text_result(if lines.is_empty() { "no kernels".into() } else { lines.join("\n") });
                result["_meta"] = json!({"current_kernel": ms.iter().find(is_current).map(|m| &m.name)});
                Ok(result)
            }
            "create" => self.open(backend, sid, args, cancel).await,
            "use_kernel" => {
                let m = resolve_kernel(backend, required_arg(args, "kernel")?).await?.model().await;
                if matches!(m.execution_state.as_str(), "dead" | "restarting") { return Err(format!("kernel {} is {}", m.id, m.execution_state)); }
                self.session(sid, |s| s.current = Some(m.id.clone()));
                Ok(text_result(kernel_reply("current", &m)))
            }
            "exec" => {
                let code = required_arg(args, "code")?;
                let Some(kid) = self.current(backend, sid).await else {
                    let mut missing = error_result(NO_CURRENT);
                    missing["_meta"] = json!({"no_current_kernel": true});
                    return Ok(missing);
                };
                Ok(tool_result(render_output(&backend.pool().mcp_execute(&kid, code, cancel).await?), false))
            }
            "delete_kernel" => {
                let kid = self.target(backend, sid, args).await?;
                if backend.delete_kernel(&kid).await { Ok(text_result(format!("deleted kernel {kid}"))) } else { Err("no such kernel".into()) }
            }
            "restart" => {
                let kid = self.target(backend, sid, args).await?;
                let defaults = self.session(sid, |s| s.made.contains_key(&kid).then(|| s.defaults.clone())).flatten();
                let m = backend.restart_kernel(&kid).await.map_err(|e| e.1)?;
                let startup = match defaults { Some(d) => run_startup(backend, &m, &d, cancel).await?, None => vec![] };
                Ok(started_result(format!("restarted kernel {kid}"), startup))
            }
            "interrupt" => {
                let kid = self.target(backend, sid, args).await?;
                backend.pool().interrupt(&kid).await.map_err(|e| e.1)?;
                Ok(text_result(format!("interrupt sent to kernel {kid}")))
            }
            _ => Err(format!("unknown tool {name:?}")),
        }
    }

    async fn handle_post<B: McpBackend>(&self, backend: &B, headers: HeaderMap, msg: Value) -> Response {
        if !msg.is_object() { return refuse(StatusCode::BAD_REQUEST, Value::Null, -32600, "batch requests are not supported"); }
        let (id, method, params) = (msg["id"].clone(), msg["method"].as_str().unwrap_or(""), &msg["params"]);
        if !origin_ok(&headers) { return refuse(StatusCode::FORBIDDEN, id, -32000, "Origin does not match Host"); }
        let sid = header(&headers, "mcp-session-id");
        if method == "initialize" {
            let defaults = match serde_json::from_value::<Option<Defaults>>(params["jupygate"].clone()) {
                Ok(d) => d.unwrap_or_default(), Err(e) => return refuse(StatusCode::OK, id, -32602, &format!("invalid params.jupygate: {e}"))
            };
            if defaults.cull_idle.is_some_and(|s| !s.is_finite() || s < 0.0) {
                return refuse(StatusCode::OK, id, -32602, "cull_idle must be a non-negative number of seconds");
            }
            let protocol = PROTOCOLS.into_iter().find(|p| params["protocolVersion"] == *p).unwrap_or(PROTOCOLS[0]);
            let sid = self.initialize_session(sid, protocol, defaults);
            let result = json!({
                "protocolVersion": protocol,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": self.server_name, "version": self.server_version},
                "jupygate": true,
                "instructions": "Select a kernel with create(kernel=...) or use_kernel(kernel=...), then run code with exec(code=...). Kernel implementations are listed in create's schema; creation and selection return usage guidance. New kernels require an explicit implementation; exec never creates or switches kernels. Kernels this session creates autoclose by default. Python startup/inspectors run only in Python kernels this session creates.",
            });
            return ([("mcp-session-id", sid)], Json(rpc_result(id, result))).into_response();
        }
        let Some(sid) = sid else { return refuse(StatusCode::BAD_REQUEST, id, -32000, "missing Mcp-Session-Id"); };
        let Some(protocol) = self.session(sid, |s| s.protocol) else { return refuse(StatusCode::NOT_FOUND, id, -32000, "unknown Mcp-Session-Id"); };
        if header(&headers, "mcp-protocol-version").is_some_and(|sent| sent != protocol) {
            return refuse(StatusCode::BAD_REQUEST, id, -32000, &format!("expected MCP-Protocol-Version {protocol}"));
        }
        if method == "notifications/cancelled" {
            let request = params["requestId"].to_string();
            if self.session(sid, |s| s.inflight.get(&request).map(CancellationToken::cancel)).flatten().is_some() {
                eprintln!("MCP session {sid} cancelling request {request}");
            }
        }
        if id.is_null() { return StatusCode::ACCEPTED.into_response(); }
        Json(match method {
            "ping" => rpc_result(id, json!({})),
            "tools/list" => rpc_result(id, json!({"tools": tools(&kernelspec::names().await)})),
            "tools/call" => {
                let request = id.to_string();
                let Some(cancel) = self.session(sid, |s| {
                    let token = s.cancel.child_token();
                    s.inflight.insert(request.clone(), token.clone());
                    token
                }) else { return refuse(StatusCode::NOT_FOUND, id, -32000, "unknown Mcp-Session-Id"); };
                let _inflight = InflightGuard { mcp: self, sid, request };
                let args = params["arguments"].as_object().cloned().unwrap_or_default();
                let result = self.call_tool(backend, sid, params["name"].as_str().unwrap_or(""), &args, &cancel).await;
                if cancel.is_cancelled() { return StatusCode::ACCEPTED.into_response(); }
                rpc_result(id, result.unwrap_or_else(error_result))
            }
            _ => rpc_error(id, -32601, format!("method not found: {method}")),
        }).into_response()
    }

    async fn handle_delete<B: McpBackend>(&self, backend: &B, headers: HeaderMap) -> Response {
        if !origin_ok(&headers) { return StatusCode::FORBIDDEN.into_response(); }
        let session = self.sessions.lock().unwrap().remove(header(&headers, "mcp-session-id").unwrap_or(""));
        let Some(session) = session else { return StatusCode::NOT_FOUND.into_response(); };
        session.cancel.cancel();
        for (kid, autoclose) in session.made { if autoclose { backend.delete_kernel(&kid).await; } }
        StatusCode::NO_CONTENT.into_response()
    }
}

/// MCP content for an execution's iopub messages: the text, then one image per display.
fn render_output(msgs: &[Msg]) -> Vec<Value> {
    let r = render::render(iopub(msgs), render::RenderMode::Mcp);
    let text = (!r.text.is_empty() || r.images.is_empty()).then(|| text_block(r.text));
    text.into_iter().chain(r.images.into_iter().map(|(mime, data)| json!({"type": "image", "data": data, "mimeType": mime}))).collect()
}

async fn post<S: McpBackend>(State(app): State<S>, headers: HeaderMap, Body(msg): Body<Value>) -> Response { app.mcp().handle_post(&app, headers, msg).await }

async fn delete_session<S: McpBackend>(State(app): State<S>, headers: HeaderMap) -> Response { app.mcp().handle_delete(&app, headers).await }

pub fn routes<S: McpBackend>() -> crate::openapi::RouteSet<S> {
    use crate::openapi::{Route, RouteSet};
    RouteSet { router: axum::Router::new().route("/mcp", axum::routing::post(post::<S>).delete(delete_session::<S>)), routes: vec![
        Route { method: "post", path: "/mcp", handler: concat!(module_path!(), "::post"), public: false, query: None, body: None, ret: None },
        Route { method: "delete", path: "/mcp", handler: concat!(module_path!(), "::delete_session"), public: false, query: None, body: None, ret: None },
    ] }
}
