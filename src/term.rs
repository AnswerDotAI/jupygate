//! Terminals: gateway-hosted ptys, siblings of kernels. REST + a terminado-compatible websocket at `/terminals/websocket/{name}`, over ptymini's Rust core. Text frames carry JSON arrays: `setup`, `stdout`, `gap`, `disconnect` out; `stdin`, `set_size` in.

use crate::api::{Body, Fail, Reply, fail};
use crate::paths;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Json;
use ptymini::{PtyCore, SpawnOptions};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}};
use tokio::sync::watch;

#[derive(Clone, serde::Serialize, schemars::JsonSchema)]
pub struct TermModel { pub name: String, pub alive: bool, pub last_activity: String }

/// One pty session: the core's change hook wakes a tokio `watch` channel, which is the whole asyncio bridge - no event loop machinery crosses the thread boundary.
pub struct TermSession {
    pub name: String, pub core: PtyCore, pub path: Option<String>, changed: watch::Sender<()>,
    /// How many websocket clients are attached
    attached: AtomicUsize,
}

impl TermSession {
    fn new(name: &str, core: PtyCore, path: Option<String>) -> Arc<TermSession> {
        let (tx, _) = watch::channel(());
        let hook = tx.clone();
        core.set_callback(Arc::new(move || { let _ = hook.send(()); }));
        Arc::new(TermSession { name: name.into(), core, path, changed: tx, attached: AtomicUsize::new(0) })
    }

    pub fn subscribe(&self) -> watch::Receiver<()> { self.changed.subscribe() }
    pub fn attached(&self) -> usize { self.attached.load(Ordering::Relaxed) }
    pub fn alive(&self) -> bool { self.core.alive() }
    pub fn last_activity(&self) -> f64 { self.core.last_activity() }

    pub fn model(&self) -> TermModel {
        TermModel { name: self.name.clone(), alive: self.core.alive(), last_activity: crate::contents::rfc3339_secs(self.core.last_activity()) }
    }

    /// Escalate SIGHUP/SIGCONT/SIGINT/SIGTERM, then SIGKILL if `force`; true once reaped (`!alive()`).
    pub async fn terminate(self: &Arc<Self>, force: bool) -> bool {
        let s = self.clone();
        tokio::task::spawn_blocking(move || s.core.terminate(force)).await.unwrap_or(false)
    }
}

/// The reply when a terminal can't start
pub fn start_failed(e: impl std::fmt::Display) -> Fail { fail(StatusCode::INTERNAL_SERVER_ERROR, format!("terminal failed to start: {e}")) }

pub fn no_terminal() -> Fail { fail(StatusCode::NOT_FOUND, "no such terminal") }

/// Named-session registry: get-or-create by name or binding, list, terminate.
pub struct Terminals { terms: Arc<Mutex<HashMap<String, Arc<TermSession>>>>, argv: Vec<String>, root: PathBuf, next: AtomicUsize }

fn default_argv() -> Vec<String> { vec![std::env::var("SHELL").unwrap_or_else(|_| "bash".into()), "-i".into()] }

impl Terminals {
    pub fn new(root: PathBuf) -> Terminals { Terminals { terms: Arc::new(Mutex::new(HashMap::new())), argv: default_argv(), root, next: AtomicUsize::new(1) } }

    fn spawn_locked(&self, terms: &mut HashMap<String, Arc<TermSession>>, body: TermCreateBody, path: Option<String>) -> std::io::Result<Arc<TermSession>> {
        let name = body.name.unwrap_or_else(|| {
            loop { let n = self.next.fetch_add(1, Ordering::Relaxed).to_string(); if !terms.contains_key(&n) { break n; } }
        });
        let argv = body.argv.as_deref().unwrap_or(&self.argv);
        let cwd = paths::process_cwd(&self.root, body.cwd.as_deref(), None)?;
        let options = SpawnOptions { cwd: cwd.as_deref(), env: body.env.as_ref(), appendenv: body.appendenv.as_ref(), rc: body.rc.as_deref() };
        let core = PtyCore::spawn_opts(argv, options, body.rows.unwrap_or(24), body.cols.unwrap_or(80), 1_000_000, true)?;
        let t = TermSession::new(&name, core, path);
        terms.insert(name, t.clone());
        let (registry, session) = (self.terms.clone(), t.clone());
        let mut changed = t.subscribe();
        tokio::spawn(async move {
            while session.core.alive() && changed.changed().await.is_ok() {}
            registry.lock().unwrap().retain(|_, t| t.core.alive());
        });
        Ok(t)
    }

    fn lock_live(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<TermSession>>> {
        let mut terms = self.terms.lock().unwrap();
        terms.retain(|_, t| t.core.alive());
        terms
    }

    /// Get a live session by `name`, or start a new one with the supplied `env`, `appendenv`, and `cwd`. Exited sessions are removed automatically. Auto names count up and are never reused.
    pub fn create(&self, body: TermCreateBody) -> std::io::Result<Arc<TermSession>> {
        let mut terms = self.lock_live();
        if let Some(name) = body.name.as_deref() && let Some(t) = terms.get(name) { return Ok(t.clone()); }
        self.spawn_locked(&mut terms, body, None)
    }

    /// Atomically reuse a live terminal matching `path` or `name`, or invoke `build` and spawn a bound terminal.
    pub fn create_bound(&self, name: Option<&str>, path: Option<String>, build: impl FnOnce() -> Reply<TermCreateBody>) -> Reply<Arc<TermSession>> {
        let mut terms = self.lock_live();
        if let Some(p) = path.as_deref() && let Some(t) = terms.values().find(|t| t.path.as_deref() == Some(p)) { return Ok(t.clone()); }
        if let Some(n) = name && let Some(t) = terms.get(n) { return Ok(t.clone()); }
        let body = build()?;
        self.spawn_locked(&mut terms, body, path).map_err(start_failed)
    }

    pub fn get(&self, name: &str) -> Option<Arc<TermSession>> { self.lock_live().get(name).cloned() }
    pub fn list(&self) -> Vec<Arc<TermSession>> { self.list_matching(|_| true) }
    pub fn list_matching(&self, pred: impl Fn(&TermSession) -> bool) -> Vec<Arc<TermSession>> {
        self.lock_live().values().filter(|t| pred(t)).cloned().collect()
    }
    pub fn any_alive(&self, pred: impl Fn(&TermSession) -> bool) -> bool { self.lock_live().values().any(|t| pred(t)) }
    pub fn models(&self) -> Vec<TermModel> { self.list().into_iter().map(|t| t.model()).collect() }
    pub async fn delete(&self, name: &str) -> bool { self.delete_matching(|t| t.name == name).await > 0 }

    pub async fn delete_matching(&self, pred: impl Fn(&TermSession) -> bool) -> usize {
        let victims: Vec<Arc<TermSession>> = {
            let mut terms = self.terms.lock().unwrap();
            let names: Vec<String> = terms.iter().filter(|(_, t)| pred(t)).map(|(n, _)| n.clone()).collect();
            names.into_iter().filter_map(|n| terms.remove(&n)).collect()
        };
        let n = victims.len();
        for t in victims { t.terminate(true).await; }
        n
    }

    /// Reap every terminal; nothing survives the registry.
    pub async fn shutdown(&self) { self.delete_matching(|_| true).await; }
}

#[derive(Default, serde::Deserialize, schemars::JsonSchema)]
pub struct TermCreateBody {
    pub name: Option<String>, pub argv: Option<Vec<String>>, pub env: Option<HashMap<String, String>>, pub appendenv: Option<HashMap<String, String>>,
    pub cwd: Option<String>, pub rows: Option<u16>, pub cols: Option<u16>, pub rc: Option<String>
}

async fn list_terms(State(app): State<crate::AppState>) -> Json<Vec<TermModel>> { Json(app.terminals.models()) }

async fn create_term(State(app): State<crate::AppState>, Body(b): Body<TermCreateBody>) -> Reply<(StatusCode, Json<TermModel>)> {
    Ok((StatusCode::CREATED, Json(app.terminals.create(b).map_err(start_failed)?.model())))
}

async fn get_term(State(app): State<crate::AppState>, Path(name): Path<String>) -> Reply<Json<TermModel>> {
    app.terminals.get(&name).map(|t| Json(t.model())).ok_or_else(no_terminal)
}

async fn delete_term(State(app): State<crate::AppState>, Path(name): Path<String>) -> Reply<StatusCode> {
    if app.terminals.delete(&name).await { Ok(StatusCode::NO_CONTENT) } else { Err(no_terminal()) }
}

async fn channel(ws: WebSocketUpgrade, headers: HeaderMap, State(app): State<crate::AppState>, Path(name): Path<String>) -> Reply {
    if !crate::server::origin_ok(&headers) { return Err(fail(StatusCode::FORBIDDEN, "Origin does not match Host")); }
    let t = app.terminals.get(&name).ok_or_else(no_terminal)?;
    Ok(ws.on_upgrade(move |socket| client_session(socket, t)))
}

/// Incrementally decode UTF-8 bytes, holding an incomplete trailing sequence in `carry` until more bytes arrive (or replacing it with U+FFFD when `flush` is true).
fn decode_utf8(carry: &mut Vec<u8>, chunk: &[u8], flush: bool) -> String {
    carry.extend_from_slice(chunk);
    let mut out = String::new();
    let mut i = 0;
    while i < carry.len() {
        match std::str::from_utf8(&carry[i..]) {
            Ok(s) => {
                out.push_str(s);
                i = carry.len();
            }
            Err(e) => {
                out.push_str(std::str::from_utf8(&carry[i..i + e.valid_up_to()]).unwrap());
                i += e.valid_up_to();
                match e.error_len() {
                    Some(n) => {
                        out.push('\u{FFFD}');
                        i += n;
                    }
                    None if flush => {
                        out.push('\u{FFFD}');
                        i = carry.len();
                    }
                    None => break,
                }
            }
        }
    }
    carry.drain(..i);
    out
}

struct AttachedGuard<'a>(&'a TermSession);
impl Drop for AttachedGuard<'_> { fn drop(&mut self) { self.0.attached.fetch_sub(1, Ordering::Relaxed); } }

pub async fn client_session(socket: WebSocket, t: Arc<TermSession>) {
    use futures_util::{SinkExt, StreamExt};
    let (mut sink, mut stream) = socket.split();
    let text = |v: Value| Message::Text(v.to_string().into());
    if sink.send(text(json!(["setup", {"name": t.name}]))).await.is_err() { return; }
    t.attached.fetch_add(1, Ordering::Relaxed);
    let _attached = AttachedGuard(&t);
    let pump = async {
        let mut rx = t.subscribe();
        let mut off = t.core.start();
        let mut carry = Vec::new();
        loop {
            rx.mark_unchanged();
            // Read `alive` before the ring: the reader marks the core dead only after its last append
            let alive = t.core.alive();
            let (data, new_off, dropped) = t.core.read_from(off, None);
            off = new_off;
            if dropped > 0 {
                let tail = decode_utf8(&mut carry, &[], true);
                if !tail.is_empty() && sink.send(text(json!(["stdout", tail]))).await.is_err() { return; }
                if sink.send(text(json!(["gap", dropped]))).await.is_err() { return; }
            }
            if !data.is_empty() {
                let s = decode_utf8(&mut carry, &data, false);
                if !s.is_empty() && sink.send(text(json!(["stdout", s]))).await.is_err() { return; }
            } else if !alive {
                let tail = decode_utf8(&mut carry, &[], true);
                if !tail.is_empty() { let _ = sink.send(text(json!(["stdout", tail]))).await; }
                let _ = sink.send(text(json!(["disconnect", 1, t.core.exit_code()]))).await;
                let _ = sink.send(Message::Close(None)).await;
                return;
            } else { let _ = rx.changed().await; }
        }
    };
    let reader = async {
        while let Some(Ok(m)) = stream.next().await {
            match m {
                Message::Text(s) => {
                    let Ok(Value::Array(a)) = serde_json::from_str::<Value>(&s) else { continue; };
                    match a.first().and_then(Value::as_str) {
                        Some("stdin") => { if let Some(d) = a.get(1).and_then(Value::as_str) { let _ = t.core.write(d.as_bytes()); } }
                        Some("set_size") => {
                            if let (Some(Ok(r)), Some(Ok(co))) =
                                (a.get(1).and_then(Value::as_u64).map(u16::try_from), a.get(2).and_then(Value::as_u64).map(u16::try_from)) {
                                    let _ = t.core.resize(r, co);
                                }
                        }
                        _ => {}
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    };
    tokio::select! { _ = pump => {}, _ = reader => {} }
}

crate::routes! {
    pub get "/api/terminals" => list_terms ret(Vec<TermModel>),
    pub post "/api/terminals" => create_term body(TermCreateBody) ret(TermModel),
    pub get "/api/terminals/{name}" => get_term ret(TermModel),
    pub delete "/api/terminals/{name}" => delete_term,
    pub get "/terminals/websocket/{name}" => channel,
}
