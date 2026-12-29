//! Terminals: gateway-hosted ptys, siblings of kernels. REST + a terminado-compatible websocket at `/terminals/websocket/{name}`, over ptymini's Rust core. Text frames carry JSON arrays: `setup`, `stdout`, `gap`, `disconnect` out; `stdin`, `set_size` in.

use crate::api::{Body, Fail, PathQ, Qry, Reply, bad_request, fail};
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
pub struct TermModel { pub name: String, pub path: Option<String>, pub alive: bool, pub last_activity: String }

/// Async Tokio bridge over a `PtyCore`: wires its change hook once to a `watch` channel.
#[derive(Clone)]
pub struct PtyWatch { pub core: Arc<PtyCore>, changed: watch::Sender<()>, write_lock: Arc<tokio::sync::Mutex<()>> }

impl PtyWatch {
    pub fn new(core: PtyCore) -> Self {
        let (changed, _) = watch::channel(());
        let hook = changed.clone();
        core.set_callback(Arc::new(move || { let _ = hook.send(()); }));
        Self { core: Arc::new(core), changed, write_lock: Arc::new(tokio::sync::Mutex::new(())) }
    }

    pub fn reader(&self) -> PtyReader { PtyReader { core: self.core.clone(), rx: self.changed.subscribe(), off: self.core.start() } }

    /// Wait until the pty exits and is reaped.
    pub async fn wait_exit(&self) {
        let mut rx = self.changed.subscribe();
        loop { rx.mark_unchanged(); if !self.core.alive() || rx.changed().await.is_err() { return; } }
    }

    /// Write `data` to the pty master on Tokio's blocking pool, serialized across concurrent writers so large writes cannot interleave or stall worker threads.
    pub async fn write(&self, data: impl Into<Vec<u8>>) -> std::io::Result<()> {
        let guard = self.write_lock.clone().lock_owned().await;
        let (core, data) = (self.core.clone(), data.into());
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            core.write(&data)
        }).await.map_err(std::io::Error::other)?
    }
}

/// Async cursor over a `PtyWatch`'s output ring.
pub struct PtyReader { core: Arc<PtyCore>, rx: watch::Receiver<()>, off: u64 }

impl PtyReader {
    /// Wait for the next output chunk or dropped-byte gap, or `None` once the pty has exited and all buffered bytes are read.
    pub async fn next(&mut self) -> Option<(Vec<u8>, u64)> {
        loop {
            self.rx.mark_unchanged();
            let (data, new_off, dropped, alive) = self.core.read_from(self.off, None);
            self.off = new_off;
            if dropped > 0 || !data.is_empty() { return Some((data, dropped)); }
            if !alive || self.rx.changed().await.is_err() { return None; }
        }
    }

    pub fn exit_code(&self) -> Option<i32> { self.core.exit_code() }
}

/// One pty session backed by `PtyWatch`.
pub struct TermSession {
    name: String, pty: PtyWatch, path: Mutex<Option<String>>,
    /// How many websocket clients are attached
    attached: AtomicUsize,
}

impl TermSession {
    fn new(name: &str, core: PtyCore, path: Option<String>) -> Arc<TermSession> {
        Arc::new(TermSession { name: name.into(), pty: PtyWatch::new(core), path: Mutex::new(path), attached: AtomicUsize::new(0) })
    }

    /// The path the terminal is bound to, which follows renames
    pub fn path(&self) -> Option<String> { self.path.lock().unwrap().clone() }
    pub fn attached(&self) -> usize { self.attached.load(Ordering::Relaxed) }
    pub fn last_activity(&self) -> f64 { self.pty.core.last_activity() }

    fn model(&self) -> TermModel {
        TermModel { name: self.name.clone(), path: self.path(), alive: self.pty.core.alive(),
            last_activity: crate::contents::rfc3339_secs(self.pty.core.last_activity()) }
    }

    /// Escalate SIGHUP/SIGCONT/SIGINT/SIGTERM, then SIGKILL if `force`; true once reaped (`!alive()`).
    async fn terminate(&self, force: bool) -> bool {
        let core = self.pty.core.clone();
        tokio::task::spawn_blocking(move || core.terminate(force)).await.unwrap_or(false)
    }
}

fn start_failed(e: impl std::fmt::Display) -> Fail { fail(StatusCode::INTERNAL_SERVER_ERROR, format!("terminal failed to start: {e}")) }

fn no_terminal() -> Fail { fail(StatusCode::NOT_FOUND, "no such terminal") }

/// Named-session registry: get-or-create by name or binding, list, terminate.
pub struct Terminals { terms: Arc<Mutex<HashMap<String, Arc<TermSession>>>>, argv: Vec<String>, root: PathBuf, next: AtomicUsize }

fn default_argv() -> Vec<String> { vec![std::env::var("SHELL").unwrap_or_else(|_| "bash".into()), "-i".into()] }

impl Terminals {
    pub fn new(root: PathBuf) -> Terminals { Terminals { terms: Arc::new(Mutex::new(HashMap::new())), argv: default_argv(), root, next: AtomicUsize::new(1) } }

    fn spawn_locked(
        &self, terms: &mut HashMap<String, Arc<TermSession>>, name: Option<String>, path: Option<String>, body: TermCreateBody
    ) -> std::io::Result<Arc<TermSession>> {
        let name = name.unwrap_or_else(|| {
            loop { let n = self.next.fetch_add(1, Ordering::Relaxed).to_string(); if !terms.contains_key(&n) { break n; } }
        });
        let argv = body.argv.as_deref().unwrap_or(&self.argv);
        let cwd = paths::process_cwd(&self.root, body.cwd.as_deref(), path.as_deref())?;
        let options = SpawnOptions { cwd: cwd.as_deref(), env: body.env.as_ref(), appendenv: body.appendenv.as_ref(), rc: body.rc.as_deref() };
        let core = PtyCore::spawn_opts(argv, options, body.rows.unwrap_or(24), body.cols.unwrap_or(80), 1_000_000, true)?;
        let t = TermSession::new(&name, core, path);
        terms.insert(name, t.clone());
        let (registry, pty) = (self.terms.clone(), t.pty.clone());
        tokio::spawn(async move {
            pty.wait_exit().await;
            registry.lock().unwrap().retain(|_, t| t.pty.core.alive());
        });
        Ok(t)
    }

    fn lock_live(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<TermSession>>> {
        let mut terms = self.terms.lock().unwrap();
        terms.retain(|_, t| t.pty.core.alive());
        terms
    }

    fn check_path(&self, path: Option<&str>) -> Reply<()> { if let Some(p) = path { paths::canonical_rel(&self.root, p).map_err(bad_request)?; } Ok(()) }

    /// Get a live session matching `body.path` or `body.name`, or invoke `backend.prepare_term_env` and start a new one. Exited sessions are removed automatically. Auto names count up and are never reused.
    fn create(&self, mut body: TermCreateBody, backend: &impl TermBackend) -> Reply<Arc<TermSession>> {
        let (name, path) = (body.name.take(), body.path.take().filter(|p| !p.is_empty()));
        self.check_path(path.as_deref())?;
        let mut terms = self.lock_live();
        if let Some(p) = path.as_deref() && let Some(t) = terms.values().find(|t| t.path().as_deref() == Some(p)) { return Ok(t.clone()); }
        if let Some(n) = name.as_deref() && let Some(t) = terms.get(n) { return Ok(t.clone()); }
        backend.prepare_term_env(&mut body.env, &mut body.appendenv).map_err(start_failed)?;
        self.spawn_locked(&mut terms, name, path, body).map_err(start_failed)
    }

    fn get(&self, name: &str) -> Option<Arc<TermSession>> { self.lock_live().get(name).cloned() }
    pub fn any_alive(&self, pred: impl Fn(&TermSession) -> bool) -> bool { self.lock_live().values().any(|t| pred(t)) }

    fn models(&self, path: Option<&str>) -> Vec<TermModel> {
        self.lock_live().values().filter(|t| path.is_none_or(|p| t.path().as_deref() == Some(p))).map(|t| t.model()).collect()
    }

    async fn delete(&self, name: &str) -> bool { self.delete_matching(|t| t.name == name).await > 0 }

    /// Rebind terminals after a file or folder was renamed. Their processes keep running.
    pub fn rename(&self, old: &str, new: &str) {
        for t in self.lock_live().values() {
            let mut path = t.path.lock().unwrap();
            if let Some(to) = path.as_deref().and_then(|p| paths::moved(p, old, new)) { *path = Some(to); }
        }
    }

    /// Stop every terminal bound to `prefix` or a path under it.
    pub async fn delete_bound(&self, prefix: &str) -> usize {
        if prefix.is_empty() { return 0; }
        self.delete_matching(|t| t.path().is_some_and(|p| std::path::Path::new(&p).starts_with(prefix))).await
    }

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

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct TermCreateBody {
    name: Option<String>, path: Option<String>, argv: Option<Vec<String>>, env: Option<HashMap<String, String>>, appendenv: Option<HashMap<String, String>>,
    cwd: Option<String>, rows: Option<u16>, cols: Option<u16>, rc: Option<String>
}

/// What the shared `/api/terminals` routes need from a gateway, `jupygate` or `rustygate`.
pub trait TermBackend: Clone + Send + Sync + 'static {
    fn terminals(&self) -> &Terminals;
    /// Customize `(env, appendenv)` for a new terminal right before spawning (not called when reusing a live session).
    fn prepare_term_env(&self, _env: &mut Option<HashMap<String, String>>, _appendenv: &mut Option<HashMap<String, String>>) -> Result<(), String> { Ok(()) }
}

async fn list_terms<S: TermBackend>(State(app): State<S>, Qry(q): Qry<PathQ>) -> Reply<Json<Vec<TermModel>>> {
    let path = q.path.as_deref().filter(|p| !p.is_empty());
    app.terminals().check_path(path)?;
    Ok(Json(app.terminals().models(path)))
}

async fn create_term<S: TermBackend>(State(app): State<S>, Body(b): Body<TermCreateBody>) -> Reply<(StatusCode, Json<TermModel>)> {
    Ok((StatusCode::CREATED, Json(app.terminals().create(b, &app)?.model())))
}

async fn get_term<S: TermBackend>(State(app): State<S>, Path(name): Path<String>) -> Reply<Json<TermModel>> {
    app.terminals().get(&name).map(|t| Json(t.model())).ok_or_else(no_terminal)
}

async fn delete_term<S: TermBackend>(State(app): State<S>, Path(name): Path<String>) -> Reply<StatusCode> {
    if app.terminals().delete(&name).await { Ok(StatusCode::NO_CONTENT) } else { Err(no_terminal()) }
}

async fn channel<S: TermBackend>(ws: WebSocketUpgrade, headers: HeaderMap, State(app): State<S>, Path(name): Path<String>) -> Reply {
    if !crate::server::origin_ok(&headers) { return Err(fail(StatusCode::FORBIDDEN, "Origin does not match Host")); }
    let t = app.terminals().get(&name).ok_or_else(no_terminal)?;
    Ok(ws.on_upgrade(move |socket| client_session(socket, t)))
}

/// Incrementally decode UTF-8 bytes, holding an incomplete trailing sequence in `carry` until more bytes arrive (or replacing it with U+FFFD when `flush` is true).
fn decode_utf8(carry: &mut Vec<u8>, chunk: &[u8], flush: bool) -> String {
    carry.extend_from_slice(chunk);
    let (mut out, mut keep) = (String::new(), 0);
    let mut chunks = carry.utf8_chunks().peekable();
    while let Some(c) = chunks.next() {
        out.push_str(c.valid());
        let inv = c.invalid();
        if inv.is_empty() { continue; }
        if !flush && chunks.peek().is_none() && std::str::from_utf8(inv).is_err_and(|e| e.error_len().is_none()) { keep = inv.len(); }
        else { out.push('\u{FFFD}'); }
    }
    carry.drain(..carry.len() - keep);
    out
}

async fn send_stdout(sink: &mut futures_util::stream::SplitSink<WebSocket, Message>, carry: &mut Vec<u8>, chunk: &[u8], flush: bool) -> bool {
    use futures_util::SinkExt;
    let s = decode_utf8(carry, chunk, flush);
    s.is_empty() || sink.send(Message::Text(json!(["stdout", s]).to_string().into())).await.is_ok()
}

struct AttachedGuard<'a>(&'a TermSession);
impl Drop for AttachedGuard<'_> { fn drop(&mut self) { self.0.attached.fetch_sub(1, Ordering::Relaxed); } }

async fn client_session(socket: WebSocket, t: Arc<TermSession>) {
    use futures_util::{SinkExt, StreamExt};
    let (mut sink, mut stream) = socket.split();
    let text = |v: Value| Message::Text(v.to_string().into());
    if sink.send(text(json!(["setup", {"name": t.name}]))).await.is_err() { return; }
    t.attached.fetch_add(1, Ordering::Relaxed);
    let _attached = AttachedGuard(&t);
    let pump = async {
        let mut reader = t.pty.reader();
        let mut carry = Vec::new();
        while let Some((data, dropped)) = reader.next().await {
            if dropped > 0 && (!send_stdout(&mut sink, &mut carry, &[], true).await || sink.send(text(json!(["gap", dropped]))).await.is_err()) { return; }
            if !data.is_empty() && !send_stdout(&mut sink, &mut carry, &data, false).await { return; }
        }
        let _ = send_stdout(&mut sink, &mut carry, &[], true).await;
        let _ = sink.send(text(json!(["disconnect", 1, reader.exit_code()]))).await;
        let _ = sink.send(Message::Close(None)).await;
    };
    let reader = async {
        while let Some(Ok(m)) = stream.next().await {
            match m {
                Message::Text(s) => {
                    let Ok(Value::Array(a)) = serde_json::from_str::<Value>(&s) else { continue; };
                    match a.as_slice() {
                        [Value::String(op), Value::String(d), ..] if op == "stdin" => { let _ = t.pty.write(d.as_bytes()).await; }
                        [Value::String(op), r, c, ..] if op == "set_size" => {
                            if let (Some(r), Some(c)) = (r.as_u64().and_then(|n| u16::try_from(n).ok()), c.as_u64().and_then(|n| u16::try_from(n).ok())) {
                                let _ = t.pty.core.resize(r, c);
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
    <S: TermBackend>;
    pub get "/api/terminals" => list_terms query(PathQ) ret(Vec<TermModel>),
    pub post "/api/terminals" => create_term body(TermCreateBody) ret(TermModel),
    pub get "/api/terminals/{name}" => get_term ret(TermModel),
    pub delete "/api/terminals/{name}" => delete_term,
    pub get "/terminals/websocket/{name}" => channel,
}
