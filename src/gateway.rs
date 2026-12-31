//! Reusable kernel lifecycle primitives and standalone kernel mux/registry for `jupygate`.

use axum::extract::ws::{WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Json;
use kernmini::ConnectionInfo;
use std::borrow::Borrow;
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};
use tokio::{task, time};
pub use tokio_util::sync::CancellationToken;
pub use tokio_util::task::TaskTracker;

use crate::api::{Fail, Qry, Reply, bad_request, fail};
use crate::channels::KernelChannels;
use crate::kernelspec;
use crate::mux_core::{ChannelState, KernelRequest, MuxCore};
use crate::paths;
use crate::proc::{KernelProc, SpawnOpts};
use crate::server::{cull_cutoff, now, should_cull};
use crate::session::Msg;

pub const START_TIMEOUT: Duration = Duration::from_secs(60);

pub fn no_kernel() -> Fail { fail(StatusCode::NOT_FOUND, "no such kernel") }

/// Validate a per-kernel `cull_idle` timeout: non-negative finite seconds (`0` disables per-kernel culling).
pub fn validate_cull_idle(cull_idle: Option<f64>) -> Result<Option<f64>, &'static str> {
    match cull_idle {
        Some(s) if !s.is_finite() || s < 0.0 => Err("cull_idle must be a non-negative number of seconds"), Some(s) if s > 0.0 => Ok(Some(s)), _ => Ok(None)
    }
}

// Typed inputs to resolve a kernel launch recipe (shared by REST, MCP, and downstream hosts).
#[derive(Clone, Default, serde::Deserialize, schemars::JsonSchema)]
pub struct LaunchInput {
    pub name: Option<String>, pub path: Option<String>, pub argv: Option<Vec<String>>, pub env: Option<HashMap<String, String>>,
    pub appendenv: Option<HashMap<String, String>>, pub cwd: Option<String>, pub cull_idle: Option<f64>, #[serde(skip)] pub launcher: Option<String>
}

/// Resolved kernel launch recipe: fixed at creation and replayed on every restart.
#[derive(Clone)]
pub struct Launch {
    pub name: String, pub argv: Vec<String>,
    /// The kernelspec's `env`, merged before host env and `appendenv`.
    pub ks_env: HashMap<String, String>,
    /// Explicit base environment replacement (`env`), if requested.
    pub env: Option<HashMap<String, String>>,
    /// Explicit environment overlay (`appendenv`), winning over kernelspec env and host env.
    pub appendenv: HashMap<String, String>,
    /// Explicit working directory override (`cwd`); `None` derives from path or served root.
    pub cwd: Option<String>, pub message_interrupt: bool, pub cull_idle: Option<f64>, pub launcher: Option<String>,
}

impl Launch {
    /// Work out a recipe on the blocking pool, since that reads kernelspecs from disk.
    pub async fn resolve(input: LaunchInput) -> Reply<Self> { task::spawn_blocking(move || Self::from_input(input)).await? }

    fn from_input(input: LaunchInput) -> Reply<Self> {
        let cull_idle = validate_cull_idle(input.cull_idle).map_err(bad_request)?;
        let (name, argv, ks_env, message_interrupt) = if let Some(argv) = input.argv {
            if let Some(name) = input.name { return Err(bad_request(format!("name={name} cannot be combined with argv"))); }
            (String::new(), argv, HashMap::new(), false)
        } else {
            let name = input.name.unwrap_or_else(|| kernelspec::DEFAULT.into());
            let mut specs = kernelspec::load();
            let Some(ks) = specs.remove(&name) else { return Err(bad_request(kernelspec::unknown(&name, &specs))); };
            let ks_env = ks.env().into_iter().map(|(k, v)| (k, v.as_str().unwrap_or_default().to_string())).collect();
            (name, ks.argv(None), ks_env, ks.message_interrupt())
        };
        if argv.is_empty() { return Err(bad_request("kernel argv is empty")); }
        Ok(Self { name, argv, ks_env, env: input.env, appendenv: input.appendenv.unwrap_or_default(), cwd: input.cwd, message_interrupt, cull_idle,
            launcher: input.launcher })
    }

    /// Spawn a process from this recipe with per-spawn path, connection prefix, and host-supplied environment.
    /// Precedence: inherited -> `ks_env` -> `host_env` -> `env` -> `appendenv` -> `JUPYGATE_*`.
    pub fn spawn_with(&self, root: &Path, kid: &str, path: Option<&str>, conn_prefix: &str, host_env: HashMap<String, String>) -> std::io::Result<KernelProc> {
        let env_cwd = self.env.as_ref().and_then(|e| e.get("KERNEL_WORKING_DIR")).map(String::as_str).filter(|s| !s.is_empty());
        let cwd = paths::process_cwd(root, self.cwd.as_deref().or(env_cwd), path)?;
        let mut appendenv = self.ks_env.clone();
        appendenv.extend(host_env);
        if let Some(env) = self.env.as_ref() { appendenv.extend(env.iter().map(|(k, v)| (k.clone(), v.clone()))); }
        appendenv.extend(self.appendenv.iter().map(|(k, v)| (k.clone(), v.clone())));
        let url = crate::SELF_URL.get().map(String::as_str);
        let extra = [
            ("JUPYGATE_URL", url), ("JUPYGATE_ROOT", root.to_str()), ("JUPYGATE_KERNEL_ID", Some(kid)), ("JUPYGATE_KERNEL_PATH", path),
            ("JUPYGATE_LAUNCHER", self.launcher.as_deref()),
        ];
        KernelProc::spawn(&SpawnOpts { argv: &self.argv, appendenv: Some(&appendenv), extra_env: &extra, cwd: cwd.as_deref().and_then(|p| p.to_str()),
            conn_prefix })
    }
}

/// Coarse process lifecycle phase; combined with `MuxCore::busy()` to yield standard Jupyter `execution_state`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecyclePhase { Running, Restarting, Dead }

struct LifecycleState { proc_: Option<KernelProc>, phase: LifecyclePhase, unresponsive: bool, last_beat: Option<f64> }

/// Reusable concrete kernel process lifecycle: launch recipe, optional process handle, phase, heartbeat health, cancellable deletion token, MCP execution lock, restart lock, and clean teardown.
pub struct KernelLifecycle {
    pub launch: Launch, state: std::sync::Mutex<LifecycleState>, deleted: CancellationToken, mcp_exec: Mutex<()>, restart_lock: Mutex<()>,
    pub core: Arc<MuxCore>
}

impl KernelLifecycle {
    pub fn new(launch: Launch, proc_: KernelProc, core: Arc<MuxCore>) -> Arc<Self> {
        Arc::new(Self { launch,
            state: std::sync::Mutex::new(LifecycleState { proc_: Some(proc_), phase: LifecyclePhase::Running, unresponsive: false, last_beat: None }),
            deleted: CancellationToken::new(), mcp_exec: Mutex::new(()), restart_lock: Mutex::new(()), core })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, LifecycleState> { self.state.lock().unwrap() }

    pub fn set_phase(&self, phase: LifecyclePhase) {
        let mut st = self.state();
        st.phase = phase;
        if phase != LifecyclePhase::Running { st.unresponsive = false; }
    }

    pub fn is_dead(&self) -> bool { self.state().phase == LifecyclePhase::Dead }
    pub fn mark_deleted(&self) { self.deleted.cancel(); }
    pub fn is_deleted(&self) -> bool { self.deleted.is_cancelled() }

    /// Build the base Jupyter `KernelModel` snapshot for this kernel.
    pub fn model(&self, path: Option<String>) -> KernelModel {
        let st = self.state();
        let (phase, unresponsive, pid, last_heartbeat) = (st.phase, st.unresponsive, st.proc_.as_ref().map_or(0, KernelProc::pid), st.last_beat);
        drop(st);
        let execution_state = match phase {
            LifecyclePhase::Restarting => "restarting", LifecyclePhase::Dead => "dead", LifecyclePhase::Running if self.core.busy() => "busy",
            LifecyclePhase::Running => "idle"
        };
        KernelModel { id: self.core.kid.clone(), name: self.launch.name.clone(), language: self.core.language(), execution_state: execution_state.into(),
            unresponsive, execution_lost: self.core.is_channel_lost(), connections: self.core.n_attached(), pid, last_heartbeat,
            last_activity: crate::server::rfc3339_secs(self.core.last_activity()), path }
    }

    /// Mark the kernel `dead` and broadcast the synthesized `dead` status.
    pub fn mark_dead(&self) {
        self.set_phase(LifecyclePhase::Dead);
        self.core.synthesize_status("dead");
    }

    fn watch(self: &Arc<Self>) { self.core.spawn_task(watch_lifecycle(self.clone())); }

    pub async fn interrupt(&self) -> Result<(), String> {
        if self.launch.message_interrupt { self.core.interrupt().await } else {
            let st = self.state();
            let Some(p) = st.proc_.as_ref() else { return Err("kernel is dead".into()); };
            p.interrupt();
            Ok(())
        }
    }

    pub async fn terminate_proc(&self) { let old = self.state().proc_.take(); if let Some(p) = old { p.stop().await; } }
}

/// The beat loop: process death broadcasts `dead`; three missed beats set `unresponsive = true`, the next echo clears it. Observational only - a kernel becomes dead only when its process exits.
async fn watch_lifecycle(lc: Arc<KernelLifecycle>) {
    let mut misses = 0;
    loop {
        if !lc.state().proc_.as_mut().is_some_and(KernelProc::alive) { break; }
        if let Some(ch) = lc.core.channels() {
            if ch.beat(Duration::from_secs(1)).await {
                misses = 0;
                let mut st = lc.state();
                st.last_beat = Some(now());
                if std::mem::replace(&mut st.unresponsive, false) { eprintln!("kernel {}: responsive again", lc.core.kid); }
            } else {
                misses += 1;
                let mut st = lc.state();
                if misses >= 3 && st.phase == LifecyclePhase::Running && !std::mem::replace(&mut st.unresponsive, true) {
                    eprintln!("kernel {}: unresponsive, 3 heartbeats missed", lc.core.kid);
                }
            }
        }
        time::sleep(Duration::from_secs(1)).await;
    }
    let died = {
        let mut st = lc.state();
        if st.phase == LifecyclePhase::Running {
            st.phase = LifecyclePhase::Dead;
            st.unresponsive = false;
            true
        } else { false }
    };
    if died { lc.core.synthesize_status("dead"); }
}

/// Product-specific attachment owned alongside a `KernelLifecycle` inside `KernelPool`.
pub trait KernelEntry: Send + Sync + Sized + 'static {
    fn core(&self) -> &Arc<MuxCore>;
    fn path(&self) -> Option<String> { None }
    fn spawn_env(&self) -> Result<HashMap<String, String>, String> { Ok(HashMap::new()) }
    fn on_iopub(self: &Arc<Self>, msg: Msg) { self.core().deliver_iopub(msg); }
    fn on_reply(self: &Arc<Self>, msg: Msg) { self.core().deliver_reply(msg); }
    fn init(self: &Arc<Self>, _ch: Arc<KernelChannels>) -> impl Future<Output = Result<(), String>> + Send { async { Ok(()) } }
    fn on_stop_channels(&self) {}
    fn on_close(self: &Arc<Self>) -> impl Future<Output = ()> + Send { async {} }
    fn on_connected(&self) {}
    fn handle_message(&self, msg: Msg) -> impl Future<Output = Result<(), String>> + Send { self.core().handle_message(msg) }
    fn on_interrupt(&self) {}
    /// Runs before a restart stops the old process. The function it returns runs once the new process is ready.
    fn on_restart(self: &Arc<Self>) -> impl Future<Output = impl FnOnce() + Send> + Send { async { || {} } }
}

/// A live kernel process plus its `KernelLifecycle` and host-specific entry.
pub struct ManagedKernel<E> { pub lifecycle: Arc<KernelLifecycle>, pub entry: Arc<E> }

impl<E> ManagedKernel<E> {
    pub fn kid(&self) -> &str { &self.lifecycle.core.kid }
    pub fn core(&self) -> &Arc<MuxCore> { &self.lifecycle.core }
}

impl<E: KernelEntry> ManagedKernel<E> { pub fn model(&self) -> KernelModel { self.lifecycle.model(self.entry.path()) } }

#[derive(Clone, serde::Serialize, schemars::JsonSchema)]
pub struct KernelModel {
    pub id: String, pub name: String, pub language: String, pub execution_state: String, pub unresponsive: bool, pub execution_lost: bool,
    pub connections: usize, pub pid: u32, pub last_heartbeat: Option<f64>, pub last_activity: String, pub path: Option<String>
}

/// Transition to dead and run close cleanup if an async `create` future is dropped before publication.
struct AbortCreateGuard<E: KernelEntry> { teardowns: TaskTracker, entry: Option<Arc<E>> }
impl<E: KernelEntry> AbortCreateGuard<E> { fn disarm(&mut self) { self.entry = None; } }
impl<E: KernelEntry> Drop for AbortCreateGuard<E> {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            entry.core().transition(ChannelState::Dead);
            self.teardowns.spawn(async move { close_entry(&entry).await; });
        }
    }
}

async fn stop_entry_channels<E: KernelEntry>(entry: &Arc<E>, next: ChannelState) {
    entry.core().stop_channels(next).await;
    entry.on_stop_channels();
}

async fn close_entry<E: KernelEntry>(entry: &Arc<E>) {
    entry.core().close().await;
    entry.on_stop_channels();
    entry.on_close().await;
}

async fn shutdown_kernel<E: KernelEntry>(gk: &ManagedKernel<E>) {
    gk.lifecycle.mark_deleted();
    gk.lifecycle.mark_dead();
    close_entry(&gk.entry).await;
    gk.lifecycle.terminate_proc().await;
}

async fn connect_and_init<E: KernelEntry>(conn: &ConnectionInfo, username: &str, entry: &Arc<E>) -> Result<Arc<KernelChannels>, String> {
    let ready = async {
        let connected = KernelChannels::connect(conn, username).await?;
        let ch = connected.channels.clone();
        let (iopub, reply) = (entry.clone(), entry.clone());
        entry.core().attach(connected, move |msg| iopub.on_iopub(msg), move |msg| reply.on_reply(msg));
        entry.init(ch.clone()).await?;
        Ok(ch)
    };
    time::timeout(START_TIMEOUT, ready).await.map_err(|_| "kernel startup timed out".to_string())?
}

/// Start one kernel process and connect its channels under `START_TIMEOUT`. `None` if `shutdown` or `cancel` ended it. The process is stopped unless it's returned.
async fn bring_up<E: KernelEntry>(
    root: &Path, username: &'static str, launch: &Launch, entry: &Arc<E>, shutdown: &CancellationToken, cancel: Option<&CancellationToken>
) -> Option<Result<(KernelProc, Arc<KernelChannels>), String>> {
    let (entry_c, launch_c, root) = (entry.clone(), launch.clone(), root.to_path_buf());
    let spawn = task::spawn_blocking(move || {
        launch_c.spawn_with(&root, &entry_c.core().kid, entry_c.path().as_deref(), username, entry_c.spawn_env()?).map_err(|e| e.to_string())
    });
    let proc_ = match spawn.await.expect("spawn task panicked") { Ok(p) => p, Err(e) => return Some(Err(e)) };
    let wait_cancel = async {
        match cancel { Some(c) => tokio::select! { _ = shutdown.cancelled() => {}, _ = c.cancelled() => {} }, None => shutdown.cancelled().await }
    };
    let error = tokio::select! {
        biased;
        () = wait_cancel => None,
        res = connect_and_init(proc_.info(), username, entry) => match res { Ok(ch) => return Some(Ok((proc_, ch))), Err(e) => Some(e) }
    };
    stop_entry_channels(entry, ChannelState::Initializing(None)).await;
    proc_.stop().await;
    error.map(Err)
}

/// Concrete owner of live kernel entries, process lifecycle, cancellation, and teardown.
pub struct KernelPool<E: KernelEntry> {
    kernels: RwLock<HashMap<String, Arc<ManagedKernel<E>>>>, teardowns: TaskTracker, shutdown: CancellationToken, root: PathBuf, username: &'static str
}

impl<E: KernelEntry> KernelPool<E> {
    pub fn new(root: PathBuf, username: &'static str) -> Self {
        Self { kernels: RwLock::new(HashMap::new()), teardowns: TaskTracker::new(), shutdown: CancellationToken::new(), root, username }
    }

    pub fn root(&self) -> &Path { &self.root }

    pub async fn get(&self, kid: &str) -> Option<Arc<ManagedKernel<E>>> { self.kernels.read().await.get(kid).cloned() }

    pub async fn list(&self) -> Vec<Arc<ManagedKernel<E>>> { self.kernels.read().await.values().cloned().collect() }

    pub async fn find(&self, pred: impl Fn(&ManagedKernel<E>) -> bool) -> Vec<Arc<ManagedKernel<E>>> {
        self.kernels.read().await.values().filter(|gk| pred(gk)).cloned().collect()
    }

    pub async fn idle(&self, secs: f64, protected: impl Fn(&ManagedKernel<E>, f64) -> bool) -> Vec<String> {
        let t = now();
        self.kernels.read().await.values().filter(|gk| {
            let Some(cutoff) = cull_cutoff(t, secs, gk.lifecycle.launch.cull_idle) else { return false };
            should_cull(gk.core().last_activity(), cutoff, gk.core().busy(), protected(gk, cutoff))
        }).map(|gk| gk.kid().to_string()).collect()
    }

    async fn teardown(gk: Arc<ManagedKernel<E>>) {
        let _guard = gk.lifecycle.restart_lock.lock().await;
        shutdown_kernel(&gk).await;
    }

    /// Start a kernel, publish it in the pool and watch its heartbeat.
    pub async fn create(&self, launch: Launch, entry: Arc<E>, cancel: Option<&CancellationToken>) -> Reply<Arc<ManagedKernel<E>>> {
        let mut guard = AbortCreateGuard { teardowns: self.teardowns.clone(), entry: Some(entry.clone()) };
        let started = self.start(launch, &entry, cancel).await;
        guard.disarm();
        if started.is_err() { close_entry(&entry).await; }
        started.map_err(|e| fail(StatusCode::INTERNAL_SERVER_ERROR, format!("kernel failed to start: {e}")))
    }

    async fn start(&self, launch: Launch, entry: &Arc<E>, cancel: Option<&CancellationToken>) -> Result<Arc<ManagedKernel<E>>, String> {
        let cancelled = || self.shutdown.is_cancelled() || cancel.is_some_and(CancellationToken::is_cancelled);
        let cancel_err = || if self.shutdown.is_cancelled() { "gateway shutting down" } else { "request cancelled" }.to_string();
        if cancelled() { return Err(cancel_err()); }
        let (proc_, ch) = bring_up(&self.root, self.username, &launch, entry, &self.shutdown, cancel).await.ok_or_else(cancel_err)??;
        if !entry.core().transition(ChannelState::Ready(ch)) { proc_.stop().await; return Err("kernel channels lost during startup".into()); }
        let mut map = self.kernels.write().await;
        if cancelled() {
            drop(map);
            proc_.stop().await;
            return Err(cancel_err());
        }
        let gk = Arc::new(ManagedKernel { lifecycle: KernelLifecycle::new(launch, proc_, entry.core().clone()), entry: entry.clone() });
        gk.lifecycle.watch();
        map.insert(gk.kid().into(), gk.clone());
        Ok(gk)
    }

    async fn remove(&self, kid: &str, only_dead: bool) -> Option<Arc<ManagedKernel<E>>> {
        let gk = {
            let mut map = self.kernels.write().await;
            if only_dead && !map.get(kid)?.lifecycle.is_dead() { return None; }
            let gk = map.remove(kid)?;
            gk.lifecycle.mark_deleted();
            gk
        };
        let _ = self.teardowns.spawn(Self::teardown(gk.clone())).await;
        Some(gk)
    }

    /// Remove `kid`, cancel any in-flight restart, and shut down its process/channels/entry.
    pub async fn delete(&self, kid: &str) -> Option<Arc<ManagedKernel<E>>> { self.remove(kid, false).await }

    /// Remove and tear down any dead kernels matching `pred`.
    pub async fn remove_dead(&self, pred: impl Fn(&ManagedKernel<E>) -> bool) { for gk in self.find(pred).await { self.remove(gk.kid(), true).await; } }

    async fn run_restart(&self, gk: Arc<ManagedKernel<E>>) -> Reply<Arc<ManagedKernel<E>>> {
        let _restarting = gk.lifecycle.restart_lock.lock().await;
        if gk.lifecycle.is_deleted() { return Err(no_kernel()); }
        gk.lifecycle.set_phase(LifecyclePhase::Restarting);
        stop_entry_channels(&gk.entry, ChannelState::Initializing(None)).await;
        gk.core().synthesize_status("restarting");
        let ready = gk.entry.on_restart().await;
        gk.lifecycle.terminate_proc().await;
        if gk.lifecycle.is_deleted() { return Err(no_kernel()); }
        let started = bring_up(&self.root, self.username, &gk.lifecycle.launch, &gk.entry, &gk.lifecycle.deleted, None).await.ok_or_else(no_kernel)?;
        let installed = match started { Ok((proc_, ch)) => self.install(&gk, proc_, ch).await, Err(e) => Err(e) };
        if gk.lifecycle.is_deleted() { return Err(no_kernel()); }
        if let Err(e) = installed {
            self.kernels.write().await.remove(gk.kid());
            shutdown_kernel(&gk).await;
            return Err(fail(StatusCode::INTERNAL_SERVER_ERROR, format!("restart failed, kernel removed: {e}")));
        }
        gk.core().synthesize_status("starting");
        gk.lifecycle.watch();
        ready();
        Ok(gk.clone())
    }

    /// Give `gk` its new process. Stop that process instead if its channels failed or the kernel was deleted.
    async fn install(&self, gk: &ManagedKernel<E>, proc_: KernelProc, ch: Arc<KernelChannels>) -> Result<(), String> {
        let map = self.kernels.read().await; // Deletion needs the write lock.
        if !gk.lifecycle.is_deleted() && gk.core().transition(ChannelState::Ready(ch)) {
            let mut st = gk.lifecycle.state();
            st.proc_ = Some(proc_);
            st.phase = LifecyclePhase::Running;
            return Ok(());
        }
        drop(map);
        stop_entry_channels(&gk.entry, ChannelState::Initializing(None)).await;
        proc_.stop().await;
        Err("kernel channels lost during restart".into())
    }

    /// Terminate and respawn on the pool's teardown tracker so caller disconnect cannot abandon the transition.
    pub async fn restart(self: &Arc<Self>, kid: &str) -> Reply<Arc<ManagedKernel<E>>> {
        let gk = self.get(kid).await.ok_or_else(no_kernel)?;
        let this = self.clone();
        self.teardowns.spawn(async move { this.run_restart(gk).await }).await?
    }

    /// Interrupt `kid`.
    pub async fn interrupt(&self, kid: &str) -> Reply<()> {
        let gk = self.get(kid).await.ok_or_else(no_kernel)?;
        gk.entry.on_interrupt();
        gk.lifecycle.interrupt().await.map_err(|e| fail(StatusCode::INTERNAL_SERVER_ERROR, e))
    }

    /// Serialize MCP calls. Cancelling stops the wait to submit, or interrupts `code` if it's running.
    pub async fn mcp_execute(&self, kid: &str, code: &str, cancel: &CancellationToken) -> Result<Vec<Msg>, String> {
        const CANCELLED: &str = "request cancelled";
        let gk = self.get(kid).await.ok_or("no such kernel")?;
        let core = gk.core();
        let _exec = cancel.run_until_cancelled(gk.lifecycle.mcp_exec.lock()).await.ok_or(CANCELLED)?;
        let mut msg = core.request_msg(KernelRequest::code(code), None);
        let mid = msg.msg_id().to_string();
        let execute = async {
            core.wait_idle().await.map_err(|e| e.to_string())?;
            let running = core.begin_collector(&mut msg);
            gk.entry.handle_message(msg).await?;
            running.collect(Msg::is_output).await.map_err(|e| e.to_string())
        };
        if let Some(output) = cancel.run_until_cancelled(execute).await { return output; }
        if core.is_active_running(&mid) && let Err(e) = self.interrupt(kid).await { eprintln!("MCP interrupt failed for kernel {kid}: {}", e.1); }
        Err(CANCELLED.into())
    }

    pub async fn shutdown(&self) {
        self.shutdown.cancel();
        let gks: Vec<_> = { let mut map = self.kernels.write().await; map.drain().map(|(_, gk)| { gk.lifecycle.mark_deleted(); gk }).collect() };
        for gk in gks { self.teardowns.spawn(Self::teardown(gk)); }
        self.teardowns.close();
        self.teardowns.wait().await;
    }
}

/// Standalone gateway kernel entry with standard Jupyter message delivery.
pub struct KernelMux { pub core: Arc<MuxCore>, path: std::sync::Mutex<Option<String>> }

impl KernelMux {
    pub fn new(path: Option<String>) -> Arc<Self> { Arc::new(Self { core: MuxCore::new("jupygate"), path: std::sync::Mutex::new(path) }) }

    pub fn path(&self) -> Option<String> { self.path.lock().unwrap().clone() }
    pub fn set_path(&self, path: Option<String>) { *self.path.lock().unwrap() = path; }
}

impl KernelEntry for KernelMux {
    fn core(&self) -> &Arc<MuxCore> { &self.core }
    fn path(&self) -> Option<String> { KernelMux::path(self) }
}

pub type GatewayKernel = ManagedKernel<KernelMux>;

/// All live standalone kernels, keyed solely by kernel ID. Path-based reuse belongs in `/api/sessions`.
pub type Kernels = KernelPool<KernelMux>;

impl Kernels {
    /// Spawn a new independent kernel, wait until ready, and publish it under a fresh ID.
    pub async fn launch(&self, mut input: LaunchInput, cancel: Option<&CancellationToken>) -> Reply<Arc<GatewayKernel>> {
        let path = input.path.take();
        self.create(Launch::resolve(input).await?, KernelMux::new(path), cancel).await
    }
}

/// What the shared gateway status and `/api/kernels/{kid}` routes need from a host, `jupygate` or `rustygate`.
pub trait KernelBackend: Clone + Send + Sync + 'static {
    type Entry: KernelEntry;
    type Model: serde::Serialize + schemars::JsonSchema + Borrow<KernelModel> + Send + 'static;
    fn version(&self) -> &'static str;
    fn pool(&self) -> &Arc<KernelPool<Self::Entry>>;
    fn model_of(&self, gk: &ManagedKernel<Self::Entry>) -> Self::Model;
    fn kernel_model(&self, kid: &str) -> impl Future<Output = Option<Self::Model>> + Send {
        async move { self.pool().get(kid).await.map(|gk| self.model_of(&gk)) }
    }
    fn kernel_models(&self) -> impl Future<Output = Vec<Self::Model>> + Send {
        async move { self.pool().list().await.iter().map(|gk| self.model_of(gk)).collect() }
    }
    /// Delete a kernel and clean up any host-side references to it.
    fn delete_kernel(&self, kid: &str) -> impl Future<Output = bool> + Send;
    /// Restart a kernel. One that fails to restart is deleted.
    fn restart_kernel(&self, kid: &str) -> impl Future<Output = Reply<Self::Model>> + Send;
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct Status { version: &'static str, cwd: String }

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct ChannelsQ { session_id: Option<String> }

async fn status<S: KernelBackend>(State(app): State<S>) -> Json<Status> {
    Json(Status { version: app.version(), cwd: app.pool().root().display().to_string() })
}

async fn get_kernel<S: KernelBackend>(State(app): State<S>, AxPath(kid): AxPath<String>) -> Reply<Json<S::Model>> {
    app.kernel_model(&kid).await.map(Json).ok_or_else(no_kernel)
}

async fn delete_kernel<S: KernelBackend>(State(app): State<S>, AxPath(kid): AxPath<String>) -> Reply<StatusCode> {
    if app.delete_kernel(&kid).await { Ok(StatusCode::NO_CONTENT) } else { Err(no_kernel()) }
}

async fn interrupt<S: KernelBackend>(State(app): State<S>, AxPath(kid): AxPath<String>) -> Reply<StatusCode> {
    app.pool().interrupt(&kid).await.map(|()| StatusCode::NO_CONTENT)
}

async fn restart<S: KernelBackend>(State(app): State<S>, AxPath(kid): AxPath<String>) -> Reply<Json<S::Model>> { app.restart_kernel(&kid).await.map(Json) }

async fn channels_ws<S: KernelBackend>(
    ws: WebSocketUpgrade, headers: HeaderMap, State(app): State<S>, AxPath(kid): AxPath<String>, Qry(q): Qry<ChannelsQ>) -> Reply {
    if !crate::server::origin_ok(&headers) { return Err(fail(StatusCode::FORBIDDEN, "Origin does not match Host")); }
    let gk = app.pool().get(&kid).await.ok_or_else(no_kernel)?;
    Ok(ws.on_upgrade(move |socket| kernel_client(socket, gk, q.session_id)))
}

async fn kernel_client<E: KernelEntry>(socket: WebSocket, gk: Arc<ManagedKernel<E>>, sid: Option<String>) {
    let (core, entry) = (gk.core().clone(), gk.entry.clone());
    crate::mux_core::serve_ws(socket, core, sid, move || entry.on_connected(), move |msg| {
        let gk = gk.clone();
        async move {
            if gk.lifecycle.is_deleted() { return Err("no such kernel".into()); }
            if msg.channel == "control" && msg.msg_type() == "interrupt_request" { gk.entry.on_interrupt(); }
            gk.entry.handle_message(msg).await
        }
    }).await;
}

crate::routes! {
    <S: KernelBackend>;
    get "/" => status ret(Status),
    pub get "/api/kernels/{kid}" => get_kernel ret(S::Model),
    pub delete "/api/kernels/{kid}" => delete_kernel,
    pub post "/api/kernels/{kid}/interrupt" => interrupt,
    pub post "/api/kernels/{kid}/restart" => restart ret(S::Model),
    pub get "/api/kernels/{kid}/channels" => channels_ws query(ChannelsQ),
}
