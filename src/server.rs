//! Shared CLI lifecycle, HTTP/TLS/UDS listener, authentication middleware, culling math, and start coordination.

use axum::Router;
use axum::extract::{ConnectInfo, DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::Response;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{env, fmt::Write as _, fs, io, process};
use tokio::time;

use crate::api::err;
use crate::bootstrap::{self, BootstrapOpts, EnvSpec};
use crate::gateway::ManagedKernel;
use crate::mcp::McpBackend;
use crate::service;

const SHARED_FLAGS: &str = "[--host H] [--port N] [--port-file PATH] [--unix-socket PATH] [--token T | --token-file PATH] [--trust-loopback] [--root DIR] [--tls] [--cull-idle SECONDS] [--exit-with-parent] [--myenv] [--env-dir DIR] [--base PREFIX]";

fn usage(name: &str, extra: &str) -> String {
    if extra.is_empty() { format!("usage: {name} {SHARED_FLAGS}") } else { format!("usage: {name} {SHARED_FLAGS} {extra}") }
}

fn die<T>(msg: impl std::fmt::Display) -> T {
    eprintln!("{msg}");
    process::exit(2);
}

#[derive(Default)]
struct ServerOpts {
    host: Option<String>, port: Option<u16>, port_file: Option<PathBuf>, unix_socket: Option<PathBuf>, token: Option<String>, token_file: Option<String>,
    trust_loopback: bool,
    /// Built-in self-signed HTTPS/WSS (`--tls`): required by remote `jupygate` and `rustygate` deployments directly without assuming a reverse proxy.
    tls: bool, root: PathBuf, cull_idle: f64, exit_with_parent: bool, bootstrap: BootstrapOpts,
}

enum Listener { Tcp(std::net::TcpListener), Unix(std::os::unix::net::UnixListener, PathBuf) }

/// Reads the value after a command-line flag.
pub type FlagValue<'a> = &'a mut dyn FnMut() -> Result<String, String>;

impl ServerOpts {
    fn parse<E: Default>(
        args: impl IntoIterator<Item = String>, usage: &str, mut extra: impl FnMut(&mut E, &str, FlagValue<'_>) -> Result<bool, String>
    ) -> Result<(Self, E), String> {
        let parse = || {
            let mut o = Self { root: ".".into(), ..Default::default() };
            let mut ext = E::default();
            let mut args = args.into_iter();
            while let Some(a) = args.next() {
                let mut val = || args.next().ok_or_else(|| format!("{a} needs a value"));
                match a.as_str() {
                    "--host" => o.host = Some(val()?), "--port" => o.port = Some(val()?.parse().map_err(|_| "--port must be a number")?),
                    "--port-file" => o.port_file = Some(val()?.into()), "--unix-socket" => o.unix_socket = Some(val()?.into()),
                    "--token" => o.token = Some(val()?), "--token-file" => o.token_file = Some(val()?), "--trust-loopback" => o.trust_loopback = true,
                    "--tls" => o.tls = true, "--root" => o.root = val()?.into(),
                    "--cull-idle" => o.cull_idle = val()?.parse().map_err(|_| "--cull-idle must be a number of seconds")?,
                    "--exit-with-parent" => o.exit_with_parent = true, "--help" | "-h" => { println!("{usage}"); process::exit(0) }
                    _ if extra(&mut ext, &a, &mut val)? || o.bootstrap.parse_flag(&a, &mut val)? => {} _ => return Err(format!("unknown option {a}"))
                }
            }
            if o.token.is_some() && o.token_file.is_some() { return Err("--token and --token-file are mutually exclusive".into()); }
            if o.unix_socket.is_some() && (o.tls || o.port_file.is_some() || o.host.is_some() || o.port.is_some()) {
                return Err("--unix-socket cannot be combined with --host, --port, --port-file, or --tls".into());
            }
            if o.bootstrap.myenv && (o.bootstrap.env_dir.is_some() || o.bootstrap.base.is_some()) {
                return Err("--myenv cannot be combined with --env-dir or --base".into());
            }
            Ok((o, ext))
        };
        parse().map_err(|e: String| format!("{e}\n{usage}"))
    }

    fn host(&self) -> &str { self.host.as_deref().unwrap_or("127.0.0.1") }

    fn bind(&self) -> io::Result<(Listener, String)> {
        if let Some(p) = &self.unix_socket { let (listener, path) = bind_unix(p)?; return Ok((Listener::Unix(listener, path.clone()), uds_url(&path))); }
        let listener = std::net::TcpListener::bind((self.host(), self.port.unwrap_or(8787)))?;
        let addr = listener.local_addr()?;
        if let Some(pf) = &self.port_file { crate::contents::atomic_write(pf, format!("{}\n", addr.port()).as_bytes())?; }
        let ip = match addr.ip() {
            IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST), IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
            ip => ip
        };
        Ok((Listener::Tcp(listener), format!("{}://{}", if self.tls { "https" } else { "http" }, SocketAddr::new(ip, addr.port()))))
    }
}

/// Parsed CLI configuration ready to bootstrap Python, bind, start Tokio, and serve a gateway.
pub struct Server { spec: EnvSpec, opts: ServerOpts, token: Option<String> }

/// Bound listener and runtime server configuration passed to the gateway body inside `Server::run`.
pub struct ServerCtx {
    pub root: PathBuf, listener: Listener, host: String, tls: bool, cull_idle: f64, exit_with_parent: bool, token: Option<String>, trust_loopback: bool
}

impl Server {
    /// Parse CLI arguments, handling `service` and `setup` subcommands immediately, load the auth token, and resolve `--root`.
    pub fn from_cli(spec: &EnvSpec) -> Self { Self::from_cli_with(spec, "", |(): &mut (), _, _| Ok(false)).0 }

    /// Like `from_cli`, accepting gateway-specific flags parsed by `parse_extra` and documented by `extra_usage`.
    pub fn from_cli_with<E: Default>(
        spec: &EnvSpec, extra_usage: &str, mut parse_extra: impl FnMut(&mut E, &str, FlagValue<'_>) -> Result<bool, String>) -> (Self, E) {
        let usage = usage(spec.name, extra_usage);
        let mut args = env::args();
        let program = args.next().expect("argv[0]");
        let args: Vec<_> = args.collect();
        match args.first().map(String::as_str) {
            Some("service") => process::exit(
                service::run(spec, &program, &args[1..], |a| ServerOpts::parse(a.iter().cloned(), &usage, &mut parse_extra).map(|_| ())).unwrap_or_else(die)),
            Some("setup") => process::exit(bootstrap::run_setup(spec, &args[1..]).unwrap_or_else(die)), _ => {}
        }
        let (mut opts, extra) = ServerOpts::parse(args, &usage, parse_extra).unwrap_or_else(die);
        let token = load_token(opts.token.as_deref(), opts.token_file.as_deref()).unwrap_or_else(die);
        opts.root = std::path::absolute(&opts.root).expect("absolute served root");
        (Self { spec: *spec, opts, token }, extra)
    }

    /// Bootstrap Python, bind the listener, publish `SELF_URL`, start Tokio, and run `body`.
    /// Must be called while the process is still single-threaded (`bootstrap::init_cli` updates process environment variables).
    pub fn run<Fut: Future<Output = ()>>(self, body: impl FnOnce(ServerCtx) -> Fut) {
        // Safety: caller invokes run() single-threaded, before Tokio starts worker threads below.
        unsafe { bootstrap::init_cli(&self.spec, &self.opts.bootstrap) }.unwrap_or_else(die);
        let (listener, self_url) = self.opts.bind().unwrap_or_else(|e| die(format!("bind failed: {e}")));
        crate::SELF_URL.set(self_url).expect("set once");
        let host = self.opts.host().to_string();
        let ServerOpts { tls, root, cull_idle, exit_with_parent, trust_loopback, .. } = self.opts;
        let ctx = ServerCtx { root, listener, host, tls, cull_idle, exit_with_parent, token: self.token, trust_loopback };
        tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("tokio runtime").block_on(async move { body(ctx).await });
    }
}

impl ServerCtx {
    /// Wrap `routes` with body-limit removal and auth, spawn idle kernel culling, serve until shutdown (cancelling MCP requests), then return for teardown.
    pub async fn serve<S: McpBackend>(self, app: &S, routes: Router, protected: impl Fn(&S, &ManagedKernel<S::Entry>, f64) -> bool + Send + Sync + 'static) {
        let (cull_app, cull_idle) = (app.clone(), self.cull_idle);
        let cull = tokio::spawn(async move {
            loop {
                time::sleep(Duration::from_secs(60)).await;
                for kid in cull_app.pool().idle(cull_idle, |gk, cutoff| protected(&cull_app, gk, cutoff)).await { cull_app.delete_kernel(&kid).await; }
            }
        });
        let (sig_app, exit_with_parent) = (app.clone(), self.exit_with_parent);
        let signal = async move {
            shutdown_signal(exit_with_parent).await;
            sig_app.mcp().cancel_all();
        };
        let mut router = routes.layer(DefaultBodyLimit::disable());
        if let Some(token) = self.token && !(self.trust_loopback && matches!(self.listener, Listener::Unix(..))) {
            router = router.layer(axum::middleware::from_fn_with_state(Arc::new(AuthConfig { token, trust_loopback: self.trust_loopback }), auth_mw));
        }
        serve_router(self.listener, self.tls, &self.host, router, signal).await;
        cull.abort();
    }
}

pub(crate) fn now() -> f64 { SystemTime::now().duration_since(UNIX_EPOCH).expect("clock after 1970").as_secs_f64() }

pub fn cull_cutoff(now_secs: f64, global: f64, per_kernel: Option<f64>) -> Option<f64> {
    [Some(global), per_kernel].into_iter().flatten().filter(|&s| s.is_finite() && s > 0.0).reduce(f64::min).map(|s| now_secs - s)
}

pub fn should_cull(last_activity: f64, cutoff: f64, busy: bool, protected: bool) -> bool { !busy && !protected && last_activity < cutoff }

fn load_token(token: Option<&str>, token_file: Option<&str>) -> Result<Option<String>, String> {
    if std::env::var_os("JUPYGATE_TOKEN").is_some() {
        return Err("JUPYGATE_TOKEN is no longer supported; pass --token-file PATH (or --token T) instead and unset JUPYGATE_TOKEN".into());
    }
    let raw = match (token_file, token) {
        (Some(path), _) => fs::read_to_string(path).map_err(|e| format!("cannot read token file {path}: {e}"))?.trim_end_matches(&['\r', '\n'][..]).to_string(),
        (None, Some(t)) => t.to_string(), (None, None) => return Ok(None)
    };
    if raw.trim().is_empty() { return Err(token_file.map_or_else(|| "--token is empty".into(), |p| format!("token file {p} is empty"))); }
    Ok(Some(raw))
}

fn is_loopback(ip: IpAddr) -> bool { ip.is_loopback() || matches!(ip, IpAddr::V6(ip) if ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback())) }

pub fn origin_ok(headers: &axum::http::HeaderMap) -> bool {
    let Some(origin) = headers.get("origin").and_then(|v| v.to_str().ok()) else { return true; };
    let Some(host) = headers.get("host").and_then(|v| v.to_str().ok()) else { return false; };
    let Some((scheme, rest)) = origin.split_once("://") else { return false; };
    matches!(scheme, "http" | "https") && rest.split('/').next().is_some_and(|authority| authority.eq_ignore_ascii_case(host))
}

fn authorized(token: &str, authorization: &str, query: &str) -> bool {
    let hdr_ok = authorization.split_once(' ').is_some_and(|(scheme, credential)| {
        (scheme.eq_ignore_ascii_case("token") || scheme.eq_ignore_ascii_case("bearer")) && credential.trim_start() == token
    });
    hdr_ok || query.split('&').any(|kv| kv == format!("token={token}"))
}

struct AuthConfig { token: String, trust_loopback: bool }

async fn auth_mw(State(auth): State<Arc<AuthConfig>>, req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let trusted = auth.trust_loopback && req.extensions().get::<ConnectInfo<SocketAddr>>().is_some_and(|c| is_loopback(c.0.ip()));
    let authorization = req.headers().get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("");
    if !trusted && !authorized(&auth.token, authorization, req.uri().query().unwrap_or("")) { return err(StatusCode::FORBIDDEN, "forbidden"); }
    next.run(req).await
}

pub fn uds_url(path: &Path) -> String {
    let mut out = String::from("http+unix://");
    for b in path.as_os_str().as_encoded_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') { out.push(*b as char); } else { let _ = write!(out, "%{b:02X}"); }
    }
    out
}

pub fn bind_unix(path: &Path) -> io::Result<(std::os::unix::net::UnixListener, PathBuf)> {
    if path.as_os_str().is_empty() { return Err(io::Error::new(io::ErrorKind::InvalidInput, "--unix-socket path cannot be empty")); }
    let path = std::path::absolute(path)?;
    if let Some(p) = path.parent() { fs::DirBuilder::new().recursive(true).mode(0o700).create(p)?; }
    match fs::symlink_metadata(&path) {
        Ok(m) if !m.file_type().is_socket() => {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{} exists and is not a Unix socket", path.display())));
        }
        Ok(_) => match std::os::unix::net::UnixStream::connect(&path) {
            Ok(_) => return Err(io::Error::new(io::ErrorKind::AddrInUse, format!("Unix socket {} is already in use", path.display()))),
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => match fs::remove_file(&path) {
                Ok(()) => {} Err(e) if e.kind() == io::ErrorKind::NotFound => {} Err(e) => return Err(e)
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let listener = std::os::unix::net::UnixListener::bind(&path)?;
    if let Err(e) = fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).and_then(|()| listener.set_nonblocking(true)) {
        let _ = fs::remove_file(&path);
        return Err(e);
    }
    Ok((listener, path))
}

/// Serve `router` on an already-bound listener (with optional self-signed TLS) until `signal` resolves, with a bounded graceful drain on both plain HTTP and TLS so child cleanup always runs.
async fn serve_router(listener: Listener, tls: bool, host: &str, router: Router, signal: impl Future<Output = ()> + Send + 'static) {
    match listener {
        Listener::Tcp(std_listener) => {
            let handle = axum_server::Handle::new();
            let h = handle.clone();
            tokio::spawn(async move {
                signal.await;
                h.graceful_shutdown(Some(Duration::from_secs(5)));
            });
            if tls {
                let ck = rcgen::generate_simple_self_signed(vec![host.to_string(), "localhost".into()]).expect("self-signed certificate");
                let cfg = axum_server::tls_rustls::RustlsConfig::from_pem(ck.cert.pem().into_bytes(), ck.key_pair.serialize_pem().into_bytes()).await
                    .expect("tls config");
                axum_server::from_tcp_rustls(std_listener, cfg).handle(handle).serve(router.into_make_service_with_connect_info::<SocketAddr>()).await
                    .expect("server failed");
            } else {
                axum_server::from_tcp(std_listener).handle(handle).serve(router.into_make_service_with_connect_info::<SocketAddr>()).await
                    .expect("server failed");
            }
        }
        Listener::Unix(std_listener, path) => {
            let id = fs::symlink_metadata(&path).ok().map(|m| (m.dev(), m.ino()));
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            let ul = tokio::net::UnixListener::from_std(std_listener).expect("unix listener");
            let mut srv = tokio::spawn(async move {
                axum::serve(ul, router).with_graceful_shutdown(async { let _ = rx.await; }).await.expect("server failed");
            });
            signal.await;
            if id.is_some() && fs::symlink_metadata(&path).ok().map(|m| (m.dev(), m.ino())) == id { let _ = fs::remove_file(&path); }
            let _ = tx.send(());
            if time::timeout(Duration::from_secs(5), &mut srv).await.is_err() { srv.abort(); }
        }
    }
}

/// SIGINT or SIGTERM, or with `exit_with_parent` the exit of the process that started the gateway.
async fn shutdown_signal(exit_with_parent: bool) {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
    let parent = std::os::unix::process::parent_id();
    let orphaned = async { while std::os::unix::process::parent_id() == parent { time::sleep(Duration::from_secs(1)).await } };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = terminate.recv() => {},
        _ = orphaned, if exit_with_parent => {},
    }
}

enum StartSlot<T> { Leader(StartGuard<T>), Wait(tokio::sync::watch::Receiver<Option<T>>) }

/// Outcome of `StartTable::get_or_start`.
pub enum StartOutcome<T> { Created(T), Reused(T) }

/// Holds a per-path in-flight start reservation until `finish` publishes an outcome or `Drop` clears it.
pub struct StartGuard<T> {
    starting: Arc<std::sync::Mutex<std::collections::HashMap<String, tokio::sync::watch::Receiver<Option<T>>>>>, path: String,
    tx: Option<tokio::sync::watch::Sender<Option<T>>>
}

impl<T> StartGuard<T> {
    pub fn finish(mut self, res: T) { self.starting.lock().unwrap().remove(&self.path); if let Some(tx) = self.tx.take() { let _ = tx.send(Some(res)); } }
}

impl<T> Drop for StartGuard<T> {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            self.starting.lock().unwrap().remove(&self.path);
            drop(tx);
        }
    }
}

/// Coordinates concurrent path-bound kernel starts so one caller creates while waiters receive its outcome.
pub struct StartTable<T> { starting: Arc<std::sync::Mutex<std::collections::HashMap<String, tokio::sync::watch::Receiver<Option<T>>>>> }

impl<T> Default for StartTable<T> { fn default() -> Self { Self { starting: Default::default() } } }

impl<T: Clone> StartTable<T> {
    pub fn new() -> Self { Self::default() }

    /// Claim an unoccupied start slot for `key`, returning `None` if a start is already in flight.
    pub fn try_claim(&self, key: &str) -> Option<StartGuard<T>> { match self.slot(key) { StartSlot::Leader(g) => Some(g), StartSlot::Wait(_) => None } }

    fn slot(&self, path: &str) -> StartSlot<T> {
        let mut map = self.starting.lock().unwrap();
        if let Some(rx) = map.get(path) { return StartSlot::Wait(rx.clone()); }
        let (tx, rx) = tokio::sync::watch::channel(None);
        map.insert(path.to_string(), rx);
        StartSlot::Leader(StartGuard { starting: self.starting.clone(), path: path.to_string(), tx: Some(tx) })
    }

    async fn wait(mut rx: tokio::sync::watch::Receiver<Option<T>>) -> Option<T> {
        loop {
            if let Some(res) = rx.borrow().clone() { return Some(res); }
            if rx.changed().await.is_err() { return rx.borrow().clone(); }
        }
    }
}

impl<T: Clone, E: Clone> StartTable<Result<T, E>> {
    /// Atomically reuse an existing live value for `key` or run `create` as the single leader.
    pub async fn get_or_start<FExist, FutExist, FCreate, FutCreate>(&self, key: &str, mut existing: FExist, create: FCreate) -> Result<StartOutcome<T>, E> where
        FExist: FnMut() -> FutExist, FutExist: Future<Output = Option<T>>, FCreate: FnOnce() -> FutCreate, FutCreate: Future<Output = Result<T, E>> {
        loop {
            match self.slot(key) {
                StartSlot::Wait(rx) => match Self::wait(rx).await {
                    Some(Ok(v)) => return Ok(StartOutcome::Reused(v)), Some(Err(e)) => return Err(e), None => continue
                },
                StartSlot::Leader(guard) => {
                    if let Some(v) = existing().await { guard.finish(Ok(v.clone())); return Ok(StartOutcome::Reused(v)); }
                    let res = create().await;
                    guard.finish(res.clone());
                    return res.map(StartOutcome::Created);
                }
            }
        }
    }
}
