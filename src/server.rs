//! Shared CLI lifecycle, HTTP/TLS/UDS listener, authentication middleware, culling math, and start coordination.

use axum::Router;
use axum::extract::{ConnectInfo, DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::Response;
use std::ffi::OsString;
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

fn die<T>(msg: impl std::fmt::Display) -> T {
    eprintln!("{msg}");
    process::exit(2);
}

fn parse_cull_idle(s: &str) -> Result<f64, String> {
    let secs: f64 = s.parse().map_err(|_| "--cull-idle must be a number of seconds")?;
    Ok(crate::gateway::validate_cull_idle(Some(secs))?.unwrap_or(0.0))
}

/// Gateway-specific CLI flags parsed alongside `Server`'s shared flags.
pub trait ExtraArgs: clap::Args {
    /// Serialize gateway-specific flags for `service install`, resolving any relative paths.
    fn to_service_args(&self) -> Result<Vec<String>, String> { Ok(vec![]) }
}

#[derive(clap::Args)]
struct NoExtra;
impl ExtraArgs for NoExtra {}

#[derive(clap::Args)]
pub(crate) struct ServerOpts {
    /// Interface address to bind (default 127.0.0.1).
    #[arg(long, value_name = "H")] host: Option<String>,
    /// TCP port to listen on (default 8787; 0 picks an ephemeral port).
    #[arg(long, value_name = "N")] port: Option<u16>,
    /// Write the bound TCP port number to PATH once listening.
    #[arg(long, value_name = "PATH")] port_file: Option<PathBuf>,
    /// Listen on a 0600 Unix domain socket instead of TCP.
    #[arg(long, value_name = "PATH", conflicts_with_all = ["host", "port", "port_file", "tls"])] unix_socket: Option<PathBuf>,
    /// Static authentication token.
    #[arg(long, value_name = "T", allow_hyphen_values = true, conflicts_with = "token_file")] token: Option<String>,
    /// File containing the authentication token.
    #[arg(long, value_name = "PATH")] token_file: Option<PathBuf>,
    /// Allow loopback TCP and Unix socket peers to omit the token.
    #[arg(long)] trust_loopback: bool,
    // Keep built-in self-signed HTTPS/WSS (`--tls`): remote `jupygate` and `rustygate` deployments rely on it directly without a reverse proxy.
    /// Serve HTTPS and WSS with a self-signed certificate generated at startup.
    #[arg(long)] tls: bool,
    /// Root directory served by the gateway.
    #[arg(long, value_name = "DIR", default_value = ".")] root: PathBuf,
    /// Cull idle kernels after SECONDS of inactivity (0 disables).
    #[arg(long, value_name = "SECONDS", default_value_t = 0.0, allow_hyphen_values = true, value_parser = parse_cull_idle)] cull_idle: f64,
    /// Exit when the parent process exits.
    #[arg(long)] exit_with_parent: bool, #[command(flatten)] bootstrap: BootstrapOpts,
}

#[derive(clap::Parser)]
#[command(args_conflicts_with_subcommands = true)]
struct Cli<E: ExtraArgs> { #[command(subcommand)] command: Option<Command<E>>, #[command(flatten)] server: ServerOpts, #[command(flatten)] extra: E }

#[derive(clap::Subcommand)]
enum Command<E: ExtraArgs> {
    /// Prepare or refresh the gateway's Python environment.
    Setup(bootstrap::SetupArgs),
    /// Install or control the gateway as a user service.
    Service { #[command(subcommand)] action: service::ServiceCmd<E> },
}

enum Listener { Tcp(std::net::TcpListener), Unix(std::os::unix::net::UnixListener, PathBuf) }

impl ServerOpts {
    fn host(&self) -> &str { self.host.as_deref().unwrap_or("127.0.0.1") }

    pub(crate) fn to_service_args(&self, spec: &EnvSpec) -> Result<(Vec<String>, Option<PathBuf>), String> {
        let abs_path = |p: &Path| std::path::absolute(p).map_err(|e| format!("cannot resolve path: {e}"));
        let abs = |p: &Path| abs_path(p).map(|p| p.display().to_string());
        let token_file = self.token_file.as_deref().map(abs_path).transpose()?;
        let env_dir = (!self.bootstrap.myenv).then(|| spec.explicit_dir(self.bootstrap.env_dir.as_deref())).flatten().as_deref().map(abs).transpose()?;
        let pairs = [
            ("--host", self.host.clone()), ("--port", self.port.map(|p| p.to_string())), ("--port-file", self.port_file.as_deref().map(abs).transpose()?),
            ("--unix-socket", self.unix_socket.as_deref().map(abs).transpose()?), ("--token", self.token.clone()),
            ("--token-file", token_file.as_ref().map(|p| p.display().to_string())), ("--cull-idle", (self.cull_idle > 0.0).then(|| self.cull_idle.to_string())),
            ("--root", Some(service::existing(&self.root, "files root", Path::is_dir)?.display().to_string())), ("--env-dir", env_dir),
            ("--base", self.bootstrap.base.as_deref().map(abs).transpose()?),
        ];
        let flags =
            [("--trust-loopback", self.trust_loopback), ("--tls", self.tls), ("--exit-with-parent", self.exit_with_parent), ("--myenv", self.bootstrap.myenv)];
        let mut out: Vec<String> = pairs.into_iter().filter_map(|(k, v)| v.map(|v| [k.into(), v])).flatten().collect();
        out.extend(flags.into_iter().filter(|(_, on)| *on).map(|(k, _)| k.into()));
        Ok((out, token_file))
    }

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
    pub fn from_cli(spec: &EnvSpec) -> Self { Self::from_cli_with::<NoExtra>(spec).0 }

    /// Like `from_cli`, accepting gateway-specific flags implementing `ExtraArgs`.
    pub fn from_cli_with<E: ExtraArgs>(spec: &EnvSpec) -> (Self, E) {
        let args: Vec<OsString> = env::args_os().collect();
        let program = args.first().expect("argv[0]").to_string_lossy().into_owned();
        let matches = <Cli<E> as clap::CommandFactory>::command().name(spec.name).bin_name(spec.name).try_get_matches_from(&args).unwrap_or_else(|e| e.exit());
        let cli = <Cli<E> as clap::FromArgMatches>::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
        match cli.command {
            Some(Command::Setup(a)) => process::exit(bootstrap::run_setup(spec, a).unwrap_or_else(die)),
            Some(Command::Service { action }) => process::exit(service::run(spec, &program, action).unwrap_or_else(die)), None => {}
        }
        let (mut opts, extra) = (cli.server, cli.extra);
        let token = load_token(opts.token.as_deref(), opts.token_file.as_deref()).unwrap_or_else(die);
        opts.root = std::path::absolute(&opts.root).expect("absolute served root");
        if let Some(b) = &mut opts.bootstrap.base { *b = std::path::absolute(&*b).unwrap_or_else(die); }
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

pub(crate) fn rfc3339_secs(secs: f64) -> String {
    let t = Duration::try_from_secs_f64(secs).ok().and_then(|d| UNIX_EPOCH.checked_add(d)).unwrap_or(UNIX_EPOCH);
    kernmini::rfc3339(t)
}

pub fn cull_cutoff(now_secs: f64, global: f64, per_kernel: Option<f64>) -> Option<f64> {
    [Some(global), per_kernel].into_iter().flatten().filter(|&s| s.is_finite() && s > 0.0).reduce(f64::min).map(|s| now_secs - s)
}

pub fn should_cull(last_activity: f64, cutoff: f64, busy: bool, protected: bool) -> bool { !busy && !protected && last_activity < cutoff }

fn load_token(token: Option<&str>, token_file: Option<&Path>) -> Result<Option<String>, String> {
    if std::env::var_os("JUPYGATE_TOKEN").is_some() {
        return Err("JUPYGATE_TOKEN is no longer supported; pass --token-file PATH (or --token T) instead and unset JUPYGATE_TOKEN".into());
    }
    let raw = match (token_file, token) {
        (Some(path), _) => {
            fs::read_to_string(path).map_err(|e| format!("cannot read token file {}: {e}", path.display()))?.trim_end_matches(&['\r', '\n'][..]).to_string()
        }
        (None, Some(t)) => t.to_string(),
        (None, None) => return Ok(None),
    };
    if raw.trim().is_empty() {
        return Err(token_file.map_or_else(|| "--token is empty".into(), |p| format!("token file {} is empty", p.display())));
    }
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

enum StartSlot<'a, T> { Leader(StartGuard<'a, T>), Wait(tokio::sync::watch::Receiver<Option<T>>) }

/// Outcome of `StartTable::get_or_start`.
pub enum StartOutcome<T> { Created(T), Reused(T) }

/// Holds a per-key in-flight start reservation until `finish` publishes an outcome or `Drop` clears it.
pub struct StartGuard<'a, T> { table: &'a StartTable<T>, key: String, tx: tokio::sync::watch::Sender<Option<T>>, res: Option<T> }

impl<T> StartGuard<'_, T> { pub fn finish(mut self, res: T) { self.res = Some(res); } }

impl<T> Drop for StartGuard<'_, T> {
    fn drop(&mut self) {
        self.table.starting.lock().unwrap().remove(&self.key);
        if let Some(res) = self.res.take() { let _ = self.tx.send(Some(res)); }
    }
}

/// Coordinates concurrent path-bound kernel starts so one caller creates while waiters receive its outcome.
pub struct StartTable<T> { starting: std::sync::Mutex<std::collections::HashMap<String, tokio::sync::watch::Receiver<Option<T>>>> }

impl<T> Default for StartTable<T> { fn default() -> Self { Self { starting: Default::default() } } }

impl<T: Clone> StartTable<T> {
    pub fn new() -> Self { Self::default() }

    /// Claim an unoccupied start slot for `key`, returning `None` if a start is already in flight.
    pub fn try_claim(&self, key: &str) -> Option<StartGuard<'_, T>> { match self.slot(key) { StartSlot::Leader(g) => Some(g), StartSlot::Wait(_) => None } }

    fn slot(&self, key: &str) -> StartSlot<'_, T> {
        let mut map = self.starting.lock().unwrap();
        if let Some(rx) = map.get(key) { return StartSlot::Wait(rx.clone()); }
        let (tx, rx) = tokio::sync::watch::channel(None);
        map.insert(key.to_string(), rx);
        StartSlot::Leader(StartGuard { table: self, key: key.to_string(), tx, res: None })
    }
}

impl<T: Clone, E: Clone> StartTable<Result<T, E>> {
    /// Atomically reuse an existing live value for `key` or run `create` as the single leader.
    pub async fn get_or_start<FExist, FutExist, FCreate, FutCreate>(&self, key: &str, mut existing: FExist, create: FCreate) -> Result<StartOutcome<T>, E> where
        FExist: FnMut() -> FutExist, FutExist: Future<Output = Option<T>>, FCreate: FnOnce() -> FutCreate, FutCreate: Future<Output = Result<T, E>> {
        loop {
            match self.slot(key) {
                StartSlot::Wait(mut rx) => {
                    let _ = rx.wait_for(Option::is_some).await;
                    match rx.borrow().clone() { Some(Ok(v)) => return Ok(StartOutcome::Reused(v)), Some(Err(e)) => return Err(e), None => continue }
                }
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
