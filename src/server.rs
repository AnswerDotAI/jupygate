//! Shared HTTP/TLS listener, authentication middleware, culling math, and shutdown signals.

use axum::Router;
use axum::extract::{ConnectInfo, State};
use axum::http::StatusCode;
use axum::response::Response;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use std::{env, fmt::Write as _, fs, io, io::Write, process, time::SystemTime, time::UNIX_EPOCH};
use tokio::time;
use uuid::Uuid;

use crate::api::err;
use crate::bootstrap::{self, BootstrapOpts, EnvSpec};
use crate::mcp::Mcp;
use crate::service::{self, ServiceMeta};

/// Common command-line options shared by `jupygate` and downstream gateways.
#[derive(Default)]
pub struct ServerOpts {
    pub host: Option<String>, pub port: Option<u16>, pub port_file: Option<PathBuf>, pub unix_socket: Option<PathBuf>, pub token: Option<String>,
    pub token_file: Option<String>, pub trust_loopback: bool, pub tls: bool, pub root: PathBuf, pub cull_idle: f64, pub exit_with_parent: bool,
    pub bootstrap: BootstrapOpts
}

pub enum Listener { Tcp(std::net::TcpListener, SocketAddr), Unix(std::os::unix::net::UnixListener, PathBuf) }

/// Reads the value after a command-line flag.
pub type FlagValue<'a> = &'a mut dyn FnMut() -> Result<String, String>;

impl ServerOpts {
    pub fn parse(args: impl IntoIterator<Item = String>, usage: &str) -> Result<Self, String> { Self::parse_with(args, usage, |_, _| Ok(false)) }

    /// Parse a gateway's options. `extra` reads the gateway's own flags, and returns false for one it doesn't know. An error ends with `usage`.
    pub fn parse_with(
        args: impl IntoIterator<Item = String>, usage: &str, mut extra: impl FnMut(&str, FlagValue<'_>) -> Result<bool, String>) -> Result<Self, String> {
        let parse = || {
            let mut o = Self { root: ".".into(), ..Default::default() };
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
                    _ if extra(&a, &mut val)? || o.bootstrap.parse_flag(&a, &mut val)? => {} _ => return Err(format!("unknown option {a}"))
                }
            }
            if o.token.is_some() && o.token_file.is_some() { return Err("--token and --token-file are mutually exclusive".into()); }
            if o.unix_socket.is_some() && (o.tls || o.port_file.is_some() || o.host.is_some() || o.port.is_some()) {
                return Err("--unix-socket cannot be combined with --host, --port, --port-file, or --tls".into());
            }
            if o.bootstrap.myenv && (o.bootstrap.env_dir.is_some() || o.bootstrap.base.is_some()) {
                return Err("--myenv cannot be combined with --env-dir or --base".into());
            }
            Ok(o)
        };
        parse().map_err(|e: String| format!("{e}\n{usage}"))
    }

    pub fn host(&self) -> &str { self.host.as_deref().unwrap_or("127.0.0.1") }

    pub fn load_token(&self) -> Result<Option<String>, String> { load_token(self.token.as_deref(), self.token_file.as_deref()) }

    pub fn bind(&self) -> io::Result<(Listener, String)> {
        if let Some(p) = &self.unix_socket { let (listener, path) = bind_unix(p)?; return Ok((Listener::Unix(listener, path.clone()), uds_url(&path))); }
        let (listener, addr) = bind_listener(self.host(), self.port.unwrap_or(8787))?;
        if let Some(pf) = &self.port_file { write_port_file(pf, addr.port())?; }
        Ok((Listener::Tcp(listener, addr), format!("{}://127.0.0.1:{}", if self.tls { "https" } else { "http" }, addr.port())))
    }
}

/// Handle `service ...` and `setup ...` subcommands immediately, or return the remaining CLI arguments for server startup.
pub fn cli_args(meta: &ServiceMeta, spec: &EnvSpec, validate: impl Fn(&[String]) -> Result<(), String>) -> Vec<String> {
    let mut args = env::args();
    let program = args.next().expect("argv[0]");
    let mut args = args.peekable();
    let res = match args.peek().map(String::as_str) {
        Some("service") => { args.next(); service::run(meta, spec, &program, &args.collect::<Vec<_>>(), |a| validate(&a)) }
        Some("setup") => { args.next(); bootstrap::run_setup(spec, &args.collect::<Vec<_>>()) } _ => return args.collect()
    };
    match res {
        Ok(code) => process::exit(code),
        Err(e) => {
            eprintln!("{e}");
            process::exit(2);
        }
    }
}

/// Run an idle-culling tick once per minute on a background task.
pub fn spawn_cull<S: Clone + Send + 'static, Fut: Future<Output = ()> + Send + 'static>(state: S, mut tick: impl FnMut(S) -> Fut + Send + 'static) {
    tokio::spawn(async move {
        loop {
            time::sleep(Duration::from_secs(60)).await;
            tick(state.clone()).await;
        }
    });
}

/// Wait for the shutdown signal, then cancel any in-flight MCP requests before draining the server.
pub async fn shutdown_with_mcp(exit_with_parent: bool, mcp: Arc<Mcp>) {
    shutdown_signal(exit_with_parent).await;
    mcp.cancel_all().await;
}

pub fn now() -> f64 { SystemTime::now().duration_since(UNIX_EPOCH).expect("clock after 1970").as_secs_f64() }

pub fn cull_cutoff(now_secs: f64, global: f64, per_kernel: Option<f64>, extra: Option<f64>) -> Option<f64> {
    [Some(global), per_kernel, extra].into_iter().flatten().filter(|&s| s.is_finite() && s > 0.0).reduce(f64::min).map(|s| now_secs - s)
}

pub fn should_cull(last_activity: f64, cutoff: f64, busy: bool, protected: bool) -> bool { !busy && !protected && last_activity < cutoff }

pub fn load_token(token: Option<&str>, token_file: Option<&str>) -> Result<Option<String>, String> {
    if std::env::var_os("JUPYGATE_TOKEN").is_some() {
        return Err("JUPYGATE_TOKEN is no longer supported; pass --token-file PATH (or --token T) instead and unset JUPYGATE_TOKEN".into());
    }
    match token_file {
        Some(path) => {
            let value = fs::read_to_string(path).map_err(|e| format!("cannot read token file {path}: {e}"))?;
            let value = value.trim_end_matches(&['\r', '\n'][..]);
            if value.is_empty() { return Err(format!("token file {path} is empty")); }
            Ok(Some(value.to_string()))
        }
        None => Ok(token.map(String::from)),
    }
}

pub fn is_loopback(ip: IpAddr) -> bool { ip.is_loopback() || matches!(ip, IpAddr::V6(ip) if ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback())) }

pub fn origin_ok(headers: &axum::http::HeaderMap) -> bool {
    let Some(origin) = headers.get("origin").and_then(|v| v.to_str().ok()) else { return true; };
    let Some(host) = headers.get("host").and_then(|v| v.to_str().ok()) else { return false; };
    let Some((scheme, rest)) = origin.split_once("://") else { return false; };
    matches!(scheme, "http" | "https") && rest.split('/').next().is_some_and(|authority| authority.eq_ignore_ascii_case(host))
}

pub fn authorized(token: Option<&str>, trust_loopback: bool, is_local: bool, authorization: &str, query: &str) -> bool {
    if trust_loopback && is_local { return true; }
    match token {
        None => true,
        Some(t) => {
            let hdr_ok = authorization.split_once(' ').is_some_and(|(scheme, credential)| {
                (scheme.eq_ignore_ascii_case("token") || scheme.eq_ignore_ascii_case("bearer")) && credential.trim_start() == t
            });
            hdr_ok || query.split('&').any(|kv| kv == format!("token={t}"))
        }
    }
}

#[derive(Clone)]
pub struct AuthConfig { pub token: Option<String>, pub trust_loopback: bool }

#[derive(Clone, Copy)]
struct UnixPeer;

async fn auth_mw(State(auth): State<Arc<AuthConfig>>, req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let is_local = req.extensions().get::<ConnectInfo<SocketAddr>>().map_or_else(|| req.extensions().get::<UnixPeer>().is_some(), |c| is_loopback(c.0.ip()));
    let authorization = req.headers().get("authorization").and_then(|v| v.to_str().ok()).unwrap_or("");
    if !authorized(auth.token.as_deref(), auth.trust_loopback, is_local, authorization, req.uri().query().unwrap_or("")) {
        return err(StatusCode::FORBIDDEN, "forbidden");
    }
    next.run(req).await
}

pub fn with_auth(router: Router, token: Option<String>, trust_loopback: bool) -> Router {
    let auth = Arc::new(AuthConfig { token, trust_loopback });
    router.layer(axum::middleware::from_fn_with_state(auth, auth_mw))
}

/// Bind a blocking std TCP listener so both plain Axum and rustls branches share actual-port discovery.
pub fn bind_listener(host: &str, port: u16) -> std::io::Result<(std::net::TcpListener, SocketAddr)> {
    let listener = std::net::TcpListener::bind((host, port))?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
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

/// Atomically write the bound TCP port (`"{port}\n"`) to `path` via sibling temp file + rename.
pub fn write_port_file(path: &Path, port: u16) -> std::io::Result<()> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("port");
    let tmp = parent.join(format!(".{name}.{}.{}.tmp", process::id(), Uuid::new_v4().simple()));
    let write_res = (|| -> std::io::Result<()> {
        let mut f = fs::File::create(&tmp)?;
        writeln!(f, "{port}")?;
        f.sync_all()?;
        fs::rename(&tmp, path)
    })();
    if write_res.is_err() { let _ = fs::remove_file(&tmp); }
    write_res
}

/// Serve `router` on an already-bound listener (with optional self-signed TLS) until `signal` resolves, with a bounded graceful drain on both plain HTTP and TLS so child cleanup always runs.
pub async fn serve_router(listener: Listener, tls: bool, host: &str, router: Router, signal: impl Future<Output = ()> + Send + 'static) {
    match listener {
        Listener::Tcp(std_listener, _) => {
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
                axum::serve(ul, router.layer(axum::Extension(UnixPeer))).with_graceful_shutdown(async { let _ = rx.await; }).await.expect("server failed");
            });
            signal.await;
            if id.is_some() && fs::symlink_metadata(&path).ok().map(|m| (m.dev(), m.ino())) == id { let _ = fs::remove_file(&path); }
            let _ = tx.send(());
            if time::timeout(Duration::from_secs(5), &mut srv).await.is_err() { srv.abort(); }
        }
    }
}

/// SIGINT or SIGTERM, or with `exit_with_parent` the exit of the process that started the gateway.
pub async fn shutdown_signal(exit_with_parent: bool) {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
    let parent = std::os::unix::process::parent_id();
    let orphaned = async { while std::os::unix::process::parent_id() == parent { time::sleep(Duration::from_secs(1)).await } };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = terminate.recv() => {},
        _ = orphaned, if exit_with_parent => {},
    }
}

/// Result of claiming an in-flight start slot for a binding path.
pub enum StartSlot<T> { Leader(StartGuard<T>), Wait(tokio::sync::watch::Receiver<Option<T>>) }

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

    pub fn slot(&self, path: &str) -> StartSlot<T> {
        let mut map = self.starting.lock().unwrap();
        if let Some(rx) = map.get(path) { return StartSlot::Wait(rx.clone()); }
        let (tx, rx) = tokio::sync::watch::channel(None);
        map.insert(path.to_string(), rx);
        StartSlot::Leader(StartGuard { starting: self.starting.clone(), path: path.to_string(), tx: Some(tx) })
    }

    pub async fn wait(mut rx: tokio::sync::watch::Receiver<Option<T>>) -> Option<T> {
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
