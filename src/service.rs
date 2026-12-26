//! Install and control the gateway as a launchd (macOS) or systemd (Linux) user service.

#[cfg(target_os = "macos")] use plist::{Dictionary, Value};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
#[cfg(target_os = "macos")] use std::process::Stdio;

/// Binary and service identifiers parameterized so both `jupygate` and `rustygate` share this module.
pub struct ServiceMeta { pub bin: &'static str, pub label: &'static str, pub unit: &'static str, pub description: &'static str, pub log_name: &'static str }

pub const JUPYGATE: ServiceMeta =
    ServiceMeta { bin: "jupygate", label: "ai.answerdotai.jupygate", unit: "jupygate.service", description: "jupygate Jupyter gateway", log_name: "jupygate" };

type Result<T> = std::result::Result<T, String>;

fn usage(meta: &ServiceMeta) -> String {
    format!(
        "usage: {} service <install|uninstall|start|stop|restart|status> [install options]\n\
         install options: [--workdir DIR] [--env-file PATH], plus any server option",
        meta.bin
    )
}

#[derive(Clone, Copy, PartialEq)]
enum Manager { #[cfg(target_os = "macos")] Launchd, Systemd }

/// What `install` writes: the service's working directory and environment file, and the server's arguments.
pub struct Config {
    pub workdir: PathBuf, pub env_file: Option<PathBuf>, pub token_file: Option<PathBuf>, pub xdg_data_home: Option<PathBuf>, pub server: Vec<String>
}

fn manager(meta: &ServiceMeta) -> Result<Manager> {
    #[cfg(target_os = "macos")]
    { let _ = meta; Ok(Manager::Launchd) }
    #[cfg(target_os = "linux")]
    { let _ = meta; Ok(Manager::Systemd) }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    { Err(format!("{} service requires launchd or systemd", meta.bin)) }
}

fn home() -> Result<PathBuf> { crate::bootstrap::env_path("HOME").ok_or_else(|| "HOME is not set".into()) }

fn absolute(path: impl AsRef<Path>) -> Result<PathBuf> { std::path::absolute(path).map_err(|e| format!("cannot resolve path: {e}")) }

fn existing(path: &str, name: &str, kind: fn(&Path) -> bool) -> Result<PathBuf> {
    let path = absolute(path)?;
    if kind(&path) { fs::canonicalize(&path).map_err(|e| format!("cannot resolve {name} {}: {e}", path.display())) }
    else { Err(format!("{name} not found: {}", path.display())) }
}

/// Resolve paths before the service changes its working directory. Returns `None` on `--help`/`-h`.
fn parse_install(
    meta: &ServiceMeta, spec: &crate::bootstrap::EnvSpec, args: &[String], validate: impl FnOnce(&[String]) -> Result<()>) -> Result<Option<Config>> {
    let (mut workdir, mut root, mut env_file, mut token_file, mut server) = (".".to_string(), ".".to_string(), None, None, vec![]);
    let mut opts = crate::bootstrap::BootstrapOpts::default();
    let mut args = args.iter().cloned();
    while let Some(a) = args.next() {
        let mut val = || args.next().ok_or_else(|| format!("{a} needs a value\n{}", usage(meta)));
        match a.as_str() {
            "--help" | "-h" => return Ok(None),
            "--workdir" => workdir = val()?,
            "--root" => root = val()?,
            "--env-file" => env_file = Some(existing(&val()?, "environment file", Path::is_file)?),
            "--token-file" => token_file = Some(absolute(val()?)?),
            "--unix-socket" | "--port-file" => {
                let p = absolute(val()?)?;
                server.extend([a, p.display().to_string()]);
            }
            _ => { if !opts.parse_flag(&a, &mut val)? { server.push(a) } }
        }
    }
    server.extend(["--root".into(), existing(&root, "files root", Path::is_dir)?.display().to_string()]);
    if let Some(path) = &token_file { server.extend(["--token-file".into(), path.display().to_string()]); }
    if opts.myenv { server.push("--myenv".into()); }
    else { opts.env_dir = opts.explicit_dir(spec); }
    if let Some(p) = &opts.env_dir { server.extend(["--env-dir".into(), absolute(p)?.display().to_string()]); }
    if let Some(p) = &opts.base { server.extend(["--base".into(), p.display().to_string()]); }
    validate(&server)?;
    let xdg_data_home = crate::bootstrap::env_path("XDG_DATA_HOME");
    Ok(Some(Config { workdir: existing(&workdir, "working directory", Path::is_dir)?, env_file, token_file, xdg_data_home, server }))
}

fn ensure_token(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() { fs::create_dir_all(parent).map_err(|e| format!("cannot create {}: {e}", parent.display()))?; }
    if !path.exists() {
        let mut file = OpenOptions::new().write(true).create_new(true).open(path).map_err(|e| format!("cannot create {}: {e}", path.display()))?;
        writeln!(file, "{}", uuid::Uuid::new_v4().simple()).map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    let token = fs::read_to_string(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    if token.trim().is_empty() { return Err(format!("token file is empty: {}", path.display())); }
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|e| format!("cannot protect {}: {e}", path.display()))
}

fn shell_quote(value: &str) -> String {
    if !value.is_empty() && value.bytes().all(|c| c.is_ascii_alphanumeric() || b"_@%+=:,./-".contains(&c)) { value.into() }
    else { format!("'{}'", value.replace('\'', "'\"'\"'")) }
}

pub fn server_command(binary: &Path, config: &Config) -> Vec<String> {
    let cmd = [binary.display().to_string()].into_iter().chain(config.server.iter().cloned()).collect::<Vec<_>>();
    let Some(path) = &config.env_file else { return cmd };
    let command = format!("set -a; . {}; exec {}", shell_quote(&path.display().to_string()), cmd.iter().map(|s| shell_quote(s)).collect::<Vec<_>>().join(" "));
    vec!["/bin/bash".into(), "-lc".into(), command]
}

#[cfg(target_os = "macos")] const LAUNCHD_SYS_PATH: &str = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
const SYSTEMD_SYS_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

/// Keep the installer's data directory as a default, not an explicit --env-dir overriding the service's environment file.
fn service_env(binary: &Path, config: &Config, system: &str) -> Vec<(&'static str, String)> {
    let mut vars = vec![("PATH", format!("{}:{system}", binary.parent().unwrap_or(Path::new("/")).display()))];
    if let Some(venv) = crate::bootstrap::venv_prefix(binary) { vars.push(("VIRTUAL_ENV", venv.display().to_string())); }
    if let Some(xdg) = config.xdg_data_home.as_deref().filter(|p| p.is_absolute()) { vars.push(("XDG_DATA_HOME", xdg.display().to_string())); }
    vars
}

#[cfg(target_os = "macos")]
pub fn launchd_plist(meta: &ServiceMeta, cmd: &[String], binary: &Path, config: &Config, home: &Path) -> Result<Vec<u8>> {
    let mut keep_alive = Dictionary::new();
    keep_alive.insert("SuccessfulExit".into(), Value::Boolean(false));
    let mut envs = Dictionary::new();
    for (k, v) in service_env(binary, config, LAUNCHD_SYS_PATH) { envs.insert(k.into(), Value::String(v)); }
    let mut dict = Dictionary::new();
    dict.insert("Label".into(), Value::String(meta.label.into()));
    dict.insert("ProgramArguments".into(), Value::Array(cmd.iter().cloned().map(Value::String).collect()));
    dict.insert("WorkingDirectory".into(), Value::String(config.workdir.display().to_string()));
    dict.insert("RunAtLoad".into(), Value::Boolean(true));
    dict.insert("KeepAlive".into(), Value::Dictionary(keep_alive));
    dict.insert("EnvironmentVariables".into(), Value::Dictionary(envs));
    dict.insert("ProcessType".into(), Value::String("Background".into()));
    dict.insert("StandardOutPath".into(), Value::String(home.join(format!("Library/Logs/{}.log", meta.log_name)).display().to_string()));
    dict.insert("StandardErrorPath".into(), Value::String(home.join(format!("Library/Logs/{}.err.log", meta.log_name)).display().to_string()));
    let mut out = Vec::new();
    plist::to_writer_xml(&mut out, &Value::Dictionary(dict)).map_err(|e| format!("cannot build launchd plist: {e}"))?;
    Ok(out)
}

fn systemd_quote(value: &str) -> String { format!("\"{}\"", value.replace('%', "%%").replace('\\', "\\\\").replace('"', "\\\"")) }

fn systemd_path(path: &Path) -> String {
    path.as_os_str().as_encoded_bytes().iter()
        .map(|&c| if c.is_ascii_alphanumeric() || b"/._-".contains(&c) { (c as char).to_string() } else { format!("\\x{c:02x}") }).collect()
}

pub fn systemd_unit(meta: &ServiceMeta, cmd: &[String], binary: &Path, config: &Config) -> String {
    let envs = service_env(binary, config, SYSTEMD_SYS_PATH).into_iter().map(|(k, v)| format!("Environment={}", systemd_quote(&format!("{k}={v}"))))
        .collect::<Vec<_>>().join("\n");
    format!(
        "[Unit]\nDescription={}\n\n[Service]\nExecStart={}\nWorkingDirectory={}\n{}\nRestart=on-failure\nKillSignal=SIGINT\nKillMode=mixed\n\n[Install]\nWantedBy=default.target\n",
        meta.description, cmd.iter().map(|s| systemd_quote(s)).collect::<Vec<_>>().join(" "), systemd_path(&config.workdir), envs
    )
}

fn service_path(meta: &ServiceMeta, manager: Manager, home: &Path) -> PathBuf {
    match manager {
        #[cfg(target_os = "macos")] Manager::Launchd => home.join("Library/LaunchAgents").join(format!("{}.plist", meta.label)),
        Manager::Systemd => home.join(".config/systemd/user").join(meta.unit)
    }
}

fn write_service(path: &Path, contents: &[u8]) -> Result<()> {
    let parent = path.parent().ok_or_else(|| format!("service path has no parent: {}", path.display()))?;
    fs::create_dir_all(parent).map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
    fs::write(path, contents).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

#[cfg(target_os = "macos")]
fn checked(command: &mut Command) -> Result<()> {
    let shown = format!("{command:?}");
    let status = command.status().map_err(|e| format!("cannot run {shown}: {e}"))?;
    if status.success() { Ok(()) } else { Err(format!("{shown} exited with {status}")) }
}

#[cfg(target_os = "macos")]
fn launch_target(meta: &ServiceMeta) -> String { format!("gui/{}/{}", unsafe { libc::getuid() }, meta.label) }

#[cfg(target_os = "macos")]
fn launchd_loaded(meta: &ServiceMeta) -> bool {
    Command::new("launchctl").args(["print", &launch_target(meta)]).stdout(Stdio::null()).stderr(Stdio::null()).status().is_ok_and(|s| s.success())
}

#[cfg(target_os = "macos")]
fn launchd_stop(meta: &ServiceMeta) -> Result<()> {
    if launchd_loaded(meta) { checked(Command::new("launchctl").args(["bootout", &launch_target(meta)])) } else { Ok(()) }
}

#[cfg(target_os = "macos")]
fn launchd_start(meta: &ServiceMeta, path: &Path) -> Result<()> {
    if launchd_loaded(meta) { checked(Command::new("launchctl").args(["kickstart", &launch_target(meta)])) } else {
        checked(Command::new("launchctl").args(["bootstrap", &format!("gui/{}", unsafe { libc::getuid() }), &path.display().to_string()]))
    }
}

fn systemctl(args: &[&str], check: bool) -> Result<i32> {
    let status = Command::new("systemctl").arg("--user").args(args).status().map_err(|e| format!("cannot run systemctl: {e}"))?;
    if check && !status.success() { Err(format!("systemctl {} exited with {status}", args.join(" "))) } else { Ok(status.code().unwrap_or(1)) }
}

fn install(
    meta: &ServiceMeta, spec: &crate::bootstrap::EnvSpec, program: &str, args: &[String], validate: impl FnOnce(&[String]) -> Result<()>) -> Result<i32> {
    let Some(config) = parse_install(meta, spec, args, validate)? else { println!("{}", usage(meta)); return Ok(0); };
    let manager = manager(meta)?;
    let home = home()?;
    if let Some(path) = &config.token_file { ensure_token(path)?; }
    let binary = kernmini::resolve_program(Path::new(program)).ok_or_else(|| format!("{} executable not found on PATH: {program}", meta.bin))?;
    let cmd = server_command(&binary, &config);
    let path = service_path(meta, manager, &home);
    match manager {
        #[cfg(target_os = "macos")]
        Manager::Launchd => {
            launchd_stop(meta)?;
            write_service(&path, &launchd_plist(meta, &cmd, &binary, &config, &home)?)?;
            launchd_start(meta, &path)?;
        }
        Manager::Systemd => {
            write_service(&path, systemd_unit(meta, &cmd, &binary, &config).as_bytes())?;
            systemctl(&["daemon-reload"], true)?;
            systemctl(&["enable", meta.unit], true)?;
            systemctl(&["restart", meta.unit], true)?;
        }
    }
    println!("installed {}", path.display());
    Ok(0)
}

fn uninstall(meta: &ServiceMeta) -> Result<i32> {
    let manager = manager(meta)?;
    let path = service_path(meta, manager, &home()?);
    match manager {
        #[cfg(target_os = "macos")] Manager::Launchd => launchd_stop(meta)?, Manager::Systemd => { systemctl(&["disable", "--now", meta.unit], false)?; }
    }
    if path.exists() { fs::remove_file(&path).map_err(|e| format!("cannot remove {}: {e}", path.display()))?; }
    if manager == Manager::Systemd { systemctl(&["daemon-reload"], true)?; }
    println!("removed {}", path.display());
    Ok(0)
}

fn control(meta: &ServiceMeta, action: &str) -> Result<i32> {
    let manager = manager(meta)?;
    let path = service_path(meta, manager, &home()?);
    if !path.exists() { return Err(format!("{} service is not installed", meta.bin)); }
    match (manager, action) {
        #[cfg(target_os = "macos")] (Manager::Launchd, "start") => launchd_start(meta, &path).map(|_| 0),
        #[cfg(target_os = "macos")] (Manager::Launchd, "stop") => launchd_stop(meta).map(|_| 0),
        #[cfg(target_os = "macos")]
        (Manager::Launchd, "restart") if launchd_loaded(meta) => checked(Command::new("launchctl").args(["kickstart", "-k", &launch_target(meta)])).map(|_| 0),
        #[cfg(target_os = "macos")] (Manager::Launchd, "restart") => launchd_start(meta, &path).map(|_| 0),
        #[cfg(target_os = "macos")] (Manager::Launchd, "status") => Command::new("launchctl").args(["print", &launch_target(meta)]).status()
            .map(|s| s.code().unwrap_or(1)).map_err(|e| format!("cannot run launchctl: {e}")),
        (Manager::Systemd, "start" | "stop" | "restart" | "status") => systemctl(&[action, meta.unit], action != "status"),
        _ => Err(format!("unknown service command {action}\n{}", usage(meta)))
    }
}

pub fn run(
    meta: &ServiceMeta, spec: &crate::bootstrap::EnvSpec, program: &str, args: &[String], validate: impl FnOnce(&[String]) -> Result<()>) -> Result<i32> {
    let Some(action) = args.first().map(String::as_str) else { return Err(usage(meta)) };
    match action {
        "--help" | "-h" => { println!("{}", usage(meta)); Ok(0) } "install" => install(meta, spec, program, &args[1..], validate),
        "uninstall" if args.len() == 1 => uninstall(meta), "start" | "stop" | "restart" | "status" if args.len() == 1 => control(meta, action),
        _ => Err(usage(meta))
    }
}
