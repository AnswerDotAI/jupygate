//! Install and control the gateway as a launchd (macOS) or systemd (Linux) user service.

#[cfg(target_os = "macos")] use plist::{Dictionary, Value};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
#[cfg(target_os = "macos")] use std::process::Stdio;

use crate::bootstrap::{self, EnvSpec};
use crate::server::{ExtraArgs, ServerOpts};

type Result<T> = std::result::Result<T, String>;

#[cfg(target_os = "macos")]
fn label(name: &str) -> String { format!("ai.answerdotai.{name}") }
fn unit(name: &str) -> String { format!("{name}.service") }

#[derive(clap::Subcommand)]
pub(crate) enum ServiceCmd<E: ExtraArgs> {
    /// Install and start the gateway as a user service.
    Install(Box<InstallArgs<E>>),
    /// Stop and remove the installed user service.
    Uninstall,
    /// Start the installed user service.
    Start,
    /// Stop the installed user service.
    Stop,
    /// Restart the installed user service.
    Restart,
    /// Show the status of the installed user service.
    Status,
}

#[derive(clap::Args)]
pub(crate) struct InstallArgs<E: ExtraArgs> {
    /// Working directory for the service.
    #[arg(long, value_name = "DIR", default_value = ".")] workdir: PathBuf,
    /// Shell environment file sourced before starting the gateway.
    #[arg(long, value_name = "PATH")] env_file: Option<PathBuf>, #[command(flatten)] server: ServerOpts, #[command(flatten)] extra: E,
}

#[derive(Clone, Copy, PartialEq)]
enum Manager { #[cfg(target_os = "macos")] Launchd, Systemd }

/// What `install` writes: the service's working directory and environment file, and the server's arguments.
pub struct Config {
    pub workdir: PathBuf, pub env_file: Option<PathBuf>, pub token_file: Option<PathBuf>, pub xdg_data_home: Option<PathBuf>, pub server: Vec<String>
}

fn manager(name: &str) -> Result<Manager> {
    #[cfg(target_os = "macos")]
    { let _ = name; Ok(Manager::Launchd) }
    #[cfg(target_os = "linux")]
    { let _ = name; Ok(Manager::Systemd) }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    { Err(format!("{name} service requires launchd or systemd")) }
}

fn home() -> Result<PathBuf> { bootstrap::env_path("HOME").ok_or_else(|| "HOME is not set".into()) }

pub(crate) fn existing(path: &Path, name: &str, kind: fn(&Path) -> bool) -> Result<PathBuf> {
    let path = std::path::absolute(path).map_err(|e| format!("cannot resolve path: {e}"))?;
    if kind(&path) { fs::canonicalize(&path).map_err(|e| format!("cannot resolve {name} {}: {e}", path.display())) }
    else { Err(format!("{name} not found: {}", path.display())) }
}

impl<E: ExtraArgs> InstallArgs<E> {
    fn into_config(self, spec: &EnvSpec) -> Result<Config> {
        let (mut server, token_file) = self.server.to_service_args(spec)?;
        server.extend(self.extra.to_service_args()?);
        let workdir = existing(&self.workdir, "working directory", Path::is_dir)?;
        let env_file = self.env_file.as_deref().map(|p| existing(p, "environment file", Path::is_file)).transpose()?;
        Ok(Config { workdir, env_file, token_file, xdg_data_home: bootstrap::env_path("XDG_DATA_HOME"), server })
    }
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

pub fn server_command(binary: &Path, config: &Config) -> Vec<String> {
    let mut cmd = Vec::new();
    if let Some(path) = &config.env_file {
        cmd.extend(["/bin/bash".into(), "-lc".into(), r#"set -a; . "$1"; shift; exec "$@""#.into(), "_".into(), path.display().to_string()]);
    }
    cmd.push(binary.display().to_string());
    cmd.extend(config.server.iter().cloned());
    cmd
}

#[cfg(target_os = "macos")] const LAUNCHD_SYS_PATH: &str = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
const SYSTEMD_SYS_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

/// Keep the installer's data directory as a default, not an explicit --env-dir overriding the service's environment file.
fn service_env(binary: &Path, config: &Config, system: &str) -> Vec<(&'static str, String)> {
    let mut vars = vec![("PATH", format!("{}:{system}", binary.parent().unwrap_or(Path::new("/")).display()))];
    if let Some(xdg) = config.xdg_data_home.as_deref().filter(|p| p.is_absolute()) { vars.push(("XDG_DATA_HOME", xdg.display().to_string())); }
    vars
}

#[cfg(target_os = "macos")]
pub fn launchd_plist(name: &str, cmd: &[String], binary: &Path, config: &Config, home: &Path) -> Result<Vec<u8>> {
    let mut keep_alive = Dictionary::new();
    keep_alive.insert("SuccessfulExit".into(), Value::Boolean(false));
    let mut envs = Dictionary::new();
    for (k, v) in service_env(binary, config, LAUNCHD_SYS_PATH) { envs.insert(k.into(), Value::String(v)); }
    let mut dict = Dictionary::new();
    dict.insert("Label".into(), Value::String(label(name)));
    dict.insert("ProgramArguments".into(), Value::Array(cmd.iter().cloned().map(Value::String).collect()));
    dict.insert("WorkingDirectory".into(), Value::String(config.workdir.display().to_string()));
    dict.insert("RunAtLoad".into(), Value::Boolean(true));
    dict.insert("KeepAlive".into(), Value::Dictionary(keep_alive));
    dict.insert("EnvironmentVariables".into(), Value::Dictionary(envs));
    dict.insert("ProcessType".into(), Value::String("Background".into()));
    dict.insert("StandardOutPath".into(), Value::String(home.join(format!("Library/Logs/{name}.log")).display().to_string()));
    dict.insert("StandardErrorPath".into(), Value::String(home.join(format!("Library/Logs/{name}.err.log")).display().to_string()));
    let mut out = Vec::new();
    plist::to_writer_xml(&mut out, &Value::Dictionary(dict)).map_err(|e| format!("cannot build launchd plist: {e}"))?;
    Ok(out)
}

fn systemd_quote(value: &str) -> String { format!("\"{}\"", value.replace('%', "%%").replace('\\', "\\\\").replace('"', "\\\"")) }

fn systemd_exec_quote(value: &str) -> String { systemd_quote(&value.replace('$', "$$")) }

fn systemd_path(path: &Path) -> String {
    path.as_os_str().as_encoded_bytes().iter()
        .map(|&c| if c.is_ascii_alphanumeric() || b"/._-".contains(&c) { (c as char).to_string() } else { format!("\\x{c:02x}") }).collect()
}

pub fn systemd_unit(name: &str, cmd: &[String], binary: &Path, config: &Config) -> String {
    let envs = service_env(binary, config, SYSTEMD_SYS_PATH).into_iter().map(|(k, v)| format!("Environment={}", systemd_quote(&format!("{k}={v}"))))
        .collect::<Vec<_>>().join("\n");
    format!(
        "[Unit]\nDescription={name} Jupyter gateway\n\n[Service]\nExecStart={}\nWorkingDirectory={}\n{}\nRestart=on-failure\nKillSignal=SIGINT\nKillMode=mixed\n\n[Install]\nWantedBy=default.target\n",
        cmd.iter().map(|s| systemd_exec_quote(s)).collect::<Vec<_>>().join(" "), systemd_path(&config.workdir), envs
    )
}

fn service_path(name: &str, manager: Manager, home: &Path) -> PathBuf {
    match manager {
        #[cfg(target_os = "macos")] Manager::Launchd => home.join("Library/LaunchAgents").join(format!("{}.plist", label(name))),
        Manager::Systemd => home.join(".config/systemd/user").join(unit(name))
    }
}

fn write_service(path: &Path, contents: &[u8]) -> Result<()> {
    let parent = path.parent().ok_or_else(|| format!("service path has no parent: {}", path.display()))?;
    fs::create_dir_all(parent).map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
    fs::write(path, contents).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

fn run_status(cmd: &mut Command, check: bool) -> Result<i32> {
    let shown = format!("{cmd:?}");
    let status = cmd.status().map_err(|e| format!("cannot run {shown}: {e}"))?;
    if check && !status.success() { Err(format!("{shown} exited with {status}")) } else { Ok(status.code().unwrap_or(1)) }
}

fn systemctl(args: &[&str], check: bool) -> Result<i32> { run_status(Command::new("systemctl").arg("--user").args(args), check) }

#[cfg(target_os = "macos")]
fn launchctl(args: &[&str], check: bool) -> Result<i32> { run_status(Command::new("launchctl").args(args), check) }

#[cfg(target_os = "macos")]
fn launch_target(name: &str) -> String { format!("gui/{}/{}", unsafe { libc::getuid() }, label(name)) }

#[cfg(target_os = "macos")]
fn launchd_loaded(target: &str) -> bool {
    Command::new("launchctl").args(["print", target]).stdout(Stdio::null()).stderr(Stdio::null()).status().is_ok_and(|s| s.success())
}

#[cfg(target_os = "macos")]
fn launchd_stop(name: &str) -> Result<()> {
    let target = launch_target(name);
    if launchd_loaded(&target) { launchctl(&["bootout", &target], true)?; }
    Ok(())
}

#[cfg(target_os = "macos")]
fn launchd_start(name: &str, path: &Path, kill: bool) -> Result<()> {
    let target = launch_target(name);
    if !launchd_loaded(&target) { launchctl(&["bootstrap", &format!("gui/{}", unsafe { libc::getuid() }), &path.display().to_string()], true)?; }
    else if kill { launchctl(&["kickstart", "-k", &target], true)?; }
    else { launchctl(&["kickstart", &target], true)?; }
    Ok(())
}

fn install<E: ExtraArgs>(spec: &EnvSpec, program: &str, args: InstallArgs<E>) -> Result<i32> {
    let name = spec.name;
    let config = args.into_config(spec)?;
    let manager = manager(name)?;
    let home = home()?;
    if let Some(path) = &config.token_file { ensure_token(path)?; }
    let binary = kernmini::resolve_program(Path::new(program)).ok_or_else(|| format!("{name} executable not found on PATH: {program}"))?;
    let cmd = server_command(&binary, &config);
    let path = service_path(name, manager, &home);
    match manager {
        #[cfg(target_os = "macos")]
        Manager::Launchd => {
            launchd_stop(name)?;
            write_service(&path, &launchd_plist(name, &cmd, &binary, &config, &home)?)?;
            launchd_start(name, &path, false)?;
        }
        Manager::Systemd => {
            let unit = unit(name);
            write_service(&path, systemd_unit(name, &cmd, &binary, &config).as_bytes())?;
            systemctl(&["daemon-reload"], true)?;
            systemctl(&["enable", &unit], true)?;
            systemctl(&["restart", &unit], true)?;
        }
    }
    println!("installed {}", path.display());
    Ok(0)
}

fn uninstall(name: &str) -> Result<i32> {
    let manager = manager(name)?;
    let path = service_path(name, manager, &home()?);
    match manager {
        #[cfg(target_os = "macos")] Manager::Launchd => launchd_stop(name)?, Manager::Systemd => { systemctl(&["disable", "--now", &unit(name)], false)?; }
    }
    if path.exists() { fs::remove_file(&path).map_err(|e| format!("cannot remove {}: {e}", path.display()))?; }
    if manager == Manager::Systemd { systemctl(&["daemon-reload"], true)?; }
    println!("removed {}", path.display());
    Ok(0)
}

fn control(name: &str, action: &str) -> Result<i32> {
    let manager = manager(name)?;
    let path = service_path(name, manager, &home()?);
    if !path.exists() { return Err(format!("{name} service is not installed")); }
    match (manager, action) {
        #[cfg(target_os = "macos")] (Manager::Launchd, "start" | "restart") => launchd_start(name, &path, action == "restart").map(|_| 0),
        #[cfg(target_os = "macos")] (Manager::Launchd, "stop") => launchd_stop(name).map(|_| 0),
        #[cfg(target_os = "macos")] (Manager::Launchd, "status") => launchctl(&["print", &launch_target(name)], false),
        (Manager::Systemd, "start" | "stop" | "restart" | "status") => systemctl(&[action, &unit(name)], action != "status"), _ => unreachable!()
    }
}

pub(crate) fn run<E: ExtraArgs>(spec: &EnvSpec, program: &str, cmd: ServiceCmd<E>) -> Result<i32> {
    match cmd {
        ServiceCmd::Install(args) => install(spec, program, *args), ServiceCmd::Uninstall => uninstall(spec.name),
        ServiceCmd::Start => control(spec.name, "start"), ServiceCmd::Stop => control(spec.name, "stop"), ServiceCmd::Restart => control(spec.name, "restart"),
        ServiceCmd::Status => control(spec.name, "status")
    }
}
