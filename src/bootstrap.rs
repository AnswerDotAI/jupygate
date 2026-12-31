//! Provision Python only for gateways that don't already have an environment.

use crate::kernelspec::DEFAULT;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::{env, fs};

#[derive(Clone, Copy)]
pub struct EnvSpec { pub name: &'static str, pub env_dir_var: &'static str, pub packages: &'static [&'static str], pub min_python: (u32, u32) }

pub const JUPYGATE: EnvSpec = EnvSpec { name: "jupygate", env_dir_var: "JUPYGATE_ENV_DIR",
    packages: &["pip", "ipymini", "fastcore", "pyskills", "aidialog", "exhash", "rgapi", "fastgit", "ptymini"], min_python: (3, 12) };

impl EnvSpec {
    fn data_dir(&self) -> Option<PathBuf> {
        env_path("XDG_DATA_HOME").filter(|p| p.is_absolute()).or_else(|| env_path("HOME").map(|h| h.join(".local/share"))).map(|d| d.join(self.name))
    }

    pub(crate) fn explicit_dir(&self, env_dir: Option<&Path>) -> Option<PathBuf> { env_dir.map(Path::to_path_buf).or_else(|| env_path(self.env_dir_var)) }

    fn target(&self, env_dir: Option<&Path>) -> Result<PathBuf, String> {
        let dir = self.explicit_dir(env_dir).or_else(|| self.data_dir().map(|d| d.join("env"))).ok_or("no environment directory or home configured")?;
        std::path::absolute(dir).map_err(|e| e.to_string())
    }

    fn python(&self) -> String { format!(">={}.{}", self.min_python.0, self.min_python.1) }
    fn owner(&self) -> String { format!("# managed by {}\n", self.name) }
    fn base_pins(&self, prefix: &Path) -> PathBuf { prefix.join("share").join(self.name).join("constraints.txt") }
}

#[derive(clap::Args, Clone, Default, Debug)]
pub struct BootstrapOpts {
    /// Skip managed Python environment setup.
    #[arg(long, conflicts_with_all = ["env_dir", "base"])] pub myenv: bool,
    /// Managed virtual environment directory.
    #[arg(long, value_name = "DIR")] pub env_dir: Option<PathBuf>,
    /// Prepared system Python prefix (`PREFIX/bin/python3` + constraints).
    #[arg(long, value_name = "PREFIX")] pub base: Option<PathBuf>,
}

#[derive(clap::Args, Debug, Default)]
pub struct SetupArgs {
    /// Managed virtual environment directory to create or refresh.
    #[arg(long, value_name = "DIR", conflicts_with = "system")] pub env_dir: Option<PathBuf>,
    /// Install into system Python instead of a managed virtual environment.
    #[arg(long)] pub system: bool,
    /// Comma-separated installed packages to pin without reinstalling.
    #[arg(long, value_name = "PKG,...", requires = "system")] pub protect: Option<String>,
}

pub(crate) fn env_path(k: &str) -> Option<PathBuf> { env::var_os(k).filter(|v| !v.is_empty()).map(PathBuf::from) }

fn venv_prefix(binary: &Path) -> Option<PathBuf> { let prefix = binary.parent()?.parent()?; prefix.join("pyvenv.cfg").is_file().then(|| prefix.to_path_buf()) }

static MANAGED_SPEC_DIR: OnceLock<PathBuf> = OnceLock::new();

fn py_spec(prefix: &Path) -> Option<kernmini::KernelSpec> { kernmini::KernelSpec::load(kernmini::kernels_dir(Some(prefix)).ok()?.join(DEFAULT)).ok() }

pub fn managed_py() -> Option<kernmini::KernelSpec> { py_spec(MANAGED_SPEC_DIR.get()?) }

const UV_INSTALL: &str = "{ if command -v curl >/dev/null 2>&1; then curl -LsSf --connect-timeout 10 --max-time 60 https://astral.sh/uv/install.sh | sh; \
    elif command -v wget >/dev/null 2>&1; then wget -qO- --timeout=60 https://astral.sh/uv/install.sh | sh; \
    else echo 'neither curl nor wget found' >&2; exit 1; fi; } 1>&2";

fn run(cmd: &mut Command, input: Option<&str>) -> Result<String, String> {
    let program = cmd.get_program().to_string_lossy().into_owned();
    if input.is_some() { cmd.stdin(Stdio::piped()); }
    let mut child = cmd.stdout(Stdio::piped()).spawn().map_err(|e| format!("cannot run {program}: {e}"))?;
    if let Some(text) = input { child.stdin.take().unwrap().write_all(text.as_bytes()).map_err(|e| e.to_string())?; }
    let out = child.wait_with_output().map_err(|e| e.to_string())?;
    if !out.status.success() { return Err(format!("{program} exited with {}", out.status)); }
    String::from_utf8(out.stdout).map_err(|e| e.to_string())
}

fn uv_dir(spec: &EnvSpec) -> Option<PathBuf> {
    if kernmini::resolve_program(Path::new("uv")).is_some() { return None; }
    let local = env_path("HOME").map(|h| h.join(".local/bin"));
    let dir = spec.data_dir()?.join("bin");
    if dir.join("uv").is_file() { Some(dir) } else { local.filter(|d| d.join("uv").is_file()).or(Some(dir)) }
}

fn ensure_uv(dir: Option<&Path>) -> Result<PathBuf, String> {
    let Some(dir) = dir else { return Ok("uv".into()); };
    let uv = dir.join("uv");
    if !uv.is_file() { run(Command::new("sh").args(["-c", UV_INSTALL]).env("UV_UNMANAGED_INSTALL", dir), None)?; }
    Ok(uv)
}

fn uv(path: &Path) -> Command {
    let mut cmd = Command::new(path);
    cmd.arg("--no-config");
    for k in ["VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT", "UV_CONSTRAINT", "PIP_CONSTRAINT", "PIP_USER"] { cmd.env_remove(k); }
    cmd
}

// Publish the same resolution we installed. Protected host packages are not additional installation roots.
fn provision(spec: &EnvSpec, uv_bin: &Path, python: &Path, prefix: &Path, pins: &Path, protected: &str) -> Result<(), String> {
    let resolved = run(uv(uv_bin).args(["pip", "compile", "--no-header", "--no-annotate", "--python"]).arg(python).arg("-"), Some(&spec.packages.join("\n")))?;
    run(uv(uv_bin).args(["pip", "install", "--python"]).arg(python).args(["-r", "-"]), Some(&resolved))?;
    if py_spec(prefix).is_none() { return Err(format!("missing {DEFAULT} kernelspec under {}", prefix.display())); }
    let text = format!("{}{}\n{protected}", spec.owner(), resolved.trim_end());
    crate::contents::atomic_write(pins, text.as_bytes()).map(|_| ()).map_err(|e| format!("cannot write {}: {e}", pins.display()))
}

fn prepare_system(spec: &EnvSpec, protect: &str) -> Result<PathBuf, String> {
    let uv_bin = ensure_uv(uv_dir(spec).as_deref())?;
    let found = run(uv(&uv_bin).args(["python", "find", "--system", "--no-managed-python", "--no-python-downloads", &spec.python()]), None)?;
    let python = Path::new(found.trim());
    let code = "import sys, importlib.metadata as m; print(sys.prefix)\nfor p in sys.argv[1:]: print(f'{p}=={m.version(p)}')";
    let info = run(Command::new(python).args(["-I", "-c", code]).args(protect.split(',').filter(|s| !s.is_empty())), None)?;
    let (prefix, protected) = info.split_once('\n').ok_or("missing system Python prefix")?;
    let prefix = Path::new(prefix);
    provision(spec, &uv_bin, python, prefix, &spec.base_pins(prefix), protected)?;
    Ok(prefix.to_owned())
}

fn lock_env(dir: &Path) -> Result<fs::File, String> {
    let parent = dir.parent().ok_or("managed venv cannot be the filesystem root")?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let name = dir.file_name().ok_or("invalid environment directory")?.to_string_lossy();
    let lock = fs::File::options().create(true).truncate(false).write(true).open(parent.join(format!("{name}.lock")))
        .map_err(|e| format!("cannot open env lock: {e}"))?;
    lock.lock().map_err(|e| format!("cannot lock env: {e}"))?;
    Ok(lock)
}

fn has_venv(dir: &Path) -> bool { dir.join("bin/python").is_file() && dir.join("pyvenv.cfg").is_file() }
fn has_ready_venv(dir: &Path) -> bool { has_venv(dir) && dir.join("bin/pip").is_file() }
fn is_empty_dir(dir: &Path) -> Result<bool, String> { Ok(!dir.exists() || fs::read_dir(dir).map_err(|e| e.to_string())?.next().is_none()) }
fn broken_venv(dir: &Path) -> String { format!("broken venv at {}; move it aside and restart or choose a new --env-dir", dir.display()) }

/// Ensure a thin venv layered over a prepared `--base` environment, returning its constraints path.
pub fn ensure_base_env(spec: &EnvSpec, dir: &Path, base: &Path) -> Result<PathBuf, String> {
    let pins = spec.base_pins(base);
    if !pins.is_file() { return Err(format!("{} is not a prepared {} base", base.display(), spec.name)); }
    if has_ready_venv(dir) { return Ok(pins); }
    let _lock = lock_env(dir)?;
    if has_ready_venv(dir) { return Ok(pins); }
    if !is_empty_dir(dir)? { return Err(broken_venv(dir)); }
    run(Command::new(base.join("bin/python3")).args(["-I", "-m", "venv", "--system-site-packages"]).arg(dir), None)?;
    Ok(pins)
}

/// Return the managed venv's constraints. Only explicit setup refreshes an existing installation.
pub fn ensure_managed_env(spec: &EnvSpec, dir: &Path, refresh: bool) -> Result<PathBuf, String> {
    let pins = dir.join(format!(".{}-constraints.txt", spec.name));
    let owner = spec.owner();
    let ready = || !refresh && has_ready_venv(dir) && fs::read_to_string(&pins).is_ok_and(|s| s.starts_with(&owner) && s != owner);
    if ready() { return Ok(pins); }
    let _lock = lock_env(dir)?;
    if ready() { return Ok(pins); }
    let fresh = is_empty_dir(dir)?;
    if !fresh {
        let Some(text) = fs::read_to_string(&pins).ok().filter(|s| s.starts_with(&owner)) else {
            return Err(format!("{} is not managed by {}; use --myenv or choose a new --env-dir", dir.display(), spec.name));
        };
        if !has_venv(dir) || text != owner && !dir.join("bin/pip").is_file() { return Err(broken_venv(dir)); }
    }
    let bin = ensure_uv(uv_dir(spec).as_deref())?;
    if fresh {
        run(uv(&bin).args(["--python-preference", "system", "venv", "--system-site-packages", "--python", &spec.python()]).arg(dir), None)?;
        crate::contents::atomic_write(&pins, owner.as_bytes()).map_err(|e| e.to_string())?;
    }
    provision(spec, &bin, &dir.join("bin/python"), dir, &pins, "")?;
    Ok(pins)
}

pub(crate) fn join_paths_unique(front: impl IntoIterator<Item = PathBuf>) -> Result<std::ffi::OsString, env::JoinPathsError> {
    let mut dirs = Vec::new();
    let base = env::var_os("PATH");
    for d in front.into_iter().chain(base.as_deref().into_iter().flat_map(env::split_paths)) {
        if !d.as_os_str().is_empty() && !dirs.contains(&d) { dirs.push(d); }
    }
    env::join_paths(&dirs)
}

/// Activate the selected environment before workers start.
///
/// # Safety
/// Must only be called while the process is still single-threaded.
pub unsafe fn init_cli(spec: &EnvSpec, opts: &BootstrapOpts) -> Result<(), String> {
    if opts.myenv { return Ok(()); }
    let explicit = spec.explicit_dir(opts.env_dir.as_deref()).is_some() || opts.base.is_some();
    if !explicit && (env_path("VIRTUAL_ENV").is_some() || env_path("CONDA_PREFIX").is_some()) { return Ok(()); }
    let resolved = (!explicit).then(|| env::args_os().next().and_then(|a| kernmini::resolve_program(Path::new(&a))).and_then(|p| venv_prefix(&p))).flatten();
    let (dir, pins, uv) = if let Some(v) = resolved { (v, None, None) } else {
        let ensure = |d: PathBuf| {
            match opts.base.as_deref() { Some(b) => ensure_base_env(spec, &d, b), None => ensure_managed_env(spec, &d, false) }.map(|pins| (d, pins))
        };
        let (dir, pins) = match spec.target(opts.env_dir.as_deref()).and_then(ensure) {
            Ok(v) => v, Err(e) if explicit => return Err(format!("{}: Python setup failed: {e}", spec.name)),
            Err(e) => { eprintln!("{}: Python setup failed: {e}", spec.name); return Ok(()); }
        };
        let _ = MANAGED_SPEC_DIR.set(opts.base.clone().unwrap_or_else(|| dir.clone()));
        (dir, Some(pins), opts.base.is_none().then(|| uv_dir(spec)).flatten())
    };
    let path = join_paths_unique([dir.join("bin")].into_iter().chain(uv)).expect("invalid virtual environment path");
    unsafe {
        env::set_var("VIRTUAL_ENV", &dir);
        env::set_var("PATH", path);
        if let Some(pins) = pins {
            for (k, v) in [("PIP_CONSTRAINT", pins.as_os_str()), ("UV_CONSTRAINT", pins.as_os_str()), ("PYTHONNOUSERSITE", "1".as_ref())] {
                env::set_var(k, v);
            }
            env::remove_var("PIP_USER");
        }
    }
    Ok(())
}

pub fn run_setup(spec: &EnvSpec, args: SetupArgs) -> Result<i32, String> {
    let path = if args.system { prepare_system(spec, args.protect.as_deref().unwrap_or(""))? } else {
        let dir = spec.target(args.env_dir.as_deref())?;
        ensure_managed_env(spec, &dir, true)?;
        dir
    };
    println!("{}", path.display());
    Ok(0)
}
