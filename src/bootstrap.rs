//! Provision Python only for gateways that don't already have an environment.

use crate::contents::atomic_write;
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
    fn data_dir(&self) -> Option<PathBuf> { env_path("XDG_DATA_HOME").or_else(|| env_path("HOME").map(|h| h.join(".local/share"))).map(|d| d.join(self.name)) }

    fn python(&self) -> String { format!(">={}.{}", self.min_python.0, self.min_python.1) }
    fn owner(&self) -> String { format!("# managed by {}\n", self.name) }
    fn base_pins(&self, prefix: &Path) -> PathBuf { prefix.join("share").join(self.name).join("constraints.txt") }
}

#[derive(Clone, Default, Debug)]
pub struct BootstrapOpts { pub myenv: bool, pub env_dir: Option<PathBuf>, pub base: Option<PathBuf> }

impl BootstrapOpts {
    pub fn parse_flag(&mut self, flag: &str, args: &mut dyn Iterator<Item = String>, usage: &str) -> Result<bool, String> {
        let mut path = || args.next().map(PathBuf::from).ok_or_else(|| format!("{flag} needs a value\n{usage}"));
        match flag {
            "--myenv" => self.myenv = true, "--env-dir" => self.env_dir = Some(path()?),
            "--base" => self.base = Some(std::path::absolute(path()?).map_err(|e| e.to_string())?), _ => return Ok(false)
        }
        Ok(true)
    }

    pub fn validate(&self, usage: &str) -> Result<(), String> {
        if self.myenv && (self.env_dir.is_some() || self.base.is_some()) {
            return Err(format!("--myenv cannot be combined with --env-dir or --base\n{usage}"));
        }
        Ok(())
    }

    pub(crate) fn explicit_dir(&self, spec: &EnvSpec) -> Option<PathBuf> { self.env_dir.clone().or_else(|| env_path(spec.env_dir_var)) }

    fn target(&self, spec: &EnvSpec) -> Result<PathBuf, String> {
        let dir = self.explicit_dir(spec).or_else(|| spec.data_dir().map(|d| d.join("env"))).ok_or("no environment directory or home configured")?;
        std::path::absolute(dir).map_err(|e| e.to_string())
    }
}

fn env_path(k: &str) -> Option<PathBuf> { env::var_os(k).filter(|v| !v.is_empty()).map(PathBuf::from) }

pub(crate) fn venv_prefix(binary: &Path) -> Option<PathBuf> {
    let prefix = binary.parent()?.parent()?;
    prefix.join("pyvenv.cfg").is_file().then(|| prefix.to_path_buf())
}

struct Active { spec_dir: PathBuf, dirs: Vec<PathBuf> }
static ACTIVE: OnceLock<Active> = OnceLock::new();

pub(crate) fn active_path_dirs() -> Vec<PathBuf> { ACTIVE.get().map(|m| m.dirs.clone()).unwrap_or_default() }

fn py_spec(prefix: &Path) -> Option<kernmini::KernelSpec> {
    let dir = prefix.join("share/jupyter/kernels").join(DEFAULT);
    let spec = serde_json::from_slice(&fs::read(dir.join("kernel.json")).ok()?).ok()?;
    Some(kernmini::KernelSpec { name: DEFAULT.into(), spec, dir })
}

pub fn managed_py() -> Option<kernmini::KernelSpec> { py_spec(&ACTIVE.get()?.spec_dir) }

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
    atomic_write(pins, text.as_bytes()).map_err(|e| format!("cannot write {}: {e}", pins.display()))?;
    Ok(())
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
    let lock = fs::File::options().create(true).write(true).open(parent.join(format!("{name}.lock"))).map_err(|e| format!("cannot open env lock: {e}"))?;
    lock.lock().map_err(|e| format!("cannot lock env: {e}"))?;
    Ok(lock)
}

/// Return the managed venv's constraints. Only explicit setup refreshes an existing installation.
pub fn ensure_env(spec: &EnvSpec, dir: &Path, base: Option<&Path>, refresh: bool) -> Result<PathBuf, String> {
    let pins = base.map(|b| spec.base_pins(b)).unwrap_or_else(|| dir.join(format!(".{}-constraints.txt", spec.name)));
    if let Some(b) = base && !pins.is_file() { return Err(format!("{} is not a prepared {} base", b.display(), spec.name)); }

    let python = dir.join("bin/python");
    let owner = spec.owner();
    let venv = || python.is_file() && dir.join("pyvenv.cfg").is_file();
    let installed = || base.is_some() || fs::read_to_string(&pins).is_ok_and(|s| s.starts_with(&owner) && s != owner);
    let ready = || (base.is_some() || !refresh) && venv() && dir.join("bin/pip").is_file() && installed();
    if ready() { return Ok(pins); }
    let _lock = lock_env(dir)?;
    if ready() { return Ok(pins); }

    let fresh = !dir.exists() || fs::read_dir(dir).map_err(|e| e.to_string())?.next().is_none();
    if !fresh && base.is_none() && !fs::read_to_string(&pins).is_ok_and(|s| s.starts_with(&owner)) {
        return Err(format!("{} is not managed by {}; use --myenv or choose a new --env-dir", dir.display(), spec.name));
    }
    if !fresh && (!venv() || installed() && !dir.join("bin/pip").is_file()) {
        return Err(format!("broken venv at {}; move it aside and restart or choose a new --env-dir", dir.display()));
    }
    if let Some(b) = base {
        run(Command::new(b.join("bin/python3")).args(["-I", "-m", "venv", "--system-site-packages"]).arg(dir), None)?;
    } else {
        let bin = ensure_uv(uv_dir(spec).as_deref())?;
        if fresh {
            run(uv(&bin).args(["--python-preference", "system", "venv", "--system-site-packages", "--python", &spec.python()]).arg(dir), None)?;
            atomic_write(&pins, owner.as_bytes()).map_err(|e| e.to_string())?;
        }
        provision(spec, &bin, &python, dir, &pins, "")?;
    }
    Ok(pins)
}

/// Activate the selected environment before workers start.
///
/// # Safety
/// Must only be called while the process is single-threaded.
pub unsafe fn init_cli(spec: &EnvSpec, opts: &BootstrapOpts) {
    if opts.myenv { return; }
    let explicit = opts.explicit_dir(spec).is_some() || opts.base.is_some();
    if !explicit && (env_path("VIRTUAL_ENV").is_some() || env_path("CONDA_PREFIX").is_some()) { return; }
    let dir = env::args_os().next().and_then(|a| kernmini::resolve_program(Path::new(&a))).and_then(|p| venv_prefix(&p));
    let mut dirs = if let Some(v) = dir.filter(|_| !explicit) { unsafe { env::set_var("VIRTUAL_ENV", &v); } vec![v.join("bin")] } else {
        let (dir, pins) = match opts.target(spec).and_then(|d| ensure_env(spec, &d, opts.base.as_deref(), false).map(|pins| (d, pins))) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("{}: Python setup failed: {e}", spec.name);
                if explicit { std::process::exit(2); }
                return;
            }
        };
        let mut dirs = vec![dir.join("bin")];
        if opts.base.is_none() && let Some(d) = uv_dir(spec) { dirs.push(d); }
        let _ = ACTIVE.set(Active { spec_dir: opts.base.clone().unwrap_or_else(|| dir.clone()), dirs: dirs.clone() });
        unsafe {
            env::set_var("VIRTUAL_ENV", dir);
            env::set_var("PIP_CONSTRAINT", &pins);
            env::set_var("UV_CONSTRAINT", &pins);
            env::set_var("PYTHONNOUSERSITE", "1");
            env::remove_var("PIP_USER");
        }
        dirs
    };
    if let Some(path) = env::var_os("PATH") { for d in env::split_paths(&path) { if !d.as_os_str().is_empty() && !dirs.contains(&d) { dirs.push(d); } } }
    unsafe { env::set_var("PATH", env::join_paths(dirs).expect("invalid virtual environment path")); }
}

pub fn run_setup(spec: &EnvSpec, args: &[String]) -> Result<i32, String> {
    let usage = format!("usage: {} setup [--env-dir DIR | --system [--protect PKG,...]]", spec.name);
    let mut opts = BootstrapOpts::default();
    let (mut system, mut protect) = (false, String::new());
    let mut it = args.iter().cloned();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--env-dir" => opts.env_dir = Some(it.next().ok_or_else(|| usage.clone())?.into()), "--system" => system = true,
            "--protect" => protect = it.next().ok_or_else(|| usage.clone())?, "--help" | "-h" => { println!("{usage}"); return Ok(0); } _ => return Err(usage)
        }
    }
    if system && opts.env_dir.is_some() || !system && !protect.is_empty() { return Err(usage); }
    let path = if system { prepare_system(spec, &protect)? } else {
        let dir = opts.target(spec)?;
        ensure_env(spec, &dir, None, true)?;
        dir
    };
    println!("{}", path.display());
    Ok(0)
}
