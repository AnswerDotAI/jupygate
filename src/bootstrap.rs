//! Fallback `py` kernelspec discovery and zero-setup `uv` Python environment bootstrap.

use crate::kernelspec::{DEFAULT, KernelSpec};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::{env, fs};

/// Default open-source Python toolkit installed into the gateway-managed `py` project.
pub const DEFAULT_PKGS: &[&str] = &["ipymini", "fastcore", "pyskills", "aidialog", "exhash", "rgapi", "fastgit", "ptymini"];

const UV_INSTALL: &str = "{ if command -v curl >/dev/null 2>&1; then curl -LsSf --connect-timeout 10 --max-time 60 https://astral.sh/uv/install.sh | sh; \
    elif command -v wget >/dev/null 2>&1; then wget -qO- --timeout=60 https://astral.sh/uv/install.sh | sh; \
    else echo 'neither curl nor wget found' >&2; exit 1; fi; } 1>&2";

const PYPROJECT: &str = "[project]\nname = \"jupygate-env\"\nversion = \"0.1.0\"\nrequires-python = \">=3.11\"\n\n[tool.uv]\npackage = false\n";

static ROOT: OnceLock<PathBuf> = OnceLock::new();

fn env_path(k: &str) -> Option<PathBuf> { env::var_os(k).filter(|v| !v.is_empty()).map(PathBuf::from) }

fn env_dir() -> Option<PathBuf> {
    env_path("XDG_DATA_HOME").map(|d| d.join("jupygate")).or_else(|| env_path("HOME").map(|h| h.join(".local/share/jupygate")))
}

fn load_py(kernels_dir: &Path, python: PathBuf) -> Option<KernelSpec> {
    let dir = kernels_dir.join(DEFAULT);
    let spec = serde_json::from_str(&fs::read_to_string(dir.join("kernel.json")).ok()?).ok()?;
    Some(KernelSpec::from_inner(kernmini::KernelSpec { name: DEFAULT.into(), spec, dir }, Some(python)))
}

fn venv_py(v: &Path) -> Option<KernelSpec> { let py = v.join("bin/python"); py.exists().then(|| load_py(&v.join("share/jupyter/kernels"), py)).flatten() }

fn python3_py() -> Option<KernelSpec> {
    let out = Command::new("python3").args(["-c", "import sys, site; print(sys.executable); print(sys.prefix); print(site.USER_BASE or '')"])
        .stderr(Stdio::null()).output().ok()?;
    let text = out.status.success().then(|| String::from_utf8(out.stdout).ok()).flatten()?;
    let mut lines = text.lines().map(str::trim);
    let py = PathBuf::from(lines.next().filter(|s| !s.is_empty())?);
    lines.filter(|s| !s.is_empty()).find_map(|b| load_py(&Path::new(b).join("share/jupyter/kernels"), py.clone()))
}

fn is_ready(env_root: &Path) -> bool {
    fs::read_to_string(env_root.join(".ready")).is_ok_and(|s| s.trim() == DEFAULT_PKGS.join("\n")) && venv_py(&env_root.join(".venv")).is_some()
}

/// Fallback `py` spec searched only when `kernmini::discover_kernelspecs(None)` lacks `py`.
pub fn fallback_py_in(roots: &[&Path], env_root: Option<&Path>, probe_python3: bool) -> Option<KernelSpec> {
    roots.iter().find_map(|r| venv_py(&r.join(".venv"))).or_else(|| probe_python3.then(python3_py).flatten())
        .or_else(|| env_root.filter(|d| d.join(".ready").is_file()).and_then(|d| venv_py(&d.join(".venv"))))
}

pub fn fallback_py() -> Option<KernelSpec> {
    let cwd = env::current_dir().ok();
    let roots: Vec<&Path> = ROOT.get().map(PathBuf::as_path).into_iter().chain(cwd.as_deref()).collect();
    fallback_py_in(&roots, env_dir().as_deref(), true)
}

fn run(cmd: &mut Command, label: &str) -> Result<(), Box<dyn std::error::Error>> {
    let st = cmd.stdout(Stdio::null()).status()?;
    if st.success() { Ok(()) } else { Err(format!("{label} exited with {st}").into()) }
}

fn bootstrap_env(env_root: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(env_root)?;
    let lock = fs::File::options().create(true).write(true).open(env_root.join(".lock"))?;
    lock.lock()?;
    if is_ready(env_root) { return Ok(()); }
    eprintln!("jupygate: no 'py' kernelspec found; bootstrapping Python environment in {} via uv...", env_root.display());
    let (bin, path) = (env_root.join("bin"), env::var_os("PATH"));
    let uv = [bin.clone()].into_iter().chain(env_path("HOME").map(|h| h.join(".local/bin"))).chain(path.iter().flat_map(env::split_paths)).map(|d| d.join("uv"))
        .find(|p| p.is_file()).unwrap_or_else(|| bin.join("uv"));
    if !uv.is_file() {
        fs::create_dir_all(&bin)?;
        run(Command::new("sh").args(["-c", UV_INSTALL]).env("UV_INSTALL_DIR", &bin).env("UV_NO_MODIFY_PATH", "1"), "uv installer")?;
        if !uv.is_file() { return Err(format!("uv installer did not create {}", uv.display()).into()); }
    }
    let (pyproject, venv) = (env_root.join("pyproject.toml"), env_root.join(".venv"));
    if !pyproject.exists() { fs::write(&pyproject, PYPROJECT)?; }
    if !venv.join("bin/python").exists() { let _ = fs::remove_dir_all(&venv); }
    run(Command::new(&uv).current_dir(env_root).env_remove("VIRTUAL_ENV").env_remove("UV_PROJECT_ENVIRONMENT").arg("add").args(DEFAULT_PKGS), "uv add")?;
    if venv_py(&venv).is_none() { return Err(format!("installed packages did not provide {DEFAULT} kernelspec in {}", venv.display()).into()); }
    Ok(fs::write(env_root.join(".ready"), format!("{}\n", DEFAULT_PKGS.join("\n")))?)
}

/// Ensure a `py` kernelspec is available: reuse any existing `py`, else bootstrap the managed `uv` project.
pub fn ensure(root: &Path, no_bootstrap: bool) {
    let _ = ROOT.set(root.to_path_buf());
    let cwd = env::current_dir().ok();
    let roots: Vec<&Path> = [root].into_iter().chain(cwd.as_deref()).collect();
    if no_bootstrap || kernmini::discover_kernelspecs(None).contains_key(DEFAULT) || fallback_py_in(&roots, None, true).is_some() { return; }
    let Some(dir) = env_dir() else { eprintln!("jupygate: warning: neither XDG_DATA_HOME nor HOME is set; skipping Python bootstrap"); return; };
    if !is_ready(&dir) && let Err(e) = bootstrap_env(&dir) {
        eprintln!("jupygate: warning: Python bootstrap failed ({e}); continuing without managed py kernel");
    }
}
