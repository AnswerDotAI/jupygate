use jupygate::bootstrap::{DEFAULT_PKGS, fallback_py_in};
use jupygate::server::ServerOpts;
use std::fs;
use std::path::{Path, PathBuf};

fn mk_venv(venv: &Path, argv0: &str) -> PathBuf {
    let (py, kdir) = (venv.join("bin/python"), venv.join("share/jupyter/kernels/py"));
    fs::create_dir_all(py.parent().unwrap()).unwrap();
    fs::create_dir_all(&kdir).unwrap();
    fs::write(&py, "").unwrap();
    fs::write(
        kdir.join("kernel.json"), format!(r#"{{"argv":["{argv0}","-m","ipymini","-f","{{connection_file}}"],"display_name":"Python","language":"python"}}"#))
    .unwrap();
    py
}

#[test]
fn fallback_py_order_ready_gate_and_argv_override() {
    let tmp = std::env::temp_dir().join(format!("jupygate-bootstrap-{}", uuid::Uuid::new_v4().simple()));
    let (proj, env_root) = (tmp.join("proj"), tmp.join("managed"));
    fs::create_dir_all(&proj).unwrap();

    // Unready managed venv (missing .ready) is never exposed.
    let managed_py = mk_venv(&env_root.join(".venv"), "python");
    assert!(fallback_py_in(&[&proj], Some(&env_root), false).is_none());

    // Ready managed venv resolves bare "python" to its own interpreter.
    fs::write(env_root.join(".ready"), format!("{}\n", DEFAULT_PKGS.join("\n"))).unwrap();
    assert_eq!(fallback_py_in(&[&proj], Some(&env_root), false).unwrap().argv()[0], managed_py.to_string_lossy());

    // Project .venv takes precedence over the managed venv and preserves explicit absolute argv[0].
    let proj_py = mk_venv(&proj.join(".venv"), "python3");
    assert_eq!(fallback_py_in(&[&proj], Some(&env_root), false).unwrap().argv()[0], proj_py.to_string_lossy());
    mk_venv(&proj.join(".venv"), "/opt/custom/python");
    assert_eq!(fallback_py_in(&[&proj], Some(&env_root), false).unwrap().argv()[0], "/opt/custom/python");

    assert!(ServerOpts::parse(["--no-bootstrap".into()], "usage").unwrap().no_bootstrap);
    let _ = fs::remove_dir_all(&tmp);
}
