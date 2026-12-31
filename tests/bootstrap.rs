use jupygate::bootstrap::{EnvSpec, JUPYGATE, SetupArgs, ensure_base_env, ensure_managed_env, run_setup};
use std::process::Command;
use std::{env, fs};

#[test]
fn refuses_foreign_environment() {
    let tmp = env::temp_dir().join(format!("jupygate-foreign-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&tmp).unwrap();
    let cfg = tmp.join("pyvenv.cfg");
    fs::write(&cfg, "home = /usr/bin\n").unwrap();
    assert!(ensure_managed_env(&JUPYGATE, &tmp, false).unwrap_err().contains("not managed by"));
    assert_eq!(fs::read_to_string(&cfg).unwrap(), "home = /usr/bin\n");
    let base = env::temp_dir().join(format!("jupygate-base-{}", uuid::Uuid::new_v4()));
    assert!(ensure_base_env(&JUPYGATE, &tmp, &base).unwrap_err().contains("not a prepared"));
    let pins = base.join("share/jupygate/constraints.txt");
    fs::create_dir_all(pins.parent().unwrap()).unwrap();
    fs::write(&pins, "# managed by jupygate\n").unwrap();
    assert!(ensure_base_env(&JUPYGATE, &tmp, &base).unwrap_err().contains("broken venv"));
    fs::remove_dir_all(&base).unwrap();
    fs::remove_dir_all(&tmp).unwrap();
    fs::remove_file(tmp.with_extension("lock")).unwrap();
}

#[test]
fn merge_caller_env_preserves_gateway_env_and_caller_exports() {
    let caller = std::collections::HashMap::from([
        ("VIRTUAL_ENV".into(), "/caller/venv".into()), ("CONDA_DEFAULT_ENV".into(), "base".into()), ("PYTHONPATH".into(), "/bad".into()),
        ("PIP_CONSTRAINT".into(), "/bad".into()), ("UV_CONSTRAINT".into(), "/bad".into()), ("JUPYGATE_TOKEN".into(), "secret".into()),
        ("JUPYGATE_AGENT".into(), "sub1".into()), ("MY_FLAG".into(), "ok".into()),
        ("PATH".into(), env::join_paths(["/caller/venv/bin", "/custom/bin"]).unwrap().to_string_lossy().into_owned()),
    ]);
    let out = jupygate::mcp::merge_caller_env(Some(&caller)).unwrap();
    for k in ["VIRTUAL_ENV", "CONDA_DEFAULT_ENV", "PYTHONPATH", "PIP_CONSTRAINT", "UV_CONSTRAINT", "JUPYGATE_TOKEN"] { assert!(!out.contains_key(k), "{k}"); }
    assert_eq!(out["JUPYGATE_AGENT"], "sub1");
    assert_eq!(out["MY_FLAG"], "ok");
    let dirs: Vec<_> = env::split_paths(&out["PATH"]).collect();
    assert!(!dirs.contains(&std::path::PathBuf::from("/caller/venv/bin")));
    assert!(dirs.contains(&std::path::PathBuf::from("/custom/bin")));
    if let Some(v) = env::var_os("VIRTUAL_ENV").filter(|v| !v.is_empty()) { assert_eq!(dirs[0], std::path::Path::new(&v).join("bin")); }
}

#[test]
#[ignore = "slow: provisions a real uv environment"]
fn real_uv_bootstrap_retry_and_explicit_refresh() {
    let tmp = env::temp_dir().join(format!("jupygate-life-{}", uuid::Uuid::new_v4()));
    let dir = tmp.join("managed");
    let unsatisfiable = EnvSpec { packages: &["pip", "ipymini", "six==1.16.0", "six==1.17.0"], ..JUPYGATE };
    let original = EnvSpec { packages: &["pip", "ipymini", "six==1.16.0"], ..JUPYGATE };
    let changed = EnvSpec { packages: &["pip", "ipymini", "six==1.17.0"], ..JUPYGATE };

    // A failed first resolution leaves a retryable environment, not a foreign directory.
    assert!(ensure_managed_env(&unsatisfiable, &dir, false).is_err());
    let pins = ensure_managed_env(&original, &dir, false).unwrap();
    assert!(fs::read_to_string(&pins).unwrap().lines().any(|l| l == "six==1.16.0"));
    let py = dir.join("bin/python");
    assert!(Command::new("uv").args(["pip", "install", "--python"]).arg(&py).arg("colorama").status().unwrap().success());
    let pinned = fs::read(&pins).unwrap();
    ensure_managed_env(&changed, &dir, false).unwrap();
    assert_eq!(fs::read(&pins).unwrap(), pinned);

    // A missing interpreter must not cost the user their packages, even during explicit setup.
    let saved = tmp.join("saved-python");
    fs::rename(&py, &saved).unwrap();
    for refresh in [false, true] {
        assert!(ensure_managed_env(&changed, &dir, refresh).is_err());
        assert!(!py.exists());
        assert_eq!(fs::read(&pins).unwrap(), pinned);
    }
    fs::rename(saved, &py).unwrap();

    // Only explicit setup refreshes packages and their pins. It keeps user additions.
    run_setup(&changed, SetupArgs { env_dir: Some(dir.clone()), ..Default::default() }).unwrap();
    let installed = Command::new(py).args(["-c", "import colorama, six; assert six.__version__ == '1.17.0'"]).status().unwrap();
    assert!(installed.success());
    assert!(fs::read_to_string(pins).unwrap().lines().any(|l| l == "six==1.17.0"));
    fs::remove_dir_all(tmp).unwrap();
}
