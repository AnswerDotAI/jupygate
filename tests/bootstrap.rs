use jupygate::bootstrap::{EnvSpec, JUPYGATE, ensure_env, run_setup};
use std::process::Command;
use std::{env, fs};

#[test]
fn refuses_foreign_environment() {
    let tmp = env::temp_dir().join(format!("jupygate-foreign-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&tmp).unwrap();
    let cfg = tmp.join("pyvenv.cfg");
    fs::write(&cfg, "home = /usr/bin\n").unwrap();
    assert!(ensure_env(&JUPYGATE, &tmp, None, false).is_err());
    assert_eq!(fs::read_to_string(cfg).unwrap(), "home = /usr/bin\n");
    fs::remove_dir_all(&tmp).unwrap();
    fs::remove_file(tmp.with_extension("lock")).unwrap();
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
    assert!(ensure_env(&unsatisfiable, &dir, None, false).is_err());
    let pins = ensure_env(&original, &dir, None, false).unwrap();
    assert!(fs::read_to_string(&pins).unwrap().lines().any(|l| l == "six==1.16.0"));
    let py = dir.join("bin/python");
    assert!(Command::new("uv").args(["pip", "install", "--python"]).arg(&py).arg("colorama").status().unwrap().success());
    let pinned = fs::read(&pins).unwrap();
    ensure_env(&changed, &dir, None, false).unwrap();
    assert_eq!(fs::read(&pins).unwrap(), pinned);

    // A missing interpreter must not cost the user their packages, even during explicit setup.
    let saved = tmp.join("saved-python");
    fs::rename(&py, &saved).unwrap();
    for refresh in [false, true] {
        assert!(ensure_env(&changed, &dir, None, refresh).is_err());
        assert!(!py.exists());
        assert_eq!(fs::read(&pins).unwrap(), pinned);
    }
    fs::rename(saved, &py).unwrap();

    // Only explicit setup refreshes packages and their pins. It keeps user additions.
    run_setup(&changed, &["--env-dir".into(), dir.display().to_string()]).unwrap();
    let installed = Command::new(py).args(["-c", "import colorama, six; assert six.__version__ == '1.17.0'"]).status().unwrap();
    assert!(installed.success());
    assert!(fs::read_to_string(pins).unwrap().lines().any(|l| l == "six==1.17.0"));
    fs::remove_dir_all(tmp).unwrap();
}
