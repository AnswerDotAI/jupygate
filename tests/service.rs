#[cfg(target_os = "macos")] use jupygate::service::launchd_plist;
use jupygate::service::{Config, server_command, systemd_unit};
#[cfg(target_os = "macos")] use plist::Value;
#[cfg(target_os = "macos")] use std::io::Cursor;
use std::path::Path;

#[test]
fn builds_native_service_definitions() {
    let config = Config { workdir: "/Users/a/x mojo".into(), env_file: Some("/Users/a/.secrets".into()),
        token_file: Some("/Users/a/.config/jupygate/token".into()), xdg_data_home: None,
        server: ["--host", "0.0.0.0", "--trust-loopback", "--tls", "--root", "/Users/a/My $Git"].map(String::from).to_vec() };
    let cmd = server_command(Path::new("/venv/bin/jupygate"), &config);
    assert_eq!(cmd[..6], ["/bin/bash", "-lc", r#"set -a; . "$1"; shift; exec "$@""#, "_", "/Users/a/.secrets", "/venv/bin/jupygate"]);
    assert_eq!(cmd[6..], config.server);

    #[cfg(target_os = "macos")]
    {
        let bytes = launchd_plist("jupygate", &cmd, Path::new("/venv/bin/jupygate"), &config, Path::new("/Users/a")).unwrap();
        let plist = Value::from_reader_xml(Cursor::new(bytes)).unwrap();
        let dict = plist.as_dictionary().unwrap();
        assert_eq!(dict["Label"].as_string(), Some("ai.answerdotai.jupygate"));
        assert_eq!(dict["ProgramArguments"].as_array().unwrap(), &cmd.iter().cloned().map(Value::String).collect::<Vec<_>>());
        assert_eq!(dict["WorkingDirectory"].as_string(), Some("/Users/a/x mojo"));
        assert_eq!(dict["KeepAlive"].as_dictionary().unwrap()["SuccessfulExit"].as_boolean(), Some(false));
        let envs = dict["EnvironmentVariables"].as_dictionary().unwrap();
        assert_eq!(envs["PATH"].as_string().unwrap(), "/venv/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin");
        assert!(!envs.contains_key("VIRTUAL_ENV"));
    }

    let unit = systemd_unit("jupygate", &cmd, Path::new("/venv/bin/jupygate"), &config);
    assert!(unit.contains("WorkingDirectory=/Users/a/x\\x20mojo"));
    assert!(unit.contains("Restart=on-failure\nKillSignal=SIGINT\nKillMode=mixed"));
    assert!(unit.contains(r#"ExecStart="/bin/bash" "-lc" "set -a; . \"$$1\"; shift; exec \"$$@\"" "_" "/Users/a/.secrets" "/venv/bin/jupygate""#));
    assert!(unit.contains(r#""--root" "/Users/a/My $$Git""#));
    assert!(unit.contains("Environment=\"PATH=/venv/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin\""));
    assert!(!unit.contains("VIRTUAL_ENV="));

    let config = Config { env_file: None, xdg_data_home: Some("/data/$xdg".into()), ..config };
    assert_eq!(server_command(Path::new("/venv/bin/jupygate"), &config)[1..], config.server);
    assert!(systemd_unit("jupygate", &cmd, Path::new("/venv/bin/jupygate"), &config).contains("Environment=\"XDG_DATA_HOME=/data/$xdg\""));
    let rel_xdg = Config { xdg_data_home: Some("relative/xdg".into()), ..config };
    assert!(!systemd_unit("jupygate", &cmd, Path::new("/venv/bin/jupygate"), &rel_xdg).contains("XDG_DATA_HOME="));
}
