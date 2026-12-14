use jupygate::server::{ServerOpts, authorized, bind_unix, uds_url};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::{fs, io};

struct RmDir(PathBuf);
impl Drop for RmDir { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }

#[test]
fn unix_socket_parsing_url_and_guards() {
    assert_eq!(uds_url(Path::new("/tmp/My Dir/rg.sock")), "http+unix://%2Ftmp%2FMy%20Dir%2Frg.sock");
    assert!(!authorized(Some("t"), true, false, "", ""));
    assert!(authorized(Some("t"), true, true, "", ""));
    assert_eq!(bind_unix(Path::new("")).unwrap_err().kind(), io::ErrorKind::InvalidInput);
    for bad in [&["--unix-socket", ""][..], &["--unix-socket", "/tmp/a.sock", "--port", "9000"],
        &["--unix-socket", "/tmp/a.sock", "--host", "0.0.0.0"], &["--unix-socket", "/tmp/a.sock", "--tls"],
        &["--unix-socket", "/tmp/a.sock", "--port-file", "/tmp/p"]] {
        assert!(ServerOpts::parse(bad.iter().map(|s| s.to_string()), "u").is_err(), "{bad:?}");
    }
    let dir = RmDir(Path::new("/tmp").join(format!("jg-uds-{}", uuid::Uuid::new_v4().simple())));
    fs::create_dir_all(&dir.0).unwrap();
    let reg = dir.0.join("regular");
    fs::write(&reg, "keep").unwrap();
    assert_eq!(bind_unix(&reg).unwrap_err().kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(fs::read_to_string(&reg).unwrap(), "keep");

    let sock = dir.0.join("rg.sock");
    let (l1, abs) = bind_unix(&sock).unwrap();
    assert_eq!(fs::metadata(&abs).unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(bind_unix(&sock).unwrap_err().kind(), io::ErrorKind::AddrInUse);
    drop(l1);
    let (_l2, _) = bind_unix(&sock).unwrap();
}
