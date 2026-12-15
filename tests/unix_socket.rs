use jupygate::server::{bind_unix, uds_url};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::{fs, io};

struct RmDir(PathBuf);
impl Drop for RmDir { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }

#[test]
fn unix_socket_url_and_bind() {
    assert_eq!(uds_url(Path::new("/tmp/My Dir/rg.sock")), "http+unix://%2Ftmp%2FMy%20Dir%2Frg.sock");
    let dir = RmDir(Path::new("/tmp").join(format!("jg-uds-{}", uuid::Uuid::new_v4().simple())));
    fs::create_dir_all(&dir.0).unwrap();
    let reg = dir.0.join("regular");
    fs::write(&reg, "keep").unwrap();
    assert_eq!(bind_unix(&reg).unwrap_err().kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(fs::read_to_string(&reg).unwrap(), "keep");

    let sock = dir.0.join("priv/rg.sock");
    let (l1, abs) = bind_unix(&sock).unwrap();
    assert_eq!(fs::metadata(abs.parent().unwrap()).unwrap().permissions().mode() & 0o777, 0o700);
    assert_eq!(fs::metadata(&abs).unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(bind_unix(&sock).unwrap_err().kind(), io::ErrorKind::AddrInUse);
    drop(l1);
    let (_l2, _) = bind_unix(&sock).unwrap();
}
