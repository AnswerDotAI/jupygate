//! Kernel processes: connection files, spawn from an argv template, watch, terminate.

use kernmini::{ConnectionFile, ConnectionInfo};
use nix::{sys::signal::{self, Signal}, unistd::Pid};
use std::collections::HashMap;
use std::process::{self, Child, Command};
use std::time::{Duration, Instant};

/// Parameters for spawning a kernel process.
pub struct SpawnOpts<'a> {
    pub argv: &'a [String],
    pub appendenv: Option<&'a HashMap<String, String>>,
    /// Gateway-injected variables applied last: `Some(v)` sets, `None` removes from inherited env.
    pub extra_env: &'a [(&'a str, Option<&'a str>)],
    pub cwd: Option<&'a str>,
    pub conn_prefix: &'a str,
}

/// One kernel process: spawned from an argv template with a fresh connection file.
pub struct KernelProc { child: Option<Child>, conn_file: ConnectionFile }

impl KernelProc {
    /// Write a connection file with 5 distinct local ports and a fresh key, then spawn.
    pub fn spawn(opts: &SpawnOpts<'_>) -> std::io::Result<KernelProc> {
        let conn_file = ConnectionFile::create_local(opts.conn_prefix).map_err(std::io::Error::other)?;
        let conn_path = conn_file.path().to_string_lossy().into_owned();
        let cmd: Vec<String> = opts.argv.iter().map(|a| a.replace("{connection_file}", &conn_path)).collect();
        let mut c = Command::new(&cmd[0]);
        c.args(&cmd[1..]);
        if let Some(e) = opts.appendenv { for (k, v) in e { c.env(k, v); } }
        if let Some(d) = opts.cwd { c.current_dir(d); }
        c.env("JPY_PARENT_PID", process::id().to_string());
        for &(k, v) in opts.extra_env { match v { Some(val) => { c.env(k, val); } None => { c.env_remove(k); } } }
        std::os::unix::process::CommandExt::process_group(&mut c, 0);
        c.stdin(process::Stdio::null());
        let child = c.spawn()?;
        Ok(KernelProc { child: Some(child), conn_file })
    }

    pub fn info(&self) -> &ConnectionInfo { self.conn_file.info() }

    pub fn pid(&self) -> u32 { self.child.as_ref().unwrap().id() }

    pub fn alive(&mut self) -> bool { matches!(self.child.as_mut().unwrap().try_wait(), Ok(None)) }

    pub fn interrupt(&self) { let _ = signal::kill(Pid::from_raw(self.pid() as i32), Signal::SIGINT); }

    pub async fn stop(mut self) {
        let child = self.child.take().unwrap();
        let _ = tokio::task::spawn_blocking(move || terminate(child)).await;
    }
}

/// A cancelled start must not leave a child or its subprocesses running.
impl Drop for KernelProc { fn drop(&mut self) { if let Some(child) = self.child.take() { std::thread::spawn(move || terminate(child)); } } }

fn terminate(mut child: Child) {
    let group = Pid::from_raw(child.id() as i32);
    let alive = |child: &mut Child| matches!(child.try_wait(), Ok(None)) || signal::killpg(group, None).is_ok();
    if !alive(&mut child) { return; }
    let _ = signal::killpg(group, Signal::SIGTERM);
    let end = Instant::now() + Duration::from_secs(5);
    while alive(&mut child) && Instant::now() < end { std::thread::sleep(Duration::from_millis(50)); }
    if alive(&mut child) {
        let _ = signal::killpg(group, Signal::SIGKILL);
        if matches!(child.try_wait(), Ok(None)) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
