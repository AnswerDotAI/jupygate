//! Shared kernel mux mechanics: single `ChannelState` machine, typed `ExecError`, bounded client queues, single-socket session binding, collector registration, stdin parent repair, and legacy WebSocket framing.

use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use nbmini::output::{TEXT_MAX, TEXT_MIMES};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::mem;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinSet;

use crate::channels::{Channel, ChannelRx, ChannelTx, Connected, KernelChannels};
use crate::server::now;
use crate::session::{Msg, Session, from_frame, to_frame};

/// Why a WebSocket client frame could not resolve a session routing key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SessionError { Disconnected, ConflictingSession, MissingSession }

/// Typed kernel execution failure returned as data instead of English error-string matching.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecError { Aborted, Restarting, Dead, ChannelLost(String), SendFailed(String) }

impl ExecError {
    pub fn ename(&self) -> &'static str {
        match self {
            Self::Restarting => "KernelRestarting", Self::Dead => "KernelDead", Self::Aborted | Self::ChannelLost(_) | Self::SendFailed(_) => "KernelError"
        }
    }
}

impl fmt::Display for ExecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Aborted => f.write_str("execution aborted"), Self::Restarting => f.write_str("kernel restarting"),
            Self::Dead => f.write_str("kernel is dead"), Self::ChannelLost(s) | Self::SendFailed(s) => f.write_str(s)
        }
    }
}

impl std::error::Error for ExecError {}

/// Execution lifecycle state for an admitted request tracked by `MuxCore`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecStatus { Queued, Running }

impl ExecStatus { pub const fn as_str(self) -> &'static str { match self { Self::Queued => "queued", Self::Running => "running" } } }

/// Single authoritative channel and admission state for one kernel.
#[derive(Clone)]
pub enum ChannelState {
    /// Starting or restarting; `Some(ch)` allows internal initialization while rejecting user executes.
    Initializing(Option<Arc<KernelChannels>>),
    /// Live channels admitting user executions.
    Ready(Arc<KernelChannels>),
    /// Required internal channel (shell or IOPub) failed; terminal until restart.
    ChannelLost { reason: String },
    /// Kernel process exited or shut down.
    Dead,
}

impl ChannelState {
    /// Live channels for internal or ready use (`Initializing(Some)` or `Ready`).
    pub fn live(&self) -> Option<Arc<KernelChannels>> { match self { Self::Ready(ch) | Self::Initializing(Some(ch)) => Some(ch.clone()), _ => None } }

    /// Live channels for user-admitted executions (`Ready` only), or the typed rejection reason.
    pub fn ready(&self) -> Result<Arc<KernelChannels>, ExecError> {
        match self {
            Self::Ready(ch) => Ok(ch.clone()), Self::Initializing(_) => Err(ExecError::Restarting),
            Self::ChannelLost { reason } => Err(ExecError::ChannelLost(reason.clone())), Self::Dead => Err(ExecError::Dead)
        }
    }
}

struct CoreState { channel: ChannelState, active: HashMap<String, ExecStatus> }

impl CoreState { fn is_running(&self) -> bool { self.active.values().any(|&s| s == ExecStatus::Running) } }

/// One request sent to the kernel as an in-process client. It runs `code`; a kernel operation has empty code and names itself in `metadata`. Set `subshell: true` when the caller may be waiting in the kernel.
#[derive(Default)]
pub struct KernelRequest {
    pub code: String, pub metadata: Map<String, Value>, pub msg_id: Option<String>, pub store_history: bool, pub allow_stdin: bool, pub subshell: bool
}

impl KernelRequest {
    /// `code` run as a cell runs, stored in history.
    pub fn code(code: impl Into<String>) -> Self { Self { code: code.into(), store_history: true, ..Default::default() } }

    /// This request with metadata `key` set to `value`.
    pub fn meta(mut self, key: &str, value: impl Into<Value>) -> Self { self.metadata.insert(key.into(), value.into()); self }
}

/// A borrowed JEP-91 subshell lane (`sub-{n}`). Call `finish` after completion to return it to the pool; dropping it in-flight sends `delete_subshell_request` on `ch`.
pub struct SubshellLane<'a> { core: &'a MuxCore, ch: &'a Arc<KernelChannels>, id: Option<String> }

impl SubshellLane<'_> {
    pub fn id(&self) -> Option<&str> { self.id.as_deref() }

    /// Return the lane to the pool for reuse when execution completed cleanly (`Ok` or `Aborted`) on the active channel generation.
    pub fn finish<T>(mut self, res: &Result<T, ExecError>) {
        if matches!(res, Ok(_) | Err(ExecError::Aborted)) && self.core.channels().is_some_and(|cur| Arc::ptr_eq(&cur, self.ch)) && let Some(id) = self.id.take()
        { self.core.subshells.lock().unwrap().1.push(id); }
    }
}

impl Drop for SubshellLane<'_> {
    fn drop(&mut self) {
        let Some(id) = self.id.take() else { return; };
        if !self.core.channels().is_some_and(|cur| Arc::ptr_eq(&cur, self.ch)) { return; }
        let msg = Msg::new(&self.core.session, "control", "delete_subshell_request", json!({"subshell_id": id}));
        let ch = self.ch.clone();
        if let Ok(h) = tokio::runtime::Handle::try_current() { h.spawn(async move { let _ = ch.send(&msg).await; }); }
    }
}

/// Frames that can wait for a slow client
const QUEUE_MAX: usize = 1000;

/// A bounded live connection. Overflow ends the connection, never a partial event stream.
struct ClientQueue { tx: mpsc::Sender<Message>, closed: Notify }

impl ClientQueue {
    fn put_frame(&self, frame: Message) { if self.tx.try_send(frame).is_err() { self.close(); } }
    fn close(&self) { self.closed.notify_one(); }
}

/// Physical socket registry: exactly one queue per physical socket (so broadcasts and `n_attached` never double-count), with each socket owning at most one session routing key and its pending stdin queue.
#[derive(Default)]
struct Clients {
    sockets: HashMap<u64, Arc<ClientQueue>>, by_session: HashMap<String, u64>, session_of: HashMap<u64, String>,
    pending_stdin: HashMap<String, VecDeque<Map<String, Value>>>, next_id: u64
}

impl Clients {
    fn displace(&mut self, conn_id: u64) {
        if let Some(old) = self.sockets.remove(&conn_id) { old.close(); }
        if let Some(sid) = self.session_of.remove(&conn_id) && self.by_session.get(&sid) == Some(&conn_id) {
            self.by_session.remove(&sid);
            self.pending_stdin.remove(&sid);
        }
    }
}

/// A request in flight, collecting its outputs until both its parented shell `execute_reply` and parented `idle` status arrive.
pub struct Running { msg_id: String, rx: mpsc::UnboundedReceiver<Result<Msg, ExecError>>, core: Arc<MuxCore>, session_id: String }

impl Drop for Running { fn drop(&mut self) { self.core.collectors.lock().unwrap().remove(&self.session_id); } }

impl Running {
    /// Collect the messages that `keep` accepts until execution completes. Text beyond the newest `nbmini::output::TEXT_MAX` bytes is dropped, and a message at the front says how much.
    pub async fn collect(mut self, mut keep: impl FnMut(&Msg) -> bool) -> Result<Vec<Msg>, ExecError> {
        let (mut out, mut idle, mut replied) = (Outputs::default(), false, false);
        while !(idle && replied) {
            let msg = self.rx.recv().await.ok_or_else(|| ExecError::ChannelLost("kernel channels closed during execution".into()))??;
            let ours = msg.parent_id() == Some(&self.msg_id);
            match (msg.channel.as_str(), msg.msg_type()) {
                ("iopub", "status") if ours && msg.content["execution_state"] == "idle" => idle = true,
                ("shell", "execute_reply") if ours => { if msg.content["status"] == "aborted" { return Err(ExecError::Aborted); } else { replied = true; } }
                ("shell", _) | (_, "status") => {} ("iopub", _) if !ours => {} _ if keep(&msg) => out.push(msg), _ => {}
            }
        }
        Ok(out.finish(&self.core))
    }
}

/// The bytes of text in an output
fn text_len(m: &Msg) -> usize {
    let len = |v: &Value| match v { Value::String(s) => s.len(), Value::Array(a) => a.iter().filter_map(Value::as_str).map(str::len).sum(), _ => 0 };
    let (c, data) = (&m.content, m.content["data"].as_object());
    len(&c["text"]) + len(&c["traceback"]) + data.map_or(0, |d| TEXT_MIMES.iter().filter_map(|k| d.get(*k)).map(len).sum())
}

/// An execution's outputs, with same-name stream chunks joined. `text` is the bytes of text held, and `dropped` the bytes removed.
#[derive(Default)]
struct Outputs { msgs: VecDeque<Msg>, text: usize, dropped: usize }

impl Outputs {
    fn push(&mut self, msg: Msg) {
        self.text += text_len(&msg);
        if let Some(last) = self.msgs.back_mut() && last.msg_type() == "stream" && msg.msg_type() == "stream" && last.content["name"] == msg.content["name"]
            && let (Some(Value::String(text)), Some(more)) = (last.content.get_mut("text"), msg.content["text"].as_str()) { text.push_str(more); }
        else { self.msgs.push_back(msg); }
        if self.text > TEXT_MAX + TEXT_MAX / 4 { self.trim(TEXT_MAX); }
    }

    /// Remove the oldest text until at most `max` bytes are left. The last output is only cut if it's a stream, since rendering shortens the others.
    fn trim(&mut self, max: usize) {
        while self.text > max && let Some(at) = self.msgs.iter().position(|m| text_len(m) > 0) {
            let (over, len, last) = (self.text - max, text_len(&self.msgs[at]), at + 1 == self.msgs.len());
            let cut = match self.msgs[at].content.get_mut("text") {
                Some(Value::String(s)) if len > over => {
                    let cut = s.ceil_char_boundary(over);
                    s.drain(..cut);
                    cut
                }
                _ if last => return,
                _ => { self.msgs.remove(at); len }
            };
            self.text -= cut;
            self.dropped += cut;
        }
    }

    fn finish(mut self, core: &MuxCore) -> Vec<Msg> {
        if self.dropped > 0 || self.text > TEXT_MAX { self.trim(TEXT_MAX - 64); } // Room for the marker
        if self.dropped > 0 {
            let name = self.msgs.front().and_then(|m| m.content["name"].as_str()).unwrap_or("stdout");
            let marker = json!({"name": name, "text": format!("[{} bytes of output removed]\n", self.dropped)});
            self.msgs.push_front(core.iopub_msg(&Map::new(), "stream", marker));
        }
        self.msgs.into()
    }
}

/// Shared kernel communication mechanics: single `ChannelState` + active-execution watch, bounded client queues, collectors, stdin repair, subshell lane pool, kernel_info metadata, activity timestamp, and pump tasks.
pub struct MuxCore {
    pub kid: String, pub session: Session, state: watch::Sender<CoreState>, clients: Mutex<Clients>,
    collectors: Mutex<HashMap<String, mpsc::UnboundedSender<Result<Msg, ExecError>>>>, info: Mutex<Value>, activity: Mutex<f64>, tasks: Mutex<JoinSet<()>>,
    subshells: Mutex<(usize, Vec<String>)>
}

impl MuxCore {
    pub fn new(username: &str) -> Arc<Self> {
        let (state, _) = watch::channel(CoreState { channel: ChannelState::Initializing(None), active: HashMap::new() });
        Arc::new(Self { kid: uuid::Uuid::new_v4().to_string(), session: Session::new(b"", username), state, clients: Mutex::new(Clients::default()),
            collectors: Mutex::new(HashMap::new()), info: Mutex::new(Value::Null), activity: Mutex::new(now()), tasks: Mutex::new(JoinSet::new()),
            subshells: Mutex::new((0, vec![])) })
    }

    pub fn language(&self) -> String { self.info.lock().unwrap()["language_info"]["name"].as_str().unwrap_or("unknown").to_lowercase() }
    pub fn language_version(&self) -> String { self.info.lock().unwrap()["language_info"]["version"].as_str().unwrap_or_default().into() }
    pub fn supports(&self, feature: &str) -> bool { self.info.lock().unwrap()["supported_features"].as_array().is_some_and(|f| f.iter().any(|f| f == feature)) }

    pub fn touch(&self) { *self.activity.lock().unwrap() = now() }
    pub fn last_activity(&self) -> f64 { *self.activity.lock().unwrap() }

    fn mark_queued(&self, msg_id: String) { self.state.send_if_modified(|st| { st.active.entry(msg_id).or_insert(ExecStatus::Queued); false }); }
    pub fn mark_busy(&self, msg_id: String) { self.state.send_if_modified(|st| { st.active.insert(msg_id, ExecStatus::Running); false }); }
    fn mark_idle(&self, msg_id: &str) { self.state.send_if_modified(|st| { st.active.remove(msg_id); !st.is_running() }); }
    pub fn active_snapshot(&self) -> HashMap<String, ExecStatus> { self.state.borrow().active.clone() }
    pub fn is_active_running(&self, msg_id: &str) -> bool { self.state.borrow().active.get(msg_id) == Some(&ExecStatus::Running) }
    pub fn is_running(&self) -> bool { self.state.borrow().is_running() }
    pub fn busy(&self) -> bool { !self.state.borrow().active.is_empty() }

    /// Wait until no execution is currently running, failing fast if admission is lost.
    pub async fn wait_idle(&self) -> Result<(), ExecError> {
        let mut rx = self.state.subscribe();
        let st = rx.wait_for(|st| st.channel.ready().is_err() || !st.is_running()).await.expect("self holds sender");
        st.channel.ready().map(|_| ())
    }

    /// Single transition point for channel and admission state. Clears active executions, fails in-flight collectors, and closes displaced channels when they become unavailable.
    ///
    /// Returns `false` if:
    /// - `ChannelLost` is ignored because the kernel is not currently `Ready` or `Initializing(Some)`, or
    /// - `Ready(ch)` does not match the current `Initializing(Some(cur))` channel set (preventing startup from erasing an early `ChannelLost` or `Dead` transition).
    pub fn transition(&self, next: ChannelState) -> bool {
        let (mut changed, mut fail_err, mut close_ch) = (false, None, None);
        self.state.send_if_modified(|st| {
            let prev_ch = st.channel.live();
            let (err, close) = match &next {
                ChannelState::ChannelLost { reason } => { if prev_ch.is_none() { return false; } (Some(ExecError::ChannelLost(reason.clone())), prev_ch) }
                ChannelState::Initializing(None) => (Some(ExecError::Restarting), prev_ch),
                ChannelState::Dead => (Some(ExecError::Dead), prev_ch),
                ChannelState::Ready(ch) => {
                    if !matches!(&st.channel, ChannelState::Initializing(Some(cur)) if Arc::ptr_eq(cur, ch)) { return false; }
                    (None, None)
                }
                ChannelState::Initializing(Some(ch)) => (None, prev_ch.filter(|cur| !Arc::ptr_eq(cur, ch))),
            };
            st.channel = next;
            if err.is_some() { st.active.clear(); }
            (changed, fail_err, close_ch) = (true, err, close);
            true
        });
        if let Some(ch) = close_ch { ch.close(); }
        if let Some(err) = fail_err { self.fail_collectors(&err); }
        changed
    }

    /// Live channels for internal or ready use (`Initializing(Some)` or `Ready`).
    pub fn channels(&self) -> Option<Arc<KernelChannels>> { self.state.borrow().channel.live() }

    /// Live channels for user-admitted executions (`Ready` only), or the typed rejection reason.
    pub fn ready_channels(&self) -> Result<Arc<KernelChannels>, ExecError> { self.state.borrow().channel.ready() }

    pub fn check_admission(&self) -> Result<(), ExecError> { self.ready_channels().map(|_| ()) }
    pub fn is_channel_lost(&self) -> bool { matches!(self.state.borrow().channel, ChannelState::ChannelLost { .. }) }

    pub fn spawn_task(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        while tasks.try_join_next().is_some() {}
        tasks.spawn(task);
    }

    /// Transition channel state, abort and await all channel-scoped tasks, and clear pending stdin and idle subshells.
    pub async fn stop_channels(&self, next: ChannelState) {
        self.transition(next);
        let mut tasks = mem::take(&mut *self.tasks.lock().unwrap());
        tasks.shutdown().await;
        self.clients.lock().unwrap().pending_stdin.clear();
        self.subshells.lock().unwrap().1.clear();
    }

    /// Attach connected channels: enter `Initializing(Some)`, record `kernel_info_reply`, and spawn pump tasks routing IOPub to `on_iopub` and replies (`shell`/`control`/`stdin`) to `on_reply`.
    pub fn attach(self: &Arc<Self>, conn: Connected, on_iopub: impl Fn(Msg) + Send + Sync + 'static, on_reply: impl Fn(Msg) + Send + Sync + 'static) {
        self.transition(ChannelState::Initializing(Some(conn.channels)));
        *self.info.lock().unwrap() = conn.info;
        let (on_iopub, on_reply) = (Arc::new(on_iopub), Arc::new(on_reply));
        for rx in conn.readers {
            let (core, is_iopub, io, rep) = (self.clone(), rx.channel == Channel::IoPub, on_iopub.clone(), on_reply.clone());
            self.spawn_task(async move { core.pump(rx, |m| if is_iopub { io(m) } else { rep(m) }).await });
        }
    }

    /// Drive one kernel channel until it closes. A lost shell or IOPub channel requires a restart.
    pub async fn pump(&self, mut rx: ChannelRx, mut receive: impl FnMut(Msg)) {
        let error = loop { match rx.recv().await { Ok(msg) => receive(msg), Err(error) => break error } };
        let reason = match rx.channel {
            Channel::Shell => "The kernel's execution channel failed. Restart the kernel to resume.",
            Channel::IoPub => "The kernel's output channel failed and this execution's output was lost. Restart the kernel to resume.",
            Channel::Control | Channel::Stdin => return,
        };
        if self.transition(ChannelState::ChannelLost { reason: reason.into() }) {
            eprintln!("kernel {} {} failed: {error}", self.kid, rx.channel.as_str());
            self.publish(&Map::new(), "execution_lost", json!({"error": reason}));
        }
    }

    /// Deliver an accepted IOPub message. A notebook host calls this under its own lock after applying the output.
    pub fn deliver_iopub(&self, msg: Msg) {
        self.touch();
        if msg.msg_type() == "status" {
            match (msg.content["execution_state"].as_str(), msg.parent_id()) {
                (Some("busy"), Some(pid)) => self.mark_busy(pid.into()), (Some("idle"), Some(pid)) => self.mark_idle(pid),
                (Some("dead"), _) => { self.transition(ChannelState::Dead); } _ => {}
            }
        }
        self.relay_iopub(&msg);
    }

    /// Deliver a reply message (`shell`, `control`, or `stdin`) to its originating session or collector.
    pub fn deliver_reply(&self, msg: Msg) {
        if let Some(sid) = msg.parent_session().map(String::from) {
            if msg.channel == "stdin" && msg.msg_type() == "input_request" { self.record_stdin(&sid, msg.header.clone()); }
            self.relay_reply(&sid, msg);
        }
    }

    pub fn n_attached(&self) -> usize { self.clients.lock().unwrap().sockets.len() }

    /// Register one physical WebSocket connection. When `query_sid` is present, it binds the connection's session immediately (displacing any prior socket using that same session id).
    fn add_client(&self, query_sid: Option<&str>) -> (u64, Arc<ClientQueue>, mpsc::Receiver<Message>) {
        let (tx, rx) = mpsc::channel(QUEUE_MAX);
        let cq = Arc::new(ClientQueue { tx, closed: Notify::new() });
        let mut c = self.clients.lock().unwrap();
        c.next_id += 1;
        let conn_id = c.next_id;
        if let Some(sid) = query_sid.filter(|s| !s.is_empty()) {
            if let Some(old_id) = c.by_session.get(sid).copied() { c.displace(old_id); }
            c.by_session.insert(sid.to_string(), conn_id);
            c.session_of.insert(conn_id, sid.to_string());
        }
        c.sockets.insert(conn_id, cq.clone());
        (conn_id, cq, rx)
    }

    /// Verify `conn_id` is still live and resolve its session routing key. Rejects any `wire_sid` conflicting with an already-bound session (whether from `?session_id=` or an earlier frame), and rejects frames with neither query nor header session.
    fn resolve_client_session(&self, conn_id: u64, wire_sid: Option<&str>) -> Result<String, SessionError> {
        let mut c = self.clients.lock().unwrap();
        if !c.sockets.contains_key(&conn_id) { return Err(SessionError::Disconnected); }
        if let Some(existing) = c.session_of.get(&conn_id) {
            if let Some(wsid) = wire_sid && wsid != existing { return Err(SessionError::ConflictingSession); }
            return Ok(existing.clone());
        }
        let Some(wsid) = wire_sid else { return Err(SessionError::MissingSession); };
        if let Some(old_id) = c.by_session.get(wsid).copied() && old_id != conn_id { c.displace(old_id); }
        c.by_session.insert(wsid.to_string(), conn_id);
        c.session_of.insert(conn_id, wsid.to_string());
        Ok(wsid.to_string())
    }

    fn drop_client(&self, conn_id: u64) { self.clients.lock().unwrap().displace(conn_id); }

    /// Build a shell `execute_request` from `req`, optionally targeting a subshell lane.
    pub fn request_msg(&self, req: KernelRequest, subshell: Option<&str>) -> Msg {
        let mut msg = Msg::new(&self.session, "shell", "execute_request", json!({
            "code": req.code, "silent": false, "store_history": req.store_history, "user_expressions": {}, "allow_stdin": req.allow_stdin,
            "stop_on_error": false,
        }));
        msg.metadata = req.metadata;
        if let Some(id) = req.msg_id { msg.header.insert("msg_id".into(), id.into()); }
        if let Some(id) = subshell { msg.header.insert("subshell_id".into(), id.into()); }
        msg
    }

    /// Borrow an idle subshell lane when `req.subshell` is set and the kernel supports `"kernel subshells"`; otherwise mark `metadata.priority = 1` on `req` and return an empty lane.
    pub fn borrow_subshell<'a>(&'a self, ch: &'a Arc<KernelChannels>, req: &mut KernelRequest) -> SubshellLane<'a> {
        let id = if req.subshell {
            if self.supports("kernel subshells") {
                let mut pool = self.subshells.lock().unwrap();
                Some(pool.1.pop().unwrap_or_else(|| { pool.0 += 1; format!("sub-{}", pool.0) }))
            } else { req.metadata.insert("priority".into(), 1.into()); None }
        } else { None };
        SubshellLane { core: self, ch, id }
    }

    /// Register an in-process collector before sending a request; dropping `Running` removes it.
    pub fn begin_collector(self: &Arc<Self>, msg: &mut Msg) -> Running {
        let sid = format!("internal-{}", uuid::Uuid::new_v4().simple());
        let (tx, rx) = mpsc::unbounded_channel();
        self.collectors.lock().unwrap().insert(sid.clone(), tx);
        msg.header.insert("session".into(), sid.clone().into());
        Running { msg_id: msg.msg_id().into(), rx, core: self.clone(), session_id: sid }
    }

    fn fail_collectors(&self, error: &ExecError) { for (_, tx) in self.collectors.lock().unwrap().drain() { let _ = tx.send(Err(error.clone())); } }

    pub fn broadcast(&self, msg: &Msg) { let frame = to_frame(msg); for cq in self.clients.lock().unwrap().sockets.values() { cq.put_frame(frame.clone()); } }

    /// Route parented iopub to its owning collector and broadcast to attached WebSocket frontends.
    pub fn relay_iopub(&self, msg: &Msg) {
        if let Some(sid) = msg.parent_session() {
            let mut cols = self.collectors.lock().unwrap();
            if let Some(tx) = cols.get(sid) && tx.send(Ok(msg.clone())).is_err() { cols.remove(sid); }
        } else { self.collectors.lock().unwrap().retain(|_, tx| tx.send(Ok(msg.clone())).is_ok()); }
        self.broadcast(msg);
    }

    pub fn iopub_msg(&self, parent: &Map<String, Value>, kind: &str, content: Value) -> Msg {
        Msg { message: kernmini::Message { parent_header: parent.clone(), ..self.session.message(kind, content, None) }, channel: "iopub".into() }
    }

    pub fn publish(&self, parent: &Map<String, Value>, kind: &str, content: Value) { self.relay_iopub(&self.iopub_msg(parent, kind, content)); }

    pub fn synthesize_status(&self, state: &str) {
        if state == "dead" { self.transition(ChannelState::Dead); }
        self.publish(&Map::new(), "status", json!({"execution_state": state}));
    }

    pub fn send_client(&self, session_id: &str, msg: &Msg) {
        let c = self.clients.lock().unwrap();
        if let Some(cq) = c.by_session.get(session_id).and_then(|id| c.sockets.get(id)) { cq.put_frame(to_frame(msg)); }
    }

    pub fn relay_reply(&self, session_id: &str, msg: Msg) {
        if let Some(tx) = self.collectors.lock().unwrap().get(session_id) { let _ = tx.send(Ok(msg)); return; }
        self.send_client(session_id, &msg);
    }

    /// Reject an `execute_request` with an `execute_reply` error, optional IOPub `error`, and parented `idle`.
    pub fn reject_execute_with(&self, request: &Msg, ename: &str, error: &str, iopub_error: bool, annotate: impl Fn(&mut Msg)) {
        self.error_reply(request, ename, error);
        if iopub_error {
            let mut msg = self.iopub_msg(&request.header, "error", json!({"ename": ename, "evalue": error, "traceback": []}));
            annotate(&mut msg);
            self.relay_iopub(&msg);
        }
        let mut idle = self.iopub_msg(&request.header, "status", json!({"execution_state": "idle"}));
        annotate(&mut idle);
        self.relay_iopub(&idle);
    }

    /// Reject an `execute_request` during restart or unavailability with a standard Jupyter `execute_reply` error and parented `idle` completion status.
    pub fn reject_execute(&self, request: &Msg, err: &ExecError) { self.reject_execute_with(request, err.ename(), &err.to_string(), false, |_| {}); }

    pub fn error_reply(&self, request: &Msg, ename: &str, error: &str) {
        let Some(sid) = request.session() else { return; };
        let reply = Msg { message: self.session.reply(request, "execute_reply", json!({"status": "error", "ename": ename, "evalue": error, "traceback": []})),
            channel: "shell".into() };
        self.relay_reply(sid, reply);
    }

    /// Record a pending `input_request` header for `session_id` (FIFO queue supports concurrent subshells).
    pub fn record_stdin(&self, session_id: &str, header: Map<String, Value>) {
        self.clients.lock().unwrap().pending_stdin.entry(session_id.to_string()).or_default().push_back(header);
    }

    /// Forward a standard Jupyter client message, rejecting executes cleanly when channels are not ready.
    pub async fn handle_message(&self, mut msg: Msg) -> Result<(), String> {
        let ch = self.ready_channels().map_err(|err| {
            if msg.is_execute() { self.reject_execute(&msg, &err); }
            err.to_string()
        })?;
        self.send_reserved(ch.sender(&msg.channel).await?, &mut msg, |_| {}).await
    }

    /// Once the writer is reserved, publish queued and stage the request without a cancellable wait between them.
    pub async fn send_reserved(&self, tx: ChannelTx<'_>, msg: &mut Msg, annotate_queued: impl FnOnce(&mut Msg)) -> Result<(), String> {
        let execute = msg.is_execute();
        if execute {
            self.mark_queued(msg.msg_id().into());
            let mut queued = self.iopub_msg(&msg.header, "execute_queued", json!({}));
            annotate_queued(&mut queued);
            self.relay_iopub(&queued);
        }
        self.repair_stdin(msg);
        let result = tx.send(msg).await;
        if execute && result.is_err() { self.mark_idle(msg.msg_id()); }
        result
    }

    /// Repair a parentless `input_reply` from `pending_stdin`, or consume a matching pending entry when the client already supplied `parent_header.msg_id`.
    fn repair_stdin(&self, msg: &mut Msg) {
        if msg.channel != "stdin" { return; }
        let Some(sid) = msg.session().map(str::to_owned) else { return; };
        let mut clients = self.clients.lock().unwrap();
        let Some(q) = clients.pending_stdin.get_mut(&sid) else { return; };
        if msg.parent_header.is_empty() {
            if let Some(hdr) = q.pop_front() { msg.parent_header = hdr; }
        } else if let Some(pid) = msg.parent_id() && let Some(pos) = q.iter().position(|h| h.get("msg_id").and_then(Value::as_str) == Some(pid)) {
            q.remove(pos);
        }
        if q.is_empty() { clients.pending_stdin.remove(&sid); }
    }

    pub async fn control(&self, msg_type: &str, content: Value) -> Result<(), String> {
        let ch = self.channels().ok_or("kernel has no live channels")?;
        ch.send(&Msg::new(&self.session, "control", msg_type, content)).await
    }

    pub async fn control_request(self: &Arc<Self>, msg_type: &str, content: Value, timeout: Duration) -> Result<Msg, String> {
        let ch = self.channels().ok_or("kernel has no live channels")?;
        let mut msg = Msg::new(&self.session, "control", msg_type, content);
        let mut running = self.begin_collector(&mut msg);
        ch.send(&msg).await?;
        tokio::time::timeout(timeout, async {
            while let Some(ev) = running.rx.recv().await {
                let m = ev.map_err(|e| e.to_string())?;
                if m.channel == "control" && m.parent_id() == Some(&running.msg_id) { return Ok(m); }
            }
            Err("kernel channels closed".into())
        }).await.map_err(|_| format!("{msg_type} timed out"))?
    }

    /// End the hold of execute `msg_id` with `status` (`ok`, `error`, or `interrupt`) and optional reply `metadata`.
    pub async fn release(&self, msg_id: &str, status: &str, metadata: Map<String, Value>) -> Result<(), String> {
        let mut body = json!({"msg_id": msg_id, "status": status});
        if !metadata.is_empty() { body["metadata"] = metadata.into(); }
        self.control("release_request", body).await
    }

    /// Update environment variables in the running kernel via the extended `set_env_request` control message.
    pub async fn set_env(self: &Arc<Self>, env: Value) -> Result<(), String> {
        let reply = self.control_request("set_env_request", json!({"env": env}), Duration::from_secs(2)).await?;
        if reply.content["status"].as_str() == Some("error") { return Err(reply.content["evalue"].as_str().unwrap_or("set_env_request failed").into()); }
        Ok(())
    }

    pub async fn interrupt(&self) -> Result<(), String> { self.control("interrupt_request", json!({})).await }

    pub async fn close(&self) {
        self.stop_channels(ChannelState::Dead).await;
        let mut c = self.clients.lock().unwrap();
        for cq in c.sockets.values() { cq.close(); }
        *c = Clients::default();
    }
}

/// Run a WebSocket connection against `core`, registering its outgoing queue before invoking `on_connected`, decoding legacy frames, enforcing session binding, and invoking `on_msg`.
pub async fn serve_ws<F, Fut>(socket: WebSocket, core: Arc<MuxCore>, query_sid: Option<String>, on_connected: impl FnOnce(), mut on_msg: F) where
    F: FnMut(Msg) -> Fut, Fut: Future<Output = Result<(), String>> {
    let (mut sink, mut stream) = socket.split();
    let (conn_id, cq, mut rx) = core.add_client(query_sid.as_deref());
    on_connected();
    let writer = async { while let Some(frame) = rx.recv().await { if sink.send(frame).await.is_err() { break; } } };
    let reader = async {
        while let Some(Ok(m)) = stream.next().await {
            match m {
                Message::Text(_) | Message::Binary(_) => {
                    let mut msg = match from_frame(&m) { Ok(msg) => msg, Err(e) => { eprintln!("dropped malformed frame: {e}"); continue; } };
                    let sid = match core.resolve_client_session(conn_id, msg.session()) {
                        Ok(sid) => sid, Err(SessionError::Disconnected) => break,
                        Err(SessionError::ConflictingSession) => { eprintln!("dropped frame with conflicting session on conn {conn_id}"); continue; }
                        Err(SessionError::MissingSession) => { eprintln!("dropped frame without session id on conn {conn_id}"); continue; }
                    };
                    if msg.session().is_none() { msg.header.insert("session".into(), sid.clone().into()); }
                    if let Err(e) = on_msg(msg).await { eprintln!("dropped frame from {sid}: {e}"); }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    };
    tokio::select! { _ = writer => {}, _ = reader => {}, _ = cq.closed.notified() => {} }
    core.drop_client(conn_id);
}
