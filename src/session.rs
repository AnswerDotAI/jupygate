//! Gateway channel envelope and websocket framing. Jupyter wire encoding is kernmini's.

use bytes::Bytes;
pub use kernmini::Session;
use serde_json::{Value, json};

/// The shared Jupyter message plus its gateway channel tag.
#[derive(Clone, Debug)]
pub struct Msg { pub message: kernmini::Message, pub channel: String }

impl Msg {
    pub fn new(session: &Session, channel: &str, msg_type: &str, content: Value) -> Self {
        Self { message: session.message(msg_type, content, None), channel: channel.into() }
    }
    pub fn is_execute(&self) -> bool { self.channel == "shell" && self.msg_type() == "execute_request" }
    pub fn is_output(&self) -> bool { matches!(self.msg_type(), "stream" | "display_data" | "execute_result" | "error") }
}

impl std::ops::Deref for Msg {
    type Target = kernmini::Message;
    fn deref(&self) -> &Self::Target { &self.message }
}
impl std::ops::DerefMut for Msg { fn deref_mut(&mut self) -> &mut Self::Target { &mut self.message } }

/// An execution's iopub messages as outputs for `nbmini::output::render`: each message's type and content
pub fn iopub(msgs: &[Msg]) -> impl Iterator<Item = (&str, &Value)> { msgs.iter().map(|m| (m.msg_type(), &m.content)) }

/// Encode for the websocket: JSON text frame, or the legacy binary frame if buffers are present.
pub(crate) fn to_frame(msg: &Msg) -> axum::extract::ws::Message {
    use axum::extract::ws::Message;
    let mut v = json!({
        "header": msg.header, "parent_header": msg.parent_header, "metadata": msg.metadata,
        "content": msg.content, "channel": msg.channel,
    });
    if msg.buffers.is_empty() { return Message::Text(v.to_string().into()); }
    v["buffers"] = json!([]);
    let body = v.to_string();
    let bufs: Vec<&[u8]> = msg.buffers.iter().map(Bytes::as_ref).collect();
    Message::Binary(nbmini::encode_ws_frame(body.as_bytes(), &bufs).into())
}

/// Decode a websocket frame (text or binary) into a `Msg`.
pub(crate) fn from_frame(m: &axum::extract::ws::Message) -> Result<Msg, String> {
    use axum::extract::ws::Message;
    match m {
        Message::Text(t) => from_parts(t.as_bytes(), vec![]),
        Message::Binary(b) => { let (body, bufs) = nbmini::decode_ws_frame(b)?; from_parts(&b[body], bufs.into_iter().map(|r| b.slice(r)).collect()) }
        _ => Err("unexpected frame type".into()),
    }
}

fn from_parts(body: &[u8], buffers: Vec<Bytes>) -> Result<Msg, String> {
    let mut v: Value = serde_json::from_slice(body).map_err(|e| e.to_string())?;
    let channel = v["channel"].as_str().unwrap_or("shell").to_string();
    let take = |v: &mut Value, k: &str| v.get_mut(k).map(Value::take).unwrap_or(json!({}));
    let header: serde_json::Map<String, Value> = serde_json::from_value(take(&mut v, "header")).map_err(|e| e.to_string())?;
    if header.get("msg_type").and_then(Value::as_str).is_none_or(str::is_empty) { return Err("missing header.msg_type".into()); }
    Ok(Msg { message: kernmini::Message { identities: vec![], header,
            parent_header: serde_json::from_value(take(&mut v, "parent_header")).map_err(|e| e.to_string())?,
            metadata: serde_json::from_value(take(&mut v, "metadata")).map_err(|e| e.to_string())?, content: take(&mut v, "content"), buffers }, channel })
}
