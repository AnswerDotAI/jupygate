//! Gateway channel envelope and websocket framing. Jupyter wire encoding is kernmini's.

use bytes::Bytes;
pub use kernmini::Session;
use serde_json::{Map, Value};

/// The shared Jupyter message plus its gateway channel tag.
#[derive(Clone, Debug)]
pub struct Msg { pub message: kernmini::Message, pub channel: String }

impl Msg {
    pub fn new(session: &Session, channel: &str, msg_type: &str, content: Value) -> Self {
        Self { message: session.message(msg_type, content, None), channel: channel.into() }
    }
    pub fn parent(mut self, header: &Map<String, Value>) -> Self { self.parent_header = header.clone(); self }
    pub fn meta(mut self, key: &str, value: impl Into<Value>) -> Self { self.metadata.insert(key.into(), value.into()); self }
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

#[derive(serde::Serialize)]
struct OutFrame<'a> {
    header: &'a Map<String, Value>, parent_header: &'a Map<String, Value>, metadata: &'a Map<String, Value>, content: &'a Value, channel: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")] buffers: Option<&'static [()]>
}

/// Encode for the websocket: JSON text frame, or the legacy binary frame if buffers are present.
pub(crate) fn to_frame(msg: &Msg) -> axum::extract::ws::Message {
    use axum::extract::ws::Message;
    let binary = !msg.buffers.is_empty();
    let frame = OutFrame { header: &msg.header, parent_header: &msg.parent_header, metadata: &msg.metadata, content: &msg.content, channel: &msg.channel,
        buffers: binary.then_some(&[]) };
    let body = serde_json::to_string(&frame).expect("wire frame serializes");
    if !binary { return Message::Text(body.into()); }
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

fn empty_obj() -> Value { Value::Object(Map::new()) }

#[derive(serde::Deserialize)]
struct InFrame {
    #[serde(default)] channel: Option<String>, #[serde(default)] header: Map<String, Value>, #[serde(default)] parent_header: Map<String, Value>,
    #[serde(default)] metadata: Map<String, Value>, #[serde(default = "empty_obj")] content: Value
}

fn from_parts(body: &[u8], buffers: Vec<Bytes>) -> Result<Msg, String> {
    let w: InFrame = serde_json::from_slice(body).map_err(|e| e.to_string())?;
    if w.header.get("msg_type").and_then(Value::as_str).is_none_or(str::is_empty) { return Err("missing header.msg_type".into()); }
    let channel = w.channel.unwrap_or_else(|| "shell".into());
    Ok(Msg {
        message: kernmini::Message { identities: vec![], header: w.header, parent_header: w.parent_header, metadata: w.metadata, content: w.content, buffers },
        channel })
}
