//! Stock Jupyter `/api/sessions` registry: maps notebook/file paths to kernels.

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Json};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::ready;
use std::sync::{Arc, Mutex, MutexGuard};
use uuid::Uuid;

use crate::AppState;
use crate::api::{Body, Fail, Reply, bad_request, fail};
use crate::gateway::{GatewayKernel, KernelBackend, KernelModel, LaunchInput, no_kernel};
use crate::server::{StartOutcome, StartTable};

#[derive(Clone, Serialize, JsonSchema)]
pub struct SessionModel { pub id: String, pub path: String, pub name: String, #[serde(rename = "type")] pub type_: String, pub kernel: KernelModel }

struct SessionRecord { id: String, path: String, name: String, type_: String, kernel: Arc<GatewayKernel> }

impl SessionRecord {
    fn model(&self, app: &AppState) -> SessionModel {
        SessionModel { id: self.id.clone(), path: self.path.clone(), name: self.name.clone(), type_: self.type_.clone(), kernel: app.model_of(&self.kernel) }
    }
}

fn no_session() -> Fail { fail(StatusCode::NOT_FOUND, "no such session") }

fn check_conflict(sessions: &HashMap<String, SessionRecord>, sid: &str, path: Option<&str>) -> Reply<()> {
    if let Some(p) = path && sessions.values().any(|r| r.id != sid && r.path == p) {
        Err(fail(StatusCode::CONFLICT, format!("session already exists for {p:?}")))
    } else { Ok(()) }
}

#[derive(Default)]
pub struct Sessions { by_id: Mutex<HashMap<String, SessionRecord>>, starting: StartTable<Reply<SessionModel>> }

impl Sessions {
    pub fn new() -> Self { Self::default() }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, SessionRecord>> {
        let mut sessions = self.by_id.lock().unwrap();
        sessions.retain(|_, r| !r.kernel.lifecycle.is_deleted());
        sessions
    }

    pub fn remove_by_kernel(&self, kid: &str) { self.by_id.lock().unwrap().retain(|_, r| r.kernel.kid() != kid); }

    fn apply_patch(
        &self, app: &AppState, sid: &str, path: Option<String>, name: Option<String>, type_: Option<String>, kernel: Option<Arc<GatewayKernel>>
    ) -> Reply<(SessionModel, Option<String>)> {
        let mut sessions = self.lock();
        if !sessions.contains_key(sid) { return Err(no_session()); }
        if let Some(gk) = &kernel && gk.lifecycle.is_deleted() { return Err(bad_request(format!("No such kernel: {}", gk.kid()))); }
        check_conflict(&sessions, sid, path.as_deref())?;
        let changed = path.is_some() || kernel.is_some();
        let rec = sessions.get_mut(sid).unwrap();
        if let Some(p) = path { rec.path = p; }
        if let Some(name) = name { rec.name = name; }
        if let Some(type_) = type_ { rec.type_ = type_; }
        let old_kid = kernel.map(|gk| std::mem::replace(&mut rec.kernel, gk).kid().to_string());
        let refs = |kid: &str| sessions.values().filter(|r| r.kernel.kid() == kid).count();
        let orphan = old_kid.filter(|old| refs(old) == 0);
        let rec = &sessions[sid];
        if changed && refs(rec.kernel.kid()) == 1 { rec.kernel.entry.set_path(Some(rec.path.clone())); }
        Ok((rec.model(app), orphan))
    }
}

#[derive(Deserialize, JsonSchema, Default)]
struct KernelSpecRef { id: Option<String>, name: Option<String> }

/// The body of a create or an update
#[derive(Deserialize, JsonSchema)]
struct SessionBody { path: Option<String>, name: Option<String>, #[serde(rename = "type")] type_: Option<String>, kernel: Option<KernelSpecRef> }

async fn start_kernel_for(app: &AppState, name: Option<String>, path: &str) -> Reply<Arc<GatewayKernel>> {
    app.kernels.launch(LaunchInput { name, path: Some(path.into()), ..Default::default() }, None).await
}

async fn list_sessions(State(app): State<AppState>) -> Json<Vec<SessionModel>> { Json(app.sessions.lock().values().map(|r| r.model(&app)).collect()) }

fn check_path(app: &AppState, path: &str) -> Reply<String> {
    let path = path.trim_matches('/');
    crate::paths::resolve(&app.root, path).map_err(bad_request)?;
    Ok(path.into())
}

async fn create_session(State(app): State<AppState>, Body(b): Body<SessionBody>) -> Reply {
    let path = check_path(&app, &b.path.ok_or_else(|| bad_request("Missing field in JSON data: path"))?)?;
    let type_ = b.type_.unwrap_or_else(|| "notebook".into());
    let name = b.name.unwrap_or_else(|| std::path::Path::new(&path).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default());
    let k = b.kernel.unwrap_or_default();
    let (given_id, given_name) = (k.id.filter(|s| !s.is_empty()), k.name.filter(|s| !s.is_empty()));

    let outcome = app.sessions.starting.get_or_start(&path, || ready(app.sessions.lock().values().find(|r| r.path == path).map(|r| r.model(&app))), || async {
        let given = match given_id { Some(kid) => app.kernels.get(&kid).await, None => None };
        let spawned = given.is_none();
        let kernel = match given { Some(gk) => gk, None => start_kernel_for(&app, given_name, &path).await? };
        let (model, orphan) = {
            let mut sessions = app.sessions.lock();
            if let Some(existing) = sessions.values().find(|r| r.path == path) {
                (existing.model(&app), spawned.then(|| kernel.kid().to_string()))
            } else if kernel.lifecycle.is_deleted() { return Err(no_kernel()); } else {
                let rec = SessionRecord { id: Uuid::new_v4().to_string(), path: path.clone(), name, type_, kernel };
                let model = rec.model(&app);
                sessions.insert(rec.id.clone(), rec);
                (model, None)
            }
        };
        if let Some(kid) = orphan { app.delete_kernel(&kid).await; }
        Ok(model)
    }).await?;

    let (StartOutcome::Created(model) | StartOutcome::Reused(model)) = outcome;
    Ok((StatusCode::CREATED, [(header::LOCATION, format!("/api/sessions/{}", model.id))], Json(model)).into_response())
}

async fn get_session(State(app): State<AppState>, Path(sid): Path<String>) -> Reply<Json<SessionModel>> {
    app.sessions.lock().get(&sid).map(|r| Json(r.model(&app))).ok_or_else(no_session)
}

async fn patch_session(State(app): State<AppState>, Path(sid): Path<String>, Body(b): Body<SessionBody>) -> Reply<Json<SessionModel>> {
    let path = b.path.map(|p| check_path(&app, &p)).transpose()?;
    let current_path = {
        let s = app.sessions.lock();
        let cur = s.get(&sid).ok_or_else(no_session)?;
        check_conflict(&s, &sid, path.as_deref())?;
        cur.path.clone()
    };
    let k = b.kernel.unwrap_or_default();
    let (kernel, spawned_kid) = match (k.id.filter(|s| !s.is_empty()), k.name.filter(|s| !s.is_empty())) {
        (Some(id), _) => (Some(app.kernels.get(&id).await.ok_or_else(|| bad_request(format!("No such kernel: {id}")))?), None),
        (None, Some(name)) => {
            let gk = start_kernel_for(&app, Some(name), path.as_deref().unwrap_or(&current_path)).await?;
            let kid = gk.kid().to_string();
            (Some(gk), Some(kid))
        }
        (None, None) => (None, None),
    };
    let (model, orphan) = match app.sessions.apply_patch(&app, &sid, path, b.name, b.type_, kernel) {
        Ok(v) => v, Err(e) => { if let Some(kid) = spawned_kid { app.delete_kernel(&kid).await; } return Err(e); }
    };
    if let Some(kid) = orphan { app.delete_kernel(&kid).await; }
    Ok(Json(model))
}

async fn delete_session(State(app): State<AppState>, Path(sid): Path<String>) -> Reply<StatusCode> {
    let kid = app.sessions.lock().remove(&sid).ok_or_else(no_session)?.kernel.kid().to_string();
    app.delete_kernel(&kid).await;
    Ok(StatusCode::NO_CONTENT)
}

crate::routes! {
    pub get "/api/sessions" => list_sessions ret(Vec<SessionModel>),
    pub post "/api/sessions" => create_session body(SessionBody) ret(SessionModel),
    pub get "/api/sessions/{sid}" => get_session ret(SessionModel),
    pub patch "/api/sessions/{sid}" => patch_session body(SessionBody) ret(SessionModel),
    pub delete "/api/sessions/{sid}" => delete_session,
}
