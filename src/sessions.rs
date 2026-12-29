//! Stock Jupyter `/api/sessions` registry: maps notebook/file paths to kernels.

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Json};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::AppState;
use crate::api::{Body, Fail, Reply, bad_request, fail};
use crate::gateway::{KernelBackend, KernelModel, LaunchInput};
use crate::server::{StartOutcome, StartTable};

#[derive(Clone, Serialize, JsonSchema)]
pub struct SessionModel { pub id: String, pub path: String, pub name: String, #[serde(rename = "type")] pub type_: String, pub kernel: KernelModel }

#[derive(Clone)]
struct SessionRecord { id: String, path: String, name: String, type_: String, kernel_id: String }

#[derive(Default)]
pub struct Sessions { by_id: RwLock<HashMap<String, SessionRecord>>, starting: StartTable<Reply<SessionModel>> }

impl Sessions {
    pub fn new() -> Self { Self::default() }

    async fn resolve(&self, app: &AppState, rec: SessionRecord) -> Option<SessionModel> {
        let Some(kernel) = app.kernel_model(&rec.kernel_id).await else { self.remove_by_kernel(&rec.kernel_id).await; return None; };
        Some(SessionModel { id: rec.id, path: rec.path, name: rec.name, type_: rec.type_, kernel })
    }

    pub async fn list(&self, app: &AppState) -> Vec<SessionModel> {
        let recs: Vec<_> = self.by_id.read().await.values().cloned().collect();
        let mut out = Vec::with_capacity(recs.len());
        for rec in recs { if let Some(m) = self.resolve(app, rec).await { out.push(m); } }
        out
    }

    pub async fn get(&self, app: &AppState, sid: &str) -> Option<SessionModel> {
        let rec = self.by_id.read().await.get(sid).cloned()?;
        self.resolve(app, rec).await
    }

    pub async fn by_path(&self, app: &AppState, path: &str) -> Option<SessionModel> {
        let rec = self.by_id.read().await.values().find(|r| r.path == path).cloned()?;
        self.resolve(app, rec).await
    }

    pub async fn remove_by_kernel(&self, kid: &str) { self.by_id.write().await.retain(|_, r| r.kernel_id != kid); }
}

#[derive(Deserialize, JsonSchema, Default)]
struct KernelSpecRef { id: Option<String>, name: Option<String> }

/// The body of a create or an update
#[derive(Deserialize, JsonSchema)]
struct SessionBody { path: Option<String>, name: Option<String>, #[serde(rename = "type")] type_: Option<String>, kernel: Option<KernelSpecRef> }

async fn start_kernel_for(app: &AppState, name: Option<String>, path: &str) -> Reply<KernelModel> {
    app.kernels.launch(LaunchInput { name, path: Some(path.into()), ..Default::default() }, None).await
}

fn no_session() -> Fail { fail(StatusCode::NOT_FOUND, "no such session") }

async fn list_sessions(State(app): State<AppState>) -> Json<Vec<SessionModel>> { Json(app.sessions.list(&app).await) }

fn check_path(app: &AppState, path: &str) -> Reply<String> {
    let path = path.trim_matches('/');
    crate::paths::resolve(&app.root, path).map_err(bad_request)?;
    Ok(path.into())
}

async fn create_session(State(app): State<AppState>, Body(b): Body<SessionBody>) -> Reply {
    let path = check_path(&app, &b.path.ok_or_else(|| bad_request("Missing field in JSON data: path"))?)?;
    let type_ = b.type_.unwrap_or_else(|| "notebook".into());
    let name = b.name.unwrap_or_else(|| std::path::Path::new(&path).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default());
    let kref = b.kernel.unwrap_or_default();

    let outcome = app.sessions.starting.get_or_start(&path, || app.sessions.by_path(&app, &path), || async {
        let given = match kref.id.as_deref().filter(|s| !s.is_empty()) { Some(kid) => app.kernel_model(kid).await, None => None };
        let kernel = match given { Some(m) => m, None => start_kernel_for(&app, kref.name.clone(), &path).await? };
        let id = Uuid::new_v4().to_string();
        let rec = SessionRecord { id: id.clone(), path: path.clone(), name: name.clone(), type_: type_.clone(), kernel_id: kernel.id.clone() };
        app.sessions.by_id.write().await.insert(id.clone(), rec);
        Ok(SessionModel { id, path: path.clone(), name: name.clone(), type_: type_.clone(), kernel })
    }).await?;

    let (StartOutcome::Created(model) | StartOutcome::Reused(model)) = outcome;
    Ok((StatusCode::CREATED, [(header::LOCATION, format!("/api/sessions/{}", model.id))], Json(model)).into_response())
}

async fn get_session(State(app): State<AppState>, Path(sid): Path<String>) -> Reply<Json<SessionModel>> {
    app.sessions.get(&app, &sid).await.map(Json).ok_or_else(no_session)
}

async fn patch_session(State(app): State<AppState>, Path(sid): Path<String>, Body(b): Body<SessionBody>) -> Reply<Json<SessionModel>> {
    let path = b.path.map(|p| check_path(&app, &p)).transpose()?;
    let check_conflict = |sessions: &HashMap<String, SessionRecord>| match &path {
        Some(p) if sessions.values().any(|r| r.id != sid && r.path == *p) => Err(fail(StatusCode::CONFLICT, format!("session already exists for {p:?}"))),
        _ => Ok(()),
    };
    let current = {
        let sessions = app.sessions.by_id.read().await;
        let current = sessions.get(&sid).cloned().ok_or_else(no_session)?;
        check_conflict(&sessions)?;
        current
    };
    let KernelSpecRef { id, name } = b.kernel.unwrap_or_default();
    let (id, name) = (id.filter(|s| !s.is_empty()), name.filter(|s| !s.is_empty()));
    if let Some(id) = &id && app.kernels.get(id).await.is_none() { return Err(bad_request(format!("No such kernel: {id}"))); }
    let spawned = if id.is_none() && name.is_some() { Some(start_kernel_for(&app, name, path.as_deref().unwrap_or(&current.path)).await?.id) } else { None };
    let kid = spawned.clone().or(id);
    let outcome = {
        let mut sessions = app.sessions.by_id.write().await;
        if let Err(e) = check_conflict(&sessions) { Err(e) }
        else if let Some(rec) = sessions.get_mut(&sid) {
            if let Some(p) = &path { rec.path.clone_from(p); }
            if let Some(name) = b.name { rec.name = name; }
            if let Some(type_) = b.type_ { rec.type_ = type_; }
            let old_kid = kid.map(|kid| std::mem::replace(&mut rec.kernel_id, kid));
            let active = (path.is_some() || old_kid.is_some()).then(|| (rec.kernel_id.clone(), rec.path.clone()));
            let replaced = old_kid.filter(|old| !sessions.values().any(|r| r.kernel_id == *old));
            if let Some((k, p)) = active.filter(|(k, _)| sessions.values().filter(|r| r.kernel_id == *k).count() == 1)
                && let Some(gk) = app.kernels.get(&k).await { gk.entry.set_path(Some(p)); }
            Ok(replaced)
        } else { Err(no_session()) }
    };
    let replaced = match outcome { Ok(v) => v, Err(e) => { if let Some(new_kid) = spawned { app.delete_kernel(&new_kid).await; } return Err(e); } };
    if let Some(kid) = replaced { app.delete_kernel(&kid).await; }
    get_session(State(app), Path(sid)).await
}

async fn delete_session(State(app): State<AppState>, Path(sid): Path<String>) -> Reply<StatusCode> {
    let rec = app.sessions.by_id.write().await.remove(&sid).ok_or_else(no_session)?;
    app.delete_kernel(&rec.kernel_id).await;
    Ok(StatusCode::NO_CONTENT)
}

crate::routes! {
    pub get "/api/sessions" => list_sessions ret(Vec<SessionModel>),
    pub post "/api/sessions" => create_session body(SessionBody) ret(SessionModel),
    pub get "/api/sessions/{sid}" => get_session ret(SessionModel),
    pub patch "/api/sessions/{sid}" => patch_session body(SessionBody) ret(SessionModel),
    pub delete "/api/sessions/{sid}" => delete_session,
}
