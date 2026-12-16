//! `GET /health` — unauthenticated liveness.

use axum::extract::State;
use axum::Json;
use serde_json::{json, Value};

use crate::server::{hub::store, AppState};
use pok_proto::Status;

pub async fn handler(State(state): State<AppState>) -> Json<Value> {
    let sessions = state.fleet.sessions(None).iter().filter(|s| s.status != Status::Ended).count();
    let hosts = state.fleet.hosts().iter().filter(|h| h.connected).count();
    let watches = store::active_watches(&state.db).await.map(|w| w.len()).unwrap_or(0);
    Json(json!({ "ok": true, "version": crate::version::VERSION, "sessions": sessions, "hosts": hosts, "watches": watches }))
}
