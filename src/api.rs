//! Authenticated management and inter-Guardian endpoints.
use std::net::SocketAddr;

use anyhow::{Result, ensure};
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{StatusCode, header::AUTHORIZATION};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::election::{self, Ballot};
use crate::mesh::{self, Digest};
use crate::model::{Promise, Settings, Shared, Vote};
use crate::stats::Stats;
use crate::{App, Change};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registration {
    name: String,
    #[serde(alias = "address")]
    primary: SocketAddr,
}

struct ApiError(anyhow::Error);
impl From<anyhow::Error> for ApiError {
    fn from(value: anyhow::Error) -> Self {
        Self(value)
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let message = self.0.to_string();
        let status = if message.contains("coordinator unavailable") {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::CONFLICT
        };
        (status, Json(json!({"error":message}))).into_response()
    }
}

pub(crate) fn router(app: App) -> Router {
    Router::new()
        .route("/v1/config", get(config).put(settings))
        .route("/v1/config/status", get(crate::config_status::read))
        .route("/v1/servers", get(servers).post(register))
        .route("/v1/stats", get(stats))
        .route("/internal/gossip", post(gossip))
        .route("/internal/change", post(change))
        .route("/internal/vote", post(vote))
        .route("/internal/prepare", post(prepare))
        .layer(DefaultBodyLimit::max(16 * 1024 * 1024))
        .layer(middleware::from_fn_with_state(app.clone(), authenticate))
        .with_state(app)
}

async fn authenticate(State(app): State<App>, request: Request, next: Next) -> Response {
    let bearer = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));
    if bearer != Some(&*app.token) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}

async fn config(State(app): State<App>) -> Json<Value> {
    let cfg = app.store.snapshot();
    Json(
        json!({"id":cfg.id,"cell":cfg.cell,"coordinator":cfg.coordinator,"peers":cfg.peers,
        "revision":cfg.shared.revision,"settings":cfg.shared.settings}),
    )
}

async fn servers(State(app): State<App>) -> Json<Value> {
    Json(json!(app.store.snapshot().shared.servers))
}

async fn stats(State(app): State<App>) -> Json<Stats> {
    let cfg = app.store.snapshot();
    Json(Stats::from_catalog(&cfg, &app.contacts.active(&cfg)))
}

async fn register(
    State(app): State<App>,
    Json(input): Json<Registration>,
) -> Result<Json<Value>, ApiError> {
    crate::model::validate_endpoint(input.primary)?;
    let name = input.name;
    let (primary, replicas) = crate::monitor::resolve_registration(input.primary).await?;
    let shared = app
        .publish(Change::Register {
            name: name.clone(),
            primary,
            replicas,
        })
        .await?;
    mesh::sync_all(&app).await;
    Ok(Json(json!(shared.servers[&name])))
}

async fn settings(
    State(app): State<App>,
    Json(settings): Json<Settings>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let shared = app.publish(Change::Settings(settings)).await?;
    let confirmed = mesh::sync_all(&app).await;
    let cfg = app.store.snapshot();
    if cfg.shared.settings != shared.settings {
        return Err(anyhow::anyhow!("concurrent settings update superseded this request").into());
    }
    let pending: Vec<_> = cfg
        .peers
        .keys()
        .filter(|id| !confirmed.contains(*id))
        .collect();
    let status = if pending.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((
        status,
        Json(json!({"revision":shared.revision,"pending":pending,"settings":shared.settings})),
    ))
}

async fn gossip(
    State(app): State<App>,
    Json(digest): Json<Digest>,
) -> Result<Json<Digest>, ApiError> {
    Ok(Json(mesh::receive(&app, digest)?))
}

async fn change(
    State(app): State<App>,
    Json(change): Json<Change>,
) -> Result<Json<Shared>, ApiError> {
    // Only the quorum-authorized local action can publish a promotion.
    ensure_forwardable(&change)?;
    Ok(Json(app.commit_change(change).await?))
}

fn ensure_forwardable(change: &Change) -> Result<()> {
    ensure!(
        matches!(
            change,
            Change::Register { .. } | Change::Settings(_) | Change::Discover { .. }
        ),
        "promotion requires a cell election"
    );
    Ok(())
}

async fn vote(State(app): State<App>, Json(ballot): Json<Ballot>) -> Result<Json<Vote>, ApiError> {
    Ok(Json(election::vote(&app, ballot).await?))
}

async fn prepare(
    State(app): State<App>,
    Json(ballot): Json<Ballot>,
) -> Result<Json<Promise>, ApiError> {
    Ok(Json(election::prepare(&app, ballot)?))
}
