//! Signed, inventory-based peer API (`/api/peer/v2`).

use axum::body::Bytes;
use axum::extract::{FromRequestParts, OriginalUri, Query, State};
use axum::http::{HeaderMap, request::Parts};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;

use crate::auth::{PEER_HEADER, verify_peer_signature};
use crate::error::{AppError, AppResult};
use crate::peers::{self, admin, net};
use crate::state::AppState;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/pair", post(pair))
        .route("/hello", get(hello))
        .route("/settings", get(settings))
        .route("/inventory", get(inventory))
        .route("/content", get(content))
        .route("/sync-activity", get(sync_activity))
        .route("/files", get(file_details))
        .route("/thumbnail", get(thumbnail))
}

/// A paired peer whose request carries a valid signature over the original URI.
pub struct PeerAuth(pub net::Peer);

impl FromRequestParts<AppState> for PeerAuth {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, AppError> {
        let sender = parts
            .headers
            .get(PEER_HEADER)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| AppError::unauthorized("missing peer id"))?;
        let peer = net::peers(state)
            .await?
            .into_iter()
            .find(|peer| peer.instance_id.as_deref() == Some(sender))
            .ok_or_else(|| AppError::unauthorized("unknown peer"))?;
        let full = parts
            .extensions
            .get::<OriginalUri>()
            .map(|uri| &uri.0)
            .unwrap_or(&parts.uri);
        verify_peer_signature(
            &peer.secret,
            parts.method.as_str(),
            full.path_and_query().map_or("/", |path| path.as_str()),
            &parts.headers,
            &[],
        )?;
        Ok(Self(peer))
    }
}

async fn pair(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> AppResult<Json<net::Hello>> {
    Ok(Json(
        admin::pair(
            &state,
            &headers,
            uri.path_and_query().map_or("/", |path| path.as_str()),
            &body,
        )
        .await?,
    ))
}

async fn hello(
    State(state): State<AppState>,
    PeerAuth(peer): PeerAuth,
) -> AppResult<Json<net::Hello>> {
    let counts = peers::file_counts(&state).await?;
    let shared: Vec<_> = peers::shares(&state)
        .await?
        .into_iter()
        .filter(|share| share.includes(&peer.id))
        .collect();
    Ok(Json(net::Hello {
        protocol: peers::PROTOCOL,
        instance_id: state.instance_id.clone(),
        name: state.instance_name().await,
        shares: shared.iter().map(|share| share.name.clone()).collect(),
        file_counts: Some(
            shared
                .into_iter()
                .map(|share| {
                    let count = counts.get(&share.id).copied().unwrap_or(0);
                    (share.name, count)
                })
                .collect(),
        ),
    }))
}

async fn settings(
    State(state): State<AppState>,
    PeerAuth(_): PeerAuth,
) -> Json<ism_core::file_settings::SharedSettings> {
    Json(state.shared_settings().settings.clone())
}

#[derive(Deserialize)]
struct InventoryQuery {
    share: String,
    after: Option<String>,
    generation: Option<i64>,
}

async fn inventory(
    State(state): State<AppState>,
    PeerAuth(peer): PeerAuth,
    Query(query): Query<InventoryQuery>,
) -> AppResult<Json<peers::inventory::Page>> {
    Ok(Json(
        peers::inventory::page(
            &state,
            &peer,
            &query.share,
            query.after.as_deref(),
            query.generation,
        )
        .await?,
    ))
}

#[derive(Deserialize)]
struct ContentQuery {
    share: String,
    path: String,
    sha256: String,
}

async fn content(
    State(state): State<AppState>,
    PeerAuth(peer): PeerAuth,
    Query(query): Query<ContentQuery>,
    headers: HeaderMap,
) -> AppResult<Response> {
    peers::inventory::content(
        &state,
        &peer,
        &query.share,
        &query.path,
        &query.sha256,
        &headers,
    )
    .await
}

async fn sync_activity(
    State(state): State<AppState>,
    PeerAuth(peer): PeerAuth,
    Query(query): Query<super::activity::PageQuery>,
) -> AppResult<Json<ism_core::dto::SyncPage>> {
    let limit = query.limit.unwrap_or(250);
    let offset = query.offset.unwrap_or(0);
    if !(1..=5000).contains(&limit) || offset < 0 {
        return Err(AppError::bad_request(
            "invalid_page",
            "invalid activity page bounds",
        ));
    }
    let status = query.status.as_deref().unwrap_or("active");
    if !matches!(status, "active" | "attention" | "completed" | "all") {
        return Err(AppError::bad_request(
            "invalid_status",
            "unknown activity status",
        ));
    }
    Ok(Json(
        peers::activity::peer_page(&state, &peer.id, status, limit, offset, query.id.as_deref())
            .await?,
    ))
}

async fn file_details(
    State(state): State<AppState>,
    PeerAuth(peer): PeerAuth,
    Query(query): Query<super::activity::SyncFileQuery>,
) -> AppResult<Json<ism_core::dto::SyncFileDetails>> {
    let location = super::activity::shared_location(&state, Some(&peer.id), &query).await?;
    Ok(Json(
        super::activity::file_details(&state, &location).await?,
    ))
}

async fn thumbnail(
    State(state): State<AppState>,
    PeerAuth(peer): PeerAuth,
    Query(query): Query<super::activity::SyncFileQuery>,
) -> AppResult<Response> {
    let location = super::activity::shared_location(&state, Some(&peer.id), &query).await?;
    let share = peers::shares(&state)
        .await?
        .into_iter()
        .find(|share| share.name == query.share && share.includes(&peer.id))
        .ok_or_else(|| AppError::not_found("share not found"))?;
    if !peers::work::allowed(&state, &share.id, &peer.id).await? {
        return Err(AppError::conflict(
            "preview_outside_transfer_hours",
            "Preview available during allowed transfer hours.",
        ));
    }
    super::activity::thumbnail(&state, &location).await
}
