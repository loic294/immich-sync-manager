//! Signed HTTP between paired instances.

use std::collections::BTreeMap;

use reqwest::Method;
use serde::{Deserialize, Serialize};

use crate::auth::{PEER_HEADER, SIGNATURE_HEADER, TIMESTAMP_HEADER};
use crate::error::{AppError, AppResult};
use crate::state::{AppState, ServerEvent};

pub const SECRET_PURPOSE: &str = "peer-secret";

#[derive(Clone, PartialEq, Eq)]
pub struct Peer {
    pub id: String,
    pub name: String,
    pub url: String,
    pub instance_id: Option<String>,
    pub secret: String,
    pub cursor: i64,
}

pub async fn peers(state: &AppState) -> AppResult<Vec<Peer>> {
    let rows: Vec<(String, String, String, Option<String>, String, i64)> = sqlx::query_as(
        "SELECT id, name, url, instance_id, secret_enc, cursor FROM peers ORDER BY name",
    )
    .fetch_all(&state.db)
    .await?;
    rows.into_iter()
        .map(|(id, name, url, instance_id, secret, cursor)| {
            Ok(Peer {
                secret: state
                    .secrets
                    .decrypt(SECRET_PURPOSE, &secret)
                    .map_err(AppError::internal)?,
                id,
                name,
                url,
                instance_id,
                cursor,
            })
        })
        .collect()
}

pub async fn peer(state: &AppState, id: &str) -> AppResult<Peer> {
    peers(state)
        .await?
        .into_iter()
        .find(|p| p.id == id)
        .ok_or_else(|| AppError::not_found("peer not found"))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hello {
    pub protocol: u32,
    pub instance_id: String,
    pub name: String,
    pub shares: Vec<String>,
    /// Omitted when an inventory count is not available.
    #[serde(default)]
    pub file_counts: Option<BTreeMap<String, i64>>,
}

pub(crate) struct ShareFileCounts {
    pub counts: BTreeMap<String, i64>,
    pub observed_at: String,
}

pub(super) async fn record_file_counts(state: &AppState, peer_id: &str, hello: &Hello) {
    let mut cache = state.peer_file_counts.lock().await;
    let changed = if let Some(counts) = &hello.file_counts {
        let changed = cache.get(peer_id).is_none_or(|old| old.counts != *counts);
        cache.insert(
            peer_id.to_owned(),
            ShareFileCounts {
                counts: counts.clone(),
                observed_at: crate::db::now(),
            },
        );
        changed
    } else {
        cache.remove(peer_id).is_some()
    };
    drop(cache);
    if changed {
        state.emit_ui(ServerEvent::SyncChanged);
    }
}

/// Sends a signed request; the path must start with `/api/peer/v2/`.
pub fn request(
    state: &AppState,
    peer_url: &str,
    secret: &str,
    method: Method,
    path_and_query: &str,
    body: Option<Vec<u8>>,
) -> reqwest::RequestBuilder {
    request_with_client(
        &state.http,
        state,
        peer_url,
        secret,
        method,
        path_and_query,
        body,
    )
}

pub(super) fn request_with_client(
    client: &reqwest::Client,
    state: &AppState,
    peer_url: &str,
    secret: &str,
    method: Method,
    path_and_query: &str,
    body: Option<Vec<u8>>,
) -> reqwest::RequestBuilder {
    let ts = chrono::Utc::now().timestamp();
    let body = body.unwrap_or_default();
    let sig = crate::crypto::sign_request(secret, method.as_str(), path_and_query, ts, &body);
    let url = format!("{}{}", peer_url.trim_end_matches('/'), path_and_query);
    let mut req = client
        .request(method, url)
        .header(PEER_HEADER, &state.instance_id)
        .header(TIMESTAMP_HEADER, ts.to_string())
        .header(SIGNATURE_HEADER, sig);
    if !body.is_empty() {
        req = req.header("content-type", "application/json").body(body);
    }
    req
}

pub fn net_error(e: &reqwest::Error) -> String {
    if e.is_timeout() {
        "timed out".into()
    } else if e.is_connect() {
        "unreachable".into()
    } else {
        let mut msg = e.to_string();
        if let Some(url) = e.url() {
            msg = msg.replace(url.as_str(), "<peer>");
        }
        crate::error::redact(&msg)
    }
}

pub async fn get_json<T: serde::de::DeserializeOwned>(
    state: &AppState,
    peer: &Peer,
    path: &str,
) -> Result<T, String> {
    get_json_within(state, peer, path, None).await
}

/// Like [`get_json`], but gives up after `timeout` so callers can answer before a proxy does.
pub async fn get_json_within<T: serde::de::DeserializeOwned>(
    state: &AppState,
    peer: &Peer,
    path: &str,
    timeout: Option<std::time::Duration>,
) -> Result<T, String> {
    let mut req = request(state, &peer.url, &peer.secret, Method::GET, path, None);
    if let Some(timeout) = timeout {
        req = req.timeout(timeout);
    }
    let mut resp = req.send().await.map_err(|e| net_error(&e))?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(http_failure(status, &body));
    }
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|error| net_error(&error))? {
        if body.len() + chunk.len() > 16 * 1024 * 1024 {
            return Err("peer response exceeds the inventory response limit".into());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|error| format!("invalid peer response: {error}"))
}

/// A proxy's HTML error page (or an empty body) is reduced to its status reason.
pub(super) fn http_failure(status: reqwest::StatusCode, body: &str) -> String {
    let detail: String = if body.trim_start().starts_with('<') || body.trim().is_empty() {
        status.canonical_reason().unwrap_or("error").to_owned()
    } else {
        body.chars().take(300).collect()
    };
    format!(
        "HTTP {}: {}",
        status.as_u16(),
        crate::error::redact(&detail)
    )
}

pub async fn mark(state: &AppState, peer_id: &str, result: Result<(), String>) {
    let time = chrono::Utc::now();
    let now = crate::db::ts(time);
    type PeerConnection = (String, Option<String>, Option<String>);
    let current: Result<Option<PeerConnection>, _> =
        sqlx::query_as("SELECT status, last_seen_at, last_error FROM peers WHERE id = $1")
            .bind(peer_id)
            .fetch_optional(&state.db)
            .await;
    let (status, last_seen, last_error) = match current {
        Ok(Some(current)) => current,
        Ok(None) => return,
        Err(error) => {
            tracing::error!(peer = %peer_id, "could not read peer connection status: {error}");
            return;
        }
    };
    let stale = last_seen
        .as_deref()
        .and_then(crate::db::parse_ts)
        .is_none_or(|seen| seen <= time - chrono::Duration::seconds(20));
    match &result {
        Ok(()) if status == "online" && !stale => return,
        Err(error) if status == "offline" && last_error.as_ref() == Some(error) => return,
        _ => {}
    }
    let updated = match result {
        Ok(()) => {
            let changed = sqlx::query(
                "UPDATE peers SET status = 'online', last_seen_at = $1 WHERE id = $2 AND status != 'online'",
            )
            .bind(&now)
            .bind(peer_id)
            .execute(&state.db)
            .await;
            if changed
                .as_ref()
                .is_ok_and(|result| result.rows_affected() == 0)
                && let Err(error) = sqlx::query(
                    "UPDATE peers SET last_seen_at = $1 WHERE id = $2 AND status = 'online'
                     AND last_seen_at IS NOT DISTINCT FROM $3",
                )
                .bind(now)
                .bind(peer_id)
                .bind(last_seen)
                .execute(&state.db)
                .await
            {
                tracing::error!(peer = %peer_id, "could not record peer last-seen time: {error}");
            }
            changed
        }
        Err(e) => {
            sqlx::query(
                "UPDATE peers SET status = 'offline', last_error = $1
                 WHERE id = $2 AND (status != 'offline' OR last_error IS DISTINCT FROM $3)",
            )
            .bind(&e)
            .bind(peer_id)
            .bind(&e)
            .execute(&state.db)
            .await
        }
    };
    match updated {
        Ok(result) if result.rows_affected() > 0 => {
            state.emit_ui(ServerEvent::SyncChanged);
        }
        Ok(_) => {}
        Err(error) => {
            tracing::error!(peer = %peer_id, "could not record peer connection status: {error}");
        }
    }
}

pub async fn mark_processing_result(state: &AppState, peer_id: &str, error: Option<&str>) {
    let current: Result<Option<(Option<String>,)>, _> =
        sqlx::query_as("SELECT last_error FROM peers WHERE id = $1")
            .bind(peer_id)
            .fetch_optional(&state.db)
            .await;
    match current {
        Ok(Some((current,))) if current.as_deref() != error => {}
        Ok(_) => return,
        Err(error) => {
            tracing::error!(peer = %peer_id, "could not read peer processing status: {error}");
            return;
        }
    }
    let updated = sqlx::query(
        "UPDATE peers SET last_error = $1 WHERE id = $2 AND last_error IS DISTINCT FROM $3",
    )
    .bind(error)
    .bind(peer_id)
    .bind(error)
    .execute(&state.db)
    .await;
    match updated {
        Ok(result) if result.rows_affected() > 0 => state.emit_ui(ServerEvent::SyncChanged),
        Ok(_) => {}
        Err(error) => {
            tracing::error!(peer = %peer_id, "could not record peer processing status: {error}");
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn proxy_html_errors_are_reduced_to_their_status() {
        let status = reqwest::StatusCode::GATEWAY_TIMEOUT;
        assert_eq!(
            super::http_failure(status, "<html><center>openresty</center></html>"),
            "HTTP 504: Gateway Timeout"
        );
        assert_eq!(
            super::http_failure(status, r#"{"error":{"code":"x","message":"y"}}"#),
            r#"HTTP 504: {"error":{"code":"x","message":"y"}}"#
        );
    }
}
