//! Pairing, shares, transfer schedules and fresh-sync work administration.

use axum::http::HeaderMap;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ism_core::dto::{
    Location, OverrideInput, OverrideView, PeerAcceptInput, PeerInvite, PeerShareFileCount,
    PeerView, ScheduleView, ShareInput, ShareView, SyncStatus, TransferView,
};
use ism_core::schedule::Schedule;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use sqlx::Row;

use super::net;
use crate::db;
use crate::error::{AppError, AppResult};
use crate::files;
use crate::state::{AppState, ServerEvent};

const INVITE_PURPOSE: &str = "peer-invite";
const INVITE_HOURS: i64 = 24;
pub(crate) const SCHEDULE_KEY: &str = "sync_schedule";

#[derive(Serialize, Deserialize)]
struct InviteToken {
    instance_id: String,
    name: String,
    invite_id: String,
    secret: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PairRequest {
    pub invite_id: String,
    pub instance_id: String,
    pub name: String,
    pub url: String,
}

fn check_url(url: &str) -> AppResult<String> {
    let url = url.trim().trim_end_matches('/');
    let parsed = reqwest::Url::parse(url)
        .map_err(|_| AppError::bad_request("invalid_url", "enter a full http(s) URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(AppError::bad_request(
            "invalid_url",
            "enter a full http(s) URL",
        ));
    }
    Ok(url.to_owned())
}

fn check_name(name: &str, what: &str) -> AppResult<String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 100 || name.chars().any(char::is_control) {
        return Err(AppError::bad_request(
            "invalid_name",
            format!("{what} must be 1-100 printable characters"),
        ));
    }
    Ok(name.to_owned())
}

pub async fn create_invite(state: &AppState) -> AppResult<PeerInvite> {
    let id = crate::crypto::new_id("inv");
    let secret = crate::crypto::random_secret(32);
    let expires_at = db::ts(chrono::Utc::now() + chrono::Duration::hours(INVITE_HOURS));
    sqlx::query("INSERT INTO peer_invites (id,secret_enc,expires_at) VALUES ($1,$2,$3)")
        .bind(&id)
        .bind(
            state
                .secrets
                .encrypt(INVITE_PURPOSE, &secret)
                .map_err(AppError::internal)?,
        )
        .bind(&expires_at)
        .execute(&state.db)
        .await?;
    Ok(PeerInvite {
        invite: URL_SAFE_NO_PAD.encode(serde_json::to_vec(&InviteToken {
            instance_id: state.instance_id.clone(),
            name: state.instance_name().await,
            invite_id: id,
            secret,
        })?),
        expires_at,
    })
}

async fn insert_peer(
    state: &AppState,
    name: &str,
    url: &str,
    instance_id: &str,
    secret: &str,
) -> AppResult<String> {
    if instance_id == state.instance_id {
        return Err(AppError::bad_request(
            "self_pairing",
            "an instance cannot pair with itself",
        ));
    }
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM peers WHERE instance_id=$1)")
            .bind(instance_id)
            .fetch_one(&state.db)
            .await?;
    if exists {
        return Err(AppError::conflict(
            "already_paired",
            "this instance is already paired",
        ));
    }
    let id = crate::crypto::new_id("peer");
    sqlx::query(
        "INSERT INTO peers (id,name,url,instance_id,secret_enc,status,created_at)
         VALUES ($1,$2,$3,$4,$5,'unknown',$6)",
    )
    .bind(&id)
    .bind(name)
    .bind(url)
    .bind(instance_id)
    .bind(
        state
            .secrets
            .encrypt(net::SECRET_PURPOSE, secret)
            .map_err(AppError::internal)?,
    )
    .bind(db::now())
    .execute(&state.db)
    .await?;
    state.peer_configuration_changed();
    state.sync_wake.notify_one();
    Ok(id)
}

pub async fn pair(
    state: &AppState,
    headers: &HeaderMap,
    path_and_query: &str,
    body: &[u8],
) -> AppResult<net::Hello> {
    let request: PairRequest = serde_json::from_slice(body)
        .map_err(|_| AppError::bad_request("invalid_request", "malformed pairing request"))?;
    let invite: Option<(String, String, Option<String>)> =
        sqlx::query_as("SELECT secret_enc,expires_at,used_at FROM peer_invites WHERE id=$1")
            .bind(&request.invite_id)
            .fetch_optional(&state.db)
            .await?;
    let Some((secret, expires, used)) = invite else {
        return Err(AppError::unauthorized("unknown invite"));
    };
    if used.is_some() || db::parse_ts(&expires).is_none_or(|expires| expires < chrono::Utc::now()) {
        return Err(AppError::unauthorized(
            "the invite expired or was already used",
        ));
    }
    let secret = state
        .secrets
        .decrypt(INVITE_PURPOSE, &secret)
        .map_err(AppError::internal)?;
    crate::auth::verify_peer_signature(&secret, "POST", path_and_query, headers, body)?;
    if headers
        .get(crate::auth::PEER_HEADER)
        .and_then(|value| value.to_str().ok())
        != Some(request.instance_id.as_str())
    {
        return Err(AppError::unauthorized("instance id mismatch"));
    }
    let name = check_name(&request.name, "peer name")?;
    let url = check_url(&request.url)?;
    insert_peer(state, &name, &url, &request.instance_id, &secret).await?;
    sqlx::query("UPDATE peer_invites SET used_at=$1 WHERE id=$2")
        .bind(db::now())
        .bind(&request.invite_id)
        .execute(&state.db)
        .await?;
    db::audit(
        &state.db,
        &format!("peer:{}", request.instance_id),
        "peer.paired",
        &name,
    )
    .await;
    Ok(net::Hello {
        protocol: super::PROTOCOL,
        instance_id: state.instance_id.clone(),
        name: state.instance_name().await,
        shares: Vec::new(),
        file_counts: None,
    })
}

pub async fn accept(state: &AppState, input: PeerAcceptInput) -> AppResult<PeerView> {
    let token: InviteToken = URL_SAFE_NO_PAD
        .decode(input.invite.trim())
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .ok_or_else(|| AppError::bad_request("invalid_invite", "the invite code is not valid"))?;
    let url = check_url(&input.url)?;
    let callback = check_url(&input.callback_url)?;
    let name = check_name(
        if input.name.trim().is_empty() {
            &token.name
        } else {
            &input.name
        },
        "peer name",
    )?;
    let body = serde_json::to_vec(&PairRequest {
        invite_id: token.invite_id,
        instance_id: state.instance_id.clone(),
        name: state.instance_name().await,
        url: callback,
    })?;
    let response = net::request(
        state,
        &url,
        &token.secret,
        Method::POST,
        "/api/peer/v2/pair",
        Some(body),
    )
    .send()
    .await
    .map_err(|error| {
        AppError::bad_request("peer_unreachable", crate::error::redact(&error.to_string()))
    })?;
    if !response.status().is_success() {
        return Err(AppError::bad_request(
            "pairing_failed",
            "the peer did not accept the invite",
        ));
    }
    let hello: net::Hello = response
        .json()
        .await
        .map_err(|_| AppError::bad_request("invalid_peer", "invalid pairing response"))?;
    if hello.protocol != super::PROTOCOL {
        return Err(AppError::conflict(
            "incompatible_peer",
            "the peer does not support inventory sync protocol v2",
        ));
    }
    if hello.instance_id != token.instance_id {
        return Err(AppError::bad_request(
            "instance_mismatch",
            "the peer instance does not match the invite",
        ));
    }
    let id = insert_peer(state, &name, &url, &hello.instance_id, &token.secret).await?;
    db::audit(&state.db, "admin", "peer.paired", &name).await;
    peer_view(state, &id).await
}

type PeerRow = (
    String,
    String,
    String,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    i64,
);
const PEER_COLS: &str = "id,name,url,instance_id,status,last_seen_at,last_error,events_applied";

fn to_peer_view(row: PeerRow) -> PeerView {
    PeerView {
        id: row.0,
        name: row.1,
        url: row.2,
        instance_id: row.3,
        status: row.4,
        last_seen_at: row.5,
        last_error: row.6,
        events_applied: row.7,
    }
}

pub async fn list_peers(state: &AppState) -> AppResult<Vec<PeerView>> {
    let rows: Vec<PeerRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {PEER_COLS} FROM peers ORDER BY name"
    )))
    .fetch_all(&state.db)
    .await?;
    Ok(rows.into_iter().map(to_peer_view).collect())
}

pub async fn peer_view(state: &AppState, id: &str) -> AppResult<PeerView> {
    sqlx::query_as::<_, PeerRow>(sqlx::AssertSqlSafe(format!(
        "SELECT {PEER_COLS} FROM peers WHERE id=$1"
    )))
    .bind(id)
    .fetch_optional(&state.db)
    .await?
    .map(to_peer_view)
    .ok_or_else(|| AppError::not_found("peer not found"))
}

async fn ensure_idle(
    conn: &mut sqlx::PgConnection,
    peer: Option<&str>,
    share: Option<&str>,
) -> AppResult<()> {
    let pending: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sync_work
         WHERE ($1::text IS NULL OR peer_id=$1) AND ($2::text IS NULL OR share_id=$2)
           AND phase NOT IN ('complete','superseded')
           AND (phase IN ('downloading','staged','publishing','verifying')
                OR operation_id IS NOT NULL OR upload_id IS NOT NULL))",
    )
    .bind(peer)
    .bind(share)
    .fetch_one(conn)
    .await?;
    if pending {
        return Err(AppError::conflict(
            "sync_work_pending",
            "finish in-flight sync work before changing its share or peer",
        ));
    }
    Ok(())
}

pub async fn delete_peer(state: &AppState, id: &str) -> AppResult<()> {
    let _guard = state.replication_operation_lock.lock().await;
    let peer = peer_view(state, id).await?;
    let mut tx = db::begin_write(&state.db, &format!("peer:{id}")).await?;
    ensure_idle(&mut tx, Some(id), None).await?;
    sqlx::query("UPDATE sync_work SET phase='superseded',updated_at=$1,finished_at=$1 WHERE peer_id=$2 AND phase NOT IN ('complete','superseded')")
        .bind(db::now()).bind(id).execute(&mut *tx).await?;
    sqlx::query("DELETE FROM overrides WHERE peer_id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    let shares: Vec<(String, String)> = sqlx::query_as("SELECT id,peer_ids_json FROM shares")
        .fetch_all(&mut *tx)
        .await?;
    for (share, json) in shares {
        let current = db::json_vec(&json);
        let peers: Vec<_> = current.iter().filter(|peer| *peer != id).collect();
        if peers.len() != current.len() {
            db::lock_scope(&mut tx, &format!("share:{share}")).await?;
            sqlx::query("UPDATE shares SET peer_ids_json=$1 WHERE id=$2")
                .bind(serde_json::to_string(&peers)?)
                .bind(share)
                .execute(&mut *tx)
                .await?;
        }
    }
    sqlx::query("DELETE FROM peers WHERE id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    state.peer_configuration_changed();
    state.peer_file_counts.lock().await.remove(id);
    db::audit(&state.db, "admin", "peer.removed", &peer.name).await;
    state.emit(ServerEvent::SyncChanged);
    Ok(())
}

pub async fn retry_peer(state: &AppState, id: &str) -> AppResult<()> {
    peer_view(state, id).await?;
    state.sync_wake.notify_waiters();
    Ok(())
}

pub async fn list_shares(state: &AppState) -> AppResult<Vec<ShareView>> {
    let scans: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT s.id,CASE WHEN c.ready THEN c.updated_at END FROM shares s LEFT JOIN sync_scans c ON c.share_id=s.id",
    ).fetch_all(&state.db).await?;
    let counts = super::file_counts(state).await?;
    let shares = super::shares(state).await?;
    let peer_counts = state.peer_file_counts.lock().await;
    Ok(shares
        .into_iter()
        .map(|share| ShareView {
            file_count: counts.get(&share.id).copied().unwrap_or(0),
            peer_file_counts: share
                .peer_ids
                .iter()
                .map(|id| {
                    let reported = peer_counts.get(id);
                    PeerShareFileCount {
                        peer_id: id.clone(),
                        file_count: reported
                            .and_then(|report| report.counts.get(&share.name))
                            .copied(),
                        observed_at: reported.map(|report| report.observed_at.clone()),
                    }
                })
                .collect(),
            last_scan_at: scans
                .iter()
                .find(|(id, _)| id == &share.id)
                .and_then(|(_, at)| at.clone()),
            location: Location {
                root_id: share.root_id,
                path: share.path.as_str().into(),
            },
            id: share.id,
            name: share.name,
            peer_ids: share.peer_ids,
            enabled: share.enabled,
        })
        .collect())
}

async fn share_view(state: &AppState, id: &str) -> AppResult<ShareView> {
    list_shares(state)
        .await?
        .into_iter()
        .find(|share| share.id == id)
        .ok_or_else(|| AppError::not_found("share not found"))
}

async fn validate_share(
    state: &AppState,
    id: Option<&str>,
    input: &ShareInput,
) -> AppResult<(String, String)> {
    let name = input.name.trim();
    if name.is_empty()
        || name.len() > 64
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ' '))
    {
        return Err(AppError::bad_request(
            "invalid_name",
            "share names use 1-64 letters, digits, spaces, '-', '_' or '.'",
        ));
    }
    let root = files::root(&state.db, &input.location.root_id).await?;
    let path = files::parse_rel(&input.location.path)?;
    if root.available() && !root.abs(&path)?.is_dir() {
        return Err(AppError::bad_request(
            "invalid_location",
            "the shared folder does not exist",
        ));
    }
    for peer in &input.peer_ids {
        peer_view(state, peer).await?;
    }
    for other in super::shares(state).await? {
        if Some(other.id.as_str()) == id {
            continue;
        }
        if other.name == name {
            return Err(AppError::conflict(
                "name_taken",
                "another share already uses this name",
            ));
        }
        if other.root_id == root.mapping.root_id
            && (path.starts_with(&other.path) || other.path.starts_with(&path))
        {
            return Err(AppError::conflict(
                "share_overlap",
                format!("this folder overlaps the share '{}'", other.name),
            ));
        }
    }
    Ok((name.into(), path.as_str().into()))
}

pub async fn create_share(state: &AppState, input: ShareInput) -> AppResult<ShareView> {
    let _guard = state.replication_operation_lock.lock().await;
    let (name, path) = validate_share(state, None, &input).await?;
    let id = crate::crypto::new_id("share");
    sqlx::query("INSERT INTO shares (id,name,root_id,path,peer_ids_json,enabled) VALUES ($1,$2,$3,$4,$5,$6)")
        .bind(&id).bind(&name).bind(&input.location.root_id).bind(path)
        .bind(serde_json::to_string(&input.peer_ids)?).bind(input.enabled).execute(&state.db).await?;
    state.peer_configuration_changed();
    state.sync_wake.notify_one();
    db::audit(&state.db, "admin", "share.created", &name).await;
    share_view(state, &id).await
}

pub async fn update_share(state: &AppState, id: &str, input: ShareInput) -> AppResult<ShareView> {
    let _guard = state.replication_operation_lock.lock().await;
    let current = share_view(state, id).await?;
    if current.name != input.name.trim() || current.location != input.location {
        return Err(AppError::bad_request(
            "share_locked",
            "a share's name and folder cannot change; remove it and create a new one",
        ));
    }
    validate_share(state, Some(id), &input).await?;
    let mut tx = db::begin_write(&state.db, &format!("share:{id}")).await?;
    ensure_idle(&mut tx, None, Some(id)).await?;
    sqlx::query("UPDATE sync_work SET phase='superseded',updated_at=$1,finished_at=$1 WHERE share_id=$2
        AND phase NOT IN ('complete','superseded') AND (NOT $3 OR NOT (peer_id IN (SELECT jsonb_array_elements_text($4::jsonb))))")
        .bind(db::now()).bind(id).bind(input.enabled).bind(serde_json::to_string(&input.peer_ids)?)
        .execute(&mut *tx).await?;
    sqlx::query("UPDATE shares SET peer_ids_json=$1,enabled=$2 WHERE id=$3")
        .bind(serde_json::to_string(&input.peer_ids)?)
        .bind(input.enabled)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    state.peer_configuration_changed();
    state.sync_wake.notify_one();
    state.emit(ServerEvent::SyncChanged);
    db::audit(&state.db, "admin", "share.updated", &current.name).await;
    share_view(state, id).await
}

pub async fn delete_share(state: &AppState, id: &str) -> AppResult<()> {
    let _guard = state.replication_operation_lock.lock().await;
    let share = share_view(state, id).await?;
    let mut tx = db::begin_write(&state.db, &format!("share:{id}")).await?;
    ensure_idle(&mut tx, None, Some(id)).await?;
    sqlx::query("UPDATE sync_work SET phase='superseded',updated_at=$1,finished_at=$1 WHERE share_id=$2 AND phase NOT IN ('complete','superseded')")
        .bind(db::now()).bind(id).execute(&mut *tx).await?;
    sqlx::query("DELETE FROM overrides WHERE share_id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM shares WHERE id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    state.peer_configuration_changed();
    state.emit(ServerEvent::SyncChanged);
    db::audit(&state.db, "admin", "share.removed", &share.name).await;
    Ok(())
}

pub(crate) fn parse_schedule(raw: Option<String>) -> AppResult<ScheduleView> {
    let Some(raw) = raw else {
        return Ok(ScheduleView {
            timezone: "UTC".into(),
            windows: Vec::new(),
        });
    };
    let invalid = || {
        AppError::conflict(
            "invalid_schedule",
            "the stored sync schedule is invalid; save a valid schedule before transfers can resume",
        )
    };
    let view: ScheduleView = serde_json::from_str(&raw).map_err(|_| invalid())?;
    Schedule::new(&view.timezone, &view.windows).map_err(|_| invalid())?;
    Ok(view)
}

pub async fn schedule(state: &AppState) -> AppResult<ScheduleView> {
    parse_schedule(db::get_setting(&state.db, SCHEDULE_KEY).await?)
}

pub async fn set_schedule(state: &AppState, view: ScheduleView) -> AppResult<ScheduleView> {
    Schedule::new(&view.timezone, &view.windows)
        .map_err(|error| AppError::bad_request("invalid_schedule", error.to_string()))?;
    db::set_setting(&state.db, SCHEDULE_KEY, &serde_json::to_string(&view)?).await?;
    db::audit(&state.db, "admin", "sync.schedule", &view.timezone).await;
    state.sync_wake.notify_one();
    state.emit(ServerEvent::SyncChanged);
    Ok(view)
}

pub async fn active_overrides(state: &AppState) -> AppResult<Vec<OverrideView>> {
    let rows = sqlx::query("SELECT id,share_id,peer_id,until,reason,created_at FROM overrides WHERE revoked_at IS NULL AND until>$1 ORDER BY until DESC")
        .bind(db::now()).fetch_all(&state.db).await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            Ok(OverrideView {
                id: row.try_get("id")?,
                share_id: row.try_get("share_id")?,
                peer_id: row.try_get("peer_id")?,
                until: row.try_get("until")?,
                reason: row.try_get("reason")?,
                created_at: row.try_get("created_at")?,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?)
}

pub async fn create_override(state: &AppState, input: OverrideInput) -> AppResult<OverrideView> {
    if input.minutes == 0 || input.minutes > 7 * 24 * 60 {
        return Err(AppError::bad_request(
            "invalid_duration",
            "an override lasts between 1 minute and 7 days",
        ));
    }
    if let Some(share) = &input.share_id {
        share_view(state, share).await?;
    }
    if let Some(peer) = &input.peer_id {
        peer_view(state, peer).await?;
    }
    let reason = input.reason.trim();
    if reason.chars().count() > 200 {
        return Err(AppError::bad_request(
            "invalid_reason",
            "keep the reason under 200 characters",
        ));
    }
    let id = crate::crypto::new_id("ovr");
    let until = db::ts(chrono::Utc::now() + chrono::Duration::minutes(i64::from(input.minutes)));
    sqlx::query("INSERT INTO overrides (id,share_id,peer_id,until,reason,created_at) VALUES ($1,$2,$3,$4,$5,$6)")
        .bind(&id).bind(&input.share_id).bind(&input.peer_id).bind(until).bind(reason).bind(db::now())
        .execute(&state.db).await?;
    db::audit(
        &state.db,
        "admin",
        "sync.override",
        &format!("{} minutes", input.minutes),
    )
    .await;
    state.sync_wake.notify_one();
    state.emit(ServerEvent::SyncChanged);
    active_overrides(state)
        .await?
        .into_iter()
        .find(|view| view.id == id)
        .ok_or_else(|| AppError::internal("override vanished"))
}

pub async fn revoke_override(state: &AppState, id: &str) -> AppResult<()> {
    let done = sqlx::query("UPDATE overrides SET revoked_at=$1 WHERE id=$2 AND revoked_at IS NULL")
        .bind(db::now())
        .bind(id)
        .execute(&state.db)
        .await?;
    if done.rows_affected() == 0 {
        return Err(AppError::not_found("override not found"));
    }
    state.emit(ServerEvent::SyncChanged);
    Ok(())
}

async fn transfers(state: &AppState, running: bool, limit: i64) -> AppResult<Vec<TransferView>> {
    let rows = sqlx::query(
        "SELECT w.*,COALESCE((w.desired_json::jsonb->>'size')::bigint,0) AS size,
         p.name AS peer_name,s.name AS share_name,s.root_id,s.path AS share_path
         FROM sync_work w JOIN peers p ON p.id=w.peer_id JOIN shares s ON s.id=w.share_id
         WHERE CASE WHEN $1 THEN w.phase IN ('downloading','staged','publishing','verifying')
               ELSE w.phase IN ('queued','waiting','decision') END
         ORDER BY w.created_at,w.id LIMIT $2",
    )
    .bind(running)
    .bind(limit)
    .fetch_all(&state.db)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let base: String = row.try_get("share_path")?;
            let path: String = row.try_get("rel_path")?;
            Ok(TransferView {
                id: row.try_get("id")?,
                peer_id: row.try_get("peer_id")?,
                peer_name: row.try_get("peer_name")?,
                share_name: row.try_get("share_name")?,
                location: Location {
                    root_id: row.try_get("root_id")?,
                    path: if base.is_empty() {
                        path
                    } else {
                        format!("{base}/{path}")
                    },
                },
                status: row.try_get("phase")?,
                size: row.try_get::<i64, _>("size")?.max(0) as u64,
                bytes_done: row.try_get::<i64, _>("bytes_done")?.max(0) as u64,
                attempts: row.try_get::<i64, _>("attempts")?.max(0) as u32,
                error: row
                    .try_get::<Option<String>, _>("error")?
                    .map(|error| crate::error::redact(&error)),
                queued_at: row.try_get("created_at")?,
                override_id: None,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?)
}

pub async fn sync_status(state: &AppState) -> AppResult<SyncStatus> {
    sync_status_with_rows(state, true).await
}

pub async fn sync_status_with_rows(state: &AppState, include_rows: bool) -> AppResult<SyncStatus> {
    let view = schedule(state).await?;
    let schedule = Schedule::new(&view.timezone, &view.windows).map_err(AppError::internal)?;
    let now = chrono::Utc::now();
    let allowed_now = schedule.is_allowed(now);
    let (queued_total, failed_total): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*) FILTER (WHERE phase='queued'),COUNT(*) FILTER (WHERE phase IN ('waiting','decision')) FROM sync_work",
    ).fetch_one(&state.db).await?;
    Ok(SyncStatus {
        allowed_now,
        next_allowed_at: if allowed_now {
            None
        } else {
            schedule.next_allowed(now).map(db::ts)
        },
        override_active: active_overrides(state).await?.into_iter().next(),
        running: if include_rows {
            transfers(state, true, 50).await?
        } else {
            Vec::new()
        },
        queued: if include_rows {
            transfers(state, false, 500).await?
        } else {
            Vec::new()
        },
        queued_total,
        failed_total,
    })
}

pub async fn retry_work(state: &AppState, id: &str) -> AppResult<()> {
    super::work::retry(state, id).await
}

#[cfg(test)]
mod tests {
    #[test]
    fn invalid_schedule_is_not_treated_as_open() {
        assert!(super::parse_schedule(Some("{".into())).is_err());
        assert!(
            super::parse_schedule(Some(r#"{"timezone":"invalid","windows":[]}"#.into())).is_err()
        );
        assert!(super::parse_schedule(None).is_ok());
    }
}
