//! One durable identity from desired revision through verified publication.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, UNIX_EPOCH};

use futures_util::StreamExt;
use ism_core::dto::{
    ConflictResolution, CreateUpload, FileRole, OnConflict, OperationAction, OperationRequest,
    UploadFileSpec,
};
use ism_core::schedule::Schedule;
use ism_core::sidecar::{CompanionRole, companion_role};
use reqwest::Method;
use tokio::io::AsyncWriteExt;

use super::{Entry, Kind, Share, inventory, net, reconcile};
use crate::auth::Principal;
use crate::db;
use crate::error::{AppError, AppResult};
use crate::files::{self, Root};
use crate::ops;
use crate::state::{AppState, ServerEvent};

const CHUNK: u64 = 16 * 1024 * 1024;
const COLS: &str =
    "id,peer_id,share_id,rel_path,source_path,desired_json,expected_json,mapping_json,
    kind,source_local,phase,operation_id,upload_id";

#[derive(Debug, sqlx::FromRow)]
pub(crate) struct Work {
    pub id: String,
    pub peer_id: String,
    pub share_id: String,
    pub rel_path: String,
    pub source_path: String,
    pub desired_json: String,
    pub expected_json: Option<String>,
    pub mapping_json: String,
    pub kind: String,
    pub source_local: bool,
    pub phase: String,
    pub operation_id: Option<String>,
    pub upload_id: Option<String>,
}

impl Work {
    fn desired(&self) -> AppResult<Entry> {
        Ok(serde_json::from_str(&self.desired_json)?)
    }
    fn expected(&self) -> AppResult<Option<Entry>> {
        self.expected_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(AppError::from)
    }
}

async fn load(state: &AppState, id: &str) -> AppResult<Work> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLS} FROM sync_work WHERE id=$1"
    )))
    .bind(id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::not_found("sync work not found"))
}

pub async fn allowed(state: &AppState, share: &str, peer: &str) -> AppResult<bool> {
    let active: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM overrides WHERE revoked_at IS NULL AND until>$1
            AND (share_id IS NULL OR share_id=$2) AND (peer_id IS NULL OR peer_id=$3))",
    )
    .bind(db::now())
    .bind(share)
    .bind(peer)
    .fetch_one(&state.db)
    .await?;
    if active {
        return Ok(true);
    }
    let schedule = super::admin::schedule(state).await?;
    Ok(Schedule::new(&schedule.timezone, &schedule.windows)
        .map_err(|error| AppError::conflict("invalid_schedule", error.to_string()))?
        .is_allowed(chrono::Utc::now()))
}

async fn context(state: &AppState, work: &Work) -> AppResult<(Share, Root)> {
    let share = super::shares(state)
        .await?
        .into_iter()
        .find(|share| share.id == work.share_id && share.includes(&work.peer_id))
        .ok_or_else(|| {
            AppError::conflict(
                "share_disabled",
                "share is disabled or no longer includes this peer",
            )
        })?;
    if reconcile::mapping(state, &share).await? != work.mapping_json {
        return Err(AppError::conflict(
            "mapping_changed",
            "root mapping or file policy changed; a fresh comparison is required",
        ));
    }
    let root = files::root(&state.db, &share.root_id).await?;
    root.ensure_available()?;
    inventory::require_binding(state, &share).await?;
    share.root_rel(&work.rel_path)?;
    Ok((share, root))
}

async fn verify_expected(
    state: &AppState,
    work: &Work,
    share: &Share,
    root: &Root,
    rehash: bool,
) -> AppResult<()> {
    let expected = work.expected()?;
    let recorded = inventory::get(state, &share.id, &work.rel_path).await?;
    if recorded
        .as_ref()
        .map(|entry| (&entry.vv, entry.deleted, entry.kind, &entry.sha256))
        != expected
            .as_ref()
            .map(|entry| (&entry.vv, entry.deleted, entry.kind, &entry.sha256))
    {
        return Err(AppError::conflict(
            "target_changed",
            "target causal version changed after comparison",
        ));
    }
    let actual =
        inventory::observed(root, share, &work.rel_path, expected.as_ref(), rehash).await?;
    let matches = match (&expected, &actual) {
        (None, None) => true,
        (Some(expected), None) => expected.deleted,
        (Some(expected), Some(actual)) => !expected.deleted && actual.same_content(expected),
        (None, Some(actual)) => work.kind == "mkdir" && actual.kind == Kind::Directory,
    };
    if !matches {
        return Err(AppError::conflict(
            "target_changed",
            "target content changed; reconcile the new revision instead of overwriting it",
        ));
    }
    if work.kind == "move" {
        let wanted = work.desired()?;
        let source = inventory::get(state, &share.id, &work.source_path)
            .await?
            .ok_or_else(|| {
                AppError::conflict("move_changed", "move source inventory is unavailable")
            })?;
        let observed = inventory::observed(root, share, &work.source_path, Some(&source), true)
            .await?
            .ok_or_else(|| AppError::conflict("move_changed", "move source is unavailable"))?;
        if source.deleted
            || observed.sha256 != wanted.sha256
            || observed.size != wanted.size
            || wanted.move_vv.as_ref().is_none_or(|vv| {
                !matches!(
                    source.vv.compare(vv),
                    ism_core::version::Causality::Equal | ism_core::version::Causality::DominatedBy
                )
            })
        {
            return Err(AppError::conflict(
                "move_changed",
                "move source changed independently",
            ));
        }
    }
    if work.kind == "delete"
        && expected
            .as_ref()
            .is_some_and(|entry| entry.kind == Kind::Directory)
    {
        let absolute = root.abs(&share.root_rel(&work.rel_path)?)?;
        match std::fs::read_dir(absolute) {
            Ok(mut entries) => {
                if entries.next().transpose()?.is_some() {
                    return Err(AppError::conflict(
                        "directory_not_empty",
                        "directory waits for its individual file changes; unexpected contents require review",
                    ));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

pub async fn validate_operation(state: &AppState, id: &str) -> AppResult<()> {
    let request: String = sqlx::query_scalar("SELECT request_json FROM operations WHERE id=$1")
        .bind(id)
        .fetch_one(&state.db)
        .await?;
    let locations =
        ops::footprints::request_locations(state, &serde_json::from_str(&request)?).await?;
    let publishing: Vec<(String, String)> = sqlx::query_as(
        "SELECT share_id,rel_path FROM sync_work WHERE operation_id IS NOT NULL
         AND phase NOT IN ('complete','superseded')
         AND operation_id IS DISTINCT FROM $1
         UNION SELECT share_id,source_path FROM sync_work WHERE kind='move'
         AND operation_id IS NOT NULL AND phase NOT IN ('complete','superseded')
         AND operation_id IS DISTINCT FROM $1",
    )
    .bind(id)
    .fetch_all(&state.db)
    .await?;
    let shares = super::shares(state).await?;
    for (share, path) in publishing {
        if let Some(share) = shares.iter().find(|candidate| candidate.id == share) {
            let target = share.location(&path)?;
            if locations.iter().any(|at| {
                at.root_id == target.root_id && ops::footprints::overlaps(&at.path, &target.path)
            }) {
                return Err(AppError::conflict(
                    "path_busy",
                    "an earlier synchronization is verifying this path",
                ));
            }
        }
    }
    let work: Option<String> = sqlx::query_scalar("SELECT id FROM sync_work WHERE operation_id=$1")
        .bind(id)
        .fetch_optional(&state.db)
        .await?;
    if let Some(id) = work {
        let work = load(state, &id).await?;
        if matches!(work.phase.as_str(), "superseded" | "complete" | "decision") {
            return Err(AppError::conflict(
                "sync_work_closed",
                "sync work is not authorized to mutate",
            ));
        }
        let (share, root) = context(state, &work).await?;
        verify_expected(state, &work, &share, &root, true).await?;
    }
    Ok(())
}

fn staging(root: &Root, id: &str) -> AppResult<PathBuf> {
    root.abs(
        &ism_core::paths::RelPath::parse(&format!("{}/sync/{id}", files::STAGING_DIR))
            .map_err(|error| AppError::invalid_location(error.to_string()))?,
    )
}

async fn set_phase(state: &AppState, id: &str, phase: &str) -> AppResult<()> {
    sqlx::query("UPDATE sync_work SET phase=$1,error=NULL,updated_at=$2 WHERE id=$3 AND phase NOT IN ('complete','superseded')")
        .bind(phase).bind(db::now()).bind(id).execute(&state.db).await?;
    state.emit(ServerEvent::SyncChanged);
    Ok(())
}

async fn hash(path: PathBuf) -> AppResult<String> {
    tokio::task::spawn_blocking(move || files::sha256_file(&path))
        .await
        .map_err(AppError::internal)?
        .map_err(AppError::from)
}

async fn quarantine(path: &std::path::Path) -> AppResult<()> {
    let destination = path.with_extension(crate::crypto::new_id("unverified"));
    tokio::fs::rename(path, destination).await?;
    Ok(())
}

async fn download(state: &AppState, work: &Work, share: &Share, root: &Root) -> AppResult<PathBuf> {
    let desired = work.desired()?;
    let path = staging(root, &work.id)?;
    let parent = path
        .parent()
        .ok_or_else(|| AppError::internal("invalid sync staging path"))?;
    tokio::fs::create_dir_all(parent).await?;
    let mut offset = match tokio::fs::symlink_metadata(&path).await {
        Ok(meta) if meta.is_file() && !meta.file_type().is_symlink() => meta.len(),
        Ok(_) => {
            return Err(AppError::invalid_location(
                "sync staging is not a regular file",
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => return Err(error.into()),
    };
    if offset > desired.size {
        quarantine(&path).await?;
        offset = 0;
    }
    if work.source_local && offset != desired.size {
        let absolute = root.abs(&share.root_rel(&work.source_path)?)?;
        if !tokio::fs::try_exists(&absolute).await? {
            return Err(AppError::conflict(
                "source_changed",
                "the original local version is no longer available; staging was retained",
            ));
        }
        if hash(absolute.clone()).await?.as_str() != desired.sha256.as_deref().unwrap_or("") {
            return Err(AppError::conflict(
                "source_changed",
                "local version changed before preservation",
            ));
        }
        if offset != desired.size {
            tokio::fs::copy(absolute, &path).await?;
        }
    } else if !work.source_local {
        let peer = net::peer(state, &work.peer_id).await?;
        let started = std::time::Instant::now();
        let mut reported = started;
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        while offset < desired.size {
            if !allowed(state, &share.id, &peer.id).await? {
                return Err(AppError::conflict(
                    "outside_hours",
                    "file transfer is waiting for allowed hours",
                ));
            }
            let end = (offset + CHUNK - 1).min(desired.size - 1);
            let mut response = None;
            for source in [&work.source_path, &desired.path] {
                let url = format!(
                    "/api/peer/v2/content?share={}&path={}&sha256={}",
                    reconcile::encode(&share.name),
                    reconcile::encode(source),
                    desired.sha256.as_deref().unwrap_or("")
                );
                let received =
                    net::request(state, &peer.url, &peer.secret, Method::GET, &url, None)
                        .header("range", format!("bytes={offset}-{end}"))
                        .header(
                            "if-range",
                            format!("\"{}\"", desired.sha256.as_deref().unwrap_or("")),
                        )
                        .send()
                        .await
                        .map_err(|error| {
                            AppError::conflict("peer_unavailable", net::net_error(&error))
                        })?;
                let retry = received.status() == reqwest::StatusCode::CONFLICT
                    && work.source_path != desired.path
                    && source == &work.source_path;
                response = Some(received);
                if !retry {
                    break;
                }
            }
            let response = response.ok_or_else(|| AppError::internal("no source request"))?;
            if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
                return Err(AppError::conflict(
                    "source_unavailable",
                    format!("source range returned HTTP {}", response.status()),
                ));
            }
            let expected = format!("bytes {offset}-{end}/{}", desired.size);
            if response
                .headers()
                .get("content-range")
                .and_then(|value| value.to_str().ok())
                != Some(expected.as_str())
            {
                return Err(AppError::conflict(
                    "invalid_range",
                    "peer returned the wrong content range",
                ));
            }
            let mut received = 0u64;
            let mut stream = response.bytes_stream();
            while let Some(bytes) = stream.next().await {
                let bytes = bytes.map_err(|error| {
                    AppError::conflict("peer_unavailable", net::net_error(&error))
                })?;
                received += bytes.len() as u64;
                if received > end - offset + 1 {
                    return Err(AppError::conflict(
                        "invalid_range",
                        "peer exceeded the requested range",
                    ));
                }
                file.write_all(&bytes).await?;
                let now = std::time::Instant::now();
                state.sync_rates.lock().await.record(
                    &work.peer_id,
                    bytes.len() as u64,
                    started,
                    now,
                );
                if now.duration_since(reported) >= Duration::from_secs(1) {
                    sqlx::query("UPDATE sync_work SET bytes_done=$1,updated_at=$2 WHERE id=$3")
                        .bind((offset + received) as i64)
                        .bind(db::now())
                        .bind(&work.id)
                        .execute(&state.db)
                        .await?;
                    state.emit(ServerEvent::SyncChanged);
                    reported = now;
                }
            }
            if received != end - offset + 1 {
                return Err(AppError::conflict(
                    "incomplete_range",
                    "peer closed an incomplete content range",
                ));
            }
            offset = end + 1;
            file.flush().await?;
            sqlx::query("UPDATE sync_work SET bytes_done=$1,updated_at=$2 WHERE id=$3")
                .bind(offset as i64)
                .bind(db::now())
                .bind(&work.id)
                .execute(&state.db)
                .await?;
            state.emit(ServerEvent::SyncChanged);
        }
        file.sync_all().await?;
    }
    if !tokio::fs::try_exists(&path).await? {
        tokio::fs::File::create(&path).await?.sync_all().await?;
    }
    let staging = path.clone();
    tokio::task::spawn_blocking(move || -> AppResult<()> {
        let file = std::fs::OpenOptions::new().write(true).open(staging)?;
        if desired.mtime_ns >= 0 {
            file.set_modified(UNIX_EPOCH + Duration::from_nanos(desired.mtime_ns as u64))?;
        }
        file.sync_all()?;
        Ok(())
    })
    .await
    .map_err(AppError::internal)??;
    sqlx::query("UPDATE sync_work SET bytes_done=$1,phase='staged',updated_at=$2 WHERE id=$3")
        .bind(desired.size as i64)
        .bind(db::now())
        .bind(&work.id)
        .execute(&state.db)
        .await?;
    Ok(path)
}

async fn ensure_parent(
    state: &AppState,
    work: &Work,
    share: &Share,
    root: &Root,
) -> AppResult<bool> {
    let relative = files::parse_rel(&work.rel_path)?;
    let Some(parent) = relative.parent().filter(|parent| !parent.is_root()) else {
        return Ok(true);
    };
    match std::fs::symlink_metadata(root.abs(&share.root_rel(parent.as_str())?)?) {
        Ok(meta) if meta.is_dir() && !meta.file_type().is_symlink() => return Ok(true),
        Ok(_) => {
            return Err(AppError::conflict(
                "parent_type",
                "destination parent is not a directory",
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut directory = work.desired()?;
    directory.path = parent.to_string();
    directory.kind = Kind::Directory;
    directory.size = 0;
    directory.sha256 = None;
    directory.deleted = false;
    directory.mtime_ns = 0;
    directory.move_from = None;
    directory.move_to = None;
    directory.move_vv = None;
    let peer = net::peer(state, &work.peer_id).await?;
    let id = reconcile::enqueue(
        state,
        &peer,
        share,
        reconcile::Intent {
            kind: "mkdir",
            source: &directory.path,
            local: false,
            desired: &directory,
            expected: inventory::get(state, &share.id, &directory.path)
                .await?
                .as_ref(),
            dependency: None,
        },
    )
    .await?;
    sqlx::query("UPDATE sync_work SET depends_on=$1 WHERE id=$2 AND operation_id IS NULL")
        .bind(id)
        .bind(&work.id)
        .execute(&state.db)
        .await?;
    Ok(false)
}

async fn submit(
    state: &AppState,
    work: &Work,
    share: &Share,
    root: &Root,
    path: Option<PathBuf>,
) -> AppResult<()> {
    verify_expected(state, work, share, root, false).await?;
    let desired = work.desired()?;
    let principal = Principal::Peer {
        peer_id: work.peer_id.clone(),
    };
    let mut upload = None;
    let action = match work.kind.as_str() {
        "copy" => {
            let name = files::parse_rel(&work.rel_path)?
                .name()
                .ok_or_else(|| AppError::invalid_location("file has no name"))?
                .to_owned();
            let folder = files::parse_rel(&work.rel_path)?
                .parent()
                .unwrap_or_else(ism_core::paths::RelPath::root);
            let expected = work.expected()?;
            let current = match tokio::fs::symlink_metadata(
                root.abs(&share.root_rel(&work.rel_path)?)?,
            )
            .await
            {
                Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => {
                    Some(files::revision(&metadata))
                }
                Ok(_) => {
                    return Err(AppError::invalid_location(
                        "replacement target is not a regular file",
                    ));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            let role = match companion_role(&name, &state.sidecar_extensions()) {
                Some(CompanionRole::Sidecar) => FileRole::Sidecar,
                Some(CompanionRole::Companion) => FileRole::Companion,
                None => FileRole::Original,
            };
            let id = work
                .upload_id
                .clone()
                .unwrap_or_else(|| format!("upl_{}", &work.id));
            let request = CreateUpload {
                idempotency_key: Some(work.id.clone()),
                target: share.location(folder.as_str())?,
                provenance: None,
                files: vec![UploadFileSpec {
                    name,
                    role,
                    size: desired.size,
                    sha256: desired
                        .sha256
                        .clone()
                        .ok_or_else(|| AppError::internal("copy has no checksum"))?,
                    expected_revision: current.clone(),
                    expected_sha256: expected
                        .as_ref()
                        .filter(|entry| !entry.deleted)
                        .and_then(|entry| entry.sha256.clone()),
                }],
                on_conflict: if current.is_some() {
                    OnConflict::ReplaceIfExpected
                } else {
                    OnConflict::Fail
                },
                existing_original: None,
            };
            let mut tx = state.db.begin().await?;
            sqlx::query(
                "INSERT INTO uploads(id,principal,request_json,status,created_at,idempotency_key)
                VALUES($1,$2,$3,'receiving',$4,$5) ON CONFLICT(id) DO NOTHING",
            )
            .bind(&id)
            .bind(principal.key())
            .bind(serde_json::to_string(&request)?)
            .bind(db::now())
            .bind(&work.id)
            .execute(&mut *tx)
            .await?;
            sqlx::query("UPDATE sync_work SET upload_id=$1 WHERE id=$2 AND operation_id IS NULL")
                .bind(&id)
                .bind(&work.id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            state.wait_logs.clear(&work.id);
            let directory = ops::plan::staging_dir(root, &id)?;
            tokio::fs::create_dir_all(&directory).await?;
            let destination = directory.join("0");
            if !tokio::fs::try_exists(&destination).await? {
                let source =
                    path.ok_or_else(|| AppError::internal("verified staging is missing"))?;
                tokio::fs::rename(source, &destination).await?;
            }
            let cached: Option<String> =
                sqlx::query_scalar("SELECT staging_verification_json FROM sync_work WHERE id=$1")
                    .bind(&work.id)
                    .fetch_one(&state.db)
                    .await?;
            let cached: Option<files::FileVerification> =
                cached.as_deref().map(serde_json::from_str).transpose()?;
            let wanted = desired
                .sha256
                .clone()
                .ok_or_else(|| AppError::internal("copy has no checksum"))?;
            let file = destination.clone();
            let proof = tokio::task::spawn_blocking(move || -> AppResult<_> {
                let metadata = std::fs::symlink_metadata(&file)?;
                if let Some(proof) = cached.filter(|proof| proof.matches(&metadata, &wanted)) {
                    return Ok(proof);
                }
                if !metadata.is_file() || metadata.file_type().is_symlink() {
                    return Err(AppError::invalid_location(
                        "upload staging is not a regular file",
                    ));
                }
                let sha256 = files::sha256_file(&file)?;
                let after = std::fs::symlink_metadata(&file)?;
                if files::FileStamp::read(&metadata) != files::FileStamp::read(&after) {
                    return Err(AppError::conflict(
                        "staging_changed",
                        "upload staging changed during verification",
                    ));
                }
                Ok(files::FileVerification {
                    stamp: files::FileStamp::read(&after),
                    sha256,
                    verified_at: db::now(),
                })
            })
            .await
            .map_err(AppError::internal)??;
            if Some(&proof.sha256) != desired.sha256.as_ref() {
                quarantine(&destination).await?;
                return Err(AppError::conflict(
                    "checksum_mismatch",
                    "download checksum failed; unverified staging was retained separately",
                ));
            }
            sqlx::query("UPDATE sync_work SET staging_verification_json=$1 WHERE id=$2")
                .bind(serde_json::to_string(&proof)?)
                .bind(&work.id)
                .execute(&state.db)
                .await?;
            upload = Some(id.clone());
            OperationAction::PublishUpload { upload_id: id }
        }
        "mkdir" => OperationAction::CreateFolder {
            target: share.location(&work.rel_path)?,
        },
        "move" => OperationAction::Move {
            source: share.location(&work.source_path)?,
            target: share.location(&work.rel_path)?,
            expected_revision: Some(files::revision(&std::fs::metadata(
                root.abs(&share.root_rel(&work.source_path)?)?,
            )?)),
        },
        "delete"
            if work
                .expected()?
                .is_some_and(|entry| entry.kind == Kind::Directory) =>
        {
            OperationAction::TrashFolder {
                source: share.location(&work.rel_path)?,
                expected_entries: Some(Vec::new()),
            }
        }
        "delete" => OperationAction::Trash {
            source: share.location(&work.rel_path)?,
            expected_revision: Some(files::revision(&std::fs::metadata(
                root.abs(&share.root_rel(&work.rel_path)?)?,
            )?)),
        },
        _ => return Err(AppError::internal("unknown materialization kind")),
    };
    let request = OperationRequest {
        idempotency_key: format!("sync:{}", work.id),
        label: Some(work.rel_path.clone()),
        actions: vec![action],
        allow_owner_transfer: false,
        allow_partial: false,
    };
    let _gate = state.replication_operation_lock.lock_scoped().await;
    context(state, work).await?;
    verify_expected(state, work, share, root, false).await?;
    let mut tx = state.db.begin().await?;
    let accepted = ops::insert_in(&mut tx, &principal, &request, upload.as_deref()).await?;
    sqlx::query("UPDATE sync_work SET operation_id=$1,phase='publishing',updated_at=$2,error=NULL WHERE id=$3")
        .bind(&accepted.operation_id).bind(db::now()).bind(&work.id).execute(&mut *tx).await?;
    tx.commit().await?;
    ops::announce_queued(state, &accepted);
    state.emit(ServerEvent::SyncChanged);
    Ok(())
}

async fn complete(
    state: &AppState,
    work: &Work,
    share: &Share,
    root: &Root,
    verified: &[(ism_core::dto::Location, files::FileVerification)],
) -> AppResult<()> {
    let desired = work.desired()?;
    let location = share.location(&work.rel_path)?;
    let proof = verified
        .iter()
        .find(|(at, _)| at == &location)
        .map(|(_, proof)| proof);
    let cached: Option<files::FileVerification> = if proof.is_none() {
        let raw: Option<Option<String>> = sqlx::query_scalar(
            "SELECT verification_json FROM sync_files WHERE share_id=$1 AND rel_path=$2",
        )
        .bind(&share.id)
        .bind(&work.rel_path)
        .fetch_optional(&state.db)
        .await?;
        raw.flatten()
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?
    } else {
        None
    };
    let cached = cached.filter(|proof| {
        db::parse_ts(&proof.verified_at).is_some_and(|at| {
            let age = chrono::Utc::now().signed_duration_since(at).num_seconds();
            age >= 0 && age < i64::try_from(state.config.verify_interval_secs).unwrap_or(i64::MAX)
        })
    });
    let actual = inventory::observe(
        root,
        share,
        &work.rel_path,
        Some(&desired),
        true,
        proof.or(cached.as_ref()),
        None,
    )
    .await?;
    if !(desired.deleted && actual.is_none()
        || actual
            .as_ref()
            .is_some_and(|found| found.entry.same_content(&desired)))
    {
        return Err(AppError::conflict(
            "postcondition_failed",
            "final library state does not match the desired revision",
        ));
    }
    let _gate = state.replication_operation_lock.lock_scoped().await;
    context(state, work).await?;
    let path = root.abs(&share.root_rel(&work.rel_path)?)?;
    let current = match std::fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.file_type().is_symlink() => {
            Some(files::FileStamp::read(&metadata))
        }
        Ok(_) => return Err(AppError::invalid_location("publication became a symlink")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    if current.as_ref() != actual.as_ref().map(|found| &found.stamp) {
        return Err(AppError::conflict(
            "postcondition_failed",
            "library changed before recording the verified revision",
        ));
    }
    if work.kind == "move" {
        let source = root.abs(&share.root_rel(&work.source_path)?)?;
        match std::fs::symlink_metadata(source) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => {
                return Err(AppError::conflict(
                    "postcondition_failed",
                    "move source reappeared before recording the verified revision",
                ));
            }
        }
    }
    let mut tx = db::begin_write(&state.db, &format!("inventory:{}", share.id)).await?;
    let mut saved = desired.clone();
    if let Some(previous) = inventory::get(state, &share.id, &work.rel_path).await? {
        saved.vv.merge(&previous.vv);
    }
    if let Some(actual) = &actual {
        saved.mtime_ns = actual.entry.mtime_ns;
    }
    inventory::put_in(&mut tx, &share.id, &saved, 0).await?;
    sqlx::query("UPDATE sync_files SET verification_json=$1 WHERE share_id=$2 AND rel_path=$3")
        .bind(
            actual
                .as_ref()
                .and_then(|found| found.verification.as_ref())
                .map(serde_json::to_string)
                .transpose()?,
        )
        .bind(&share.id)
        .bind(&work.rel_path)
        .execute(&mut *tx)
        .await?;
    if work.kind == "move" {
        let mut deleted = desired;
        deleted.path = work.source_path.clone();
        deleted.deleted = true;
        deleted.move_from = None;
        deleted.move_to = Some(work.rel_path.clone());
        inventory::put_in(&mut tx, &share.id, &deleted, 0).await?;
    }
    sqlx::query(
        "UPDATE sync_work SET phase='complete',error=NULL,updated_at=$1,finished_at=$1 WHERE id=$2",
    )
    .bind(db::now())
    .bind(&work.id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    state.announce_replication();
    state.emit(ServerEvent::SyncChanged);
    Ok(())
}

pub(super) async fn execute(state: &AppState, id: &str) -> AppResult<()> {
    let work = load(state, id).await?;
    let (share, root) = context(state, &work).await?;
    if let Some(operation) = &work.operation_id {
        let (operation_state, _) = ops::load(state, operation).await?;
        use ism_core::dto::OperationStatus;
        match operation_state.status {
            OperationStatus::Completed => {
                set_phase(state, &work.id, "verifying").await?;
                let verified = ops::exec::verify_completed(state, operation).await?;
                return complete(state, &work, &share, &root, &verified).await;
            }
            OperationStatus::RecoveryRequired | OperationStatus::Partial => {
                if ops::exec::recover_bookkeeping(state, operation).await? {
                    let verified = ops::exec::verify_completed(state, operation).await?;
                    return complete(state, &work, &share, &root, &verified).await;
                }
                return Err(AppError::conflict(
                    "operation_unverified",
                    "interrupted publication has not passed verification",
                ));
            }
            OperationStatus::Failed => {
                if ops::exec::recover_bookkeeping(state, operation).await? {
                    let verified = ops::exec::verify_completed(state, operation).await?;
                    return complete(state, &work, &share, &root, &verified).await;
                }
                verify_expected(state, &work, &share, &root, false).await?;
                if ops::exec::retry_untouched(state, operation).await? {
                    return Ok(());
                }
                return Err(AppError::conflict(
                    "operation_unverified",
                    "publication requires verified recovery",
                ));
            }
            OperationStatus::Cancelled => {
                return Err(AppError::conflict(
                    "operation_cancelled",
                    "publication was cancelled; its effects require review",
                ));
            }
            _ => return Ok(()),
        }
    }
    let desired = work.desired()?;
    let actual = inventory::observed(
        &root,
        &share,
        &work.rel_path,
        work.expected()?.as_ref(),
        false,
    )
    .await?;
    if (desired.deleted && actual.is_none())
        || actual
            .as_ref()
            .is_some_and(|actual| actual.same_content(&desired))
    {
        return complete(state, &work, &share, &root, &[]).await;
    }
    if work.kind == "adopt" {
        return Err(AppError::conflict(
            "adoption_changed",
            "local content changed before version adoption",
        ));
    }
    if !ensure_parent(state, &work, &share, &root).await? {
        return Ok(());
    }
    verify_expected(state, &work, &share, &root, false).await?;
    if work.kind == "copy" {
        if !work.source_local && !allowed(state, &share.id, &work.peer_id).await? {
            return Err(AppError::conflict(
                "outside_hours",
                "file transfer is waiting for allowed hours",
            ));
        }
        set_phase(state, &work.id, "downloading").await?;
        let existing = if let Some(upload) = &work.upload_id {
            let candidate = ops::plan::staging_dir(&root, upload)?.join("0");
            tokio::fs::try_exists(&candidate)
                .await?
                .then_some(candidate)
        } else {
            None
        };
        let staged = match existing {
            Some(path) => path,
            None => download(state, &work, &share, &root).await?,
        };
        submit(state, &work, &share, &root, Some(staged)).await
    } else {
        submit(state, &work, &share, &root, None).await
    }
}

async fn wait(state: &AppState, id: &str, error: &AppError) -> AppResult<()> {
    if matches!(
        error.code(),
        "target_changed"
            | "mapping_changed"
            | "adoption_changed"
            | "source_changed"
            | "share_disabled"
    ) {
        let work = load(state, id).await?;
        let untouched = match &work.operation_id {
            None => true,
            Some(operation) => ops::exec::retire_untouched(state, operation).await?,
        };
        if untouched {
            sqlx::query(
                "WITH RECURSIVE obsolete(id) AS (
                    SELECT id FROM sync_work WHERE id=$1
                    UNION ALL
                    SELECT w.id FROM sync_work w JOIN obsolete d ON w.depends_on=d.id
                    WHERE w.operation_id IS NULL AND w.phase NOT IN ('complete','superseded')
                )
                UPDATE sync_work SET phase='superseded',error=$2,updated_at=$3,finished_at=$3
                WHERE id IN (SELECT id FROM obsolete) AND phase NOT IN ('complete','superseded')",
            )
            .bind(id)
            .bind(error.message())
            .bind(db::now())
            .execute(&state.db)
            .await?;
            state.share_wake.notify_one();
            state.announce_replication();
            return Ok(());
        }
    }
    let decision = matches!(error.code(), "parent_type" | "operation_cancelled");
    let next = db::ts(chrono::Utc::now() + chrono::Duration::seconds(15));
    sqlx::query(
        "UPDATE sync_work SET phase=CASE WHEN $1 THEN 'decision' ELSE 'waiting' END,
            error=$2,next_attempt_at=$3,attempts=attempts+1,updated_at=$4 WHERE id=$5 AND phase NOT IN ('complete','superseded')",
    ).bind(decision).bind(crate::error::redact(error.message())).bind(next).bind(db::now()).bind(id)
        .execute(&state.db).await?;
    if state
        .wait_logs
        .take_report(id, error.message(), None, Some(decision))
    {
        tracing::warn!(work=%id,code=%error.code(),error=%error.message(),"sync work deferred; independent work remains eligible");
    }
    state.emit(ServerEvent::SyncChanged);
    Ok(())
}

pub async fn retry(state: &AppState, id: &str) -> AppResult<()> {
    let work = load(state, id).await?;
    if matches!(work.phase.as_str(), "complete" | "superseded") {
        return Err(AppError::conflict(
            "work_finished",
            "this work has already finished",
        ));
    }
    if work.phase == "decision" {
        return Err(AppError::conflict(
            "decision_required",
            "choose a version instead of retrying a content decision",
        ));
    }
    sqlx::query("UPDATE sync_work SET next_attempt_at=$1,error=NULL WHERE id=$2")
        .bind(db::now())
        .bind(id)
        .execute(&state.db)
        .await?;
    state.sync_wake.notify_one();
    Ok(())
}

pub async fn decide(state: &AppState, id: &str, resolution: ConflictResolution) -> AppResult<()> {
    if resolution == ConflictResolution::Skip {
        return Err(AppError::conflict(
            "cannot_skip",
            "a version decision cannot discard unverified work",
        ));
    }
    let _gate = state.replication_operation_lock.lock_scoped().await;
    let work = load(state, id).await?;
    if work.phase != "decision" || work.operation_id.is_some() {
        return Err(AppError::conflict(
            "decision_changed",
            "this decision is no longer available",
        ));
    }
    let (share, root) = context(state, &work).await?;
    verify_expected(state, &work, &share, &root, true).await?;
    let local = work.expected()?;
    let remote = work.desired()?;
    if local
        .as_ref()
        .is_some_and(|entry| !entry.deleted && !remote.deleted && entry.kind != remote.kind)
    {
        return Err(AppError::conflict(
            "layout_decision",
            "separate incompatible file and directory layouts with managed moves before reconciling",
        ));
    }
    let mut chosen = match resolution {
        ConflictResolution::KeepRemote => remote.clone(),
        ConflictResolution::KeepLocal => local
            .clone()
            .ok_or_else(|| AppError::conflict("local_missing", "local version is not available"))?,
        ConflictResolution::KeepBoth => {
            if let Some(local) = &local {
                if remote.deleted && !local.deleted {
                    local.clone()
                } else if !remote.deleted && local.deleted {
                    remote.clone()
                } else {
                    return Err(AppError::conflict(
                        "layout_decision",
                        "move one competing layout to a separate folder using managed operations, then compare again",
                    ));
                }
            } else {
                remote.clone()
            }
        }
        ConflictResolution::Skip => unreachable!(),
    };
    if let Some(local) = &local {
        chosen.vv.merge(&local.vv);
    }
    chosen.vv.merge(&remote.vv);
    chosen.move_from = None;
    chosen.move_to = None;
    chosen.move_vv = None;
    let peer = net::peer(state, &work.peer_id).await?;
    let local_choice = local
        .as_ref()
        .is_some_and(|entry| entry.same_content(&chosen));
    reconcile::enqueue(
        state,
        &peer,
        &share,
        reconcile::Intent {
            kind: if local_choice {
                "adopt"
            } else if chosen.deleted {
                "delete"
            } else if chosen.kind == Kind::Directory {
                "mkdir"
            } else {
                "copy"
            },
            source: &remote.path,
            local: local_choice,
            desired: &chosen,
            expected: local.as_ref(),
            dependency: None,
        },
    )
    .await?;
    sqlx::query("UPDATE sync_work SET phase='superseded',finished_at=$1,updated_at=$1 WHERE id=$2 AND phase='decision'")
        .bind(db::now()).bind(id).execute(&state.db).await?;
    state.sync_wake.notify_waiters();
    Ok(())
}

pub async fn run(state: AppState) {
    if let Err(error) = sqlx::query(
        "UPDATE sync_work SET phase=CASE WHEN operation_id IS NULL THEN 'queued' ELSE phase END,
        next_attempt_at=$1 WHERE phase NOT IN ('complete','superseded','decision')",
    )
    .bind(db::now())
    .execute(&state.db)
    .await
    {
        tracing::error!(%error,"cannot reclaim sync work after restart");
        return;
    }
    let mut tasks = tokio::task::JoinSet::new();
    let mut active = HashMap::<tokio::task::Id, (String, i32)>::new();
    loop {
        state.wait_logs.expire();
        let running: Vec<String> = active.values().map(|(id, _)| id.clone()).collect();
        let ids:Result<Vec<(String,i32)>,sqlx::Error>=sqlx::query_as(
                "WITH eligible AS (
                    SELECT w.*,CASE WHEN w.operation_id IS NOT NULL THEN 1
                        WHEN w.kind='copy' THEN 0 ELSE 2 END AS execution_lane
                    FROM sync_work w LEFT JOIN operations o ON o.id=w.operation_id
                    WHERE w.phase NOT IN ('complete','superseded','decision')
                    AND w.next_attempt_at<=$1
                    AND NOT (w.id=ANY($2))
                    AND (o.id IS NULL OR o.status NOT IN ('queued','running','waiting_maintenance'))
                    AND (w.depends_on IS NULL OR EXISTS(SELECT 1 FROM sync_work d WHERE d.id=w.depends_on AND d.phase='complete'))
                ), ranked AS (
                    SELECT id,execution_lane,updated_at,peer_id,
                        row_number() OVER(PARTITION BY execution_lane,peer_id ORDER BY updated_at,id) AS position
                    FROM eligible
                ) SELECT id,execution_lane FROM ranked
                  WHERE position<=128 ORDER BY position,updated_at,peer_id,id LIMIT 512",
            ).bind(db::now()).bind(&running).fetch_all(&state.db).await;
        match ids {
            Ok(ids) => {
                for (id, lane) in ids {
                    let capacity = match lane {
                        1 => state.config.peer_transfer_concurrency.clamp(1, 4),
                        2 => state.config.peer_transfer_concurrency.clamp(1, 2),
                        _ => state.config.peer_transfer_concurrency.max(1),
                    };
                    if active
                        .values()
                        .filter(|(_, active_lane)| *active_lane == lane)
                        .count()
                        >= capacity
                    {
                        continue;
                    }
                    let claim=sqlx::query("UPDATE sync_work SET next_attempt_at=$1 WHERE id=$2 AND next_attempt_at<=$3")
                            .bind(db::ts(chrono::Utc::now()+chrono::Duration::minutes(5))).bind(&id).bind(db::now())
                            .execute(&state.db).await;
                    match claim {
                        Ok(result) if result.rows_affected() == 1 => {
                            let state = state.clone();
                            let item = id.clone();
                            let handle=tasks.spawn(async move{
                                    if let Err(error)=execute(&state,&item).await
                                        && let Err(save)=wait(&state,&item,&error).await{
                                            tracing::error!(work=%item,error=%save.message(),"cannot persist sync retry");
                                        }
                                    if let Err(error)=sqlx::query("UPDATE sync_work SET next_attempt_at=$1 WHERE id=$2
                                        AND error IS NULL AND phase NOT IN ('complete','superseded','decision')")
                                        .bind(db::ts(chrono::Utc::now()+chrono::Duration::seconds(2))).bind(&item)
                                        .execute(&state.db).await{tracing::error!(work=%item,%error,"cannot schedule sync recheck");}
                                });
                            active.insert(handle.id(), (id, lane));
                        }
                        Ok(_) => {}
                        Err(error) => tracing::error!(%error,"cannot claim sync work"),
                    }
                }
            }
            Err(error) => tracing::error!(%error,"cannot enumerate runnable sync work"),
        }
        tokio::select! {
            Some(result)=tasks.join_next_with_id(),if !tasks.is_empty()=>{
                match result{
                    Ok((task,()))=>{active.remove(&task);}
                    Err(error)=>{
                        if let Some((id,_))=active.remove(&error.id()){
                            let failure=AppError::conflict("worker_interrupted","sync worker stopped; its durable state will be rechecked");
                            if let Err(save)=wait(&state,&id,&failure).await{tracing::error!(%save,"cannot recover stopped sync worker");}
                        }
                        tracing::error!(%error,"sync worker failed");
                    }
                }
            }
            ()=state.sync_wake.notified()=>{},
            ()=tokio::time::sleep(Duration::from_secs(1))=>{},
        }
    }
}
