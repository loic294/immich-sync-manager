//! Observed state, complete-scan deletion evidence, and revision-fenced inventory pages.

use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

use axum::http::HeaderMap;
use axum::response::Response;
use ism_core::version::VersionVector;
use serde::{Deserialize, Serialize};

use super::{Entry, Kind, LocalChange, Share, net};
use crate::db;
use crate::error::{AppError, AppResult};
use crate::files::{self, Root};
use crate::state::{AppState, ServerEvent};

const PAGE: i64 = 500;
const BATCH: usize = 8;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    pub generation: i64,
    pub ready: bool,
    pub entries: Vec<Entry>,
    pub next: Option<String>,
}

pub async fn get(state: &AppState, share: &str, path: &str) -> AppResult<Option<Entry>> {
    let raw: Option<String> =
        sqlx::query_scalar("SELECT entry_json FROM sync_files WHERE share_id=$1 AND rel_path=$2")
            .bind(share)
            .bind(path)
            .fetch_optional(&state.db)
            .await?;
    raw.map(|raw| serde_json::from_str(&raw).map_err(AppError::from))
        .transpose()
}

pub(crate) async fn require_binding(state: &AppState, share: &Share) -> AppResult<()> {
    let saved: Option<Option<String>> =
        sqlx::query_scalar("SELECT mapping_json FROM sync_scans WHERE share_id=$1")
            .bind(&share.id)
            .fetch_optional(&state.db)
            .await?;
    if saved.flatten().as_deref()
        != Some(
            super::reconcile::inventory_mapping(state, share)
                .await?
                .as_str(),
        )
    {
        return Err(AppError::conflict(
            "inventory_pending",
            "the current root binding needs a fresh inventory baseline",
        ));
    }
    Ok(())
}

pub(crate) async fn put_in(
    conn: &mut sqlx::PgConnection,
    share: &str,
    entry: &Entry,
    seen: i64,
) -> AppResult<()> {
    db::lock_scope(conn, &format!("inventory:{share}")).await?;
    entry
        .validate()
        .map_err(|message| AppError::conflict("invalid_inventory", message))?;
    let changed = sqlx::query(
        "INSERT INTO sync_files(share_id,rel_path,entry_json,generation) VALUES($1,$2,$3,$4)
         ON CONFLICT(share_id,rel_path) DO UPDATE SET entry_json=excluded.entry_json,generation=excluded.generation
         WHERE sync_files.entry_json IS DISTINCT FROM excluded.entry_json",
    ).bind(share).bind(&entry.path).bind(serde_json::to_string(entry)?).bind(seen)
        .execute(&mut *conn).await?;
    if changed.rows_affected() != 0 {
        let revision: i64 = sqlx::query_scalar(
            "INSERT INTO sync_scans(share_id,generation,ready,updated_at) VALUES($1,1,FALSE,$2)
             ON CONFLICT(share_id) DO UPDATE SET generation=sync_scans.generation+1,updated_at=excluded.updated_at
             RETURNING generation",
        ).bind(share).bind(db::now()).fetch_one(&mut *conn).await?;
        sqlx::query("UPDATE sync_inventory_versions SET valid_until=$1 WHERE share_id=$2 AND rel_path=$3 AND valid_until IS NULL")
            .bind(revision).bind(share).bind(&entry.path).execute(&mut *conn).await?;
        sqlx::query("INSERT INTO sync_inventory_versions(share_id,rel_path,revision,entry_json,recorded_at) VALUES($1,$2,$3,$4,$5)")
            .bind(share).bind(&entry.path).bind(revision).bind(serde_json::to_string(entry)?)
            .bind(db::now()).execute(&mut *conn).await?;
    }
    sqlx::query(
        "UPDATE sync_files SET generation=$1,eligible=TRUE WHERE share_id=$2 AND rel_path=$3 AND (generation!=$1 OR NOT eligible)",
    )
    .bind(seen)
    .bind(share)
    .bind(&entry.path)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub(crate) async fn put(state: &AppState, share: &str, entry: &Entry) -> AppResult<()> {
    let mut tx = db::begin_write(&state.db, &format!("inventory:{share}")).await?;
    put_in(&mut tx, share, entry, 0).await?;
    tx.commit().await?;
    state.announce_replication();
    Ok(())
}

fn increment(entry: &mut Entry, instance: &str) -> AppResult<()> {
    if entry.vv.get(instance) >= u64::MAX - 1 {
        return Err(AppError::conflict(
            "version_exhausted",
            "file version counter is exhausted",
        ));
    }
    entry.vv.increment(instance);
    Ok(())
}

async fn origin(state: &AppState, share: &str) -> AppResult<String> {
    let epoch:String=sqlx::query_scalar(
        "INSERT INTO sync_scans(share_id,epoch,updated_at) VALUES($1,$2,$3)
         ON CONFLICT(share_id) DO UPDATE SET epoch=CASE WHEN sync_scans.epoch='' THEN excluded.epoch ELSE sync_scans.epoch END
         RETURNING epoch",
    ).bind(share).bind(crate::crypto::new_id("epoch")).bind(db::now()).fetch_one(&state.db).await?;
    Ok(format!("{}:{epoch}", state.instance_id))
}

pub(crate) async fn observed(
    root: &Root,
    share: &Share,
    path: &str,
    previous: Option<&Entry>,
    force_hash: bool,
) -> AppResult<Option<Entry>> {
    Ok(observe(root, share, path, previous, force_hash, None, None)
        .await?
        .map(|found| found.entry))
}

pub(crate) struct Observation {
    pub entry: Entry,
    pub stamp: files::FileStamp,
    pub verification: Option<files::FileVerification>,
}

#[derive(Clone)]
pub(crate) struct ScanProgress {
    reporter: crate::activity::Reporter,
    visited: u64,
    verified: u64,
    bytes: Arc<AtomicU64>,
    reads: Arc<tokio::sync::Semaphore>,
}

pub(crate) async fn observe(
    root: &Root,
    share: &Share,
    path: &str,
    previous: Option<&Entry>,
    force_hash: bool,
    verified: Option<&files::FileVerification>,
    progress: Option<&ScanProgress>,
) -> AppResult<Option<Observation>> {
    let root = root.clone();
    let relative = share.root_rel(path)?;
    let path = path.to_owned();
    let previous = previous.cloned();
    let verified = verified.cloned();
    let progress = progress.cloned();
    let permit = if let Some(progress) = &progress {
        let admission = progress.reads.clone().acquire_owned();
        tokio::pin!(admission);
        let permit = tokio::select! {
            permit = &mut admission => permit,
            () = tokio::time::sleep(Duration::from_secs(1)) => {
                progress.reporter.waiting("Waiting for inventory I/O capacity");
                admission.await
            }
        }
        .map_err(AppError::internal)?;
        progress
            .reporter
            .phase(&format!("Enumerating and verifying: {path}"));
        Some(permit)
    } else {
        None
    };
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        root.ensure_available()?;
        let absolute = root.abs(&relative)?;
        let before = match std::fs::symlink_metadata(&absolute) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(AppError::from(error)),
        };
        let kind = if before.is_file() {
            Kind::File
        } else if before.is_dir() {
            Kind::Directory
        } else {
            return Err(AppError::invalid_location(
                "inventory contains a symlink or special file",
            ));
        };
        let size = if kind == Kind::File { before.len() } else { 0 };
        let mtime_ns = if kind == Kind::File {
            files::mtime_ns(&before)
        } else {
            0
        };
        let cached = verified.filter(|proof| {
            proof.matches(
                &before,
                previous
                    .as_ref()
                    .and_then(|entry| entry.sha256.as_deref())
                    .unwrap_or(""),
            )
        });
        let sha256 = if kind == Kind::Directory {
            None
        } else if let Some(proof) = &cached {
            Some(proof.sha256.clone())
        } else if !force_hash
            && previous.as_ref().is_some_and(|entry| {
                !entry.deleted
                    && entry.kind == kind
                    && entry.size == size
                    && entry.mtime_ns == mtime_ns
            })
        {
            previous.as_ref().and_then(|entry| entry.sha256.clone())
        } else {
            let mut last = std::time::Instant::now();
            let mut reported = 0;
            let sha256 = files::sha256_reporting(&absolute, |done| {
                if let Some(progress) = &progress {
                    progress.bytes.fetch_add(done - reported, Ordering::Relaxed);
                    reported = done;
                    if last.elapsed() >= Duration::from_millis(250) {
                        progress.reporter.inventory_progress(
                            progress.visited,
                            progress.verified,
                            progress.bytes.load(Ordering::Relaxed),
                            &path,
                        );
                        last = std::time::Instant::now();
                    }
                }
            })?;
            Some(sha256)
        };
        let after = std::fs::symlink_metadata(&absolute)?;
        let stamp = files::FileStamp::read(&after);
        if files::FileStamp::read(&before) != stamp || after.file_type().is_symlink() {
            return Err(AppError::conflict(
                "file_changing",
                "file changed while inventory was being verified",
            ));
        }
        let verification = sha256.as_ref().map(|sha256| files::FileVerification {
            stamp: stamp.clone(),
            sha256: sha256.clone(),
            verified_at: cached
                .as_ref()
                .map_or_else(db::now, |proof| proof.verified_at.clone()),
        });
        Ok(Some(Observation {
            stamp,
            verification,
            entry: Entry {
                path,
                kind,
                sha256,
                size,
                mtime_ns,
                deleted: false,
                vv: VersionVector::default(),
                move_from: None,
                move_to: None,
                move_vv: None,
            },
        }))
    })
    .await
    .map_err(AppError::internal)?
}

async fn authorized_share(state: &AppState, peer: &net::Peer, name: &str) -> AppResult<Share> {
    super::shares(state)
        .await?
        .into_iter()
        .find(|share| share.name == name && share.includes(&peer.id))
        .ok_or_else(|| AppError::not_found("shared folder not found"))
}

pub async fn page(
    state: &AppState,
    peer: &net::Peer,
    share_name: &str,
    after: Option<&str>,
    generation: Option<i64>,
) -> AppResult<Page> {
    let share = authorized_share(state, peer, share_name).await?;
    require_binding(state, &share).await?;
    if let Some(after) = after {
        files::parse_rel(after)?;
        if generation.is_none() {
            return Err(AppError::bad_request(
                "inventory_cursor",
                "a continuation requires its inventory generation",
            ));
        }
    }
    let mut tx = db::begin_write(&state.db, &format!("inventory:{}", share.id)).await?;
    let current: Option<(i64, bool)> =
        sqlx::query_as("SELECT generation,ready FROM sync_scans WHERE share_id=$1")
            .bind(&share.id)
            .fetch_optional(&mut *tx)
            .await?;
    let (current, ready) = current.ok_or_else(|| {
        AppError::conflict("inventory_pending", "initial inventory has not started")
    })?;
    let expires = db::ts(chrono::Utc::now() + chrono::Duration::minutes(15));
    let generation = if let Some(generation) = generation {
        let pinned=sqlx::query("UPDATE sync_inventory_readers SET expires_at=$1 WHERE peer_id=$2 AND share_id=$3 AND generation=$4 AND expires_at>$5")
            .bind(&expires).bind(&peer.id).bind(&share.id).bind(generation).bind(db::now())
            .execute(&mut *tx).await?;
        if pinned.rows_affected() != 1 {
            return Err(AppError::conflict(
                "inventory_expired",
                "inventory cursor expired; restart this comparison",
            ));
        }
        generation
    } else {
        sqlx::query("INSERT INTO sync_inventory_readers(peer_id,share_id,generation,expires_at) VALUES($1,$2,$3,$4)
                    ON CONFLICT(peer_id,share_id) DO UPDATE SET generation=excluded.generation,expires_at=excluded.expires_at")
            .bind(&peer.id).bind(&share.id).bind(current).bind(expires).execute(&mut *tx).await?;
        current
    };
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT entry_json FROM sync_inventory_versions WHERE share_id=$1 AND rel_path>$2 COLLATE \"C\"
         AND revision<=$3 AND (valid_until IS NULL OR valid_until>$3)
         ORDER BY rel_path LIMIT $4",
    ).bind(&share.id).bind(after.unwrap_or("")).bind(generation).bind(PAGE+1).fetch_all(&mut *tx).await?;
    tx.commit().await?;
    let more = rows.len() > PAGE as usize;
    let scanned: Vec<Entry> = rows
        .into_iter()
        .take(PAGE as usize)
        .map(|raw| serde_json::from_str(&raw).map_err(AppError::from))
        .collect::<AppResult<_>>()?;
    let next = if more {
        scanned.last().map(|entry| entry.path.clone())
    } else {
        None
    };
    let entries = scanned
        .into_iter()
        .filter(|entry| !super::excluded_path(&entry.path, &share.junk))
        .collect();
    Ok(Page {
        generation,
        ready,
        entries,
        next,
    })
}

pub async fn content(
    state: &AppState,
    peer: &net::Peer,
    name: &str,
    path: &str,
    sha256: &str,
    headers: &HeaderMap,
) -> AppResult<Response> {
    let share = authorized_share(state, peer, name).await?;
    require_binding(state, &share).await?;
    if !super::work::allowed(state, &share.id, &peer.id).await? {
        return Err(AppError::conflict(
            "outside_hours",
            "file content is outside allowed transfer hours",
        ));
    }
    super::require_stable_share(state, &share, &[path]).await?;
    let entry = get(state, &share.id, path)
        .await?
        .filter(|entry| {
            !entry.deleted && entry.kind == Kind::File && entry.sha256.as_deref() == Some(sha256)
        })
        .ok_or_else(|| {
            AppError::conflict(
                "source_changed",
                "the requested source version is no longer current",
            )
        })?;
    let root = files::root(&state.db, &share.root_id).await?;
    // The receiver verifies the complete checksum before publication. Do not rehash a large
    // file for every range: that turns a resumable transfer into quadratic disk I/O.
    let actual = observed(
        &root,
        &share,
        path,
        Some(&entry),
        entry.size <= 16 * 1024 * 1024,
    )
    .await?
    .filter(|actual| actual.same_content(&entry))
    .ok_or_else(|| {
        AppError::conflict(
            "source_changed",
            "source content changed after it was announced",
        )
    })?;
    if actual.mtime_ns != entry.mtime_ns {
        return Err(AppError::conflict(
            "source_changed",
            "source changed after it was announced",
        ));
    }
    crate::routes::serve_file(
        &root.abs(&share.root_rel(path)?)?,
        headers,
        sha256,
        &[("x-ism-mtime-ns", actual.mtime_ns.to_string())],
    )
    .await
}

async fn scan_batch(
    state: &AppState,
    share: &Share,
    root: &Root,
    paths: &[String],
    generation: i64,
    progress: &mut ScanProgress,
) -> AppResult<()> {
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT rel_path,entry_json,verification_json FROM sync_files WHERE share_id=$1 AND rel_path=ANY($2)",
    )
    .bind(&share.id)
    .bind(paths)
    .fetch_all(&state.db)
    .await?;
    let mut verified = HashMap::new();
    let old: HashMap<String, Entry> = rows
        .into_iter()
        .map(|(path, raw, proof)| {
            if let Some(proof) = proof {
                let proof: files::FileVerification = serde_json::from_str(&proof)?;
                if db::parse_ts(&proof.verified_at).is_some_and(|at| {
                    let age = chrono::Utc::now().signed_duration_since(at).num_seconds();
                    age >= 0
                        && age
                            < i64::try_from(state.config.verify_interval_secs).unwrap_or(i64::MAX)
                }) {
                    verified.insert(path.clone(), proof);
                }
            }
            Ok((path, serde_json::from_str(&raw)?))
        })
        .collect::<AppResult<_>>()?;
    let blocked = super::blocked_footprints(state, share).await?;
    let origin = origin(state, &share.id).await?;
    let mut found_entries = Vec::with_capacity(paths.len());
    for path in paths {
        progress.visited += 1;
        progress
            .reporter
            .phase(&format!("Enumerating and verifying: {path}"));
        progress.reporter.inventory_progress(
            progress.visited,
            progress.verified,
            progress.bytes.load(Ordering::Relaxed),
            path,
        );
        if blocked
            .iter()
            .any(|blocked| crate::ops::footprints::overlaps(blocked, path))
        {
            continue;
        }
        let Some(found) = observe(
            root,
            share,
            path,
            old.get(path),
            true,
            verified.get(path),
            Some(progress),
        )
        .await?
        else {
            continue;
        };
        if found.entry.kind == Kind::File {
            let now = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
            if found.entry.mtime_ns > now.saturating_sub(super::SETTLE_SECS * 1_000_000_000) {
                continue;
            }
            progress.verified += 1;
        }
        found_entries.push((path, found));
    }
    let admission = state.replication_operation_lock.lock_share_scan(&share.id);
    tokio::pin!(admission);
    let _gate = tokio::select! {
        guard = &mut admission => guard,
        () = tokio::time::sleep(Duration::from_secs(1)) => {
            progress.reporter.waiting("Waiting to record verified inventory");
            admission.await
        }
    };
    progress.reporter.phase("Recording verified inventory");
    verify_mapping(state, share, root).await?;
    let blocked = super::blocked_footprints(state, share).await?;
    let current: Vec<(String, String)> = sqlx::query_as(
        "SELECT rel_path,entry_json FROM sync_files WHERE share_id=$1 AND rel_path=ANY($2)",
    )
    .bind(&share.id)
    .bind(paths)
    .fetch_all(&state.db)
    .await?;
    let current: HashMap<String, Entry> = current
        .into_iter()
        .map(|(path, raw)| Ok((path, serde_json::from_str(&raw)?)))
        .collect::<AppResult<_>>()?;
    let mut tx = db::begin_write(&state.db, &format!("inventory:{}", share.id)).await?;
    for (path, observation) in found_entries {
        if blocked
            .iter()
            .any(|blocked| crate::ops::footprints::overlaps(blocked, path))
        {
            continue;
        }
        let previous = current.get(path);
        if previous != old.get(path) {
            continue;
        }
        let mut found = observation.entry;
        let absolute = root.abs(&share.root_rel(path)?)?;
        let metadata = std::fs::symlink_metadata(&absolute)?;
        if metadata.file_type().is_symlink()
            || (found.kind == Kind::File && files::FileStamp::read(&metadata) != observation.stamp)
        {
            return Err(AppError::conflict(
                "file_changing",
                "file changed before inventory publication",
            ));
        }
        if let Some(previous) = previous {
            found.vv = previous.vv.clone();
            if previous.same_content(&found) {
                found.move_from = previous.move_from.clone();
                found.move_to = previous.move_to.clone();
                found.move_vv = previous.move_vv.clone();
            } else {
                increment(&mut found, &origin)?;
            }
        } else {
            increment(&mut found, &origin)?;
        }
        put_in(&mut tx, &share.id, &found, generation).await?;
        sqlx::query("UPDATE sync_files SET verification_json=$1 WHERE share_id=$2 AND rel_path=$3")
            .bind(
                observation
                    .verification
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()?,
            )
            .bind(&share.id)
            .bind(path)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    progress.reporter.phase("Enumerating and verifying");
    progress.reporter.inventory_progress(
        progress.visited,
        progress.verified,
        progress.bytes.load(Ordering::Relaxed),
        paths.last().map_or("", String::as_str),
    );
    state.announce_replication();
    Ok(())
}

async fn verify_mapping(state: &AppState, share: &Share, root: &Root) -> AppResult<()> {
    let current = super::shares(state)
        .await?
        .into_iter()
        .find(|current| current.id == share.id)
        .ok_or_else(|| AppError::conflict("share_changed", "share was removed during its scan"))?;
    let mapped = files::root(&state.db, &share.root_id).await?;
    if !current.enabled
        || current.root_id != share.root_id
        || current.path != share.path
        || mapped.mapping != root.mapping
        || mapped.server_id != root.server_id
        || mapped.library_id != root.library_id
        || !std::sync::Arc::ptr_eq(&state.junk_rules(), &share.junk)
    {
        return Err(AppError::conflict(
            "share_changed",
            "share settings or root mapping changed during its scan",
        ));
    }
    root.ensure_available()
}

pub async fn scan_share(state: &AppState, share: &Share) -> AppResult<()> {
    let result = crate::activity::observe(
        state,
        format!("share-scan:{}", share.id),
        "Shared inventory",
        &share.name,
        Some("/operations"),
        |reporter| async move {
            let mut progress = ScanProgress {
                reporter,
                visited: 0,
                verified: 0,
                bytes: Arc::new(AtomicU64::new(0)),
                reads: state.inventory_reads.clone(),
            };
            progress.reporter.phase("Enumerating and verifying");
            progress.reporter.inventory_progress(0, 0, 0, "");
            scan_share_inner(state, share, &mut progress).await
        },
    )
    .await;
    if let Err(error) = &result {
        sqlx::query(
            "INSERT INTO sync_scans(share_id,generation,ready,error,updated_at) VALUES($1,1,FALSE,$2,$3)
             ON CONFLICT(share_id) DO UPDATE SET ready=FALSE,error=excluded.error,updated_at=excluded.updated_at",
        ).bind(&share.id).bind(crate::error::redact(error.message())).bind(db::now())
            .execute(&state.db).await?;
        state.emit(ServerEvent::SyncChanged);
    }
    result
}

async fn scan_share_inner(
    state: &AppState,
    share: &Share,
    progress: &mut ScanProgress,
) -> AppResult<()> {
    let root = files::root(&state.db, &share.root_id).await?;
    root.ensure_available()?;
    let base = root.abs(&share.path)?;
    if !base.is_dir() {
        return Err(AppError::invalid_location("shared folder is unavailable"));
    }
    let identity = super::reconcile::inventory_mapping(state, share).await?;
    {
        let _gate = state.replication_operation_lock.lock_scoped().await;
        let mut tx = db::begin_write(&state.db, &format!("inventory:{}", share.id)).await?;
        let previous: Option<Option<String>> =
            sqlx::query_scalar("SELECT mapping_json FROM sync_scans WHERE share_id=$1")
                .bind(&share.id)
                .fetch_optional(&mut *tx)
                .await?;
        let remapped = previous
            .flatten()
            .is_some_and(|previous| previous != identity);
        if remapped {
            let publishing: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM sync_work
                WHERE share_id=$1 AND operation_id IS NOT NULL
                AND phase NOT IN ('complete','superseded'))",
            )
            .bind(&share.id)
            .fetch_one(&mut *tx)
            .await?;
            if publishing {
                return Err(AppError::conflict(
                    "mapping_pending_operation",
                    "restore or verify the previous mapping's pending operation before building a new baseline",
                ));
            }
            for table in [
                "sync_files",
                "sync_inventory_versions",
                "sync_inventory_readers",
                "sync_cursors",
            ] {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DELETE FROM {table} WHERE share_id=$1"
                )))
                .bind(&share.id)
                .execute(&mut *tx)
                .await?;
            }
            sqlx::query("UPDATE sync_work SET phase='superseded',finished_at=$1,updated_at=$1
                WHERE share_id=$2 AND operation_id IS NULL AND phase NOT IN ('complete','superseded')")
                .bind(db::now()).bind(&share.id).execute(&mut *tx).await?;
            sqlx::query("UPDATE sync_scans SET epoch=$1,ready=FALSE WHERE share_id=$2")
                .bind(crate::crypto::new_id("epoch"))
                .bind(&share.id)
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query(
            "INSERT INTO sync_scans(share_id,mapping_json,updated_at) VALUES($1,$2,$3)
            ON CONFLICT(share_id) DO UPDATE SET mapping_json=excluded.mapping_json",
        )
        .bind(&share.id)
        .bind(&identity)
        .bind(db::now())
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE sync_scans SET epoch=$1 WHERE share_id=$2 AND epoch=''")
            .bind(crate::crypto::new_id("epoch"))
            .bind(&share.id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
    }
    let generation: i64 = sqlx::query_scalar(
        "INSERT INTO sync_scans(share_id,generation,ready,updated_at) VALUES($1,1,FALSE,$2)
         ON CONFLICT(share_id) DO UPDATE SET generation=sync_scans.generation+1,ready=FALSE,error=NULL,updated_at=excluded.updated_at
         RETURNING generation",
    ).bind(&share.id).bind(db::now()).fetch_one(&state.db).await?;
    let (send, mut receive) = tokio::sync::mpsc::channel::<Result<String, String>>(BATCH);
    let junk = share.junk.clone();
    let walker = tokio::task::spawn_blocking(move || {
        for item in walkdir::WalkDir::new(&base)
            .min_depth(1)
            .into_iter()
            .filter_entry(|entry| {
                entry
                    .path()
                    .strip_prefix(&base)
                    .ok()
                    .and_then(|path| path.to_str())
                    .is_some_and(|path| !super::excluded_path(path, &junk))
            })
        {
            let path = item.map_err(|error| error.to_string()).and_then(|entry| {
                if !entry.file_type().is_dir() && !entry.file_type().is_file() {
                    return Err("shared folder contains a symlink or special file".into());
                }
                entry
                    .path()
                    .strip_prefix(&base)
                    .map_err(|error| error.to_string())?
                    .to_str()
                    .map(|path| path.replace('\\', "/"))
                    .ok_or_else(|| "shared folder contains a non-UTF-8 path".into())
            });
            if send.blocking_send(path).is_err() {
                break;
            }
        }
    });
    let mut failure = None;
    let mut batch = Vec::with_capacity(BATCH);
    while let Some(path) = receive.recv().await {
        match path {
            Ok(path) => batch.push(path),
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
        if batch.len() == BATCH {
            if let Err(error) = scan_batch(state, share, &root, &batch, generation, progress).await
            {
                failure.get_or_insert_with(|| error.message().to_owned());
            }
            batch.clear();
        }
    }
    walker.await.map_err(AppError::internal)?;
    if !batch.is_empty()
        && let Err(error) = scan_batch(state, share, &root, &batch, generation, progress).await
    {
        failure.get_or_insert_with(|| error.message().to_owned());
    }
    if let Some(error) = failure {
        return Err(AppError::conflict("inventory_incomplete", error));
    }
    let mut after = String::new();
    let origin = origin(state, &share.id).await?;
    progress
        .reporter
        .phase("Reconciling complete enumeration and checking missing paths");
    loop {
        let candidates: Vec<(String, String)> = sqlx::query_as(
            "SELECT rel_path,entry_json FROM sync_files WHERE share_id=$1 AND generation!=$2
             AND rel_path>$3 COLLATE \"C\" ORDER BY rel_path LIMIT 500",
        )
        .bind(&share.id)
        .bind(generation)
        .bind(&after)
        .fetch_all(&state.db)
        .await?;
        if candidates.is_empty() {
            break;
        }
        for (path, raw) in candidates {
            after = path.clone();
            if super::excluded_path(&path, &share.junk) {
                sqlx::query("UPDATE sync_files SET eligible=FALSE WHERE share_id=$1 AND rel_path=$2 AND eligible")
                    .bind(&share.id).bind(&path).execute(&state.db).await?;
                continue;
            }
            let mut entry: Entry = serde_json::from_str(&raw)?;
            if entry.deleted {
                continue;
            }
            let _gate = state.replication_operation_lock.lock_scoped().await;
            verify_mapping(state, share, &root).await?;
            if super::blocked_footprints(state, share)
                .await?
                .iter()
                .any(|blocked| crate::ops::footprints::overlaps(blocked, &path))
            {
                continue;
            }
            root.ensure_available()?;
            match std::fs::symlink_metadata(root.abs(&share.root_rel(&path)?)?) {
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            if get(state, &share.id, &path).await?.as_ref() != Some(&entry) {
                continue;
            }
            entry.deleted = true;
            entry.move_from = None;
            entry.move_to = None;
            entry.move_vv = None;
            increment(&mut entry, &origin)?;
            put(state, &share.id, &entry).await?;
        }
    }
    verify_mapping(state, share, &root).await?;
    sqlx::query("UPDATE sync_scans SET ready=TRUE,error=NULL,updated_at=$1 WHERE share_id=$2")
        .bind(db::now())
        .bind(&share.id)
        .execute(&state.db)
        .await?;
    sqlx::query("UPDATE shares SET last_scan_at=$1 WHERE id=$2")
        .bind(db::now())
        .bind(&share.id)
        .execute(&state.db)
        .await?;
    let mut tx = db::begin_write(&state.db, &format!("inventory:{}", share.id)).await?;
    sqlx::query("DELETE FROM sync_inventory_readers WHERE share_id=$1 AND expires_at<=$2")
        .bind(&share.id)
        .bind(db::now())
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "DELETE FROM sync_inventory_versions WHERE share_id=$1 AND valid_until IS NOT NULL
        AND recorded_at<$2 AND valid_until<=COALESCE(
            (SELECT min(generation) FROM sync_inventory_readers WHERE share_id=$1),
            (SELECT generation FROM sync_scans WHERE share_id=$1))",
    )
    .bind(&share.id)
    .bind(db::ts(chrono::Utc::now() - chrono::Duration::hours(24)))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    state.announce_replication();
    state.emit(ServerEvent::SyncChanged);
    Ok(())
}

pub async fn record_operation(
    state: &AppState,
    id: &str,
    changes: &[LocalChange],
) -> AppResult<()> {
    let done: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sync_recorded_operations WHERE operation_id=$1)",
    )
    .bind(id)
    .fetch_one(&state.db)
    .await?;
    if done || changes.is_empty() {
        return Ok(());
    }
    let shares = super::shares(state).await?;
    let mut updates = HashMap::<(String, String), (Entry, bool)>::new();
    for share in shares.iter().filter(|share| share.enabled) {
        let root = files::root(&state.db, &share.root_id).await?;
        match require_binding(state, share).await {
            Ok(()) => {}
            Err(error) if error.code() == "inventory_pending" => {
                tracing::debug!(share=%share.id,"managed change will enter the fresh inventory baseline");
                state
                    .share_changes
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(share.id.clone(), std::time::Instant::now());
                state.share_wake.notify_one();
                continue;
            }
            Err(error) => return Err(error),
        }
        let origin = origin(state, &share.id).await?;
        for change in changes {
            let (at, from, removed, folder) = match change {
                LocalChange::FileMoved { from, to } => (to, Some(from), false, false),
                LocalChange::FolderMoved { from, to } => (to, Some(from), false, true),
                LocalChange::FileTrashed { at } => (at, None, true, false),
                LocalChange::FolderTrashed { at } => (at, None, true, true),
                LocalChange::FolderCreated { at } => (at, None, false, false),
                LocalChange::FileWritten { at } => (at, None, false, false),
            };
            let at_rel = share.rel_of(at);
            let from_rel = from.and_then(|from| share.rel_of(from));
            let prefix = if folder {
                from_rel.as_ref().or(at_rel.as_ref())
            } else {
                None
            };
            let mut paths = HashSet::new();
            if let Some(prefix) = prefix {
                let rows: Vec<String> = sqlx::query_scalar(
                    "SELECT rel_path FROM sync_files WHERE share_id=$1 AND
                     (rel_path=$2 OR starts_with(rel_path,$2 || '/')) ORDER BY rel_path",
                )
                .bind(&share.id)
                .bind(prefix)
                .fetch_all(&state.db)
                .await?;
                paths.extend(rows);
                paths.extend(
                    updates
                        .keys()
                        .filter(|(id, path)| {
                            id == &share.id
                                && (path == prefix || path.starts_with(&format!("{prefix}/")))
                        })
                        .map(|(_, path)| path.clone()),
                );
            }
            if paths.is_empty()
                && let Some(path) = from_rel.as_ref().or(at_rel.as_ref())
            {
                paths.insert(path.clone());
            }
            for old_path in paths {
                let projected = updates.contains_key(&(share.id.clone(), old_path.clone()));
                let old = match updates.get(&(share.id.clone(), old_path.clone())) {
                    Some((entry, _)) => Some(entry.clone()),
                    None => get(state, &share.id, &old_path).await?,
                };
                if folder && old.as_ref().is_some_and(|entry| entry.deleted) {
                    continue;
                }
                let target = match (&from_rel, &at_rel) {
                    (Some(from), Some(to)) => format!("{to}{}", &old_path[from.len()..]),
                    (_, Some(to)) if !folder => to.clone(),
                    _ => old_path.clone(),
                };
                let gone = removed || (from_rel.is_some() && at_rel.is_none());
                let destination = match updates.get(&(share.id.clone(), target.clone())) {
                    Some((entry, _)) => Some(entry.clone()),
                    None => get(state, &share.id, &target).await?,
                };
                let mut next = if gone {
                    let Some(mut entry) = old.clone() else {
                        continue;
                    };
                    entry.deleted = true;
                    entry
                } else {
                    // A later action in this same operation may move or trash this destination.
                    // Project causal state first; read only the final surviving locations.
                    let mut entry = old.clone().unwrap_or_else(|| Entry {
                        path: target.clone(),
                        kind: if folder || matches!(change, LocalChange::FolderCreated { .. }) {
                            Kind::Directory
                        } else {
                            Kind::File
                        },
                        sha256: None,
                        size: 0,
                        mtime_ns: 0,
                        deleted: false,
                        vv: VersionVector::default(),
                        move_from: None,
                        move_to: None,
                        move_vv: None,
                    });
                    entry.path = target.clone();
                    entry.deleted = false;
                    entry
                };
                if let Some(previous) = &old {
                    next.vv = previous.vv.clone();
                }
                if let Some(destination) = destination {
                    next.vv.merge(&destination.vv);
                }
                increment(&mut next, &origin)?;
                next.move_from = None;
                next.move_to = None;
                next.move_vv = None;
                if !gone
                    && old_path != target
                    && let Some(previous) = &old
                {
                    next.move_from = if projected {
                        previous.move_from.clone()
                    } else {
                        None
                    }
                    .or_else(|| Some(old_path.clone()));
                    next.move_vv = if projected {
                        previous.move_vv.clone()
                    } else {
                        None
                    }
                    .or_else(|| Some(previous.vv.clone()));
                    if let Some(origin) = &next.move_from
                        && origin != &old_path
                        && let Some((original, _)) =
                            updates.get_mut(&(share.id.clone(), origin.clone()))
                    {
                        original.move_to = Some(target.clone());
                        original.vv = next.vv.clone();
                    }
                    let mut deleted = previous.clone();
                    deleted.deleted = true;
                    deleted.vv = next.vv.clone();
                    deleted.move_to = Some(target);
                    deleted.move_from = None;
                    deleted.move_vv = Some(previous.vv.clone());
                    updates.insert((share.id.clone(), deleted.path.clone()), (deleted, false));
                }
                updates.insert((share.id.clone(), next.path.clone()), (next, !gone));
            }
        }
        for ((id, path), (entry, read)) in &mut updates {
            if id != &share.id || !*read || entry.deleted {
                continue;
            }
            let found = observed(&root, share, path, None, true)
                .await?
                .ok_or_else(|| {
                    AppError::conflict(
                        "operation_unverified",
                        "completed operation's final destination is missing",
                    )
                })?;
            entry.kind = found.kind;
            entry.sha256 = found.sha256;
            entry.size = found.size;
            entry.mtime_ns = found.mtime_ns;
        }
    }
    let mut tx = db::begin_write(&state.db, &format!("inventory-operation:{id}")).await?;
    let inserted=sqlx::query("INSERT INTO sync_recorded_operations(operation_id,recorded_at) VALUES($1,$2) ON CONFLICT DO NOTHING")
        .bind(id).bind(db::now()).execute(&mut *tx).await?;
    if inserted.rows_affected() != 0 {
        let mut updates: Vec<_> = updates.into_iter().collect();
        updates.sort_by(|a, b| a.0.cmp(&b.0));
        for ((share, _), (entry, _)) in updates {
            put_in(&mut tx, &share, &entry, 0).await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

async fn share_loop(state: AppState, id: String) {
    let mut last = None::<(std::time::Instant, bool)>;
    loop {
        match super::shares(&state).await {
            Ok(shares) => {
                let Some(share) = shares
                    .into_iter()
                    .find(|share| share.id == id && share.enabled)
                else {
                    return;
                };
                let due = {
                    let mut changes = state
                        .share_changes
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let due = changes
                        .get(&id)
                        .is_some_and(|due| *due <= std::time::Instant::now());
                    if due {
                        changes.remove(&id);
                    }
                    due
                };
                if due
                    || last.is_none_or(|(last, successful)| {
                        // Watchers own change-detection schedules. This is a safety pass, not
                        // a second full-root poll every five minutes.
                        last.elapsed()
                            >= Duration::from_secs(if successful {
                                state
                                    .config
                                    .verify_interval_secs
                                    .max(state.config.scan_interval_secs)
                            } else {
                                15
                            })
                    })
                {
                    let result = scan_share(&state, &share).await;
                    if let Err(error) = &result {
                        tracing::warn!(share=%share.name,error=%error.message(),"inventory scan failed; independent shares remain eligible");
                    }
                    last = Some((std::time::Instant::now(), result.is_ok()));
                }
            }
            Err(error) => tracing::error!(error=%error.message(),"cannot reload sync share"),
        }
        tokio::select! {
            ()=state.share_wake.notified()=>{},
            ()=tokio::time::sleep(Duration::from_secs(5))=>{},
        }
    }
}

pub async fn run(state: AppState) {
    let mut tasks = tokio::task::JoinSet::new();
    let mut active = HashMap::<String, tokio::task::AbortHandle>::new();
    loop {
        match super::shares(&state).await {
            Ok(shares) => {
                let enabled: HashSet<_> = shares
                    .into_iter()
                    .filter(|share| share.enabled)
                    .map(|share| share.id)
                    .collect();
                active.retain(|id, handle| {
                    let keep = enabled.contains(id);
                    if !keep {
                        handle.abort();
                    }
                    keep
                });
                for id in enabled {
                    active
                        .entry(id.clone())
                        .or_insert_with(|| tasks.spawn(share_loop(state.clone(), id)));
                }
            }
            Err(error) => {
                tracing::error!(error=%error.message(),"cannot enumerate sync shares")
            }
        }
        tokio::select! {
            Some(result)=tasks.join_next_with_id(),if !tasks.is_empty()=>{
                let task=match result{
                    Ok((task,()))=>task,
                    Err(error)=>{tracing::error!(%error,"inventory worker exited; its share will restart");error.id()}
                };
                active.retain(|_,handle|handle.id()!=task);
            }
            ()=state.share_wake.notified()=>{},
            ()=tokio::time::sleep(Duration::from_secs(5))=>{},
        }
    }
}
