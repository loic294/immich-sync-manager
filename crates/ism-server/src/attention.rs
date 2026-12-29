//! Evidence from current work, local maintenance and actual worker outcomes.

use ism_core::dto::{
    ActivityExample, AttentionCode, AttentionCompleteness, AttentionCoverage, AttentionItem,
    AttentionLevel, AttentionOwner, AttentionSnapshot, AttentionState,
};
use ism_core::schedule::Schedule;
use sqlx::Row;

use crate::admission::{Holder, WAIT_NOTICE_AFTER};
use crate::db;
use crate::error::AppResult;
use crate::state::AppState;

pub async fn snapshot(state: &AppState) -> AppResult<AttentionSnapshot> {
    let observed_at = db::now();
    let name = state.instance_name().await;
    let template = crate::local_evidence::base(state, &name, &observed_at);
    let (mut items, mut warnings) =
        crate::local_evidence::snapshot(state, &name, &observed_at).await?;
    let cutover: Option<(bool, Option<String>, String)> =
        sqlx::query_as("SELECT ready,error,updated_at FROM sync_cutover WHERE singleton=TRUE")
            .fetch_optional(&state.db)
            .await?;
    if cutover.as_ref().is_none_or(|(ready, _, _)| !ready) {
        let mut item = template.clone();
        item.id = "sync-cutover".into();
        item.code = AttentionCode::OperationRecovery;
        item.title = "Fresh sync is waiting for verified cutover".into();
        item.message = "Previous mutations must be verified before fresh sync starts. Old queues and conflict decisions are never replayed.".into();
        if let Some((_, error, at)) = cutover {
            item.observed_at = at;
            if let Some(error) = error {
                item.message
                    .push_str(&format!(" {}", crate::error::redact(&error)));
            }
        }
        item.href = "/operations".into();
        warnings.push(item.message.clone());
        items.push(item);
    }
    for row in sqlx::query(
        "SELECT id,status,handled_at,recovery_resolved,admitted_server_ids_json FROM operations
         WHERE (handled_at IS NULL AND status IN ('failed','partial','recovery_required'))
            OR (NOT recovery_resolved AND (status='recovery_required'
                OR (status='partial' AND admitted_server_ids_json!='[]'))) ORDER BY created_at DESC,id",
    ).fetch_all(&state.db).await? {
        let id: String = row.try_get("id")?;
        let status: String = row.try_get("status")?;
        let unresolved = !row.try_get::<bool, _>("recovery_resolved")?
            && (status == "recovery_required"
                || status == "partial" && row.try_get::<String, _>("admitted_server_ids_json")? != "[]");
        let mut item = template.clone();
        item.id = format!("operation:{id}");
        item.code = if unresolved { AttentionCode::OperationRecovery } else { AttentionCode::OperationFailed };
        item.state = if unresolved { AttentionState::Blocked } else { AttentionState::Failed };
        item.blocks_work = unresolved;
        item.title = if unresolved { "Operation recovery needs review" } else { "An operation failed" }.into();
        item.message = if unresolved {
            "Review the operation and resolve its recovery before affected file changes can continue."
        } else { "Review the failed operation in Operations." }.into();
        item.href = "/operations".into();
        item.operation_id = Some(id);
        item.acknowledged = Some(row.try_get::<Option<String>, _>("handled_at")?.is_some());
        item.unresolved = Some(unresolved);
        items.push(item);
    }
    for wait in state.replication_operation_lock.waiting() {
        let queued: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM operations WHERE id=$1 AND status='queued')",
        )
        .bind(&wait.operation_id)
        .fetch_one(&state.db)
        .await?;
        if !queued || !state.replication_operation_lock.still_waiting(&wait) {
            continue;
        }
        let remaining = WAIT_NOTICE_AFTER.saturating_sub(wait.started.elapsed());
        let mut item = template.clone();
        item.id = format!("operation-gate-wait:{}", wait.operation_id);
        item.code = AttentionCode::OperationGateWait;
        item.state = AttentionState::Waiting;
        item.attention = if remaining.is_zero() {
            AttentionLevel::Notice
        } else {
            AttentionLevel::None
        };
        item.blocks_work = remaining.is_zero();
        item.unresolved = None;
        if !remaining.is_zero() {
            item.recheck_at = Some(db::ts(
                chrono::Utc::now()
                    + chrono::Duration::milliseconds(remaining.as_millis() as i64 + 1),
            ));
        }
        item.title = "Operation waiting".into();
        item.message = match wait.holder {
            Holder::Scan { .. } => "Waiting for a share scan.",
            Holder::Operation { .. } => "Waiting for another operation.",
            Holder::Unknown => "Waiting for other work; the cause is unknown.",
        }
        .into();
        item.href = "/operations".into();
        item.operation_id = Some(wait.operation_id);
        items.push(item);
    }
    items.extend(work_items(state, &template).await?);
    for row in sqlx::query(
        "SELECT s.id,s.name,c.ready,c.error,c.updated_at FROM shares s
         LEFT JOIN sync_scans c ON c.share_id=s.id WHERE s.enabled AND (c.ready IS DISTINCT FROM TRUE OR c.error IS NOT NULL)
         ORDER BY s.id",
    ).fetch_all(&state.db).await? {
        let id: String = row.try_get("id")?;
        let name: String = row.try_get("name")?;
        let error = row.try_get::<Option<String>, _>("error")?.map(|error| crate::error::redact(&error));
        let mut item = template.clone();
        item.id = format!("share-scan:{id}");
        item.code = AttentionCode::ShareScanFailed;
        item.state = if error.is_some() { AttentionState::Failed } else { AttentionState::Waiting };
        item.attention = if error.is_some() { AttentionLevel::ActionRequired } else { AttentionLevel::Notice };
        item.share_id = Some(id);
        item.share_name = Some(name.clone());
        item.title = format!("Shared inventory is not ready: {name}");
        item.message = error.unwrap_or_else(|| "Waiting for a complete inventory scan. Absence from an unfinished inventory never deletes files.".into());
        item.href = "/peers".into();
        if let Some(at) = row.try_get::<Option<String>, _>("updated_at")? { item.observed_at = at; }
        items.push(item);
    }
    let mut coverage = Vec::new();
    for row in sqlx::query("SELECT id,name,status,last_error,last_seen_at FROM peers ORDER BY id")
        .fetch_all(&state.db)
        .await?
    {
        let id: String = row.try_get("id")?;
        let name: String = row.try_get("name")?;
        let status: String = row.try_get("status")?;
        let mut item = template.clone();
        item.id = format!("receiver-unavailable:{id}");
        item.code = AttentionCode::PeerAttentionUnavailable;
        item.state = AttentionState::Unavailable;
        item.attention = AttentionLevel::None;
        item.blocks_work = false;
        item.owner = AttentionOwner::Receiver;
        item.instance_id = None;
        item.instance_name = Some(name.clone());
        item.peer_id = Some(id.clone());
        item.count = 0;
        item.total_count = None;
        item.unresolved = None;
        item.completeness = AttentionCompleteness::Unavailable;
        item.title = format!("Receiver activity unavailable: {name}");
        item.message = "This instance reports incoming work. Open Sync on the receiving instance to inspect outgoing progress and receiver blockers.".into();
        item.href = "/sync".into();
        for code in [
            AttentionCode::ReceiverTransferFailed,
            AttentionCode::MaintenanceBlocked,
            AttentionCode::MaintenanceWaiting,
            AttentionCode::MappingUnavailable,
            AttentionCode::WatcherPaused,
            AttentionCode::LibraryScanFailed,
            AttentionCode::ShareScanFailed,
            AttentionCode::RecoveryDecision,
        ] {
            coverage.push(AttentionCoverage {
                code,
                owner: AttentionOwner::Receiver,
                completeness: AttentionCompleteness::Unavailable,
                peer_id: Some(id.clone()),
            });
        }
        items.push(item);
        warnings.push(format!(
            "Receiver-owned activity for {name} has not been observed."
        ));
        if status != "online" {
            let mut item = template.clone();
            item.id = format!("peer:{id}");
            item.code = if status == "offline" {
                AttentionCode::PeerOffline
            } else {
                AttentionCode::PeerEvidenceUnavailable
            };
            item.state = if status == "offline" {
                AttentionState::Waiting
            } else {
                AttentionState::Unavailable
            };
            item.attention = AttentionLevel::Notice;
            item.blocks_work = false;
            item.unresolved = None;
            item.peer_id = Some(id);
            item.title = format!("Peer connection: {name}");
            item.message = row
                .try_get::<Option<String>, _>("last_error")?
                .map(|error| crate::error::redact(&error))
                .unwrap_or_else(|| "Waiting for the peer connection to be verified.".into());
            item.href = "/peers".into();
            if let Some(at) = row.try_get::<Option<String>, _>("last_seen_at")? {
                item.observed_at = at;
            }
            items.push(item);
        }
    }
    for worker in state.worker_evidence.stopped_workers() {
        use crate::worker_evidence::Kind;
        let pending: i64 = match worker.kind {
            Kind::Operations => sqlx::query_scalar("SELECT COUNT(*) FROM operations WHERE status IN ('queued','running','waiting_maintenance')")
                .fetch_one(&state.db).await?,
            Kind::PeerWorkers => sqlx::query_scalar(
                "SELECT COUNT(*) FROM sync_work WHERE phase NOT IN ('complete','superseded')",
            ).fetch_one(&state.db).await?,
            Kind::Other => 0,
        };
        let mut item = template.clone();
        item.id = format!("worker:{}", worker.name);
        item.code = AttentionCode::WorkerStopped;
        item.state = AttentionState::Failed;
        item.blocks_work = pending > 0;
        item.count = pending.max(1) as u64;
        item.total_count = None;
        item.observed_at = worker.observed_at;
        item.title = format!("{} stopped", worker.name);
        item.message = format!(
            "{}. Review server logs and restart ISM when safe.",
            worker.message
        );
        item.href = "/operations".into();
        items.push(item);
    }
    for code in [
        AttentionCode::OperationRecovery,
        AttentionCode::OperationFailed,
        AttentionCode::OperationGateWait,
        AttentionCode::MaintenanceBlocked,
        AttentionCode::MaintenanceWaiting,
        AttentionCode::MappingUnavailable,
        AttentionCode::WatcherPaused,
        AttentionCode::LibraryScanFailed,
        AttentionCode::ShareScanFailed,
        AttentionCode::PeerOffline,
        AttentionCode::PeerEvidenceUnavailable,
        AttentionCode::TransferBackoff,
        AttentionCode::TransferScheduled,
        AttentionCode::TransferScheduleInvalid,
        AttentionCode::TransferRunning,
        AttentionCode::TransferReady,
        AttentionCode::RecoveryDecision,
        AttentionCode::WorkerStopped,
    ] {
        let maintenance_unknown = matches!(
            code,
            AttentionCode::MaintenanceBlocked | AttentionCode::MaintenanceWaiting
        ) && items.iter().any(|item| {
            item.owner == AttentionOwner::Local
                && item.code == AttentionCode::MaintenanceBlocked
                && item.completeness == AttentionCompleteness::Unavailable
        });
        let completeness = if maintenance_unknown
            || items.iter().any(|item| {
                item.owner == AttentionOwner::Local
                    && item.code == code
                    && item.completeness != AttentionCompleteness::Complete
            }) {
            AttentionCompleteness::Partial
        } else {
            AttentionCompleteness::Complete
        };
        coverage.push(AttentionCoverage {
            code,
            owner: AttentionOwner::Local,
            completeness,
            peer_id: None,
        });
    }
    let completeness = if warnings.is_empty()
        && items
            .iter()
            .all(|item| item.completeness == AttentionCompleteness::Complete)
    {
        AttentionCompleteness::Complete
    } else {
        AttentionCompleteness::Partial
    };
    Ok(AttentionSnapshot {
        observed_at,
        completeness,
        warnings,
        coverage,
        items,
    })
}

async fn work_items(state: &AppState, template: &AttentionItem) -> AppResult<Vec<AttentionItem>> {
    let mut items = Vec::new();
    let now = chrono::Utc::now();
    let schedule = crate::peers::admin::schedule(state).await.and_then(|view| {
        Schedule::new(&view.timezone, &view.windows).map_err(crate::error::AppError::internal)
    });
    let overrides = crate::peers::admin::active_overrides(state).await?;
    let rows = sqlx::query(
        "WITH grouped AS (
            SELECT w.*,COUNT(*) OVER (PARTITION BY w.peer_id,w.share_id,w.phase,w.kind,w.source_local) AS count,
             MIN(w.next_attempt_at) OVER (PARTITION BY w.peer_id,w.share_id,w.phase,w.kind,w.source_local) AS next_at,
             MAX(w.updated_at) OVER (PARTITION BY w.peer_id,w.share_id,w.phase,w.kind,w.source_local) AS observed,
             ROW_NUMBER() OVER (PARTITION BY w.peer_id,w.share_id,w.phase,w.kind,w.source_local ORDER BY w.created_at,w.id) AS place
            FROM sync_work w WHERE w.phase NOT IN ('complete','superseded')
         ) SELECT w.*,s.name AS share_name,p.name AS peer_name FROM grouped w
           LEFT JOIN shares s ON s.id=w.share_id LEFT JOIN peers p ON p.id=w.peer_id
           WHERE w.place<=5 ORDER BY w.peer_id,w.share_id,w.phase,w.kind,w.source_local,w.place",
    ).fetch_all(&state.db).await?;
    for row in rows {
        let peer: String = row.try_get("peer_id")?;
        let share: String = row.try_get("share_id")?;
        let phase: String = row.try_get("phase")?;
        let kind: String = row.try_get("kind")?;
        let source_local: bool = row.try_get("source_local")?;
        let id = format!("sync-work:{peer}:{share}:{phase}:{kind}:{source_local}");
        if items
            .last()
            .is_none_or(|item: &AttentionItem| item.id != id)
        {
            let mut item = template.clone();
            item.id = id;
            item.peer_id = Some(peer.clone());
            item.share_id = Some(share.clone());
            item.share_name = row.try_get("share_name")?;
            item.count = row.try_get::<i64, _>("count")?.max(0) as u64;
            item.total_count = Some(item.count);
            item.observed_at = row.try_get("observed")?;
            item.href = "/sync".into();
            item.unresolved = None;
            item.attention = AttentionLevel::None;
            item.blocks_work = false;
            item.code = AttentionCode::TransferReady;
            item.state = AttentionState::Ready;
            item.title = "Incoming sync work is queued".into();
            item.message = "Waiting for the receiver worker to verify and apply this work.".into();
            match phase.as_str() {
                "decision" => {
                    item.code = AttentionCode::RecoveryDecision;
                    item.state = AttentionState::Blocked;
                    item.attention = AttentionLevel::ActionRequired;
                    item.blocks_work = true;
                    item.unresolved = Some(true);
                    item.title = "Incoming sync needs a decision".into();
                    item.message = "Review the affected item in Sync. No file mutation is performed until an explicit decision is made.".into();
                }
                "waiting" => {
                    item.code = AttentionCode::TransferBackoff;
                    item.state = AttentionState::Waiting;
                    item.attention = AttentionLevel::Notice;
                    item.blocks_work = true;
                    item.title = "Incoming sync is waiting".into();
                    item.message = "The receiver retained this work and retries automatically. Review the saved reason in Sync.".into();
                    item.next_at = row.try_get("next_at")?;
                    item.recheck_at = item
                        .next_at
                        .clone()
                        .filter(|at| db::parse_ts(at).is_some_and(|at| at > now));
                }
                "downloading" | "staged" | "publishing" | "verifying" => {
                    item.code = AttentionCode::TransferRunning;
                    item.state = AttentionState::Running;
                    item.title = format!("Incoming sync: {phase}");
                    item.message = "The receiver is transferring content or verifying its managed publication.".into();
                }
                _ => {
                    let overridden = overrides.iter().any(|value| {
                        value.peer_id.as_ref().is_none_or(|id| id == &peer)
                            && value.share_id.as_ref().is_none_or(|id| id == &share)
                    });
                    match &schedule {
                        Err(_) if kind == "copy" && !source_local => {
                            item.code = AttentionCode::TransferScheduleInvalid;
                            item.state = AttentionState::Blocked;
                            item.attention = AttentionLevel::ActionRequired;
                            item.blocks_work = true;
                            item.title = "Transfer schedule is invalid".into();
                            item.message = "Save valid allowed hours in Sync before content transfers can continue.".into();
                        }
                        Ok(schedule)
                            if !overridden
                                && !schedule.is_allowed(now)
                                && kind == "copy"
                                && !source_local =>
                        {
                            item.code = AttentionCode::TransferScheduled;
                            item.state = AttentionState::Waiting;
                            item.blocks_work = true;
                            item.title = "File content waits for allowed hours".into();
                            item.message =
                                "Management changes do not wait for transfer hours.".into();
                            item.next_at = schedule.next_allowed(now).map(db::ts);
                            item.recheck_at = item.next_at.clone();
                        }
                        _ => {}
                    }
                }
            }
            items.push(item);
        }
        if let Some(item) = items.last_mut() {
            item.examples.push(ActivityExample {
                resource: row.try_get("rel_path")?,
                detail: row
                    .try_get::<Option<String>, _>("error")?
                    .map(|error| crate::error::redact(&error)),
            });
        }
    }
    Ok(items)
}
