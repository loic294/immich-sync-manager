//! Durable receipt and dependency-aware application. Only verified effects enter `event_log`.

use super::*;
use serde_json::Value;

const INBOX_LIMIT: i64 = 10_000;

fn event_wait_key(peer: &str, seq: i64) -> String {
    format!("peer-event:{peer:?}:{seq}")
}

fn inventory_wait_key(peer: &str, share: &str, path: &str) -> String {
    format!("peer-inventory:{peer:?}:{share:?}:{path:?}")
}

fn report_event_wait(
    state: &AppState,
    peer: &str,
    seq: i64,
    path: Option<&str>,
    reason: &str,
    next_retry: &str,
    message: &str,
) {
    if state
        .wait_logs
        .take_report(&event_wait_key(peer, seq), reason, None, None)
    {
        tracing::info!(
            peer = %peer, event_seq = seq, path = path.map(crate::error::redact),
            reason, next_retry, "{message}"
        );
    }
}

fn report_content_wait(state: &AppState, peer: &str, seq: i64, path: Option<&str>) {
    report_event_wait(
        state,
        peer,
        seq,
        path,
        "Matching file content has not been verified",
        "when peer events are next replayed and prerequisites permit",
        "peer event waiting for matching file content",
    );
}

fn report_event_error(
    state: &AppState,
    peer: &str,
    seq: i64,
    error: &str,
    path: Option<&str>,
    changed: bool,
) {
    let first_observation =
        state
            .wait_logs
            .take_report(&event_wait_key(peer, seq), error, None, None);
    if changed || first_observation {
        tracing::warn!(
            peer = %peer, event_seq = seq, path = path.map(crate::error::redact),
            next_retry = "when peer events are next replayed and prerequisites permit",
            "peer effect deferred: {}", crate::error::redact(error)
        );
    }
}

fn report_inventory_error(
    state: &AppState,
    peer: &str,
    share: &str,
    path: &str,
    error: &str,
    code: Option<&str>,
    changed: bool,
) {
    let first_observation =
        state
            .wait_logs
            .take_report(&inventory_wait_key(peer, share, path), error, None, None);
    if changed || first_observation {
        tracing::warn!(
            peer = %peer, share = %share, path = %crate::error::redact(path),
            code = code.unwrap_or("not_recorded"),
            next_retry = "when peer inventory is next replayed and prerequisites permit",
            "peer inventory deferred: {}", crate::error::redact(error)
        );
    }
}

fn report_inventory_wait(
    state: &AppState,
    peer: &str,
    share: &str,
    path: &str,
    reason: &str,
    next_retry: &str,
) {
    if state
        .wait_logs
        .take_report(&inventory_wait_key(peer, share, path), reason, None, None)
    {
        tracing::info!(
            peer = %peer, share = %share, path = %crate::error::redact(path),
            reason, next_retry, "peer inventory waiting"
        );
    }
}

pub(super) async fn report_retained_waits(state: &AppState) -> AppResult<()> {
    type EventRow = (
        i64,
        String,
        i64,
        String,
        Option<String>,
        Option<String>,
        String,
        bool,
    );
    let mut after = i64::MIN;
    loop {
        let rows: Vec<EventRow> = sqlx::query_as(
            "SELECT i.rowid,i.peer_id,i.seq,i.status,i.operation_id,i.error,p.status,
                    EXISTS(SELECT 1 FROM peer_inbox_dependencies d JOIN peer_inbox b
                           ON b.peer_id=d.depends_peer_id AND b.seq=d.depends_seq
                           WHERE d.peer_id=i.peer_id AND d.seq=i.seq AND b.status!='done')
             FROM peer_inbox i JOIN peers p ON p.id=i.peer_id
             WHERE i.rowid>$1 AND i.status!='done' ORDER BY i.rowid LIMIT 256",
        )
        .bind(after)
        .fetch_all(&state.db)
        .await?;
        let Some(last) = rows.last() else { break };
        after = last.0;
        for (_, peer, seq, status, operation, error, peer_status, dependency) in rows {
            if let Some(error) = error {
                report_event_error(state, &peer, seq, &error, None, false);
            } else if let Some(operation) = operation {
                report_event_wait(
                    state,
                    &peer,
                    seq,
                    None,
                    &format!("Waiting for managed operation {operation}"),
                    "when peer events are replayed after the operation finishes or is recovered",
                    "peer event waiting for a managed operation",
                );
            } else if dependency {
                report_event_wait(
                    state,
                    &peer,
                    seq,
                    None,
                    "An earlier overlapping peer event has not finished",
                    "when peer events are replayed after the earlier event finishes",
                    "peer event waiting for an earlier overlapping peer event",
                );
            } else if status == "awaiting_content" {
                report_content_wait(state, &peer, seq, None);
            } else if status == "applying" {
                report_event_wait(
                    state,
                    &peer,
                    seq,
                    None,
                    "The associated managed operation is missing",
                    "no automatic retry can be verified; inspect the operation",
                    "peer event waiting for a managed operation",
                );
            } else if peer_status != "online" {
                report_event_wait(
                    state,
                    &peer,
                    seq,
                    None,
                    "Peer is not marked online",
                    "when the peer is online and the event is replayed",
                    "peer event waiting for peer",
                );
            }
        }
    }

    type InventoryRow = (
        i64,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        String,
    );
    let mut after = i64::MIN;
    loop {
        let rows: Vec<InventoryRow> = sqlx::query_as(
            "SELECT i.rowid,i.peer_id,i.share_id,i.path,i.operation_id,i.error,p.status
             FROM peer_backfill_inbox i JOIN peers p ON p.id=i.peer_id
             WHERE i.rowid>$1 ORDER BY i.rowid LIMIT 256",
        )
        .bind(after)
        .fetch_all(&state.db)
        .await?;
        let Some(last) = rows.last() else { break };
        after = last.0;
        for (_, peer, share, path, operation, error, peer_status) in rows {
            if let Some(error) = error {
                report_inventory_error(state, &peer, &share, &path, &error, None, false);
            } else if let Some(operation) = operation {
                report_inventory_wait(
                    state,
                    &peer,
                    &share,
                    &path,
                    &format!("Waiting for managed operation {operation}"),
                    "when peer inventory is replayed after the operation finishes or is recovered",
                );
            } else if peer_status != "online" {
                report_inventory_wait(
                    state,
                    &peer,
                    &share,
                    &path,
                    "Peer is not marked online",
                    "when the peer is online and inventory is replayed",
                );
            }
        }
    }
    Ok(())
}

pub(super) struct BackfillRequest {
    pub(super) share_id: String,
    pub(super) after: String,
    pub(super) generation: i64,
}

async fn backfill_share_in(
    conn: &mut sqlx::PgConnection,
    state: &AppState,
    share_id: &str,
) -> AppResult<Option<Share>> {
    let row: Option<(String, String, String, String, bool)> = sqlx::query_as(
        "SELECT name, root_id, path, peer_ids_json, enabled FROM shares WHERE id = $1",
    )
    .bind(share_id)
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|(name, root_id, path, peers, enabled)| {
        Ok(Share {
            id: share_id.to_owned(),
            name,
            root_id,
            path: files::parse_rel(&path)?,
            peer_ids: serde_json::from_str(&peers)?,
            enabled,
            junk: state.junk_rules(),
        })
    })
    .transpose()
}

fn backfill_changed() -> AppError {
    AppError::conflict(
        "peer_backfill_changed",
        "share backfill or membership changed while receiving a page; retrying",
    )
}

pub(super) async fn begin_backfill(
    state: &AppState,
    peer: &net::Peer,
    request: &BackfillRequest,
) -> AppResult<Option<Share>> {
    let mut tx = crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
    let share = backfill_share_in(&mut tx, state, &request.share_id).await?;
    let active = share.as_ref().is_some_and(|share| share.includes(&peer.id));
    let result = if active {
        sqlx::query(
            "UPDATE share_backfills SET attempted_at = $1
             WHERE peer_id = $2 AND share_id = $3 AND after_path = $4 AND generation = $5",
        )
        .bind(db::now())
        .bind(&peer.id)
        .bind(&request.share_id)
        .bind(&request.after)
        .bind(request.generation)
        .execute(&mut *tx)
        .await?
    } else {
        sqlx::query(
            "DELETE FROM share_backfills
             WHERE peer_id = $1 AND share_id = $2 AND after_path = $3 AND generation = $4",
        )
        .bind(&peer.id)
        .bind(&request.share_id)
        .bind(&request.after)
        .bind(request.generation)
        .execute(&mut *tx)
        .await?
    };
    if result.rows_affected() != 1 {
        return Err(backfill_changed());
    }
    tx.commit().await?;
    Ok(share.filter(|_| active))
}

pub(super) async fn backfill(state: &AppState, peer: &net::Peer) -> Result<usize, String> {
    crate::activity::observe(
        state,
        format!("backfill:{}", peer.id),
        "Peer inventory backfill",
        &peer.name,
        Some("/peers"),
        |task| async move {
            backfill_reporting(state, peer, &task)
                .await
                .map_err(|e| AppError::conflict("peer_backfill", crate::error::redact(&e)))
        },
    )
    .await
    .map_err(|e| e.message().to_owned())
}

async fn backfill_reporting(
    state: &AppState,
    peer: &net::Peer,
    task: &crate::activity::Reporter,
) -> Result<usize, String> {
    task.phase("Fetching inventory pages and saving durable receipts");
    let pending: Option<(String, String, i64)> = sqlx::query_as(
        "SELECT share_id, after_path, generation FROM share_backfills WHERE peer_id = $1
         ORDER BY attempted_at IS NOT NULL, attempted_at, requested_at, share_id LIMIT 1",
    )
    .bind(&peer.id)
    .fetch_optional(&state.db)
    .await
    .map_err(|e| e.to_string())?;
    let mut receipt = Ok(());
    if let Some((share_id, after, generation)) = pending {
        let request = BackfillRequest {
            share_id,
            after,
            generation,
        };
        let share = match begin_backfill(state, peer, &request).await {
            Ok(share) => share,
            Err(error) => {
                receipt = Err(error.message().to_owned());
                None
            }
        };
        if let Some(share) = share {
            let count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM peer_backfill_inbox WHERE peer_id = $1")
                    .bind(&peer.id)
                    .fetch_one(&state.db)
                    .await
                    .map_err(|e| e.to_string())?;
            if count <= INBOX_LIMIT - INVENTORY_BATCH {
                receipt = match net::get_json::<InventoryPage>(
                    state,
                    peer,
                    &format!(
                        "/api/peer/v1/inventory?share={}&after={}",
                        transfer::encode(&share.name),
                        transfer::encode(&request.after)
                    ),
                )
                .await
                {
                    Ok(page) => match page.validate(&request.after) {
                        Ok(()) => admit_inventory(state, peer, &share, &request, &page)
                            .await
                            .map_err(|e| e.message().to_owned()),
                        Err(error) => Err(error),
                    },
                    Err(error) => Err(error),
                };
            }
        }
    }
    let applied = replay_inventory(state, peer, task)
        .await
        .map_err(|e| e.message().to_owned())?;
    if applied > 0 {
        state.emit(ServerEvent::SyncChanged);
    }
    receipt.map(|_| applied)
}

pub(super) async fn admit_inventory(
    state: &AppState,
    peer: &net::Peer,
    share: &Share,
    request: &BackfillRequest,
    page: &InventoryPage,
) -> AppResult<()> {
    let mut clock = db::WriterClock::start("peer_inventory_receipt", page.entries.len() as u64);
    let mut conn = clock.acquire(&state.db).await?;
    let mut tx = clock
        .begin(&mut conn, &format!("peer-inbox:{}", peer.id))
        .await?;
    let current = backfill_share_in(&mut tx, state, &request.share_id).await?;
    if !current.as_ref().is_some_and(|current| {
        current.includes(&peer.id)
            && current.id == share.id
            && current.name == share.name
            && current.root_id == share.root_id
            && current.path == share.path
            && current.peer_ids == share.peer_ids
    }) {
        return Err(backfill_changed());
    }
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM peer_backfill_inbox WHERE peer_id = $1")
            .bind(&peer.id)
            .fetch_one(&mut *tx)
            .await?;
    if count + page.entries.len() as i64 > INBOX_LIMIT {
        return Err(AppError::conflict(
            "peer_inbox_full",
            "inventory inbox admission limit reached",
        ));
    }
    for entry in &page.entries {
        sqlx::query(
            "INSERT INTO peer_backfill_inbox(peer_id, share_id, path, entry_json) VALUES ($1, $2, $3, $4)
             ON CONFLICT(peer_id, share_id, path) DO UPDATE SET
                 next_entry_json = CASE WHEN peer_backfill_inbox.operation_id IS NOT NULL THEN excluded.entry_json ELSE NULL END,
                 entry_json = CASE WHEN peer_backfill_inbox.operation_id IS NULL THEN excluded.entry_json ELSE peer_backfill_inbox.entry_json END",
        )
        .bind(&peer.id).bind(&share.id).bind(&entry.path).bind(serde_json::to_string(entry)?)
        .execute(&mut *tx).await?;
    }
    let changed = if let Some(next) = &page.next {
        sqlx::query("UPDATE share_backfills SET after_path = $1 WHERE share_id = $2 AND peer_id = $3 AND after_path = $4 AND generation = $5")
            .bind(next).bind(&share.id).bind(&peer.id).bind(&request.after).bind(request.generation).execute(&mut *tx).await?
    } else {
        sqlx::query(
            "DELETE FROM share_backfills WHERE share_id = $1 AND peer_id = $2 AND after_path = $3 AND generation = $4",
        )
        .bind(&share.id)
        .bind(&peer.id)
        .bind(&request.after)
        .bind(request.generation)
        .execute(&mut *tx)
        .await?
    };
    if changed.rows_affected() != 1 {
        return Err(backfill_changed());
    }
    clock.commit(tx).await?;
    drop(conn);
    Ok(())
}

async fn replay_inventory(
    state: &AppState,
    peer: &net::Peer,
    task: &crate::activity::Reporter,
) -> AppResult<usize> {
    let keys: Vec<(String, String)> = sqlx::query_as(
        "SELECT share_id, path FROM peer_backfill_inbox WHERE peer_id = $1
         ORDER BY attempted_at IS NOT NULL, attempted_at, share_id, path LIMIT $2",
    )
    .bind(&peer.id)
    .bind(INVENTORY_BATCH)
    .fetch_all(&state.db)
    .await?;
    let mut applied = 0;
    let total = keys.len() as u64;
    for (done, (share_id, path)) in keys.into_iter().enumerate() {
        task.waiting("Waiting for the replication-operation lock before applying inventory");
        // Admitted per entry, like event replay: recovery and queued managed operations must be
        // able to claim the gate between entries. The row and shares are re-read under the guard.
        let _guard = state.replication_operation_lock.lock_scoped().await;
        task.phase("Applying inventory entries");
        task.progress(done as u64, Some(total), "inventory entries checked");
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT entry_json, operation_id FROM peer_backfill_inbox
             WHERE peer_id = $1 AND share_id = $2 AND path = $3",
        )
        .bind(&peer.id)
        .bind(&share_id)
        .bind(&path)
        .fetch_optional(&state.db)
        .await?;
        let Some((raw, operation)) = row else {
            continue;
        };
        let all = shares(state).await?;
        sqlx::query("UPDATE peer_backfill_inbox SET attempted_at = $1 WHERE peer_id = $2 AND share_id = $3 AND path = $4")
            .bind(db::now()).bind(&peer.id).bind(&share_id).bind(&path).execute(&state.db).await?;
        let result = if let Some(operation) = operation {
            operation_finished(state, &operation, &[])
                .await
                .map(|_| false)
        } else if let Some(share) = all
            .iter()
            .find(|s| s.id == share_id && s.includes(&peer.id))
        {
            let entry: InventoryEntry = serde_json::from_str(&raw)?;
            apply_inventory(state, peer, share, &entry).await
        } else {
            sqlx::query(
                "DELETE FROM peer_backfill_inbox WHERE peer_id = $1 AND share_id = $2 AND path = $3",
            )
            .bind(&peer.id)
            .bind(&share_id)
            .bind(&path)
            .execute(&state.db)
            .await?;
            Ok(false)
        };
        match result {
            Ok(done) => applied += usize::from(done),
            Err(error) => {
                let updated = sqlx::query(
                    "UPDATE peer_backfill_inbox SET error = $1
                     WHERE peer_id = $2 AND share_id = $3 AND path = $4 AND error IS DISTINCT FROM $5",
                )
                .bind(error.message())
                .bind(&peer.id)
                .bind(&share_id)
                .bind(&path)
                .bind(error.message())
                .execute(&state.db)
                .await?;
                report_inventory_error(
                    state,
                    &peer.id,
                    &share_id,
                    &path,
                    error.message(),
                    Some(error.code()),
                    updated.rows_affected() != 0,
                );
            }
        }
    }
    Ok(applied)
}

async fn apply_inventory(
    state: &AppState,
    peer: &net::Peer,
    share: &Share,
    entry: &InventoryEntry,
) -> AppResult<bool> {
    let ignored = entry.path.split('/').any(|name| hidden(name, &share.junk));
    let mut batch = Batch {
        actions: Vec::new(),
        pending: Vec::new(),
        paths: HashSet::new(),
    };
    if !ignored {
        require_operations_stable(state, share, &[&entry.path]).await?;
        let events: Vec<String> = sqlx::query_scalar(
            "SELECT event_json FROM peer_inbox WHERE share_name = $1 AND status != 'done'",
        )
        .bind(&share.name)
        .fetch_all(&state.db)
        .await?;
        for raw in events {
            let event: PeerEvent = serde_json::from_str(&raw)?;
            if event.kind != SHARE_ENABLED && paths(&event).iter().any(|p| overlaps(p, &entry.path))
            {
                return Err(AppError::conflict(
                    "peer_dependency",
                    "inventory waits for an overlapping peer event",
                ));
            }
        }
        if has_open_conflict(state, &share.id, &entry.path).await? {
            return Err(AppError::conflict(
                "peer_conflict",
                "inventory waits for conflict resolution",
            ));
        }
        let root = files::root(&state.db, &share.root_id).await?;
        root.ensure_available()?;
        let event = PeerEvent {
            seq: 0,
            origin: peer.instance_id.clone().unwrap_or_default(),
            origin_seq: 0,
            share: share.name.clone(),
            kind: if entry.deleted {
                "file_deleted"
            } else {
                "file_changed"
            }
            .into(),
            data: EventData {
                path: entry.path.clone(),
                from: None,
                sha256: entry.sha256.clone(),
                size: Some(entry.size),
                mtime_ns: Some(entry.mtime_ns),
                vv: entry.vv.clone(),
            },
        };
        if matches!(
            apply_event(state, peer, share, &root, &event, &mut batch).await?,
            Applied::Stop
        ) {
            return Ok(false);
        }
        if has_open_conflict(state, &share.id, &entry.path).await? {
            return Err(AppError::conflict(
                "peer_conflict",
                "inventory waits for conflict resolution",
            ));
        }
    }
    let mut tx = crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
    let accepted =
        insert_batch_in(&mut tx, peer, crate::crypto::new_id("peer-backfill"), batch).await?;
    if let Some(accepted) = &accepted {
        sqlx::query("UPDATE peer_backfill_inbox SET operation_id = $1, error = NULL WHERE peer_id = $2 AND share_id = $3 AND path = $4")
            .bind(&accepted.operation_id).bind(&peer.id).bind(&share.id).bind(&entry.path).execute(&mut *tx).await?;
    } else {
        sqlx::query(
            "DELETE FROM peer_backfill_inbox WHERE peer_id = $1 AND share_id = $2 AND path = $3",
        )
        .bind(&peer.id)
        .bind(&share.id)
        .bind(&entry.path)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    if let Some(accepted) = &accepted {
        report_inventory_wait(
            state,
            &peer.id,
            &share.id,
            &entry.path,
            &format!("Waiting for managed operation {}", accepted.operation_id),
            "after the managed operation finishes or is recovered",
        );
        crate::ops::announce_queued(state, accepted);
    }
    Ok(accepted.is_none() && !ignored)
}

pub(crate) fn overlaps(a: &str, b: &str) -> bool {
    a.is_empty()
        || b.is_empty()
        || a == b
        || a.starts_with(&format!("{b}/"))
        || b.starts_with(&format!("{a}/"))
        || group_key(a) == group_key(b)
}

fn paths(event: &PeerEvent) -> Vec<&str> {
    [Some(event.data.path.as_str()), event.data.from.as_deref()]
        .into_iter()
        .flatten()
        .collect()
}

pub(crate) fn event_valid(event: &PeerEvent) -> AppResult<()> {
    let result = match event.kind.as_str() {
        SHARE_ENABLED => {
            if event.data != EventData::default() {
                Err("invalid peer share-enabled event".to_owned())
            } else {
                Ok(())
            }
        }
        "file_changed" => file_event_metadata(&event.data)
            .map(|_| ())
            .map_err(|e| e.message().to_owned()),
        "folder_created" => management_event_valid("folder_created", &event.data),
        "file_deleted" | "file_moved" | "folder_moved" | "folder_trashed" | FOLDER_PRUNED => {
            management_event_valid(&event.kind, &event.data)
        }
        other => Err(format!("unsupported peer event kind '{other}'")),
    };
    result.map_err(|message| AppError::bad_request("invalid_peer_event", message))
}

async fn validate_identity(
    tx: &mut sqlx::PgConnection,
    state: &AppState,
    event: &PeerEvent,
) -> AppResult<()> {
    let known: Option<(String, String, String)> = sqlx::query_as(
        "SELECT share_name, kind, data_json FROM peer_event_receipts WHERE origin = $1 AND origin_seq = $2
         UNION ALL SELECT share_name, kind, data_json FROM event_log WHERE origin = $3 AND origin_seq = $4 LIMIT 1",
    )
    .bind(&event.origin)
    .bind(event.origin_seq)
    .bind(&event.origin)
    .bind(event.origin_seq)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((share, kind, data)) = known {
        let data: EventData = serde_json::from_str(&data)?;
        if share != event.share || kind != event.kind || data != event.data {
            return Err(AppError::conflict(
                "peer_event_identity",
                "peer event identity was reused for different content",
            ));
        }
    } else if event.origin == state.instance_id {
        return Err(AppError::conflict(
            "peer_event_identity",
            "peer event claims an unknown local event identity",
        ));
    }
    Ok(())
}

/// Validate the entire page and atomically persist it with its receipt watermark.
pub(super) async fn admit(
    state: &AppState,
    peer: &net::Peer,
    after: i64,
    page: &EventPage,
) -> AppResult<()> {
    let mut clock = db::WriterClock::start("peer_event_receipt", page.events.len() as u64);
    let mut conn = clock.acquire(&state.db).await?;
    let mut tx = clock
        .begin(&mut conn, &format!("peer-inbox:{}", peer.id))
        .await?;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM peer_inbox WHERE peer_id = $1")
        .bind(&peer.id)
        .fetch_one(&mut *tx)
        .await?;
    if count + page.events.len() as i64 > INBOX_LIMIT {
        return Err(AppError::conflict(
            "peer_inbox_full",
            "peer inbox admission limit reached",
        ));
    }
    let mut previous_by_share: HashMap<String, Vec<(String, i64, PeerEvent)>> = HashMap::new();
    let mut waiting_events = Vec::new();
    for event in &page.events {
        event_valid(event)?;
        validate_identity(&mut tx, state, event).await?;
        if serde_json::to_vec(event)?.len() > 65_536 {
            return Err(AppError::bad_request(
                "invalid_peer_event",
                "peer event exceeds the receipt size limit",
            ));
        }
        sqlx::query(
            "INSERT INTO peer_event_receipts(origin, origin_seq, share_name, kind, data_json)
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
        )
        .bind(&event.origin)
        .bind(event.origin_seq)
        .bind(&event.share)
        .bind(&event.kind)
        .bind(serde_json::to_string(&event.data)?)
        .execute(&mut *tx)
        .await?;
        // Retain at most one share's backlog, reloading it after a share switch.
        previous_by_share.retain(|share, _| share == &event.share);
        let older = match previous_by_share.entry(event.share.clone()) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let rows: Vec<(String, i64, String)> = sqlx::query_as(
                    "SELECT peer_id, seq, event_json FROM peer_inbox
             WHERE share_name = $1 AND status != 'done' ORDER BY peer_id, seq",
                )
                .bind(&event.share)
                .fetch_all(&mut *tx)
                .await?;
                let older = rows
                    .into_iter()
                    .map(|(peer, seq, raw)| Ok((peer, seq, serde_json::from_str(&raw)?)))
                    .collect::<AppResult<Vec<_>>>()?;
                entry.insert(older)
            }
        };
        sqlx::query(
            "INSERT INTO peer_inbox(peer_id, seq, origin, origin_seq, share_name, event_json)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&peer.id)
        .bind(event.seq)
        .bind(&event.origin)
        .bind(event.origin_seq)
        .bind(&event.share)
        .bind(serde_json::to_string(event)?)
        .execute(&mut *tx)
        .await?;
        let mut has_dependency = false;
        for (other_peer, seq, previous) in older.iter() {
            if previous.kind == SHARE_ENABLED || event.kind == SHARE_ENABLED {
                continue;
            }
            if previous.kind == "file_changed"
                && event.kind == "file_changed"
                && previous.data.path != event.data.path
            {
                continue;
            }
            if paths(event)
                .iter()
                .any(|a| paths(previous).iter().any(|b| overlaps(a, b)))
            {
                sqlx::query(
                    "INSERT INTO peer_inbox_dependencies(peer_id, seq, depends_peer_id, depends_seq)
                     VALUES ($1, $2, $3, $4)",
                )
                .bind(&peer.id)
                .bind(event.seq)
                .bind(other_peer)
                .bind(*seq)
                .execute(&mut *tx)
                .await?;
                has_dependency = true;
            }
        }
        if has_dependency {
            waiting_events.push(event);
        }
        older.push((peer.id.clone(), event.seq, event.clone()));
    }
    let updated =
        sqlx::query("UPDATE peers SET received_cursor = $1 WHERE id = $2 AND received_cursor = $3")
            .bind(page.next)
            .bind(&peer.id)
            .bind(after)
            .execute(&mut *tx)
            .await?;
    if updated.rows_affected() != 1 {
        return Err(AppError::conflict(
            "peer_cursor_changed",
            "peer receipt cursor changed; retrying",
        ));
    }
    advance_in(&mut tx, &peer.id).await?;
    clock.commit(tx).await?;
    drop(conn);
    for event in waiting_events {
        report_event_wait(
            state,
            &peer.id,
            event.seq,
            Some(&event.data.path),
            "An earlier overlapping peer event has not finished",
            "after the earlier event finishes",
            "peer event waiting for an earlier overlapping peer event",
        );
    }
    Ok(())
}

/// Advance only the contiguous application watermark; receipt may be much further ahead.
async fn advance_in(tx: &mut sqlx::PgConnection, peer_id: &str) -> AppResult<()> {
    sqlx::query(
        "UPDATE peers SET cursor = GREATEST(cursor, LEAST(received_cursor,
             COALESCE((SELECT MIN(seq) - 1 FROM peer_inbox WHERE peer_id = $1 AND status != 'done'), received_cursor)))
         WHERE id = $2",
    )
    .bind(peer_id)
    .bind(peer_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "DELETE FROM peer_inbox WHERE peer_id = $1 AND status = 'done'
         AND seq <= (SELECT cursor FROM peers WHERE id = $2)",
    )
    .bind(peer_id)
    .bind(peer_id)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

pub(super) async fn done_in(
    tx: &mut sqlx::PgConnection,
    peer_id: &str,
    event: &PeerEvent,
    advertise: bool,
) -> AppResult<()> {
    if advertise {
        super::lock_event_log(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO event_log(origin, origin_seq, share_name, kind, data_json, at)
             VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
        )
        .bind(&event.origin)
        .bind(event.origin_seq)
        .bind(&event.share)
        .bind(&event.kind)
        .bind(serde_json::to_string(&event.data)?)
        .bind(db::now())
        .execute(&mut *tx)
        .await?;
    }
    let changed = sqlx::query(
        "UPDATE peer_inbox SET status = 'done', error = NULL WHERE peer_id = $1 AND seq = $2 AND status != 'done'",
    )
    .bind(peer_id)
    .bind(event.seq)
    .execute(&mut *tx)
    .await?;
    if advertise && changed.rows_affected() != 0 {
        sqlx::query("UPDATE peers SET events_applied = events_applied + 1 WHERE id = $1")
            .bind(peer_id)
            .execute(&mut *tx)
            .await?;
    }
    advance_in(tx, peer_id).await
}

pub(super) async fn finish_operation_in(
    tx: &mut sqlx::PgConnection,
    operation_id: &str,
) -> AppResult<()> {
    let verified: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM operation_items i JOIN operations o ON o.id = i.operation_id
             WHERE i.operation_id = $1 AND i.status != 'done'
               AND NOT (i.status = 'recovery_required' AND o.recovery_resolved))",
    ).bind(operation_id).fetch_one(&mut *tx).await?;
    if !verified {
        return Ok(());
    }
    let pending: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pending_peer_ops WHERE operation_id = $1)
         OR EXISTS(SELECT 1 FROM pending_peer_events WHERE operation_id = $2)",
    )
    .bind(operation_id)
    .bind(operation_id)
    .fetch_one(&mut *tx)
    .await?;
    if pending {
        return Ok(());
    }
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT peer_id, event_json FROM peer_inbox WHERE operation_id = $1 AND status != 'done'",
    )
    .bind(operation_id)
    .fetch_all(&mut *tx)
    .await?;
    let mut peers: Vec<&String> = rows.iter().map(|(peer_id, _)| peer_id).collect();
    peers.sort();
    peers.dedup();
    for peer_id in peers {
        crate::db::lock_scope(&mut *tx, &format!("peer-inbox:{peer_id}")).await?;
    }
    for (peer_id, raw) in rows {
        let event: PeerEvent = serde_json::from_str(&raw)?;
        done_in(tx, &peer_id, &event, true).await?;
    }
    sqlx::query(
        "DELETE FROM peer_backfill_inbox WHERE operation_id = $1 AND next_entry_json IS NULL",
    )
    .bind(operation_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE peer_backfill_inbox SET entry_json = next_entry_json, next_entry_json = NULL,
             operation_id = NULL, error = NULL WHERE operation_id = $1",
    )
    .bind(operation_id)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// Replay validated input on every poll, even when reception is unavailable or bounded.
pub(super) async fn pull(state: &AppState, peer: &net::Peer) -> Result<usize, String> {
    crate::activity::observe(
        state,
        format!("pull:{}", peer.id),
        "Peer event processing",
        &peer.name,
        Some("/peers"),
        |task| async move {
            pull_reporting(state, peer, &task)
                .await
                .map_err(|e| AppError::conflict("peer_events", crate::error::redact(&e)))
        },
    )
    .await
    .map_err(|e| e.message().to_owned())
}

async fn pull_reporting(
    state: &AppState,
    peer: &net::Peer,
    task: &crate::activity::Reporter,
) -> Result<usize, String> {
    task.phase("Fetching peer events and saving durable receipts");
    if peer.instance_id.is_none() {
        return Ok(0);
    }
    let after: i64 = sqlx::query_scalar("SELECT received_cursor FROM peers WHERE id = $1")
        .bind(&peer.id)
        .fetch_one(&state.db)
        .await
        .map_err(|e| e.to_string())?;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM peer_inbox WHERE peer_id = $1")
        .bind(&peer.id)
        .fetch_one(&state.db)
        .await
        .map_err(|e| e.to_string())?;
    let receipt = if count <= INBOX_LIMIT - EVENT_BATCH {
        match net::get_json::<EventPage>(state, peer, &format!("/api/peer/v1/events?after={after}"))
            .await
        {
            Ok(page) => match page.validate(after) {
                Ok(()) => admit(state, peer, after, &page)
                    .await
                    .map_err(|e| e.message().to_owned()),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        }
    } else {
        Ok(())
    };
    task.phase("Verifying and applying received events");
    let applied = replay(state, peer, task)
        .await
        .map_err(|e| e.message().to_owned())?;
    if applied > 0 {
        task.progress(applied as u64, None, "events applied");
        state.emit(ServerEvent::SyncChanged);
        Ok(applied)
    } else {
        receipt.map(|_| 0)
    }
}

async fn record_error(
    state: &AppState,
    peer_id: &str,
    seq: i64,
    error: &str,
    path: Option<&str>,
) -> AppResult<bool> {
    let updated = sqlx::query(
        "UPDATE peer_inbox SET error = $1 WHERE peer_id = $2 AND seq = $3 AND error IS DISTINCT FROM $4",
    )
    .bind(error)
    .bind(peer_id)
    .bind(seq)
    .bind(error)
    .execute(&state.db)
    .await?;
    let changed = updated.rows_affected() != 0;
    report_event_error(state, peer_id, seq, error, path, changed);
    Ok(changed)
}

/// A retry that passed its checks and is merely waiting must not keep an earlier reason.
async fn clear_error(state: &AppState, peer_id: &str, seq: i64) -> AppResult<()> {
    sqlx::query(
        "UPDATE peer_inbox SET error = NULL WHERE peer_id = $1 AND seq = $2 AND error IS NOT NULL",
    )
    .bind(peer_id)
    .bind(seq)
    .execute(&state.db)
    .await?;
    Ok(())
}

async fn replay(
    state: &AppState,
    peer: &net::Peer,
    task: &crate::activity::Reporter,
) -> AppResult<usize> {
    // Rotate blocked rows fairly, but preserve dependencies explicitly rather than by cursor.
    let mut seqs: Vec<i64> = sqlx::query_scalar(
        "SELECT seq FROM peer_inbox
         WHERE peer_id = $1 AND status != 'done'
         ORDER BY attempted_at IS NOT NULL, attempted_at, seq LIMIT $2",
    )
    .bind(&peer.id)
    .bind(EVENT_BATCH)
    .fetch_all(&state.db)
    .await?;
    seqs.sort_unstable();
    let mut applied = 0;
    let mut first_error = None;
    let total = seqs.len() as u64;
    for (done, seq) in seqs.into_iter().enumerate() {
        task.waiting("Waiting for the replication-operation lock before applying events");
        // Admitted per event, not per batch: queued managed operations (which the footprint
        // checks below wait for) must be able to claim the gate between events.
        let _guard = state.replication_operation_lock.lock_scoped().await;
        task.phase("Verifying and applying received events");
        task.progress(done as u64, Some(total), "events checked");
        let row: Option<(String, Option<String>, String)> = sqlx::query_as(
            "SELECT event_json, operation_id, status FROM peer_inbox
             WHERE peer_id = $1 AND seq = $2 AND status != 'done'",
        )
        .bind(&peer.id)
        .bind(seq)
        .fetch_optional(&state.db)
        .await?;
        let Some((raw, operation_id, status)) = row else {
            continue;
        };
        let all = shares(state).await?;
        sqlx::query("UPDATE peer_inbox SET attempted_at = $1 WHERE peer_id = $2 AND seq = $3")
            .bind(db::now())
            .bind(&peer.id)
            .bind(seq)
            .execute(&state.db)
            .await?;
        if let Some(operation_id) = operation_id {
            if let Err(error) = operation_finished(state, &operation_id, &[]).await {
                record_error(state, &peer.id, seq, error.message(), None).await?;
                if first_error.is_none() {
                    first_error = Some(error);
                }
            } else {
                let failed: Option<String> = sqlx::query_scalar(
                    "SELECT status FROM operations WHERE id = $1 AND status IN ('failed','partial','cancelled','recovery_required')",
                ).bind(&operation_id).fetch_optional(&state.db).await?;
                if let Some(status) = failed {
                    let error = AppError::conflict(
                        "recovery_required",
                        format!("peer operation {operation_id} needs attention ({status})"),
                    );
                    record_error(state, &peer.id, seq, error.message(), None).await?;
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
            continue;
        }
        let event: PeerEvent = serde_json::from_str(&raw)?;
        if let Some(share) = all
            .iter()
            .find(|share| share.name == event.share && share.includes(&peer.id))
            && let Err(error) =
                super::admin::accept_dominating_decision(state, peer, share, &event).await
        {
            record_error(
                state,
                &peer.id,
                seq,
                error.message(),
                Some(&event.data.path),
            )
            .await?;
            if first_error.is_none() {
                first_error = Some(error);
            }
            continue;
        }
        let blocked: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM peer_inbox_dependencies d
             JOIN peer_inbox b ON b.peer_id = d.depends_peer_id AND b.seq = d.depends_seq
             WHERE d.peer_id = $1 AND d.seq = $2 AND b.status != 'done')",
        )
        .bind(&peer.id)
        .bind(seq)
        .fetch_one(&state.db)
        .await?;
        if blocked {
            report_event_wait(
                state,
                &peer.id,
                seq,
                Some(&event.data.path),
                "An earlier overlapping peer event has not finished",
                "when peer events are replayed after the earlier event finishes",
                "peer event waiting for an earlier overlapping peer event",
            );
            continue;
        }
        let result = if status == "awaiting_content" {
            verify_content(state, peer, &all, &event).await
        } else {
            apply_received(state, peer, &all, &event).await
        };
        match result {
            Ok(true) => applied += 1,
            Ok(false)
                if status == "awaiting_content"
                    && !all
                        .iter()
                        .any(|share| share.name == event.share && share.includes(&peer.id)) => {}
            Ok(false) => {
                clear_error(state, &peer.id, seq).await?;
                if status == "awaiting_content" {
                    report_content_wait(state, &peer.id, event.seq, Some(&event.data.path));
                }
            }
            Err(error) => {
                record_error(
                    state,
                    &peer.id,
                    seq,
                    error.message(),
                    Some(&event.data.path),
                )
                .await?;
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    if applied == 0
        && let Some(error) = first_error
    {
        return Err(error);
    }
    Ok(applied)
}

async fn apply_received(
    state: &AppState,
    peer: &net::Peer,
    all: &[Share],
    event: &PeerEvent,
) -> AppResult<bool> {
    let known: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM event_log WHERE origin = $1 AND origin_seq = $2)
         OR EXISTS(SELECT 1 FROM peer_decision_receipts WHERE origin=$3 AND origin_seq=$4 AND share_name=$5)",
    )
    .bind(&event.origin)
    .bind(event.origin_seq)
    .bind(&event.origin)
    .bind(event.origin_seq)
    .bind(&event.share)
    .fetch_one(&state.db)
    .await?;
    let share = all
        .iter()
        .find(|s| s.name == event.share && s.includes(&peer.id));
    let advertise = !known && share.is_some_and(|s| !event.data.excluded(&s.junk));
    if !advertise {
        let mut tx = crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
        done_in(&mut tx, &peer.id, event, false).await?;
        tx.commit().await?;
        return Ok(false);
    }
    let share = share.ok_or_else(|| AppError::not_found("peer share changed"))?;
    require_operations_stable(state, share, &paths(event)).await?;
    if event.kind == FOLDER_PRUNED {
        return Err(folder_pruned(peer, share, event));
    }
    if let Some(resolution) = conflict_decision(state, share, event).await? {
        if matches!(resolution.as_str(), "keep_local" | "skip") {
            let mut tx =
                crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
            done_in(&mut tx, &peer.id, event, false).await?;
            tx.commit().await?;
            return Ok(true);
        }
        if event.kind == "file_changed" {
            sqlx::query("UPDATE peer_inbox SET status = 'awaiting_content', error = NULL WHERE peer_id = $1 AND seq = $2")
                .bind(&peer.id).bind(event.seq).execute(&state.db).await?;
            let result = verify_content(state, peer, all, event).await;
            if matches!(result, Ok(false)) {
                report_content_wait(state, &peer.id, event.seq, Some(&event.data.path));
            }
            return result;
        }
    }
    if event.kind == SHARE_ENABLED {
        let mut tx = crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
        mark_backfill_in(&mut tx, &share.id, &peer.id).await?;
        done_in(&mut tx, &peer.id, event, true).await?;
        tx.commit().await?;
        return Ok(true);
    }
    let root = files::root(&state.db, &share.root_id).await?;
    root.ensure_available()?;
    let mut batch = Batch {
        actions: Vec::new(),
        pending: Vec::new(),
        paths: HashSet::new(),
    };
    if event.kind == "folder_created" {
        let abs = root.abs(&share.root_rel(&event.data.path)?)?;
        match abs.symlink_metadata() {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => {
                return Err(AppError::conflict(
                    "peer_folder_exists",
                    "peer folder destination is not a directory",
                ));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                queue_folder_event(state, peer, share, event, peer.cursor).await?;
                report_event_wait(
                    state,
                    &peer.id,
                    event.seq,
                    Some(&event.data.path),
                    "Waiting for a managed folder operation",
                    "after the managed folder operation finishes or is recovered",
                    "peer event waiting for a managed operation",
                );
                return Ok(false);
            }
            Err(e) => return Err(e.into()),
        }
    } else if has_open_conflict(state, &share.id, &event.data.path).await? {
        if event.kind.starts_with("file_") {
            conflict(
                state,
                ConflictInput {
                    share,
                    rel: &event.data.path,
                    kind: "changed_on_both",
                    detail: format!("{} changed {} again", peer.name, event.data.path),
                    remote: remote_side(&peer.name, &event.data, event.kind == "file_deleted"),
                    remote_vv: &event.data.vv,
                    peer_id: &peer.id,
                    from: None,
                },
            )
            .await?;
        }
        // A conflict is not an applied filesystem effect and must not be advertised as one.
        return Err(AppError::conflict(
            "peer_conflict",
            "peer effect waits for conflict resolution",
        ));
    } else {
        if matches!(
            apply_event(state, peer, share, &root, event, &mut batch).await?,
            Applied::Stop
        ) {
            return Ok(false);
        }
        if has_open_conflict(state, &share.id, &event.data.path).await? {
            return Err(AppError::conflict(
                "peer_conflict",
                "peer effect waits for conflict resolution",
            ));
        }
    }
    let mut tx = crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
    let accepted = insert_batch_in(
        &mut tx,
        peer,
        format!("peer:{}:{}", event.origin, event.origin_seq),
        batch,
    )
    .await?;
    let mut awaiting_content = false;
    if let Some(accepted) = &accepted {
        sqlx::query("UPDATE peer_inbox SET status = 'applying', operation_id = $1, error = NULL WHERE peer_id = $2 AND seq = $3")
            .bind(&accepted.operation_id).bind(&peer.id).bind(event.seq).execute(&mut *tx).await?;
    } else if matches!(event.kind.as_str(), "file_changed" | "file_moved")
        && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM transfers WHERE share_id = $1 AND rel_path = $2)",
        )
        .bind(&share.id)
        .bind(&event.data.path)
        .fetch_one(&mut *tx)
        .await?
    {
        sqlx::query(
            "UPDATE peer_inbox SET status = 'awaiting_content', error = NULL WHERE peer_id = $1 AND seq = $2",
        ).bind(&peer.id).bind(event.seq).execute(&mut *tx).await?;
        awaiting_content = true;
    } else {
        done_in(&mut tx, &peer.id, event, true).await?;
    }
    tx.commit().await?;
    if let Some(accepted) = &accepted {
        report_event_wait(
            state,
            &peer.id,
            event.seq,
            Some(&event.data.path),
            &format!("Waiting for managed operation {}", accepted.operation_id),
            "after the managed operation finishes or is recovered",
            "peer event waiting for a managed operation",
        );
        crate::ops::announce_queued(state, accepted);
    }
    if awaiting_content {
        report_content_wait(state, &peer.id, event.seq, Some(&event.data.path));
    }
    Ok(accepted.is_none())
}

/// Receiver-only compatibility: a peer prune is retained, never applied or acknowledged.
/// Nothing here deletes or advertises it, so it stays pending (path-scoped, holding later
/// overlapping events) until a version that can handle and propagate prunes replays it,
/// even when the folder is already absent here and only transitive peers still have it.
pub(crate) fn folder_pruned_message(peer: &str, share: &str, path: &str) -> String {
    format!(
        "{peer} removed folder '{path}' in share '{share}'. This folder change needs support in a \
         future ISM update. Other folders can still sync."
    )
}

fn folder_pruned(peer: &net::Peer, share: &Share, event: &PeerEvent) -> AppError {
    AppError::conflict(
        "peer_folder_prune_unsupported",
        folder_pruned_message(&peer.name, &share.name, &event.data.path),
    )
}

async fn conflict_decision(
    state: &AppState,
    share: &Share,
    event: &PeerEvent,
) -> AppResult<Option<String>> {
    if event.kind.starts_with("folder_") {
        return super::admin::event_decision(state, share, event).await;
    }
    if let Some(decision) = super::admin::content_decision(state, share, event).await? {
        return Ok(Some(decision));
    }
    let rows: Vec<(Option<String>, String)> = sqlx::query_as(
        "SELECT resolution, remote_vv_json FROM conflicts WHERE share_id = $1 AND rel_path = $2 AND status != 'open' ORDER BY created_at DESC",
    ).bind(&share.id).bind(&event.data.path).fetch_all(&state.db).await?;
    for (resolution, raw) in rows {
        let vv: VersionVector = serde_json::from_str(&raw)?;
        if matches!(
            event.data.vv.compare(&vv),
            Causality::Equal | Causality::DominatedBy
        ) {
            return Ok(resolution);
        }
    }
    Ok(None)
}

/// The awaited file is now under an ignored name: nothing is left to replicate, so the event
/// completes instead of failing on every replay.
async fn finish_ignored(state: &AppState, peer: &net::Peer, event: &PeerEvent) -> AppResult<bool> {
    let mut tx = crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
    done_in(&mut tx, &peer.id, event, false).await?;
    tx.commit().await?;
    Ok(true)
}

pub(super) async fn verify_content(
    state: &AppState,
    peer: &net::Peer,
    all: &[Share],
    event: &PeerEvent,
) -> AppResult<bool> {
    let Some(share) = all
        .iter()
        .find(|s| s.name == event.share && s.includes(&peer.id))
    else {
        return Ok(false);
    };
    if super::excluded_path(&event.data.path, &share.junk) {
        return finish_ignored(state, peer, event).await;
    }
    let mut current = event.data.path.clone();
    let root = files::root(&state.db, &share.root_id).await?;
    root.ensure_available()?;
    let original_present = match root.abs(&share.root_rel(&current)?)?.symlink_metadata() {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    // A present original keeps its own path; only an absent one follows later move lineage.
    let later: Vec<String> = if original_present {
        Vec::new()
    } else {
        sqlx::query_scalar(
            "SELECT event_json FROM peer_inbox WHERE peer_id = $1 AND seq > $2 AND share_name = $3 ORDER BY seq",
        ).bind(&peer.id).bind(event.seq).bind(&event.share).fetch_all(&state.db).await?
    };
    for raw in later {
        let movement: PeerEvent = serde_json::from_str(&raw)?;
        if let Some(from) = &movement.data.from {
            if movement.kind == "file_moved" && current == *from {
                current = movement.data.path;
            } else if movement.kind == "folder_moved" && current.starts_with(&format!("{from}/")) {
                current = format!("{}{}", movement.data.path, &current[from.len()..]);
            }
        }
    }
    if super::excluded_path(&current, &share.junk) {
        return finish_ignored(state, peer, event).await;
    }
    require_operations_stable(state, share, &[&current]).await?;
    match root.abs(&share.root_rel(&current)?)?.metadata() {
        Ok(metadata) if metadata.is_file() => {}
        Ok(_) => {
            return Err(AppError::conflict(
                "wrong_kind",
                "peer content is not a regular file",
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let Some(row) = super::row(state, &share.id, &current).await? else {
                return Ok(false);
            };
            if !row.deleted || event.data.vv.compare(&row.vv) != Causality::DominatedBy {
                return Ok(false);
            }
            let rel = share.root_rel(&current)?;
            crate::ops::exec::verified_file_absence_at_root(state, &root, &rel).await?;
            let mut tx =
                crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
            if super::row_in(&mut tx, &share.id, &current).await?.as_ref() != Some(&row)
                || root.abs(&rel)?.symlink_metadata().is_ok()
            {
                return Err(AppError::conflict(
                    "recovery_changed",
                    "superseding deletion changed during acknowledgment",
                ));
            }
            done_in(&mut tx, &peer.id, event, false).await?;
            tx.commit().await?;
            return Ok(true);
        }
        Err(error) => return Err(error.into()),
    }
    let Some(row) = register_local(state, share, &root, &current).await? else {
        return Ok(false);
    };
    if event.data.vv.compare(&row.vv) == Causality::DominatedBy
        && (row.deleted || row.sha256 != event.data.sha256)
    {
        let mut tx = crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
        done_in(&mut tx, &peer.id, event, false).await?;
        tx.commit().await?;
        return Ok(true);
    }
    let verified = !row.deleted
        && row.sha256 == event.data.sha256
        && event.data.size.and_then(|s| i64::try_from(s).ok()) == Some(row.size)
        && matches!(
            event.data.vv.compare(&row.vv),
            Causality::Equal | Causality::DominatedBy
        );
    if !verified {
        return Ok(false);
    }
    let mut tx = crate::db::begin_write(&state.db, &format!("peer-inbox:{}", peer.id)).await?;
    done_in(&mut tx, &peer.id, event, true).await?;
    tx.commit().await?;
    Ok(true)
}

pub(super) fn collect_locations(value: &Value, out: &mut Vec<Location>) -> AppResult<()> {
    if let Some(root_id) = value.get("root_id").and_then(Value::as_str)
        && let Some(path) = value.get("path").and_then(Value::as_str)
    {
        files::parse_rel(path)?;
        out.push(Location {
            root_id: root_id.to_owned(),
            path: path.to_owned(),
        });
    }
    match value {
        Value::Object(fields) => {
            for child in fields.values() {
                collect_locations(child, out)?;
            }
        }
        Value::Array(items) => {
            for child in items {
                collect_locations(child, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn share_path(share: &Share, location: &Location) -> Option<String> {
    if location.root_id != share.root_id {
        return None;
    }
    let base = share.path.as_str();
    if location.path == base
        || base.starts_with(&format!("{}/", location.path))
        || location.path.is_empty()
    {
        Some(String::new())
    } else if base.is_empty() {
        Some(location.path.clone())
    } else {
        location
            .path
            .strip_prefix(&format!("{base}/"))
            .map(str::to_owned)
    }
}

/// Every library location a stored operation request may change, including upload targets and
/// trash entries named by its actions.
pub(crate) async fn request_locations(
    state: &AppState,
    request: &Value,
) -> AppResult<Vec<Location>> {
    let mut locations = Vec::new();
    collect_locations(request, &mut locations)?;
    if let Some(actions) = request.get("actions").and_then(Value::as_array) {
        for action in actions {
            if let Some(upload_id) = action.get("upload_id").and_then(Value::as_str) {
                let raw: String =
                    sqlx::query_scalar("SELECT request_json FROM uploads WHERE id = $1")
                        .bind(upload_id)
                        .fetch_one(&state.db)
                        .await?;
                let upload: Value = serde_json::from_str(&raw)?;
                let target: Location =
                    serde_json::from_value(upload.get("target").cloned().ok_or_else(|| {
                        AppError::conflict("recovery_required", "upload has no verifiable target")
                    })?)?;
                let specs = upload
                    .get("files")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        AppError::conflict("recovery_required", "upload has no verifiable files")
                    })?;
                for spec in specs.iter().chain(upload.get("existing_original")) {
                    if let Some(name) = spec.get("name").and_then(Value::as_str) {
                        let path = if target.path.is_empty() {
                            name.to_owned()
                        } else {
                            format!("{}/{name}", target.path)
                        };
                        files::parse_rel(&path)?;
                        locations.push(Location {
                            root_id: target.root_id.clone(),
                            path,
                        });
                    }
                }
            }
            if let Some(trash_id) = action.get("trash_id").and_then(Value::as_str) {
                let (root_id, path): (String, String) =
                    sqlx::query_as("SELECT root_id, path FROM trash WHERE id = $1")
                        .bind(trash_id)
                        .fetch_one(&state.db)
                        .await?;
                locations.push(Location { root_id, path });
            }
        }
    }
    Ok(locations)
}

/// Unresolved and active operations protect only their own source/target/companion paths; an
/// unresolved recovery never blocks a whole share or server.
async fn operation_footprints(
    state: &AppState,
    share: &Share,
    recovery_parents: &[String],
) -> AppResult<Vec<String>> {
    operation_footprints_for(state, share, recovery_parents, None).await
}

async fn operation_footprints_for(
    state: &AppState,
    share: &Share,
    recovery_parents: &[String],
    staging_parent: Option<&str>,
) -> AppResult<Vec<String>> {
    Ok(
        operation_dependencies_for(state, share, recovery_parents, staging_parent)
            .await?
            .into_iter()
            .map(|(_, path)| path)
            .collect(),
    )
}

pub(crate) async fn operation_dependencies(
    state: &AppState,
    share: &Share,
) -> AppResult<Vec<(String, String)>> {
    operation_dependencies_for(state, share, &[], None).await
}

async fn operation_dependencies_for(
    state: &AppState,
    share: &Share,
    recovery_parents: &[String],
    staging_parent: Option<&str>,
) -> AppResult<Vec<(String, String)>> {
    let server: Option<String> =
        sqlx::query_scalar("SELECT server_id FROM mappings WHERE root_id = $1")
            .bind(&share.root_id)
            .fetch_one(&state.db)
            .await?;
    let rows: Vec<(String, String, String, String, i64)> = sqlx::query_as(
        "SELECT id, request_json, admitted_server_ids_json, server_ids_json,
                (CASE WHEN NOT recovery_resolved AND status IN ('partial','recovery_required') THEN 1 ELSE 0 END)::bigint
         FROM operations o WHERE
             status IN ('running','waiting_maintenance')
             OR (NOT recovery_resolved AND status IN ('queued','failed','cancelled','partial','recovery_required'))
             OR EXISTS(SELECT 1 FROM pending_peer_ops WHERE operation_id = o.id)
             OR EXISTS(SELECT 1 FROM pending_peer_events WHERE operation_id = o.id)",
    ).fetch_all(&state.db).await?;
    let mut blocked = Vec::new();
    for (id, request, admitted, planned_servers, barrier) in rows {
        // This exception only admits transport/staging for a manifest-verified in-parent
        // restoration. The executor still owns and verifies the original held write barrier.
        if staging_parent == Some(id.as_str()) {
            continue;
        }
        if barrier == 0 && recovery_parents.contains(&id) {
            continue;
        }
        let request: Value = serde_json::from_str(&request)?;
        let locations = request_locations(state, &request).await?;
        // Malformed persisted requests must not silently lose their safety footprint.
        if locations.is_empty() {
            return Err(AppError::conflict(
                "recovery_required",
                format!("operation {id} has an unverifiable footprint"),
            ));
        }
        match serde_json::from_str::<Vec<String>>(&admitted) {
            Ok(_) => {}
            Err(_) => {
                let planned: Vec<String> = serde_json::from_str(&planned_servers)?;
                let mut affected = locations.iter().any(|loc| loc.root_id == share.root_id)
                    || server.as_ref().is_some_and(|s| planned.contains(s));
                for location in &locations {
                    let linked: Option<String> =
                        sqlx::query_scalar("SELECT server_id FROM mappings WHERE root_id = $1")
                            .bind(&location.root_id)
                            .fetch_optional(&state.db)
                            .await?
                            .flatten();
                    affected |= server.is_some() && linked == server;
                }
                if affected {
                    return Err(AppError::conflict(
                        "recovery_required",
                        format!("operation {id} has unverifiable admitted servers"),
                    ));
                }
                continue;
            }
        };
        blocked.extend(
            locations
                .iter()
                .filter_map(|loc| share_path(share, loc).map(|path| (id.clone(), path))),
        );
    }
    Ok(blocked)
}

pub(super) async fn require_operations_stable(
    state: &AppState,
    share: &Share,
    paths: &[&str],
) -> AppResult<()> {
    require_operations_stable_for(state, share, paths, &[]).await
}

async fn require_operations_stable_for(
    state: &AppState,
    share: &Share,
    paths: &[&str],
    recovery_parents: &[String],
) -> AppResult<()> {
    require_operations_stable_except(state, share, paths, recovery_parents, &[]).await
}

pub(super) async fn require_move_choice_stable(
    state: &AppState,
    share: &Share,
    paths: &[&str],
    conflict_id: &str,
) -> AppResult<()> {
    let retained = retained_choice_transfers(state, share, conflict_id).await?;
    let parents = publication_conflict_parents(state, share, conflict_id).await?;
    require_operations_stable_except(state, share, paths, &parents, &retained).await
}

pub(super) async fn publication_conflict_parents(
    state: &AppState,
    share: &Share,
    conflict_id: &str,
) -> AppResult<Vec<String>> {
    sqlx::query_scalar(
        "SELECT DISTINCT o.id FROM conflicts c
         JOIN shares s ON s.id=c.share_id
         JOIN sync_recovery_links l ON l.kind='conflict' AND l.target_id=c.id
         JOIN sync_recovery r ON r.id=l.recovery_id AND r.kind='operation' AND r.state='needs_decision'
         JOIN operations o ON o.id=r.target_id AND o.source='peer' AND o.status='failed'
             AND o.recovery_resolved=false AND o.cancel_requested=false
         JOIN operation_items i ON i.operation_id=o.id AND i.idx=0 AND i.kind='publish_upload'
             AND i.status='failed' AND i.error_code='destination_exists' AND i.journal_json IS NULL
         JOIN LATERAL (SELECT CASE WHEN i.action_json IS JSON THEN i.action_json::jsonb END AS j) aj ON true
         JOIN uploads u ON u.operation_id=o.id AND u.principal=o.principal AND u.status='failed'
             AND aj.j ->> 'upload_id'=u.id
         JOIN LATERAL (SELECT CASE WHEN u.request_json IS JSON THEN u.request_json::jsonb END AS j) uj ON true
         JOIN transfer_history h ON h.operation_id=o.id AND o.principal='peer:'||h.peer_id
             AND u.idempotency_key='peer-transfer:'||h.id
             AND h.vv_json IS NOT NULL
             AND uj.j ->> 'idempotency_key'=u.idempotency_key
             AND uj.j ->> 'on_conflict'='fail'
             AND CASE WHEN jsonb_typeof(uj.j -> 'files')='array'
                 THEN jsonb_array_length(uj.j -> 'files') END=1
             AND lower(uj.j #>> '{files,0,sha256}')=lower(h.sha256)
             AND uj.j #>> '{files,0,size}'=h.size::text
             AND uj.j #>> '{target,root_id}'=$1
             AND CASE WHEN uj.j #>> '{target,path}'=''
                 THEN uj.j #>> '{files,0,name}'
                 ELSE (uj.j #>> '{target,path}')||'/'||(uj.j #>> '{files,0,name}') END
               = CASE WHEN s.path='' THEN c.rel_path ELSE s.path||'/'||c.rel_path END
         WHERE c.id=$2 AND c.share_id=$3 AND c.status IN ('open','resolving')
             AND c.peer_id=h.peer_id AND c.share_id=h.share_id AND c.rel_path=h.rel_path
             AND (SELECT count(*) FROM operation_items WHERE operation_id=o.id)=1
             AND NOT EXISTS(SELECT 1 FROM pending_peer_ops WHERE operation_id=o.id)
             AND NOT EXISTS(SELECT 1 FROM pending_peer_events WHERE operation_id=o.id)",
    )
    .bind(&share.root_id)
    .bind(conflict_id)
    .bind(&share.id)
    .fetch_all(&state.db)
    .await
    .map_err(Into::into)
}

pub(super) async fn retained_choice_transfers(
    state: &AppState,
    share: &Share,
    conflict_id: &str,
) -> AppResult<Vec<String>> {
    sqlx::query_scalar(
        "SELECT t.id FROM transfers t JOIN pending_peer_ops p ON p.share_id=t.share_id AND p.peer_id=t.peer_id
         WHERE p.kind='move_decision_open' AND p.conflict_id=$1 AND p.share_id=$2
         AND t.status='cancelled' AND t.error='choice evidence changed; bytes retained'
         AND (EXISTS(SELECT 1 FROM jsonb_array_elements(CASE WHEN jsonb_typeof(p.vv_json::jsonb -> 'files')='array'
                 THEN p.vv_json::jsonb -> 'files' ELSE '[]'::jsonb END) f
           WHERE f.value ->> 'download'='true' AND f.value ->> 'path'=t.rel_path
           AND f.value ->> 'sha256'=t.sha256 AND f.value ->> 'size'=t.size::text)
           OR EXISTS(SELECT 1 FROM jsonb_array_elements_text(CASE WHEN jsonb_typeof(p.vv_json::jsonb -> 'retained_transfers')='array'
                 THEN p.vv_json::jsonb -> 'retained_transfers' ELSE '[]'::jsonb END) r WHERE r.value=t.id))",
    ).bind(conflict_id).bind(&share.id).fetch_all(&state.db).await.map_err(Into::into)
}

pub(super) async fn require_operations_stable_retained(
    state: &AppState,
    share: &Share,
    paths: &[&str],
    retained: &[String],
) -> AppResult<()> {
    require_operations_stable_except(state, share, paths, &[], retained).await
}

async fn require_operations_stable_except(
    state: &AppState,
    share: &Share,
    paths: &[&str],
    recovery_parents: &[String],
    retained_transfers: &[String],
) -> AppResult<()> {
    let blocked = operation_footprints(state, share, recovery_parents).await?;
    if blocked
        .iter()
        .any(|b| paths.is_empty() || paths.iter().any(|p| overlaps(p, b)))
    {
        return Err(AppError::conflict(
            "recovery_required",
            "peer footprint waits for unresolved managed operations",
        ));
    }
    require_unresolved_transfers_except(state, share, paths, retained_transfers).await
}

async fn require_unresolved_transfers(
    state: &AppState,
    share: &Share,
    paths: &[&str],
) -> AppResult<()> {
    require_unresolved_transfers_except(state, share, paths, &[]).await
}

async fn require_unresolved_transfers_except(
    state: &AppState,
    share: &Share,
    paths: &[&str],
    retained: &[String],
) -> AppResult<()> {
    let failed = unresolved_transfers(state, share).await?;
    if failed.iter().any(|(id, b)| {
        !retained.contains(id)
            && (paths.is_empty() || paths.iter().any(|p| *p != b && overlaps(p, b)))
    }) {
        return Err(AppError::conflict(
            "recovery_required",
            "A related file failed to sync. Retry or skip it in Sync issues.",
        ));
    }
    Ok(())
}

async fn unresolved_transfers(state: &AppState, share: &Share) -> AppResult<Vec<(String, String)>> {
    Ok(sqlx::query_as(
        "SELECT id,rel_path FROM transfers WHERE share_id = $1 AND status IN ('failed','cancelled')",
    )
    .bind(&share.id)
    .fetch_all(&state.db)
    .await?)
}

/// Inbox effects that hold back publication in a share, as `(event_json, operation_id)`.
async fn effect_events(
    state: &AppState,
    share: &Share,
) -> AppResult<Vec<(String, Option<String>)>> {
    Ok(sqlx::query_as(
        "SELECT event_json,operation_id FROM peer_inbox WHERE share_name = $1 AND status NOT IN ('done','awaiting_content')
         AND (error IS NOT NULL OR operation_id IS NOT NULL)
         AND NOT EXISTS(SELECT 1 FROM peer_inbox_dependencies d JOIN peer_inbox b
             ON b.peer_id = d.depends_peer_id AND b.seq = d.depends_seq
             WHERE d.peer_id = peer_inbox.peer_id AND d.seq = peer_inbox.seq AND b.status = 'awaiting_content')",
    )
    .bind(&share.name)
    .fetch_all(&state.db)
    .await?)
}

/// Share-wide evidence of the plain transfer gate ([`require_stable_transfer`] without a
/// restoration parent or recovery links), read once so a scheduler pass need not re-read it for
/// every queued row. It only identifies rows that this evidence holds back; every other row must
/// still pass the full gate before it is claimed. Active operations are not part of it: the full
/// gate checks them per row.
pub(crate) struct TransferEvidence {
    footprints: Vec<String>,
    failed: Vec<String>,
    root_available: bool,
    /// Valid effects other than share enablement, in gate order, with a lazily read decision.
    events: Vec<(PeerEvent, Option<bool>)>,
}

impl TransferEvidence {
    pub(crate) async fn read(state: &AppState, share: &Share) -> AppResult<Self> {
        let footprints = operation_footprints(state, share, &[]).await?;
        let failed = unresolved_transfers(state, share)
            .await?
            .into_iter()
            .map(|(_, path)| path)
            .collect();
        let root_available = files::root(&state.db, &share.root_id).await?.available();
        let mut events = Vec::new();
        for (raw, _) in effect_events(state, share).await? {
            let event: PeerEvent = serde_json::from_str(&raw)?;
            event_valid(&event)?;
            if event.kind != SHARE_ENABLED {
                events.push((event, None));
            }
        }
        Ok(Self {
            footprints,
            failed,
            root_available,
            events,
        })
    }

    /// Whether this evidence holds back a transfer of `path`. An error means only the full gate
    /// can decide.
    pub(crate) async fn holds_back(
        &mut self,
        state: &AppState,
        share: &Share,
        path: &str,
    ) -> AppResult<bool> {
        if self.footprints.iter().any(|b| overlaps(path, b))
            || self.failed.iter().any(|b| path != b && overlaps(path, b))
            || !self.root_available
        {
            return Ok(true);
        }
        for (event, decided) in &mut self.events {
            if !self::paths(event).iter().any(|b| overlaps(path, b)) {
                continue;
            }
            let decided = match *decided {
                Some(decided) => decided,
                None => *decided.insert(conflict_decision(state, share, event).await?.is_some()),
            };
            if !decided {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Uncertain paths for scans, including inbox effects and queued downloads. An empty path
/// means the whole share is protected. Scanners must skip deletion inference there too.
pub async fn blocked_footprints(state: &AppState, share: &Share) -> AppResult<Vec<String>> {
    let mut blocked = operation_footprints(state, share, &[]).await?;
    let events: Vec<String> = sqlx::query_scalar(
        "SELECT event_json FROM peer_inbox WHERE share_name = $1 AND status != 'done'",
    )
    .bind(&share.name)
    .fetch_all(&state.db)
    .await?;
    for raw in events {
        let event: PeerEvent = serde_json::from_str(&raw)?;
        if conflict_decision(state, share, &event).await?.is_some() {
            continue;
        }
        if event.kind != SHARE_ENABLED {
            blocked.extend(paths(&event).into_iter().map(str::to_owned));
        }
    }
    let transfers: Vec<String> = sqlx::query_scalar(
        "SELECT rel_path FROM transfers WHERE share_id = $1 AND status IN ('queued','running','failed','cancelled')",
    ).bind(&share.id).fetch_all(&state.db).await?;
    blocked.extend(transfers);
    let inventory: Vec<String> =
        sqlx::query_scalar("SELECT path FROM peer_backfill_inbox WHERE share_id = $1")
            .bind(&share.id)
            .fetch_all(&state.db)
            .await?;
    blocked.extend(inventory);
    Ok(blocked)
}

/// Scoped counterpart to the legacy global failure gate, for transfer publication.
pub async fn require_stable_share(
    state: &AppState,
    share: &Share,
    paths: &[&str],
) -> AppResult<()> {
    require_stable_share_for(state, share, paths, &[]).await
}

pub(crate) async fn require_stable_transfer(
    state: &AppState,
    share: &Share,
    paths: &[&str],
    transfer_id: &str,
) -> AppResult<()> {
    if let Some(parent) = super::admin::restore_transfer_parent(state, transfer_id).await? {
        let blocked = operation_footprints_for(state, share, &[], Some(&parent)).await?;
        if blocked
            .iter()
            .any(|b| paths.is_empty() || paths.iter().any(|p| overlaps(p, b)))
        {
            return Err(AppError::conflict(
                "recovery_required",
                "restoration transport waits for another operation",
            ));
        }
        return require_stable_share_effects(state, share, paths, &[parent]).await;
    }
    let parents: Vec<String> = sqlx::query_scalar(
        "WITH RECURSIVE ancestors(kind,target_id) AS (
            SELECT r.kind,r.target_id FROM sync_recovery_links l
            JOIN sync_recovery r ON r.id=l.recovery_id WHERE l.kind='transfer' AND l.target_id=$1
            UNION
            SELECT r.kind,r.target_id FROM sync_recovery_links l
            JOIN sync_recovery r ON r.id=l.recovery_id
            JOIN ancestors a ON a.kind=l.kind AND a.target_id=l.target_id
        ) SELECT target_id FROM ancestors WHERE kind='operation'",
    )
    .bind(transfer_id)
    .fetch_all(&state.db)
    .await?;
    if parents.is_empty() {
        return super::require_stable_share(state, share, paths).await;
    }
    require_stable_share_for(state, share, paths, &parents).await
}

pub(super) async fn require_stable_share_for(
    state: &AppState,
    share: &Share,
    paths: &[&str],
    recovery_parents: &[String],
) -> AppResult<()> {
    require_operations_stable_for(state, share, paths, recovery_parents).await?;
    require_stable_share_effects(state, share, paths, recovery_parents).await
}

async fn require_stable_share_effects(
    state: &AppState,
    share: &Share,
    paths: &[&str],
    recovery_parents: &[String],
) -> AppResult<()> {
    files::root(&state.db, &share.root_id)
        .await?
        .ensure_available()?;
    let events = effect_events(state, share).await?;
    let mut transfers_checked = false;
    for (raw, operation) in events {
        if operation
            .as_ref()
            .is_some_and(|id| recovery_parents.contains(id))
        {
            continue;
        }
        if !transfers_checked {
            require_unresolved_transfers(state, share, paths).await?;
            transfers_checked = true;
        }
        let event: PeerEvent = serde_json::from_str(&raw)?;
        event_valid(&event)?;
        if event.kind == SHARE_ENABLED {
            continue;
        }
        let event_paths = self::paths(&event);
        if !paths.is_empty()
            && !paths
                .iter()
                .any(|p| event_paths.iter().any(|b| overlaps(p, b)))
        {
            continue;
        }
        if conflict_decision(state, share, &event).await?.is_none() {
            return Err(AppError::conflict(
                "recovery_required",
                "peer publication waits for a dependent inbox effect",
            ));
        }
    }
    Ok(())
}

pub(super) async fn processing_error(state: &AppState, peer_id: &str) -> AppResult<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT error FROM peer_inbox WHERE peer_id = $1 AND status != 'done' AND error IS NOT NULL
         UNION ALL SELECT error FROM peer_backfill_inbox WHERE peer_id = $2 AND error IS NOT NULL LIMIT 1",
    ).bind(peer_id).bind(peer_id).fetch_optional(&state.db).await?)
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn retained_peer_waits_are_reported_when_the_peer_is_offline() {
        use tracing::instrument::WithSubscriber;

        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::AppState::new(
            crate::config::Config::for_tests(dir.path()),
            crate::db::connect(dir.path()).await.unwrap(),
            crate::crypto::SecretBox::open_or_create(dir.path()).unwrap(),
        )
        .await
        .unwrap();
        sqlx::query("INSERT INTO peers(id,name,url,secret_enc,status,created_at) VALUES('peer','Peer','https://peer.example','unused','offline',$1)")
            .bind(crate::db::now()).execute(&state.db).await.unwrap();
        sqlx::query("INSERT INTO shares(id,name,root_id,path,peer_ids_json,enabled) VALUES('share','Archive','photos','','[\"peer\"]',true)")
            .execute(&state.db).await.unwrap();
        sqlx::query("INSERT INTO operations(id,idempotency_key,principal,source,request_json,status,created_at) VALUES('op','op','admin:test','admin','{}','queued',$1)")
            .bind(crate::db::now()).execute(&state.db).await.unwrap();
        for (seq, status, operation, error) in [
            (7, "received", None, Some("A retained failure")),
            (8, "awaiting_content", None, None),
            (9, "applying", Some("op"), None),
            (10, "received", None, None),
        ] {
            sqlx::query("INSERT INTO peer_inbox(peer_id,seq,origin,origin_seq,share_name,event_json,status,operation_id,error) VALUES('peer',$1,'origin',$2,'Archive','{}',$3,$4,$5)")
                .bind(seq).bind(seq).bind(status).bind(operation).bind(error)
                .execute(&state.db).await.unwrap();
        }
        sqlx::query("INSERT INTO peer_inbox_dependencies(peer_id,seq,depends_peer_id,depends_seq) VALUES('peer',10,'peer',8)")
            .execute(&state.db).await.unwrap();
        sqlx::query("INSERT INTO peer_backfill_inbox(peer_id,share_id,path,entry_json,error) VALUES('peer','share','photo.example.jpg','{}','An inventory failure')")
            .execute(&state.db).await.unwrap();

        let (output, subscriber) = crate::test_support::logs_at(tracing::Level::INFO);
        let worker =
            tokio::spawn(super::super::transfer::run(state.clone()).with_subscriber(subscriber));
        let found = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
                if logs.contains("event_seq=7")
                    && logs.contains("A retained failure")
                    && logs.contains("event_seq=8")
                    && logs.contains("matching file content")
                    && logs.contains("event_seq=9")
                    && logs.contains("managed operation")
                    && logs.contains("event_seq=10")
                    && logs.contains("earlier overlapping peer event")
                    && logs.contains("photo.example.jpg")
                    && logs.contains("An inventory failure")
                    && logs.contains("next_retry")
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        worker.abort();
        let _ = worker.await;
        let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(found.is_ok(), "{logs}");
    }

    #[tokio::test]
    async fn admitted_event_logs_its_dependency_after_receipt_commits() {
        use tracing::instrument::WithSubscriber;

        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::AppState::new(
            crate::config::Config::for_tests(dir.path()),
            crate::db::connect(dir.path()).await.unwrap(),
            crate::crypto::SecretBox::open_or_create(dir.path()).unwrap(),
        )
        .await
        .unwrap();
        sqlx::query("INSERT INTO peers(id,name,url,secret_enc,status,created_at) VALUES('peer','Peer','https://peer.example','unused','online',$1)")
            .bind(crate::db::now()).execute(&state.db).await.unwrap();
        let peer = super::net::Peer {
            id: "peer".into(),
            name: "Peer".into(),
            url: "https://peer.example".into(),
            instance_id: Some("example".into()),
            secret: "synthetic".into(),
            cursor: 0,
        };
        let event = |seq, kind: &str, path: &str| super::PeerEvent {
            seq,
            origin: "origin".into(),
            origin_seq: seq,
            share: "Archive".into(),
            kind: kind.into(),
            data: super::EventData {
                path: path.into(),
                ..Default::default()
            },
        };
        let page = super::EventPage {
            events: vec![
                event(1, "folder_created", "album"),
                event(2, "file_deleted", "album/photo.example.jpg"),
            ],
            next: 2,
        };
        let (output, subscriber) = crate::test_support::logs_at(tracing::Level::INFO);
        super::admit(&state, &peer, 0, &page)
            .with_subscriber(subscriber)
            .await
            .unwrap();
        let dependency: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM peer_inbox_dependencies WHERE peer_id='peer' AND seq=2",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        assert_eq!(dependency, 1);
        let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(
            logs.contains("peer=peer") && logs.contains("event_seq=2"),
            "{logs}"
        );
        assert!(logs.contains("earlier overlapping peer event"), "{logs}");
        assert!(logs.contains("after the earlier event finishes"), "{logs}");

        let rejected = super::EventPage {
            events: vec![
                event(3, "folder_created", "new-album"),
                event(4, "file_deleted", "new-album/photo.example.jpg"),
                event(5, "invalid", "invalid"),
            ],
            next: 5,
        };
        let (output, subscriber) = crate::test_support::logs_at(tracing::Level::INFO);
        assert!(
            super::admit(&state, &peer, 2, &rejected)
                .with_subscriber(subscriber)
                .await
                .is_err()
        );
        let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(!logs.contains("event_seq=4"), "{logs}");
    }

    #[tokio::test]
    async fn retained_inventory_failure_logs_its_item_and_retry_once() {
        use tracing::instrument::WithSubscriber;

        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::AppState::new(
            crate::config::Config::for_tests(dir.path()),
            crate::db::connect(dir.path()).await.unwrap(),
            crate::crypto::SecretBox::open_or_create(dir.path()).unwrap(),
        )
        .await
        .unwrap();
        sqlx::query("INSERT INTO peers(id,name,url,secret_enc,status,created_at) VALUES('peer','Peer','https://peer.example','unused','online',$1)")
            .bind(crate::db::now()).execute(&state.db).await.unwrap();
        sqlx::query("INSERT INTO shares(id,name,root_id,path,peer_ids_json,enabled) VALUES('share','Archive','missing','','[\"peer\"]',true)")
            .execute(&state.db).await.unwrap();
        sqlx::query("INSERT INTO peer_backfill_inbox(peer_id,share_id,path,entry_json) VALUES('peer','share','photo.example.jpg',$1)")
            .bind(serde_json::json!({"path":"photo.example.jpg","size":10,"mtime_ns":0,"deleted":false,"vv":{}}).to_string())
            .execute(&state.db).await.unwrap();
        let peer = super::net::Peer {
            id: "peer".into(),
            name: "Peer".into(),
            url: "https://peer.example".into(),
            instance_id: Some("example".into()),
            secret: "synthetic".into(),
            cursor: 0,
        };
        let task = crate::activity::Task::start(&state, "inventory", "Inventory", "peer", None)
            .await
            .unwrap();
        super::replay_inventory(&state, &peer, &task).await.unwrap();
        let state = crate::state::AppState::new(
            crate::config::Config::for_tests(dir.path()),
            crate::db::connect(dir.path()).await.unwrap(),
            crate::crypto::SecretBox::open_or_create(dir.path()).unwrap(),
        )
        .await
        .unwrap();
        let task = crate::activity::Task::start(&state, "inventory", "Inventory", "peer", None)
            .await
            .unwrap();
        let (output, subscriber) = crate::test_support::logs();
        for _ in 0..2 {
            super::replay_inventory(&state, &peer, &task)
                .with_subscriber(subscriber.clone())
                .await
                .unwrap();
        }
        let reason: String = sqlx::query_scalar(
            "SELECT error FROM peer_backfill_inbox WHERE peer_id='peer' AND path='photo.example.jpg'",
        )
        .fetch_one(&state.db)
        .await
        .unwrap();
        let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(
            logs.contains("peer=peer") && logs.contains("share=share"),
            "{logs}"
        );
        assert!(
            logs.contains("photo.example.jpg") && logs.contains(&reason),
            "{logs}"
        );
        assert!(
            logs.contains("when peer inventory is next replayed"),
            "{logs}"
        );
        assert_eq!(
            logs.matches("peer inventory deferred:").count(),
            1,
            "{logs}"
        );
    }

    #[tokio::test]
    async fn retained_peer_event_failure_logs_item_and_retry_once() {
        use tracing::instrument::WithSubscriber;

        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::AppState::new(
            crate::config::Config::for_tests(dir.path()),
            crate::db::connect(dir.path()).await.unwrap(),
            crate::crypto::SecretBox::open_or_create(dir.path()).unwrap(),
        )
        .await
        .unwrap();
        sqlx::query("INSERT INTO peers(id,name,url,secret_enc,status,created_at) VALUES('peer','Peer','https://peer.example','unused','online',$1)")
            .bind(crate::db::now()).execute(&state.db).await.unwrap();
        sqlx::query("INSERT INTO peer_inbox(peer_id,seq,origin,origin_seq,share_name,event_json,error) VALUES('peer',7,'origin',1,'Archive','{}','Waiting for a managed operation')")
            .execute(&state.db).await.unwrap();
        let (output, subscriber) = crate::test_support::logs();
        for expected in [false, false] {
            assert_eq!(
                super::record_error(&state, "peer", 7, "Waiting for a managed operation", None)
                    .with_subscriber(subscriber.clone())
                    .await
                    .unwrap(),
                expected
            );
        }
        let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(
            logs.contains("peer=peer") && logs.contains("event_seq=7"),
            "{logs}"
        );
        assert!(logs.contains("Waiting for a managed operation"), "{logs}");
        assert!(
            logs.contains("when peer events are next replayed"),
            "{logs}"
        );
        assert_eq!(logs.matches("peer effect deferred:").count(), 1, "{logs}");
    }
}
