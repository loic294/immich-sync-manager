//! The Immich write barrier.
//!
//! ISM owns file detection, so Immich's library watcher and scheduled library scan stay off
//! permanently: [`apply_immich_settings`] turns them off at enrollment, and a periodic check
//! raises a drift alert (refusing writes) when either comes back on. Before a managed operation
//! touches library files, the barrier pauses Immich's `library` queue, the only queue that
//! imports files or marks them offline, and confirms on [`IDLE_CONFIRMATIONS`](ism_core::maintenance::IDLE_CONFIRMATIONS) consecutive polls
//! that it is paused with no active job. Jobs queued while it is paused (a scan an administrator
//! starts in Immich, say) wait in `waiting` and only run after the release, which was verified
//! on stock Immich v3.4.1, so they do not hold up admission. Overlapping operations share the pause through a persisted reference
//! count; the last release resumes the queue and wakes the scan scheduler. Anything that cannot
//! be verified keeps writes refused (fail closed).
//!
//! Other queues keep running. `sidecar` and `metadataExtraction` jobs read files by the asset's
//! database path; a managed move changes the file and the row in one checked transaction, so a
//! job racing a move reads a missing file and fails without changing the asset, and a sidecar
//! row that changed meanwhile makes the transaction's row check fail (recovery, not data loss).

use std::collections::HashMap;
use std::time::Duration;

use ism_core::dto::{CreateUpload, OperationAction};
use ism_core::maintenance::{Admission, IdleConfirmation, MaintenanceState, Phase};

use crate::error::{AppError, AppResult};
use crate::immich::api::{self, Api, SCAN_ENABLED, WATCH_ENABLED};
use crate::immich::registry::{self, Server};
use crate::state::{AppState, ServerEvent};

/// The queue the barrier pauses.
pub const LIBRARY_QUEUE: &str = "library";

/// Error code for "this Immich server cannot take changes right now". Callers put the work off
/// and retry later; it never blocks work for other files or servers.
pub const UNAVAILABLE: &str = "immich_unavailable";

/// The longest one operation waits for a server to become ready before putting itself off, so
/// a slow or offline Immich cannot keep an executor slot for long.
const MAX_ADMISSION_WAIT: Duration = Duration::from_secs(60);

/// Remembers that a server just failed to answer.
#[derive(Default)]
pub(crate) struct Breaker {
    failures: u32,
    until: Option<tokio::time::Instant>,
}

fn unavailable(message: impl Into<String>) -> AppError {
    AppError::conflict(UNAVAILABLE, message)
}

fn breaker_open(state: &AppState, server_id: &str) -> bool {
    let breakers = state
        .immich_breaker
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    breakers
        .get(server_id)
        .and_then(|breaker| breaker.until)
        .is_some_and(|until| tokio::time::Instant::now() < until)
}

fn trip_breaker(state: &AppState, server_id: &str) {
    let mut breakers = state
        .immich_breaker
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let breaker = breakers.entry(server_id.to_owned()).or_default();
    breaker.failures = breaker.failures.saturating_add(1);
    let wait = Duration::from_secs(5 << breaker.failures.min(5));
    breaker.until = Some(tokio::time::Instant::now() + wait.min(Duration::from_secs(120)));
}

fn close_breaker(state: &AppState, server_id: &str) {
    state
        .immich_breaker
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(server_id);
}

async fn update<T>(
    state: &AppState,
    server_id: &str,
    f: impl FnOnce(&mut MaintenanceState) -> T,
) -> AppResult<(T, MaintenanceState)> {
    let _guard = state.maintenance_lock.lock().await;
    let server = registry::server(state, server_id).await?;
    let mut m = server.maintenance;
    let out = f(&mut m);
    registry::save_maintenance(state, server_id, &m).await?;
    Ok((out, m))
}

fn immich(e: api::ApiError) -> AppError {
    AppError::conflict("immich_error", crate::error::redact(&e.to_string()))
}

fn blocked(message: impl Into<String>) -> AppError {
    AppError::conflict("maintenance_blocked", message)
}

/// Waits until the server admits one managed operation, pausing the library queue if needed.
/// The barrier was verified end to end against stock Immich v3.4.1
/// (`docker/immich-proof/RESULTS.md`).
pub async fn acquire(state: &AppState, server_id: &str) -> AppResult<()> {
    acquire_inner(state, server_id, None).await
}

/// Acquires a barrier for an interrupted operation without an anonymous holder.
pub async fn acquire_recovery(
    state: &AppState,
    server_id: &str,
    operation_id: &str,
) -> AppResult<()> {
    acquire_inner(state, server_id, Some(operation_id)).await
}

async fn acquire_inner(
    state: &AppState,
    server_id: &str,
    recovery_operation: Option<&str>,
) -> AppResult<()> {
    let deadline = tokio::time::Instant::now()
        + state
            .config
            .timing
            .admission_timeout
            .min(MAX_ADMISSION_WAIT);
    if recovery_operation.is_none()
        && breaker_open(state, server_id)
        && registry::server(state, server_id).await?.maintenance.phase == Phase::Idle
    {
        return Err(unavailable(
            "Immich did not answer recently; this will be retried later",
        ));
    }
    loop {
        let admission = match recovery_operation {
            Some(operation_id) => recovery_admission(state, server_id, operation_id).await?,
            None => {
                update(state, server_id, |m| {
                    let admission = m.join_admission();
                    match admission {
                        Admission::Admit => m.admit(),
                        Admission::Prepare => m.begin_prepare(),
                        Admission::Wait | Admission::Deny(_) => {}
                    }
                    admission
                })
                .await?
                .0
            }
        };
        match admission {
            Admission::Admit => return Ok(()),
            Admission::Prepare => return prepare(state, server_id, recovery_operation).await,
            Admission::Deny(message) => return Err(blocked(message)),
            Admission::Wait => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(unavailable(
                        "Immich did not become ready for changes in time",
                    ));
                }
                state.maintenance_wake.notify_waiters();
                tokio::time::sleep(state.config.timing.poll).await;
            }
        }
    }
}

async fn recovery_admission(
    state: &AppState,
    server_id: &str,
    operation_id: &str,
) -> AppResult<Admission> {
    let _guard = state.maintenance_lock.lock().await;
    let mut tx = crate::db::begin_write(&state.db, &format!("server:{server_id}")).await?;
    let raw: String = sqlx::query_scalar("SELECT maintenance_json FROM immich_servers WHERE id=$1")
        .bind(server_id)
        .fetch_one(&mut *tx)
        .await?;
    let mut maintenance: MaintenanceState = serde_json::from_str(&raw)?;
    let admission = maintenance.admission();
    match &admission {
        Admission::Admit => {
            if !maintenance.queue_paused_by_ism {
                return Err(AppError::conflict(
                    "recovery_changed",
                    "maintenance changed during recovery admission",
                ));
            }
            attach_recovery(&mut tx, server_id, operation_id, &mut maintenance).await?;
        }
        Admission::Prepare => maintenance.begin_prepare(),
        Admission::Wait | Admission::Deny(_) => {}
    }
    if matches!(admission, Admission::Admit | Admission::Prepare) {
        sqlx::query("UPDATE immich_servers SET maintenance_json=$1 WHERE id=$2")
            .bind(serde_json::to_string(&maintenance)?)
            .bind(server_id)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    if matches!(admission, Admission::Admit | Admission::Prepare) {
        state.emit(ServerEvent::MaintenanceChanged {
            server_id: server_id.to_owned(),
        });
        state.maintenance_wake.notify_waiters();
    }
    Ok(admission)
}

async fn attach_recovery(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    server_id: &str,
    operation_id: &str,
    maintenance: &mut MaintenanceState,
) -> AppResult<()> {
    let raw: Option<String> = sqlx::query_scalar(
        "SELECT admitted_server_ids_json FROM operations WHERE id=$1 AND status='recovery_required' AND NOT recovery_resolved",
    )
    .bind(operation_id)
    .fetch_optional(&mut **tx)
    .await?;
    let raw = raw.ok_or_else(|| {
        AppError::conflict(
            "recovery_changed",
            "operation changed during recovery admission",
        )
    })?;
    let mut admitted: Vec<String> = serde_json::from_str(&raw)?;
    if admitted.iter().any(|id| id == server_id) {
        return Err(AppError::conflict(
            "recovery_changed",
            "operation changed during recovery admission",
        ));
    }
    admitted.push(server_id.to_owned());
    let updated = sqlx::query("UPDATE operations SET admitted_server_ids_json=$1 WHERE id=$2 AND status='recovery_required' AND NOT recovery_resolved")
        .bind(serde_json::to_string(&admitted)?)
        .bind(operation_id)
        .execute(&mut **tx)
        .await?;
    if updated.rows_affected() != 1 {
        return Err(AppError::conflict(
            "recovery_changed",
            "operation changed during recovery admission",
        ));
    }
    maintenance.unresolved_recoveries += 1;
    maintenance.require_recovery("finishing interrupted filesystem move");
    Ok(())
}

/// Checks the settings, pauses the library queue and confirms it idle. On failure the queue is
/// resumed (when possible) and the server blocked; no file has been touched.
async fn prepare(
    state: &AppState,
    server_id: &str,
    recovery_operation: Option<&str>,
) -> AppResult<()> {
    crate::activity::observe(
        state,
        format!("prepare:{server_id}"),
        "Prepare Immich write barrier",
        server_id,
        Some("/servers"),
        |task| async move { prepare_reporting(state, server_id, recovery_operation, &task).await },
    )
    .await
}

async fn prepare_reporting(
    state: &AppState,
    server_id: &str,
    recovery_operation: Option<&str>,
    task: &crate::activity::Reporter,
) -> AppResult<()> {
    task.phase("Verifying settings and pausing the Immich library queue");
    let server = registry::server(state, server_id).await?;
    let outcome = match registry::admin_api(state, &server).await {
        Ok(api) => pause_confirmed(state, &api, task)
            .await
            .map_err(|e| (Some(api), e)),
        Err(e) => Err((None, PauseError::Other(e))),
    };
    match outcome {
        Ok(()) => {
            if let Some(operation_id) = recovery_operation {
                if let Err(error) = finish_recovery_prepare(state, server_id, operation_id).await {
                    if let Err(block_error) =
                        record_failed_recovery_prepare(state, server_id, server.maintenance.epoch)
                            .await
                    {
                        tracing::error!(server = %server.name, error = %block_error.message(), "could not record failed recovery admission");
                        let state = state.clone();
                        let server_id = server_id.to_owned();
                        let epoch = server.maintenance.epoch;
                        tokio::spawn(async move {
                            retry_failed_recovery_prepare(state, server_id, epoch).await;
                        });
                    }
                    return Err(error);
                }
            } else {
                update(state, server_id, MaintenanceState::prepared).await?;
            }
            tracing::info!(server = %server.name, "library queue paused; changes admitted");
            close_breaker(state, server_id);
            Ok(())
        }
        Err((api, PauseError::Drift(message))) => {
            let resumed = resume_queue(api.as_ref()).await;
            update(state, server_id, |m| {
                m.drift = Some(message.clone());
                if resumed {
                    m.resumed();
                } else {
                    m.block("could not resume Immich's library queue; retry");
                }
            })
            .await?;
            tracing::warn!(server = %server.name, "{message}");
            Err(blocked(message))
        }
        Err((api, PauseError::Other(e))) => {
            let message = format!("could not pause Immich safely: {}", e.message());
            let resumed = resume_queue(api.as_ref()).await;
            // An unreachable or busy Immich is not a lasting fault: later attempts try again,
            // and the maintenance worker keeps trying to resume a queue it could not resume.
            update(state, server_id, |m| {
                if resumed {
                    m.resumed();
                } else {
                    m.phase = Phase::Resuming;
                    m.message = Some(message.clone());
                }
            })
            .await?;
            trip_breaker(state, server_id);
            Err(unavailable(message))
        }
    }
}

async fn record_failed_recovery_prepare(
    state: &AppState,
    server_id: &str,
    epoch: u64,
) -> AppResult<()> {
    update(state, server_id, |m| {
        if m.phase == Phase::Preparing && m.epoch == epoch {
            m.block("could not record recovery admission; retry");
        }
    })
    .await?;
    Ok(())
}

async fn retry_failed_recovery_prepare(state: AppState, server_id: String, epoch: u64) {
    let mut delay = Duration::from_secs(1);
    loop {
        tokio::time::sleep(delay).await;
        match record_failed_recovery_prepare(&state, &server_id, epoch).await {
            Ok(()) => return,
            Err(error) if error.code() == "not_found" => {
                tracing::error!(server = %server_id, "cannot record failed recovery admission: {}", error.message());
                return;
            }
            Err(error) => {
                tracing::warn!(server = %server_id, "retrying failed recovery admission bookkeeping: {}", error.message());
                delay = (delay * 2).min(Duration::from_secs(60));
            }
        }
    }
}

async fn finish_recovery_prepare(
    state: &AppState,
    server_id: &str,
    operation_id: &str,
) -> AppResult<()> {
    let _guard = state.maintenance_lock.lock().await;
    let mut tx = crate::db::begin_write(&state.db, &format!("server:{server_id}")).await?;
    let raw: String = sqlx::query_scalar("SELECT maintenance_json FROM immich_servers WHERE id=$1")
        .bind(server_id)
        .fetch_one(&mut *tx)
        .await?;
    let mut maintenance: MaintenanceState = serde_json::from_str(&raw)?;
    if maintenance.phase != Phase::Preparing
        || !maintenance.queue_paused_by_ism
        || maintenance.drift.is_some()
    {
        return Err(AppError::conflict(
            "recovery_changed",
            "maintenance changed during recovery admission",
        ));
    }
    attach_recovery(&mut tx, server_id, operation_id, &mut maintenance).await?;
    sqlx::query("UPDATE immich_servers SET maintenance_json=$1 WHERE id=$2")
        .bind(serde_json::to_string(&maintenance)?)
        .bind(server_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    state.emit(ServerEvent::MaintenanceChanged {
        server_id: server_id.to_owned(),
    });
    state.maintenance_wake.notify_waiters();
    Ok(())
}

/// Resumes the library queue; false when that failed or no API is available.
async fn resume_queue(api: Option<&Api>) -> bool {
    match api {
        Some(api) => api.set_queue_paused(LIBRARY_QUEUE, false).await.is_ok(),
        None => false,
    }
}

enum PauseError {
    Drift(String),
    Other(AppError),
}

impl From<AppError> for PauseError {
    fn from(e: AppError) -> Self {
        Self::Other(e)
    }
}

/// The drift message when Immich's watcher or scheduled scan is not off.
async fn settings_drift(api: &Api) -> AppResult<Option<String>> {
    let config = api.get_config().await.map_err(immich)?;
    Ok(ism_core::maintenance::settings_drift(
        api::config_bool(&config, WATCH_ENABLED),
        api::config_bool(&config, SCAN_ENABLED),
    ))
}

async fn library_queue(api: &Api) -> AppResult<api::Queue> {
    let queues = api.queues().await.map_err(immich)?;
    queues
        .into_iter()
        .find(|q| q.name == LIBRARY_QUEUE)
        .ok_or_else(|| blocked("Immich queue 'library' not found"))
}

/// Pauses the library queue and requires several consecutive reads showing it paused with no
/// active job. Jobs queued meanwhile (an administrator clicking Scan, for example) wait in the
/// paused queue and only run after the release, so `waiting`/`delayed` jobs do not delay
/// admission; waiting for them would deadlock behind a held scan.
async fn pause_confirmed(
    state: &AppState,
    api: &Api,
    task: &crate::activity::Reporter,
) -> Result<(), PauseError> {
    let timing = &state.config.timing;
    if let Some(drift) = settings_drift(api).await? {
        return Err(PauseError::Drift(drift));
    }
    let deadline = tokio::time::Instant::now() + timing.quiesce_timeout;
    api.set_queue_paused(LIBRARY_QUEUE, true)
        .await
        .map_err(immich)?;
    tokio::time::sleep(timing.settle).await;
    let mut confirmation = IdleConfirmation::default();
    loop {
        let queue = library_queue(api).await?;
        task.waiting("Confirming the paused Immich library queue has no active jobs");
        task.progress(
            queue.statistics.active.max(0) as u64,
            None,
            "active Immich jobs",
        );
        if confirmation.observe(queue.is_held()) {
            break;
        }
        if !queue.is_paused {
            // Someone resumed it in between: pause again and start counting over.
            api.set_queue_paused(LIBRARY_QUEUE, true)
                .await
                .map_err(immich)?;
        }
        if tokio::time::Instant::now() >= deadline {
            let reason = if queue.is_paused {
                "a library job was still running"
            } else {
                "the queue did not stay paused"
            };
            return Err(blocked(format!(
                "could not hold Immich's library queue in time: {reason}"
            ))
            .into());
        }
        tokio::time::sleep(timing.poll).await;
    }
    // Settings may have changed while we waited.
    if let Some(drift) = settings_drift(api).await? {
        return Err(PauseError::Drift(drift));
    }
    Ok(())
}

/// One admitted operation finished. The last one resumes the queue and wakes due scans.
pub async fn release(state: &AppState, server_id: &str) -> AppResult<()> {
    let (last, _) = update(state, server_id, MaintenanceState::settle).await?;
    if last {
        resume(state, server_id).await?;
    }
    Ok(())
}

/// Resumes a queue ISM paused. Failures block the server (shown with a retry action).
async fn resume(state: &AppState, server_id: &str) -> AppResult<()> {
    let task = crate::activity::Task::start(
        state,
        format!("resume:{server_id}"),
        "Resume Immich library queue",
        server_id,
        Some("/servers"),
    )
    .await?;
    task.phase("Resuming the library queue after managed operations");
    let result = resume_inner(state, server_id).await;
    let report = match &result {
        Err(e) => Err(blocked(e.message())),
        Ok(()) => {
            let server = registry::server(state, server_id).await?;
            if server.maintenance.phase == Phase::Blocked {
                Err(blocked(server.maintenance.message.unwrap_or_else(|| {
                    "Library queue resume needs attention".into()
                })))
            } else {
                Ok(())
            }
        }
    };
    task.finish(&report).await?;
    result
}

async fn resume_inner(state: &AppState, server_id: &str) -> AppResult<()> {
    let server = registry::server(state, server_id).await?;
    let result = match registry::admin_api(state, &server).await {
        Ok(api) => api
            .set_queue_paused(LIBRARY_QUEUE, false)
            .await
            .map_err(immich),
        Err(e) => Err(e),
    };
    match result {
        Ok(()) => {
            update(state, server_id, |m| {
                if m.phase == Phase::Resuming {
                    m.resumed();
                }
            })
            .await?;
            state.scan_wake.notify_one();
        }
        Err(e) => {
            tracing::warn!(server = %server.name, "cannot resume the library queue: {}", e.message());
            update(state, server_id, |m| {
                if m.phase == Phase::Resuming {
                    m.message = Some(format!(
                        "could not resume Immich's library queue yet: {}; retrying",
                        e.message()
                    ));
                }
            })
            .await?;
        }
    }
    Ok(())
}

/// Something changed on disk but its Immich side could not be completed.
pub async fn report_recovery(state: &AppState, server_id: &str, reason: &str) -> AppResult<()> {
    update(state, server_id, |m| {
        m.unresolved_recoveries += 1;
        m.require_recovery(reason);
    })
    .await?;
    Ok(())
}

/// Admin action: all recoveries were handled.
pub async fn resolve_recovery(state: &AppState, server_id: &str) -> AppResult<()> {
    let sync_recovery:bool=sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM operations o,jsonb_array_elements_text(o.admitted_server_ids_json::jsonb) s(value)
         WHERE s.value=$1 AND NOT o.recovery_resolved AND o.status IN ('recovery_required','partial')
         AND (o.principal LIKE 'peer:%' OR EXISTS(SELECT 1 FROM operation_items i WHERE i.operation_id=o.id AND i.error_code='peer_bookkeeping_failed')))",
    ).bind(server_id).fetch_one(&state.db).await?;
    if sync_recovery {
        return Err(AppError::conflict(
            "recovery_not_verified",
            "sync recovery must be verified before releasing this maintenance barrier",
        ));
    }
    update(state, server_id, MaintenanceState::resolve_one).await?;
    state.maintenance_wake.notify_waiters();
    Ok(())
}

/// Resolves an operation and its server barriers in one transaction.
pub async fn resolve_operation_recovery(state: &AppState, id: &str) -> AppResult<()> {
    let _guard = state.maintenance_lock.lock().await;
    let mut tx = state.db.begin().await?;
    let servers = resolve_operation_recovery_in(&mut tx, id).await?;
    tx.commit().await?;
    for server_id in servers {
        state.emit(ServerEvent::MaintenanceChanged { server_id });
    }
    state.maintenance_wake.notify_waiters();
    Ok(())
}

pub(crate) async fn resolve_operation_recovery_in(
    tx: &mut sqlx::PgConnection,
    id: &str,
) -> AppResult<std::collections::BTreeSet<String>> {
    let row: Option<(String, String, bool)> = sqlx::query_as(
        "SELECT status, admitted_server_ids_json, recovery_resolved FROM operations WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((status, servers, resolved)) = row else {
        return Err(AppError::not_found("operation not found"));
    };
    let servers: Vec<String> = serde_json::from_str(&servers)?;
    if status != "recovery_required" && !(status == "partial" && !resolved && !servers.is_empty()) {
        return Err(AppError::conflict(
            "not_recoverable",
            "this operation does not need recovery",
        ));
    }
    if resolved {
        return Ok(Default::default());
    }
    let servers: std::collections::BTreeSet<_> = servers.into_iter().collect();
    for server_id in &servers {
        let json: String = sqlx::query_scalar(
            "SELECT maintenance_json FROM immich_servers WHERE id = $1 FOR UPDATE",
        )
        .bind(server_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| AppError::not_found("Immich server not found"))?;
        let mut maintenance: MaintenanceState = serde_json::from_str(&json)?;
        maintenance.resolve_one();
        sqlx::query("UPDATE immich_servers SET maintenance_json = $1 WHERE id = $2")
            .bind(serde_json::to_string(&maintenance)?)
            .bind(server_id)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("UPDATE operations SET recovery_resolved = TRUE WHERE id = $1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    Ok(servers)
}

/// Admin action after a blocked barrier: resume a queue ISM still holds, then allow work.
pub async fn retry(state: &AppState, server_id: &str) -> AppResult<()> {
    let (retried, _) = update(state, server_id, MaintenanceState::retry).await?;
    if !retried {
        return Err(blocked("the barrier is not blocked"));
    }
    state.maintenance_wake.notify_waiters();
    Ok(())
}

/// Turns Immich's file watcher and scheduled library scan off and verifies the result.
pub async fn apply_immich_settings(api: &Api) -> AppResult<()> {
    let mut config = api.get_config().await.map_err(immich)?;
    let watch = api::config_bool(&config, WATCH_ENABLED);
    let scan = api::config_bool(&config, SCAN_ENABLED);
    if watch.is_none() || scan.is_none() {
        return Err(blocked("unexpected Immich config shape"));
    }
    if watch != Some(false) || scan != Some(false) {
        api::set_config_bool(&mut config, WATCH_ENABLED, false);
        api::set_config_bool(&mut config, SCAN_ENABLED, false);
        api.put_config(&config).await.map_err(immich)?;
    }
    if settings_drift(api).await?.is_some() {
        return Err(blocked(
            "Immich did not apply the watcher and scheduled scan settings",
        ));
    }
    Ok(())
}

/// Enrollment: once an administrator account exists, Immich's watcher and scheduled scan go off.
/// If that fails the server shows a drift alert (writes refused) until the settings are applied.
pub async fn enroll(state: &AppState, server_id: &str) -> AppResult<()> {
    let server = registry::server(state, server_id).await?;
    let result = match registry::admin_api(state, &server).await {
        Ok(api) => apply_immich_settings(&api).await,
        Err(e) => Err(e),
    };
    match result {
        Ok(()) => {
            update(state, server_id, |m| m.drift = None).await?;
            Ok(())
        }
        Err(e) => {
            let message = format!(
                "could not turn off Immich's file watcher and scheduled library scan: {}",
                e.message()
            );
            update(state, server_id, |m| m.drift = Some(message.clone())).await?;
            Err(blocked(message))
        }
    }
}

/// Admin action acknowledging a drift alert: re-applies ISM's Immich settings and clears it.
pub async fn reapply_settings(state: &AppState, server_id: &str) -> AppResult<()> {
    enroll(state, server_id).await?;
    tracing::info!(server = %server_id, "Immich watcher and scheduled scan re-disabled");
    state.maintenance_wake.notify_waiters();
    Ok(())
}

/// Detects drift on one server. The alert stays until an admin re-applies the settings, even if
/// the setting is turned off again in Immich: changes may have been imported meanwhile.
async fn check_drift(state: &AppState, server: &Server) -> AppResult<()> {
    if !server.compatible || server.maintenance.drift.is_some() {
        return Ok(());
    }
    crate::activity::observe(
        state,
        format!("drift:{}", server.id),
        "Immich settings verification",
        &server.name,
        Some("/servers"),
        |task| async move {
            task.phase("Checking Immich file watcher and scheduled scan settings");
            check_drift_inner(state, server).await
        },
    )
    .await
}

async fn check_drift_inner(state: &AppState, server: &Server) -> AppResult<()> {
    let api = registry::admin_api(state, server).await?;
    if let Some(message) = settings_drift(&api).await? {
        tracing::warn!(server = %server.name, "{message}");
        update(state, &server.id, |m| m.drift = Some(message)).await?;
    }
    Ok(())
}

/// Startup: operations interrupted mid-flight may have left files and Immich out of step; a
/// pause nobody holds any more is resumed by the run loop.
pub async fn recover_after_restart(state: &AppState) -> AppResult<()> {
    let _guard = state.maintenance_lock.lock().await;
    let resumable = resumable_operations(state).await?;
    let mut servers: std::collections::BTreeMap<_, _> = registry::servers(state)
        .await?
        .into_iter()
        .map(|s| (s.id, s.maintenance))
        .collect();
    let mut tx = state.db.begin().await?;
    let interrupted: Vec<(String, String)> = sqlx::query_as(
        "SELECT id, admitted_server_ids_json FROM operations WHERE status = 'running'",
    )
    .fetch_all(&mut *tx)
    .await?;
    for (op_id, admitted_servers) in &interrupted {
        if resumable.contains_key(op_id) {
            continue;
        }
        let finished: bool = sqlx::query_scalar(
            "SELECT COALESCE(count(*) > 0 AND count(*) FILTER (WHERE status != 'done') = 0, false) FROM operation_items WHERE operation_id = $1",
        )
        .bind(op_id)
        .fetch_one(&mut *tx)
        .await?;
        if finished {
            // Every action finished and was verified; only the final status was never saved.
            sqlx::query(
                "UPDATE operations SET status = 'completed', finished_at = $1 WHERE id = $2",
            )
            .bind(crate::db::now())
            .bind(op_id)
            .execute(&mut *tx)
            .await?;
            tracing::warn!(operation = %op_id, "operation finished before restart; marked completed");
            continue;
        }
        for server_id in serde_json::from_str::<Vec<String>>(admitted_servers)? {
            let m = servers.get_mut(&server_id).ok_or_else(|| {
                AppError::internal(format!(
                    "interrupted operation {op_id} references a missing server"
                ))
            })?;
            m.unresolved_recoveries += 1;
            m.require_recovery(format!("operation {op_id} was interrupted by a restart"));
        }
        sqlx::query(
            "UPDATE operations SET status = 'recovery_required', finished_at = $1 WHERE id = $2",
        )
        .bind(crate::db::now())
        .bind(op_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE operation_items SET status = 'recovery_required' WHERE operation_id = $1 AND status = 'running'")
            .bind(op_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE uploads SET status = 'failed' WHERE operation_id = $1 AND status IN ('publishing', 'committed')")
            .bind(op_id)
            .execute(&mut *tx)
            .await?;
        tracing::warn!(operation = %op_id, "operation interrupted by restart; recovery required");
    }
    for (op_id, upload_id) in resumable {
        let (status, admitted): (String, String) =
            sqlx::query_as("SELECT status, admitted_server_ids_json FROM operations WHERE id = $1")
                .bind(&op_id)
                .fetch_one(&mut *tx)
                .await?;
        for server_id in serde_json::from_str::<Vec<String>>(&admitted)? {
            let maintenance = servers.get_mut(&server_id).ok_or_else(|| {
                AppError::internal(format!(
                    "interrupted operation {op_id} references a missing server"
                ))
            })?;
            if status == "recovery_required" {
                maintenance.resolve_one();
            }
        }
        sqlx::query(
            "UPDATE operations
             SET status = 'queued', started_at = NULL, finished_at = NULL,
                 admitted_server_ids_json = '[]'
             WHERE id = $1 AND status IN ('running', 'recovery_required') AND NOT recovery_resolved",
        )
        .bind(&op_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE operation_items
             SET status = 'pending', error_code = NULL, error_message = NULL,
                 result_json = NULL, journal_json = NULL, progress_json = NULL
             WHERE operation_id = $1",
        )
        .bind(&op_id)
        .execute(&mut *tx)
        .await?;
        if let Some(upload_id) = upload_id {
            sqlx::query(
                "UPDATE uploads SET status = 'publishing' WHERE id = $1 AND operation_id = $2",
            )
            .bind(upload_id)
            .bind(&op_id)
            .execute(&mut *tx)
            .await?;
        }
        tracing::info!(operation = %op_id, "untouched operation requeued after restart");
    }
    sqlx::query("UPDATE operations SET status = 'queued' WHERE status = 'waiting_maintenance'")
        .execute(&mut *tx)
        .await?;
    for (server_id, m) in &mut servers {
        m.after_restart();
        sqlx::query("UPDATE immich_servers SET maintenance_json = $1 WHERE id = $2")
            .bind(serde_json::to_string(m)?)
            .bind(server_id)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    state.ops_wake.notify_waiters();
    Ok(())
}

/// Requeues an otherwise untouched peer upload that was failed before its first execution.
///
/// The staging files must still match the recorded sizes and hashes. No library file is changed by
/// this function; the normal managed operation performs and verifies publication afterwards.
pub async fn retry_failed_publish_upload(state: &AppState, operation_id: &str) -> AppResult<()> {
    let status: Option<String> = sqlx::query_scalar("SELECT status FROM operations WHERE id = $1")
        .bind(operation_id)
        .fetch_optional(&state.db)
        .await?;
    let Some(status) = status else {
        return Err(AppError::not_found("operation not found"));
    };
    if status != "failed" {
        return Err(AppError::conflict(
            "publish_retry_invalid",
            "only a failed publication can be retried this way",
        ));
    }
    let Some(upload_id) = resumable_publish_upload(state, operation_id, false).await? else {
        return Err(AppError::conflict(
            "publish_retry_unverified",
            "the staged upload is missing, changed, or no longer matches an untouched peer publication",
        ));
    };
    let mut tx = crate::db::begin_write(&state.db, &format!("operation:{operation_id}")).await?;
    let operation = sqlx::query(
        "UPDATE operations
         SET status = 'queued', started_at = NULL, finished_at = NULL
         WHERE id = $1 AND status = 'failed' AND NOT recovery_resolved",
    )
    .bind(operation_id)
    .execute(&mut *tx)
    .await?;
    if operation.rows_affected() != 1 {
        return Err(AppError::conflict(
            "publish_retry_invalid",
            "the operation changed while it was being verified",
        ));
    }
    let item = sqlx::query(
        "UPDATE operation_items
         SET status = 'pending', error_code = NULL, error_message = NULL,
             result_json = NULL, journal_json = NULL, progress_json = NULL
         WHERE operation_id = $1 AND status = 'pending' AND kind = 'publish_upload'",
    )
    .bind(operation_id)
    .execute(&mut *tx)
    .await?;
    if item.rows_affected() != 1 {
        return Err(AppError::conflict(
            "publish_retry_invalid",
            "the upload action changed while it was being verified",
        ));
    }
    let upload = sqlx::query(
        "UPDATE uploads
         SET status = 'publishing'
         WHERE id = $1 AND operation_id = $2 AND status = 'failed'",
    )
    .bind(&upload_id)
    .bind(operation_id)
    .execute(&mut *tx)
    .await?;
    if upload.rows_affected() != 1 {
        return Err(AppError::conflict(
            "publish_retry_invalid",
            "the upload record changed while it was being verified",
        ));
    }
    tx.commit().await?;
    state.ops_wake.notify_waiters();
    state.emit(ServerEvent::OperationUpdated {
        operation_id: operation_id.to_owned(),
    });
    state.emit(ServerEvent::SyncChanged);
    Ok(())
}

async fn resumable_operations(state: &AppState) -> AppResult<HashMap<String, Option<String>>> {
    let candidates: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM operations
         WHERE (status = 'running' OR status = 'recovery_required')
           AND NOT recovery_resolved AND NOT cancel_requested",
    )
    .fetch_all(&state.db)
    .await?;
    let mut found = HashMap::new();
    for id in candidates {
        if let Some(upload_id) = resumable_publish_upload(state, &id, true).await? {
            found.insert(id, Some(upload_id));
        }
    }
    // Execution always persists a journal before changing files or calling Immich. A maintenance
    // admission alone is not evidence that an action started; normal execution re-plans these.
    let untouched: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM operations o
         WHERE o.status IN ('running','recovery_required')
           AND NOT o.recovery_resolved AND NOT o.cancel_requested
           AND EXISTS (SELECT 1 FROM operation_items i WHERE i.operation_id=o.id)
           AND NOT EXISTS (
               SELECT 1 FROM operation_items i WHERE i.operation_id=o.id
               AND (i.kind='publish_upload' OR i.status NOT IN ('pending','running','recovery_required')
                    OR i.error_code IS NOT NULL OR i.error_message IS NOT NULL
                    OR i.result_json IS NOT NULL OR i.journal_json IS NOT NULL
                    OR i.progress_json IS NOT NULL))",
    )
    .fetch_all(&state.db)
    .await?;
    for id in untouched {
        found.insert(id, None);
    }
    Ok(found)
}

async fn resumable_publish_upload(
    state: &AppState,
    operation_id: &str,
    allow_admitted: bool,
) -> AppResult<Option<String>> {
    type OperationRow = (String, String, String, bool);
    let Some((principal, request, admitted, cancelled)): Option<OperationRow> = sqlx::query_as(
        "SELECT principal,request_json,admitted_server_ids_json,cancel_requested
         FROM operations WHERE id = $1",
    )
    .bind(operation_id)
    .fetch_optional(&state.db)
    .await?
    else {
        return Ok(None);
    };
    let admitted: Vec<String> = serde_json::from_str(&admitted)?;
    if cancelled || !allow_admitted && !admitted.is_empty() {
        return Ok(None);
    }
    let request: serde_json::Value = serde_json::from_str(&request)?;
    let Some(actions) = request["actions"].as_array() else {
        return Ok(None);
    };
    let [action] = actions.as_slice() else {
        return Ok(None);
    };
    let action = crate::ops::exec::parse_action(&serde_json::to_string(action)?)?;
    let OperationAction::PublishUpload { upload_id } = action else {
        return Ok(None);
    };

    type ItemRow = (
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let items: Vec<ItemRow> = sqlx::query_as(
        "SELECT kind,action_json,status,error_code,error_message,result_json,journal_json,progress_json
         FROM operation_items WHERE operation_id = $1 ORDER BY idx",
    )
    .bind(operation_id)
    .fetch_all(&state.db)
    .await?;
    let [(kind, action, status, error_code, error_message, result, journal, progress)] =
        items.as_slice()
    else {
        return Ok(None);
    };
    if kind != "publish_upload"
        || !matches!(status.as_str(), "pending" | "running" | "recovery_required")
        || error_code.is_some()
        || error_message.is_some()
        || result.is_some()
        || journal.is_some()
        || progress.is_some()
    {
        return Ok(None);
    }
    match crate::ops::exec::parse_action(action)? {
        OperationAction::PublishUpload {
            upload_id: item_upload,
        } if item_upload == upload_id => {}
        _ => return Ok(None),
    }

    type UploadRow = (String, String, String, String);
    let uploads: Vec<UploadRow> = sqlx::query_as(
        "SELECT id,principal,request_json,status FROM uploads WHERE operation_id = $1",
    )
    .bind(operation_id)
    .fetch_all(&state.db)
    .await?;
    let [(id, owner, upload_request, upload_status)] = uploads.as_slice() else {
        return Ok(None);
    };
    if id != &upload_id
        || owner != &principal
        || !matches!(upload_status.as_str(), "publishing" | "failed")
    {
        return Ok(None);
    }
    let upload: CreateUpload = serde_json::from_str(upload_request)?;
    if upload.files.is_empty() {
        return Ok(None);
    }
    let root = match crate::files::root(&state.db, &upload.target.root_id).await {
        Ok(root) => root,
        Err(_) => return Ok(None),
    };
    if root.ensure_available().is_err() {
        return Ok(None);
    }
    let staging = crate::ops::plan::staging_dir(&root, &upload_id)?;
    let checks = upload
        .files
        .iter()
        .enumerate()
        .map(|(index, file)| {
            (
                staging.join(index.to_string()),
                file.size,
                file.sha256.clone(),
            )
        })
        .collect::<Vec<_>>();
    let valid = tokio::task::spawn_blocking(move || -> std::io::Result<bool> {
        for (path, expected_size, expected_hash) in checks {
            let Some((_, hash)) = crate::files::replacement_fingerprint(&path)? else {
                return Ok(false);
            };
            if std::fs::metadata(path)?.len() != expected_size || hash != expected_hash {
                return Ok(false);
            }
        }
        Ok(true)
    })
    .await
    .map_err(AppError::internal)??;
    Ok(valid.then_some(upload_id))
}

pub async fn run(state: AppState) {
    let tick = Duration::from_secs(state.config.tick_secs.max(1));
    let mut checked: HashMap<String, tokio::time::Instant> = HashMap::new();
    loop {
        if let Err(e) = step(&state, &mut checked).await {
            tracing::warn!("maintenance: {}", e.message());
        }
        tokio::select! {
            () = tokio::time::sleep(tick) => {}
            () = state.maintenance_wake.notified() => {}
        }
    }
}

/// Resumes pauses nobody holds and checks settings drift (at most every `drift_check`).
async fn step(
    state: &AppState,
    checked: &mut HashMap<String, tokio::time::Instant>,
) -> AppResult<()> {
    let now = tokio::time::Instant::now();
    for server in registry::servers(state).await? {
        if server.maintenance.phase == Phase::Resuming
            && let Err(e) = resume(state, &server.id).await
        {
            tracing::warn!(server = %server.name, "resume failed: {}", e.message());
        }
        let due = checked
            .get(&server.id)
            .is_none_or(|last| now.duration_since(*last) >= state.config.timing.drift_check);
        if due {
            checked.insert(server.id.clone(), now);
            if let Err(e) = check_drift(state, &server).await {
                tracing::debug!(server = %server.name, "drift check skipped: {}", e.message());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
