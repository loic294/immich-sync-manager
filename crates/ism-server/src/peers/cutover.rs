//! A fresh baseline starts only after old executors are fenced and their effects verified.

use crate::db;
use crate::error::{AppError, AppResult};
use crate::state::{AppState, ServerEvent};

pub async fn ready(state: &AppState) -> AppResult<bool> {
    Ok(
        sqlx::query_scalar("SELECT ready FROM sync_cutover WHERE singleton")
            .fetch_one(&state.db)
            .await?,
    )
}

async fn verify(state: &AppState, id: &str) -> AppResult<()> {
    let untouched:bool=sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM operation_items WHERE operation_id=$1
            AND (journal_json IS NOT NULL OR progress_json IS NOT NULL OR result_json IS NOT NULL
                 OR status IN ('done','skipped','recovery_required')))
         AND NOT EXISTS(SELECT 1 FROM operations WHERE id=$1
            AND (admitted_server_ids_json::jsonb<>'[]'::jsonb OR status IN ('running','partial','recovery_required')))",
    ).bind(id).fetch_one(&state.db).await?;
    if untouched {
        return Ok(());
    }
    let status: String = sqlx::query_scalar("SELECT status FROM operations WHERE id=$1")
        .bind(id)
        .fetch_one(&state.db)
        .await?;
    if status == "completed" {
        return crate::ops::exec::verify_completed(state, id).await;
    }
    if crate::ops::exec::recover_bookkeeping(state, id).await? {
        return crate::ops::exec::verify_completed(state, id).await;
    }
    Err(AppError::conflict(
        "cutover_unverified",
        "an interrupted pre-cutover mutation is not verified; no legacy request will be replayed",
    ))
}

pub async fn advance(state: &AppState) -> AppResult<()> {
    if ready(state).await? {
        return Ok(());
    }
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT operation_id FROM sync_cutover_items WHERE NOT verified AND next_attempt_at<=$1
         ORDER BY next_attempt_at,operation_id LIMIT 8",
    )
    .bind(db::now())
    .fetch_all(&state.db)
    .await?;
    for id in ids {
        let result = verify(state, &id).await;
        sqlx::query("UPDATE sync_cutover_items SET verified=$1,error=$2,next_attempt_at=$3 WHERE operation_id=$4")
            .bind(result.is_ok()).bind(result.as_ref().err().map(|error|crate::error::redact(error.message())))
            .bind(db::ts(chrono::Utc::now()+chrono::Duration::seconds(60))).bind(&id).execute(&state.db).await?;
        if let Err(error) = result {
            tracing::warn!(operation=%id,code=%error.code(),error=%error.message(),"fresh sync waits for verified cutover");
        }
    }
    let remaining: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sync_cutover_items WHERE NOT verified")
            .fetch_one(&state.db)
            .await?;
    let error = if remaining == 0 {
        None
    } else {
        Some(format!(
            "{remaining} pre-cutover operations still require verification. Existing files are unchanged; legacy queues will not restart."
        ))
    };
    let changed = sqlx::query(
        "UPDATE sync_cutover SET ready=$1,error=$2,updated_at=$3
        WHERE singleton AND (ready IS DISTINCT FROM $1 OR error IS DISTINCT FROM $2)",
    )
    .bind(remaining == 0)
    .bind(error)
    .bind(db::now())
    .execute(&state.db)
    .await?;
    if changed.rows_affected() != 0 {
        state.emit(ServerEvent::SyncChanged);
        state.sync_wake.notify_waiters();
        state.share_wake.notify_waiters();
    }
    Ok(())
}
