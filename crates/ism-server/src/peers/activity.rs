//! Receiver-owned activity from the durable fresh-sync work ledger.

use ism_core::dto::{Location, SyncActivity, SyncPage, SyncProgress};
use sqlx::{PgConnection, Row};

use crate::error::{AppError, AppResult};
use crate::state::AppState;

const SIZE: &str = "COALESCE((w.desired_json::jsonb->>'size')::bigint,0)";

fn status(phase: &str) -> &str {
    match phase {
        "complete" => "completed",
        "downloading" => "running",
        "staged" | "publishing" | "verifying" => "publishing",
        other => other,
    }
}

async fn select(
    conn: &mut PgConnection,
    name: &str,
    filter: &str,
    limit: i64,
    offset: i64,
    id: Option<&str>,
    peer: Option<&str>,
) -> AppResult<(Vec<SyncActivity>, i64)> {
    let predicate = "($1::text = 'all'
        OR ($1='attention' AND w.phase IN ('waiting','decision'))
        OR ($1='active' AND w.phase != 'complete')
        OR ($1='completed' AND w.phase='complete'))
        AND w.phase != 'superseded'
        AND ($2::text IS NULL OR w.id = $2)
        AND ($3::text IS NULL OR w.peer_id = $3)";
    let total = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM sync_work w WHERE {predicate}"
    )))
    .bind(filter)
    .bind(id)
    .bind(peer)
    .fetch_one(&mut *conn)
    .await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT w.*, {SIZE} AS size, p.name AS peer_name, s.name AS share_name,
            s.root_id,s.path AS share_path,m.container_path
         FROM sync_work w LEFT JOIN peers p ON p.id=w.peer_id
         LEFT JOIN shares s ON s.id=w.share_id LEFT JOIN mappings m ON m.root_id=s.root_id
         WHERE {predicate}
         ORDER BY CASE w.phase WHEN 'downloading' THEN 0 WHEN 'staged' THEN 1
                  WHEN 'publishing' THEN 1 WHEN 'verifying' THEN 1 WHEN 'decision' THEN 2
                  WHEN 'waiting' THEN 3 WHEN 'queued' THEN 4 ELSE 5 END,
                  w.finished_at DESC NULLS LAST,w.created_at,w.id LIMIT $4 OFFSET $5"
    )))
    .bind(filter)
    .bind(id)
    .bind(peer)
    .bind(limit)
    .bind(offset)
    .fetch_all(&mut *conn)
    .await?;
    let rows = rows
        .into_iter()
        .map(|row| {
            let relative_path: String = row.try_get("rel_path")?;
            let share_path = row
                .try_get::<Option<String>, _>("share_path")?
                .unwrap_or_default();
            let path = if share_path.is_empty() {
                relative_path.clone()
            } else {
                format!("{share_path}/{relative_path}")
            };
            let destination_path = row
                .try_get::<Option<String>, _>("container_path")?
                .map(|container| format!("{}/{path}", container.trim_end_matches('/')))
                .unwrap_or_else(|| path.clone());
            Ok(SyncActivity {
                id: row.try_get("id")?,
                outgoing: false,
                peer_id: row.try_get("peer_id")?,
                share_name: row
                    .try_get::<Option<String>, _>("share_name")?
                    .unwrap_or_else(|| "Removed share".into()),
                relative_path,
                location: Location {
                    root_id: row
                        .try_get::<Option<String>, _>("root_id")?
                        .unwrap_or_default(),
                    path,
                },
                source: if row.try_get::<bool, _>("source_local")? {
                    format!("ISM: {name} (local file)")
                } else {
                    format!(
                        "ISM: {}",
                        row.try_get::<Option<String>, _>("peer_name")?
                            .unwrap_or_else(|| "Removed peer".into())
                    )
                },
                destination: format!("ISM: {name}"),
                destination_path,
                status: status(&row.try_get::<String, _>("phase")?).into(),
                size: row.try_get::<i64, _>("size")?.max(0) as u64,
                bytes_done: row.try_get::<i64, _>("bytes_done")?.max(0) as u64,
                error: row
                    .try_get::<Option<String>, _>("error")?
                    .map(|error| crate::error::redact(&error)),
                queued_at: row.try_get("created_at")?,
                finished_at: row.try_get("finished_at")?,
                operation_id: row.try_get("operation_id")?,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?;
    Ok((rows, total))
}

async fn progress(conn: &mut PgConnection, peer: Option<&str>) -> AppResult<SyncProgress> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) AS files_total,
            COUNT(*) FILTER (WHERE w.phase='complete') AS files_completed,
            COALESCE(SUM({SIZE}),0)::bigint AS bytes_total,
            COALESCE(SUM(CASE WHEN w.phase='complete' THEN {SIZE}
                ELSE LEAST({SIZE},GREATEST(w.bytes_done,0)) END),0)::bigint AS bytes_done,
            COUNT(*) FILTER (WHERE w.phase='queued') AS queued,
            COUNT(*) FILTER (WHERE w.phase='downloading') AS running,
            COUNT(*) FILTER (WHERE w.phase IN ('staged','publishing','verifying')) AS publishing,
            COUNT(*) FILTER (WHERE w.phase IN ('waiting','decision')) AS failed
         FROM sync_work w WHERE w.phase != 'superseded'
            AND ($1::text IS NULL OR w.peer_id=$1)"
    )))
    .bind(peer)
    .fetch_one(&mut *conn)
    .await?;
    Ok(SyncProgress {
        files_total: row.try_get::<i64, _>("files_total")?.max(0) as u64,
        files_completed: row.try_get::<i64, _>("files_completed")?.max(0) as u64,
        bytes_total: row.try_get::<i64, _>("bytes_total")?.max(0) as u64,
        bytes_done: row.try_get::<i64, _>("bytes_done")?.max(0) as u64,
        queued: row.try_get::<i64, _>("queued")?.max(0) as u64,
        running: row.try_get::<i64, _>("running")?.max(0) as u64,
        publishing: row.try_get::<i64, _>("publishing")?.max(0) as u64,
        failed: row.try_get::<i64, _>("failed")?.max(0) as u64,
        ..Default::default()
    })
}

pub async fn page(
    state: &AppState,
    status: &str,
    limit: i64,
    offset: i64,
    id: Option<&str>,
) -> AppResult<SyncPage> {
    let mut page = read(state, status, limit, offset, id, None).await?;
    let peers: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM peers")
        .fetch_one(&state.db)
        .await?;
    if peers > 0 {
        page.warnings.push(
            "This view reports incoming work only. Outgoing progress is owned by each receiver and is not available in this view.".into(),
        );
    }
    Ok(page)
}

pub async fn peer_page(
    state: &AppState,
    peer: &str,
    status: &str,
    limit: i64,
    offset: i64,
) -> AppResult<SyncPage> {
    read(state, status, limit, offset, None, Some(peer)).await
}

async fn read(
    state: &AppState,
    status: &str,
    limit: i64,
    offset: i64,
    id: Option<&str>,
    peer: Option<&str>,
) -> AppResult<SyncPage> {
    if !matches!(status, "active" | "attention" | "completed" | "all")
        || !(1..=5000).contains(&limit)
        || offset < 0
    {
        return Err(AppError::bad_request(
            "invalid_page",
            "invalid sync activity query",
        ));
    }
    let mut tx = state.db.begin().await?;
    let (rows, total) = select(
        &mut tx,
        &state.instance_name().await,
        status,
        limit,
        offset,
        id,
        peer,
    )
    .await?;
    let progress = progress(&mut tx, peer).await?;
    let cutover: Option<(bool, Option<String>)> =
        sqlx::query_as("SELECT ready,error FROM sync_cutover WHERE singleton=TRUE")
            .fetch_optional(&mut *tx)
            .await?;
    let warnings = match cutover {
        Some((true, _)) => Vec::new(),
        Some((false, error)) => vec![format!(
            "Fresh sync is blocked until previous mutations are verified. {}",
            error
                .map(|error| crate::error::redact(&error))
                .unwrap_or_else(
                    || "Verification is pending; no previous queues will be replayed.".into()
                ),
        )],
        None => vec![
            "Fresh sync initialization has not completed; no sync readiness is confirmed.".into(),
        ],
    };
    tx.commit().await?;
    Ok(SyncPage {
        rows,
        total,
        progress,
        warnings,
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn phases_remain_distinguishable() {
        assert_eq!(super::status("downloading"), "running");
        assert_eq!(super::status("verifying"), "publishing");
        assert_eq!(super::status("waiting"), "waiting");
        assert_eq!(super::status("decision"), "decision");
        assert_eq!(super::status("complete"), "completed");
    }
}
