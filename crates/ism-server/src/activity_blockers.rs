//! Background activity derived from the same authoritative conditions as attention.

use ism_core::dto::{AttentionCode, AttentionState, BackgroundActivity, BackgroundStatus};
use sqlx::Row;

use crate::db;
use crate::error::{AppResult, redact};
use crate::state::AppState;

pub(crate) fn entry(
    key: String,
    title: &str,
    resource: String,
    phase: String,
    page: &str,
) -> BackgroundActivity {
    let now = db::now();
    BackgroundActivity {
        id: format!("state:{key}"),
        task_key: key,
        title: title.into(),
        resource,
        status: BackgroundStatus::Waiting,
        phase,
        done: 0,
        total: None,
        unit: "items".into(),
        started_at: now.clone(),
        updated_at: now,
        finished_at: None,
        next_at: None,
        error: None,
        operation_id: None,
        page: Some(page.into()),
        count: 1,
        reasons: Vec::new(),
        examples: Vec::new(),
    }
}

const UPLOAD_ASSET_QUERY: &str = "WITH matched AS NOT MATERIALIZED (
    SELECT u.id,u.operation_id,u.created_at,u.rowid AS upload_rowid FROM uploads u
    JOIN operation_items i ON i.operation_id=u.operation_id
    WHERE i.kind='publish_upload' AND i.status='done' AND i.result_json IS NOT NULL
      AND CASE WHEN i.kind='publish_upload' AND i.status='done' AND i.result_json IS NOT NULL
               THEN (i.result_json::jsonb)->>'asset_id' END IS NULL
      AND u.has_original IS DISTINCT FROM FALSE
      AND CASE u.has_original
            WHEN TRUE THEN TRUE
            ELSE (SELECT COUNT((f #>> '{}')::jsonb) >= 0
                  FROM jsonb_array_elements(
                      CASE WHEN jsonb_typeof((u.request_json::jsonb)->'files')='array'
                           THEN (u.request_json::jsonb)->'files' ELSE '[]'::jsonb END) f)
          END
), summary AS (
    SELECT COUNT(*) AS count, MIN(created_at) AS first_at, MIN(upload_rowid) AS first_rowid FROM matched
)
SELECT matched.id,matched.operation_id,summary.count,summary.first_at
FROM summary CROSS JOIN matched WHERE matched.upload_rowid >= summary.first_rowid LIMIT $1";

async fn upload_asset_activity(pool: &sqlx::PgPool) -> AppResult<Option<BackgroundActivity>> {
    let examples = sqlx::query(UPLOAD_ASSET_QUERY)
        .bind(5i64)
        .fetch_all(pool)
        .await?;
    let Some(first) = examples.first() else {
        return Ok(None);
    };
    let mut row = entry(
        "upload-asset".into(),
        "Imported upload asset ID",
        "Uploads".into(),
        "Published file is waiting for Immich import and asset lookup".into(),
        "/operations",
    );
    row.count = first.try_get::<i64, _>("count")?.max(0) as u64;
    row.started_at = first.try_get("first_at")?;
    row.updated_at = row.started_at.clone();
    if row.count == 1 {
        row.operation_id = first.try_get("operation_id")?;
        row.resource = format!("Uploads / {}", first.try_get::<String, _>("id")?);
    } else {
        for example in examples {
            row.examples.push(ism_core::dto::ActivityExample {
                resource: example.try_get("id")?,
                detail: None,
            });
        }
    }
    Ok(Some(row))
}

pub async fn get(state: &AppState) -> AppResult<(Vec<BackgroundActivity>, Vec<String>)> {
    let snapshot = crate::attention::snapshot(state).await?;
    let mut out = Vec::new();
    for item in snapshot
        .items
        .into_iter()
        .filter(|item| item.code != AttentionCode::LibraryScanFailed)
    {
        let mut row = entry(
            item.id,
            &item.title,
            item.share_name.or(item.instance_name).unwrap_or_default(),
            item.message,
            &item.href,
        );
        row.status = match item.state {
            AttentionState::Running => BackgroundStatus::Running,
            AttentionState::Blocked => BackgroundStatus::Blocked,
            AttentionState::Failed | AttentionState::Stalled => BackgroundStatus::Failed,
            _ => BackgroundStatus::Waiting,
        };
        row.count = item.count;
        row.total = item.total_count;
        row.examples = item.examples;
        row.started_at = item.observed_at.clone();
        row.updated_at = item.observed_at;
        row.next_at = item.next_at;
        row.operation_id = item.operation_id;
        out.push(row);
    }
    for view in crate::watch::scheduler::views(state).await? {
        if view.due_at.is_none() && view.last_error.is_none() && !view.running {
            continue;
        }
        let mut row = entry(
            format!("library:{}", view.library_id),
            "Library synchronization",
            view.library_name.unwrap_or(view.library_id),
            if view.running {
                "Synchronizing scoped paths or waiting for the Immich library queue"
            } else if view.waiting_for_barrier {
                "Waiting for the Immich maintenance barrier"
            } else if view.due_in_secs.is_some_and(|secs| secs > 0) {
                "Waiting for file changes to settle (debounce)"
            } else if view.last_error.is_some() {
                "Scoped synchronization failed; retained work waits for a new request"
            } else {
                "Waiting for the library scheduler"
            }
            .into(),
            "/mappings",
        );
        row.started_at = view.last_started_at.unwrap_or_default();
        row.updated_at = view.last_finished_at.unwrap_or_default();
        row.next_at = view.due_at;
        row.error = view.last_error.map(|error| redact(&error));
        if view.running {
            row.status = BackgroundStatus::Running;
        } else if row.error.is_some() && row.next_at.is_none() {
            row.status = BackgroundStatus::Blocked;
        }
        out.push(row);
    }
    let pending = state
        .share_changes
        .lock()
        .map_err(|_| crate::error::AppError::internal("share scan schedule lock poisoned"))?
        .clone();
    for share in crate::peers::shares(state)
        .await?
        .into_iter()
        .filter(|share| share.enabled)
    {
        if let Some(due) = pending.get(&share.id) {
            let mut row = entry(
                format!("share:{}", share.id),
                "Share inventory scan",
                share.name,
                "Waiting for file changes to settle or for the inventory worker".into(),
                "/peers",
            );
            let delay = due.saturating_duration_since(std::time::Instant::now());
            row.next_at = chrono::Duration::from_std(delay)
                .ok()
                .and_then(|delay| chrono::Utc::now().checked_add_signed(delay))
                .map(db::ts);
            row.started_at.clear();
            row.updated_at.clear();
            out.push(row);
        }
    }
    if let Some(row) = upload_asset_activity(&state.db).await? {
        out.push(row);
    }
    Ok((out, snapshot.warnings))
}
