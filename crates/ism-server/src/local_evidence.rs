//! Local maintenance, mapping, watcher and library synchronization observations.

use ism_core::dto::{
    AttentionCode, AttentionCompleteness, AttentionItem, AttentionLevel, AttentionOwner,
    AttentionState,
};
use ism_core::maintenance::{MaintenanceState, Phase};
use sqlx::Row;

use crate::db;
use crate::error::AppResult;
use crate::state::AppState;

pub(crate) fn base(state: &AppState, instance_name: &str, observed_at: &str) -> AttentionItem {
    AttentionItem {
        id: String::new(),
        code: AttentionCode::MaintenanceBlocked,
        state: AttentionState::Blocked,
        attention: AttentionLevel::ActionRequired,
        blocks_work: true,
        owner: AttentionOwner::Local,
        instance_id: Some(state.instance_id.clone()),
        instance_name: Some(instance_name.into()),
        peer_id: None,
        share_id: None,
        share_name: None,
        count: 1,
        total_count: Some(1),
        next_at: None,
        recheck_at: None,
        observed_at: observed_at.into(),
        title: String::new(),
        message: String::new(),
        href: "/servers".into(),
        operation_id: None,
        acknowledged: None,
        unresolved: Some(true),
        completeness: AttentionCompleteness::Complete,
        examples: Vec::new(),
    }
}

pub(crate) async fn snapshot(
    state: &AppState,
    instance_name: &str,
    observed_at: &str,
) -> AppResult<(Vec<AttentionItem>, Vec<String>)> {
    let template = base(state, instance_name, observed_at);
    let mut items = Vec::new();
    let mut warnings = Vec::new();
    let servers: Vec<(String, String, bool, String)> = sqlx::query_as(
        "SELECT id,name,compatible,maintenance_json FROM immich_servers ORDER BY id",
    )
    .fetch_all(&state.db)
    .await?;
    for (id, name, compatible, json) in servers {
        if !compatible {
            let mut item = template.clone();
            item.id = format!("compatibility:{id}");
            item.title = format!("Check Immich compatibility: {name}");
            item.message =
                "Immich-linked changes need verified API access. Check compatibility in Servers."
                    .into();
            items.push(item);
        }
        let maintenance: MaintenanceState = match serde_json::from_str(&json) {
            Ok(value) => value,
            Err(_) => {
                let mut item = template.clone();
                item.id = format!("maintenance:{id}");
                item.state = AttentionState::Unavailable;
                item.blocks_work = false;
                item.unresolved = None;
                item.completeness = AttentionCompleteness::Unavailable;
                item.title = format!("Cannot verify maintenance: {name}");
                item.message = "Saved maintenance status is unreadable. Review the server before file changes can continue.".into();
                warnings.push(format!("Maintenance status for {name} could not be read."));
                items.push(item);
                continue;
            }
        };
        if maintenance.scans_allowed() && maintenance.drift.is_none() {
            continue;
        }
        let mut item = template.clone();
        item.id = format!("maintenance:{id}");
        if maintenance.drift.is_some() {
            item.title = format!("Restore safe Immich settings: {name}");
            item.message = "Immich's file watcher or scheduled scan was turned on. Reapply ISM settings in Servers.".into();
        } else {
            match maintenance.phase {
                Phase::Blocked => {
                    item.title = format!("Maintenance needs repair: {name}");
                    item.message = "ISM could not safely pause or resume Immich's library queue. Review the server and retry maintenance.".into();
                }
                Phase::RecoveryRequired => {
                    item.title = format!("Resolve file recovery: {name}");
                    item.message = "Some file changes could not be verified. Resolve affected operations in Operations.".into();
                    item.href = "/operations".into();
                }
                Phase::Preparing | Phase::Active | Phase::Resuming => {
                    item.code = AttentionCode::MaintenanceWaiting;
                    item.state = AttentionState::Waiting;
                    item.attention = AttentionLevel::Notice;
                    item.title = format!("Library scans are paused: {name}");
                    item.message = match maintenance.phase {
                        Phase::Preparing => {
                            "Waiting for Immich's library queue to become safely idle."
                        }
                        Phase::Active => "Library scans are paused for file operations.",
                        _ => "Waiting for Immich's library queue to resume.",
                    }
                    .into();
                }
                Phase::Idle => {
                    item.title = format!("Library scans cannot start: {name}");
                    item.message = "A paused library queue or unfinished operation is still recorded. Review maintenance and Operations.".into();
                }
            }
        }
        items.push(item);
    }
    let roots = crate::files::load_roots(&state.db).await?;
    let available = crate::queue_evidence::root_availability(
        state,
        roots
            .iter()
            .map(|root| {
                (
                    root.mapping.root_id.clone(),
                    Some(root.mapping.container_path.clone()),
                )
            })
            .collect(),
    )
    .await;
    for root in roots {
        use crate::queue_evidence::RootAvailability;
        let availability = available
            .get(&root.mapping.root_id)
            .copied()
            .unwrap_or(RootAvailability::Unknown);
        if availability == RootAvailability::Known(true) {
            continue;
        }
        let mut item = template.clone();
        item.id = format!("mapping:{}", root.mapping.root_id);
        item.code = AttentionCode::MappingUnavailable;
        item.href = "/mappings".into();
        item.recheck_at = Some(db::ts(chrono::Utc::now() + chrono::Duration::seconds(30)));
        match availability {
            RootAvailability::Known(false) => {
                item.title = format!("Restore mapped folder: {}", root.name);
                item.message = "The mapped folder's marker is missing or invalid. Restore the folder and matching marker. Unavailable files are not treated as deleted.".into();
            }
            RootAvailability::Confirming { remaining, .. } => {
                item.state = AttentionState::Waiting;
                item.attention = AttentionLevel::None;
                item.blocks_work = false;
                item.unresolved = None;
                item.recheck_at = Some(db::ts(
                    chrono::Utc::now()
                        + chrono::Duration::milliseconds(remaining.as_millis() as i64),
                ));
                item.title = format!("Checking mapped folder: {}", root.name);
                item.message =
                    "ISM is confirming the folder connection before reporting it disconnected."
                        .into();
            }
            _ => {
                item.state = AttentionState::Unavailable;
                item.attention = AttentionLevel::None;
                item.blocks_work = false;
                item.unresolved = None;
                item.completeness = AttentionCompleteness::Unavailable;
                item.title = format!("Cannot check mapped folder: {}", root.name);
                item.message = "The folder check did not finish; availability is unknown.".into();
                warnings.push(format!(
                    "Folder availability for {} could not be verified.",
                    root.name
                ));
            }
        }
        items.push(item);
    }
    let watches: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT m.root_id,m.name,w.last_pass_at FROM watch_status w JOIN mappings m ON m.root_id=w.root_id
         WHERE w.paused AND (m.library_id IS NOT NULL OR EXISTS(SELECT 1 FROM shares s WHERE s.root_id=m.root_id))
         ORDER BY m.root_id",
    ).fetch_all(&state.db).await?;
    for (id, name, at) in watches {
        let mut item = template.clone();
        item.id = format!("watch:{id}");
        item.code = AttentionCode::WatcherPaused;
        item.title = format!("File detection is paused: {name}");
        item.message = "The folder became unavailable or unexpectedly empty. Check it in Mappings; reset its baseline only if the empty folder is intentional.".into();
        item.href = "/mappings".into();
        if let Some(at) = at {
            item.observed_at = at;
        }
        items.push(item);
    }
    for row in sqlx::query(
        "SELECT s.library_id,l.name,s.due_at,s.last_finished_at,s.last_error,
            (SELECT COUNT(*) FROM scan_work w WHERE w.library_id=s.library_id AND w.id>s.acked_through) AS pending
         FROM scan_schedule s LEFT JOIN immich_libraries l ON l.id=s.library_id
         WHERE NOT s.running AND s.last_error IS NOT NULL ORDER BY s.library_id",
    ).fetch_all(&state.db).await? {
        let id: String = row.try_get("library_id")?;
        let name = row.try_get::<Option<String>, _>("name")?.unwrap_or_else(|| id.clone());
        let pending = row.try_get::<i64, _>("pending")?.max(0) as u64;
        let mut item = template.clone();
        item.id = format!("library:{id}");
        item.code = AttentionCode::LibraryScanFailed;
        item.state = AttentionState::Failed;
        item.blocks_work = pending > 0;
        item.count = pending;
        item.total_count = Some(pending);
        item.title = format!("Library synchronization failed: {name}");
        item.message = format!("ISM kept {pending} synchronization request(s); no retry is scheduled. They run with the next change to this library. Large libraries or pending file operations can delay completion. {}",
            crate::error::redact(&row.try_get::<String, _>("last_error")?));
        item.href = "/mappings".into();
        if let Some(at) = row.try_get::<Option<String>, _>("last_finished_at")? { item.observed_at = at; }
        if let Some(at) = row.try_get::<Option<i64>, _>("due_at")?.and_then(chrono::DateTime::from_timestamp_millis) {
            item.state = AttentionState::Waiting;
            item.attention = AttentionLevel::Notice;
            item.message = format!("The last synchronization failed; waiting for the scheduled library sync. {}", crate::error::redact(&row.try_get::<String, _>("last_error")?));
            item.next_at = Some(db::ts(at));
            if at > chrono::Utc::now() { item.recheck_at = item.next_at.clone(); }
        }
        items.push(item);
    }
    Ok((items, warnings))
}
