//! Fresh, desired-state peer synchronization. Events are not a source of truth.

pub mod activity;
pub mod admin;
pub mod inventory;
pub mod net;
pub mod reconcile;
pub mod work;

use std::collections::HashMap;
use std::sync::Arc;

use ism_core::dto::Location;
use ism_core::file_settings::JunkRules;
use ism_core::paths::RelPath;
pub use ism_core::reconcile::{Entry, Kind};

use crate::error::{AppError, AppResult};
use crate::files;
use crate::state::{AppState, ServerEvent};

pub(crate) const SETTLE_SECS: i64 = 30;
pub const PROTOCOL: u32 = 2;

pub(crate) fn excluded_path(path: &str, junk: &JunkRules) -> bool {
    path.split('/').any(|name| {
        files::HIDDEN.contains(&name)
            || name.starts_with(".ism-root")
            || name == "@eaDir"
            || junk.is_junk(name)
    })
}

#[derive(Debug, Clone)]
pub struct Share {
    pub id: String,
    pub name: String,
    pub root_id: String,
    pub path: RelPath,
    pub peer_ids: Vec<String>,
    pub enabled: bool,
    pub junk: Arc<JunkRules>,
}

impl Share {
    pub fn rel_of(&self, location: &Location) -> Option<String> {
        if location.root_id != self.root_id {
            return None;
        }
        let path = RelPath::parse(&location.path).ok()?;
        if !path.starts_with(&self.path)
            || path == self.path
            || excluded_path(path.as_str(), &self.junk)
        {
            return None;
        }
        Some(if self.path.is_root() {
            path.as_str().to_owned()
        } else {
            path.as_str()[self.path.as_str().len() + 1..].to_owned()
        })
    }

    pub fn root_rel(&self, relative: &str) -> AppResult<RelPath> {
        let joined = if self.path.is_root() {
            relative.to_owned()
        } else if relative.is_empty() {
            self.path.to_string()
        } else {
            format!("{}/{relative}", self.path)
        };
        if excluded_path(&joined, &self.junk) {
            return Err(AppError::invalid_location(
                "this path is excluded from synchronization",
            ));
        }
        files::parse_rel(&joined)
    }

    pub fn location(&self, relative: &str) -> AppResult<Location> {
        Ok(Location {
            root_id: self.root_id.clone(),
            path: self.root_rel(relative)?.to_string(),
        })
    }

    pub fn includes(&self, peer_id: &str) -> bool {
        self.enabled
            && !excluded_path(self.path.as_str(), &self.junk)
            && self.peer_ids.iter().any(|id| id == peer_id)
    }
}

pub async fn shares(state: &AppState) -> AppResult<Vec<Share>> {
    let rows: Vec<(String, String, String, String, String, bool)> = sqlx::query_as(
        "SELECT id,name,root_id,path,peer_ids_json,enabled FROM shares ORDER BY name",
    )
    .fetch_all(&state.db)
    .await?;
    let junk = state.junk_rules();
    rows.into_iter()
        .map(|(id, name, root_id, path, peers, enabled)| {
            Ok(Share {
                id,
                name,
                root_id,
                path: files::parse_rel(&path)?,
                peer_ids: serde_json::from_str(&peers)?,
                enabled,
                junk: junk.clone(),
            })
        })
        .collect()
}

pub(crate) async fn file_counts(state: &AppState) -> AppResult<HashMap<String, i64>> {
    let rows = sqlx::query_as(
        "SELECT share_id,count(*) FROM sync_files
         WHERE eligible AND (entry_json::jsonb)->>'kind'='file' AND (entry_json::jsonb)->>'deleted'='false'
         GROUP BY share_id",
    )
    .fetch_all(&state.db)
    .await?;
    Ok(rows.into_iter().collect())
}

pub async fn blocked_footprints(state: &AppState, share: &Share) -> AppResult<Vec<String>> {
    let rows: Vec<(String,String)> = sqlx::query_as(
        "SELECT id,request_json FROM operations WHERE status IN ('queued','waiting_maintenance','running')
         OR (status IN ('recovery_required','partial') AND NOT recovery_resolved)",
    ).fetch_all(&state.db).await?;
    let mut paths = Vec::new();
    for (_id, raw) in rows {
        for location in
            crate::ops::footprints::request_locations(state, &serde_json::from_str(&raw)?).await?
        {
            if location.root_id != share.root_id {
                continue;
            }
            let path = files::parse_rel(&location.path)?;
            if share.path.starts_with(&path) {
                paths.push(String::new());
            } else if let Some(relative) = share.rel_of(&location) {
                paths.push(relative);
            }
        }
    }
    let publishing: Vec<String> = sqlx::query_scalar(
        "SELECT rel_path FROM sync_work WHERE share_id=$1 AND operation_id IS NOT NULL
         AND phase NOT IN ('complete','superseded')
         UNION SELECT source_path FROM sync_work WHERE share_id=$1 AND kind='move'
         AND operation_id IS NOT NULL AND phase NOT IN ('complete','superseded')",
    )
    .bind(&share.id)
    .fetch_all(&state.db)
    .await?;
    paths.extend(publishing);
    Ok(paths)
}

pub async fn require_stable_share(
    state: &AppState,
    share: &Share,
    paths: &[&str],
) -> AppResult<()> {
    if blocked_footprints(state, share)
        .await?
        .iter()
        .any(|blocked| {
            paths
                .iter()
                .any(|path| crate::ops::footprints::overlaps(blocked, path))
        })
    {
        return Err(AppError::conflict(
            "path_busy",
            "an overlapping managed operation has not finished",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub enum LocalChange {
    FileMoved { from: Location, to: Location },
    FileTrashed { at: Location },
    FolderMoved { from: Location, to: Location },
    FolderCreated { at: Location },
    FolderTrashed { at: Location },
    FileWritten { at: Location },
}

pub async fn operation_finished(
    state: &AppState,
    operation_id: &str,
    changes: &[LocalChange],
) -> AppResult<()> {
    let owned: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM sync_work WHERE operation_id=$1)")
            .bind(operation_id)
            .fetch_one(&state.db)
            .await?;
    if !owned {
        inventory::record_operation(state, operation_id, changes).await?;
    }
    state.sync_wake.notify_waiters();
    state.replication_wake.notify_waiters();
    state.emit(ServerEvent::SyncChanged);
    Ok(())
}

pub async fn run(state: AppState) {
    tokio::join!(
        inventory::run(state.clone()),
        reconcile::run(state.clone()),
        work::run(state)
    );
}

#[cfg(test)]
mod tests;
