//! ISM-owned change detection for mapped folders.
//!
//! Immich's own file watcher and scheduled library scan stay off (see `maintenance`). Every
//! mapped folder that belongs to an Immich library or a peer share is watched here: local disks
//! with native change events, network shares by polling (per-mapping mode and interval). A full
//! pass runs after every start; changes are diffed against a snapshot kept in SQLite. Changes ISM
//! announced itself ([`selfwrite`]) are ignored. Outside changes schedule debounced API-first
//! synchronization ([`scheduler`]) and mark peer shares for a rescan. An unreachable or suddenly
//! empty folder pauses detection; it is never read as "everything was deleted".

pub mod fstype;
pub mod ignore;
pub mod native;
pub mod poll;
pub mod scheduler;
pub mod selfwrite;

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::time::Duration;

use ism_core::dto::{SubfolderWatchSettings, WatchMode, WatchSettingsInput, WatchStatusView};
use tokio::sync::mpsc;
use tokio::time::Instant;

pub use selfwrite::{Expected, expect_writes};

use crate::error::{AppError, AppResult};
use crate::files::{self, Root};
use crate::state::{AppState, ServerEvent};

pub const DEFAULT_POLL_SECS: i64 = 300;
/// Native mode still runs a full pass this often, in case events were missed silently.
const NATIVE_SAFETY_PASS: Duration = Duration::from_secs(24 * 3600);
/// A paused native watcher retries a full pass this often.
const PAUSED_RETRY: Duration = Duration::from_secs(60);
/// More scoped paths than this in one batch run a full pass instead.
const MAX_SCOPES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ChangeKind {
    Added,
    Changed,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    /// Root-relative path.
    pub rel: String,
    pub kind: ChangeKind,
    pub size: Option<i64>,
    pub mtime_ns: Option<i64>,
}

fn mode_str(mode: WatchMode) -> &'static str {
    match mode {
        WatchMode::Auto => "auto",
        WatchMode::Native => "native",
        WatchMode::Poll => "poll",
    }
}

fn parse_mode(s: &str) -> WatchMode {
    match s {
        "native" => WatchMode::Native,
        "poll" => WatchMode::Poll,
        _ => WatchMode::Auto,
    }
}

/// A mapping's watch settings (defaults when none were saved).
pub async fn settings(state: &AppState, root_id: &str) -> AppResult<(WatchMode, u32)> {
    let row: Option<(String, i64)> =
        sqlx::query_as("SELECT mode, poll_interval_secs FROM watch_settings WHERE root_id = $1")
            .bind(root_id)
            .fetch_optional(&state.db)
            .await?;
    Ok(
        row.map_or((WatchMode::Auto, DEFAULT_POLL_SECS as u32), |(m, s)| {
            (parse_mode(&m), u32::try_from(s).unwrap_or(300))
        }),
    )
}

pub async fn set_settings(
    state: &AppState,
    root_id: &str,
    input: &WatchSettingsInput,
) -> AppResult<()> {
    if !(60..=86_400).contains(&input.poll_interval_secs) {
        return Err(AppError::bad_request(
            "invalid_request",
            "the polling interval must be between 60 and 86400 seconds",
        ));
    }
    let mut paths = BTreeSet::new();
    if input.subfolders.len() > MAX_SCOPES {
        return Err(AppError::bad_request(
            "invalid_request",
            "too many subfolder rules",
        ));
    }
    let root = files::root(&state.db, root_id).await?;
    for rule in &input.subfolders {
        let rel = files::parse_rel(&rule.path)?;
        if rel.as_str().is_empty()
            || !paths.insert(rule.path.as_str())
            || !(60..=86_400).contains(&rule.poll_interval_secs)
            || ignore::ignored(&rule.path)
        {
            return Err(AppError::bad_request(
                "invalid_request",
                "subfolder rules need unique relative folders and intervals between 60 and 86400 seconds",
            ));
        }
        let path = root.abs(&rel)?;
        match std::fs::symlink_metadata(path) {
            Ok(meta) if meta.is_dir() => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => {
                return Err(AppError::invalid_location(
                    "subfolder rule must name a directory",
                ));
            }
            Err(e) => return Err(e.into()),
        }
    }
    sqlx::query(
        "INSERT INTO watch_settings (root_id, mode, poll_interval_secs, subfolders_json) VALUES ($1, $2, $3, $4)
         ON CONFLICT(root_id) DO UPDATE SET mode = excluded.mode, poll_interval_secs = excluded.poll_interval_secs,
         subfolders_json = excluded.subfolders_json",
    )
    .bind(root_id)
    .bind(mode_str(input.mode))
    .bind(i64::from(input.poll_interval_secs))
    .bind(serde_json::to_string(&input.subfolders)?)
    .execute(&state.db)
    .await?;
    state.watch_wake.notify_one();
    state.emit(ServerEvent::WatchChanged);
    Ok(())
}

async fn subfolders(state: &AppState, root_id: &str) -> AppResult<Vec<SubfolderWatchSettings>> {
    let json: Option<String> =
        sqlx::query_scalar("SELECT subfolders_json FROM watch_settings WHERE root_id = $1")
            .bind(root_id)
            .fetch_optional(&state.db)
            .await?;
    Ok(serde_json::from_str(json.as_deref().unwrap_or("[]"))?)
}

pub async fn request_sync(state: &AppState, root_id: &str) -> AppResult<()> {
    files::root(&state.db, root_id).await?;
    sqlx::query(
        "INSERT INTO mapping_sync_requests(root_id) VALUES($1)
         ON CONFLICT(root_id) DO UPDATE SET generation = mapping_sync_requests.generation + 1",
    )
    .bind(root_id)
    .execute(&state.db)
    .await?;
    state.mapping_sync_wake.notify_waiters();
    state.watch_wake.notify_one();
    state.emit(ServerEvent::WatchChanged);
    Ok(())
}

/// Admin action after a pause the administrator confirmed (for example a folder that was
/// emptied on purpose): forget the snapshot; the next pass records a new baseline.
pub async fn reset_baseline(state: &AppState, root_id: &str) -> AppResult<()> {
    files::root(&state.db, root_id).await?;
    let mut tx = crate::db::begin_write(&state.db, &format!("watch-root:{root_id}")).await?;
    sqlx::query("DELETE FROM watch_snapshot WHERE root_id = $1")
        .bind(root_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("UPDATE watch_status SET last_pass_at = NULL, files = 0 WHERE root_id = $1")
        .bind(root_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    state.watch_wake.notify_one();
    state.emit(ServerEvent::WatchChanged);
    Ok(())
}

#[derive(Debug, Clone, Default)]
struct Status {
    effective_mode: Option<String>,
    fs_type: Option<String>,
    last_pass_at: Option<String>,
    last_change_at: Option<String>,
    paused: bool,
    warnings: Vec<String>,
    files: i64,
}

async fn load_status(state: &AppState, root_id: &str) -> AppResult<Status> {
    type Row = (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        bool,
        String,
        i64,
    );
    let row: Option<Row> = sqlx::query_as(
        "SELECT effective_mode, fs_type, last_pass_at, last_change_at, paused, warnings_json, files
         FROM watch_status WHERE root_id = $1",
    )
    .bind(root_id)
    .fetch_optional(&state.db)
    .await?;
    Ok(row.map_or_else(Status::default, |r| Status {
        effective_mode: r.0,
        fs_type: r.1,
        last_pass_at: r.2,
        last_change_at: r.3,
        paused: r.4,
        warnings: serde_json::from_str(&r.5).unwrap_or_default(),
        files: r.6,
    }))
}

async fn save_status(state: &AppState, root_id: &str, s: &Status) -> AppResult<()> {
    sqlx::query(
        "INSERT INTO watch_status (root_id, effective_mode, fs_type, last_pass_at, last_change_at, paused, warnings_json, files)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT(root_id) DO UPDATE SET effective_mode = excluded.effective_mode, fs_type = excluded.fs_type,
           last_pass_at = excluded.last_pass_at, last_change_at = excluded.last_change_at, paused = excluded.paused,
           warnings_json = excluded.warnings_json, files = excluded.files",
    )
    .bind(root_id)
    .bind(&s.effective_mode)
    .bind(&s.fs_type)
    .bind(&s.last_pass_at)
    .bind(&s.last_change_at)
    .bind(s.paused)
    .bind(serde_json::to_string(&s.warnings)?)
    .bind(s.files)
    .execute(&state.db)
    .await?;
    state.emit(ServerEvent::WatchChanged);
    Ok(())
}

/// Roots that are watched: those of an Immich library or holding a peer share.
async fn watched_roots(state: &AppState) -> AppResult<Vec<Root>> {
    let shared: Vec<String> = sqlx::query_scalar("SELECT DISTINCT root_id FROM shares")
        .fetch_all(&state.db)
        .await?;
    let manual: Vec<String> = sqlx::query_scalar("SELECT root_id FROM mapping_sync_requests")
        .fetch_all(&state.db)
        .await?;
    Ok(files::load_roots(&state.db)
        .await?
        .into_iter()
        .filter(|r| {
            r.library_id.is_some()
                || shared.contains(&r.mapping.root_id)
                || manual.contains(&r.mapping.root_id)
        })
        .collect())
}

pub async fn status_view(
    state: &AppState,
    root: &Root,
    watched: bool,
) -> AppResult<WatchStatusView> {
    let (mode, poll_interval_secs) = settings(state, &root.mapping.root_id).await?;
    let s = load_status(state, &root.mapping.root_id).await?;
    Ok(WatchStatusView {
        root_id: root.mapping.root_id.clone(),
        name: root.name.clone(),
        watched,
        mode,
        poll_interval_secs,
        subfolders: subfolders(state, &root.mapping.root_id).await?,
        sync_pending: sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM mapping_sync_requests WHERE root_id = $1)",
        )
        .bind(&root.mapping.root_id)
        .fetch_one(&state.db)
        .await?,
        effective_mode: s.effective_mode.filter(|_| watched),
        fs_type: s.fs_type,
        last_pass_at: s.last_pass_at,
        last_change_at: s.last_change_at,
        paused: watched && s.paused,
        warnings: if watched { s.warnings } else { Vec::new() },
        files: s.files,
    })
}

/// The watch status of every mapping, keyed by root id.
pub async fn status_views(state: &AppState) -> AppResult<HashMap<String, WatchStatusView>> {
    let watched: BTreeSet<String> = watched_roots(state)
        .await?
        .into_iter()
        .map(|r| r.mapping.root_id)
        .collect();
    let mut out = HashMap::new();
    for root in files::load_roots(&state.db).await? {
        let view = status_view(state, &root, watched.contains(&root.mapping.root_id)).await?;
        out.insert(root.mapping.root_id.clone(), view);
    }
    Ok(out)
}

pub(crate) enum PassOutcome {
    /// The first pass of a folder records what exists without reporting it.
    Baseline,
    Changes(Vec<Change>),
    Paused(String),
}

/// Walks `scope` (or the whole folder), diffs it against the snapshot and stores the result.
#[cfg(test)]
pub(crate) async fn pass(
    state: &AppState,
    root: &Root,
    scope: Option<&str>,
) -> AppResult<PassOutcome> {
    pass_excluding(state, root, scope, &[]).await
}

async fn pass_excluding(
    state: &AppState,
    root: &Root,
    scope: Option<&str>,
    excluded: &[String],
) -> AppResult<PassOutcome> {
    let task = crate::activity::Task::start(
        state,
        format!("watch:{}", root.mapping.root_id),
        "File detection scan",
        &root.name,
        Some("/mappings"),
    )
    .await?;
    let result = pass_reporting(state, root, scope, excluded, &task).await;
    let phase = match &result {
        Ok(PassOutcome::Paused(reason)) => {
            format!("Detection paused: {}", crate::error::redact(reason))
        }
        Ok(PassOutcome::Baseline) => "Initial file baseline saved".into(),
        Ok(PassOutcome::Changes(changes)) => {
            format!("Detection finished: {} changes recorded", changes.len())
        }
        Err(_) => "Detection ended".into(),
    };
    task.finish_with_phase(&result, &phase).await?;
    result
}

async fn pass_reporting(
    state: &AppState,
    root: &Root,
    scope: Option<&str>,
    excluded: &[String],
    task: &crate::activity::Reporter,
) -> AppResult<PassOutcome> {
    task.phase("Checking root availability");
    let root_id = root.mapping.root_id.as_str();
    let available = {
        let root = root.clone();
        tokio::task::spawn_blocking(move || root.ensure_available().is_ok())
            .await
            .unwrap_or(false)
    };
    if !available {
        return Ok(PassOutcome::Paused(format!(
            "the folder is unreachable or its {} marker is missing; detection paused",
            files::SENTINEL
        )));
    }
    if let Some(scope) = scope {
        let rel = files::parse_rel(scope)?;
        if let Err(error) = root.abs(&rel) {
            return Ok(PassOutcome::Paused(format!(
                "cannot verify the subfolder ({}); detection paused",
                error.message()
            )));
        }
    }
    let walked = {
        let base = root.base();
        let scope = scope.map(str::to_owned);
        let excluded = excluded.to_vec();
        let junk = state.junk_rules();
        task.phase("Enumerating files");
        let reporter = task.clone();
        tokio::task::spawn_blocking(move || {
            poll::walk_excluding(&base, scope.as_deref(), &junk, &excluded, |done| {
                reporter.progress(done, None, "files discovered")
            })
        })
        .await
    };
    let new = match walked {
        Ok(Ok(tree)) => tree,
        Ok(Err(e)) => {
            return Ok(PassOutcome::Paused(format!(
                "cannot read the folder ({e}); detection paused"
            )));
        }
        Err(e) => return Err(AppError::internal(e)),
    };
    let mut old = poll::load(state, root_id, scope).await?;
    old.retain(|path, _| !excluded.iter().any(|folder| within(path, folder)));
    task.phase("Comparing and saving the file snapshot");
    if scope.is_none() {
        let status = load_status(state, root_id).await?;
        if status.last_pass_at.is_none() {
            let all = poll::diff(&poll::Tree::new(), &new);
            poll::store(state, root_id, &new, &all).await?;
            return Ok(PassOutcome::Baseline);
        }
    }
    let protected_folder = scope.is_none()
        || subfolders(state, root_id)
            .await?
            .iter()
            .any(|rule| Some(rule.path.as_str()) == scope);
    if protected_folder && !old.is_empty() && new.is_empty() {
        return Ok(PassOutcome::Paused(
            "the folder is suddenly empty; detection paused (reset the baseline if this is intended)"
                .into(),
        ));
    }
    let changes = poll::diff(&old, &new);
    poll::store(state, root_id, &new, &changes).await?;
    Ok(PassOutcome::Changes(changes))
}

/// Drops ISM's own changes and routes the rest: Immich synchronization and peer share rescans.
/// Returns the outside changes.
pub(crate) async fn handle(
    state: &AppState,
    root: &Root,
    changes: Vec<Change>,
) -> AppResult<Vec<Change>> {
    if changes.is_empty() {
        return Ok(changes);
    }
    let records = selfwrite::load(state, selfwrite::now_ms()).await?;
    let base = root.base();
    let outside: Vec<Change> = changes
        .into_iter()
        .filter(|c| !selfwrite::is_self(&records, &base.join(&c.rel).to_string_lossy(), c))
        .collect();
    if outside.is_empty() {
        return Ok(outside);
    }
    if let (Some(server_id), Some(library_id)) = (&root.server_id, &root.library_id) {
        let patterns: Option<String> = sqlx::query_scalar(
            "SELECT exclusion_patterns_json FROM immich_libraries WHERE id = $1",
        )
        .bind(library_id)
        .fetch_optional(&state.db)
        .await?;
        let patterns: Vec<String> = patterns
            .and_then(|p| serde_json::from_str(&p).ok())
            .unwrap_or_default();
        let relevant: Vec<scheduler::Work> = outside
            .iter()
            .filter_map(|c| {
                let path = files::parse_rel(&c.rel)
                    .ok()
                    .and_then(|rel| root.immich_path(&rel))?;
                (!ignore::excluded(&patterns, &path)).then_some(scheduler::Work {
                    path,
                    kind: match c.kind {
                        ChangeKind::Added => scheduler::WorkKind::Added,
                        ChangeKind::Changed => scheduler::WorkKind::Changed,
                        ChangeKind::Removed => scheduler::WorkKind::Removed,
                    },
                })
            })
            .collect();
        if !relevant.is_empty() {
            let reason = format!("{} outside change(s) in {}", relevant.len(), root.name);
            scheduler::request_work(state, server_id, library_id, &reason, &relevant).await?;
        }
    }
    let settle = Duration::from_secs(crate::peers::SETTLE_SECS.unsigned_abs() + 1);
    let mut woke = false;
    for share in crate::peers::shares(state).await? {
        if !share.enabled || share.root_id != root.mapping.root_id {
            continue;
        }
        let touched = outside.iter().any(|c| {
            files::parse_rel(&c.rel)
                .ok()
                .is_some_and(|rel| share.rel_of(&root.location(&rel)).is_some())
        });
        if touched {
            let due = std::time::Instant::now() + settle;
            if let Ok(mut map) = state.share_changes.lock() {
                map.insert(share.id.clone(), due);
                woke = true;
            }
        }
    }
    if woke {
        state.share_wake.notify_one();
    }
    Ok(outside)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Spec {
    container_path: String,
    mode: WatchMode,
    interval: u32,
    subfolders: Vec<SubfolderWatchSettings>,
}

/// Keeps one watcher task per watched folder, restarting it when its settings change.
pub async fn run(state: AppState) {
    let mut tasks: HashMap<String, (Spec, tokio::task::JoinHandle<()>)> = HashMap::new();
    loop {
        match desired(&state).await {
            Ok(want) => {
                tasks.retain(|id, (spec, handle)| {
                    let keep = want.get(id) == Some(spec) && !handle.is_finished();
                    if !keep {
                        handle.abort();
                    }
                    keep
                });
                for (id, spec) in want {
                    if let std::collections::hash_map::Entry::Vacant(slot) = tasks.entry(id) {
                        let handle = tokio::spawn(root_task(
                            state.clone(),
                            slot.key().clone(),
                            spec.clone(),
                        ));
                        slot.insert((spec, handle));
                    }
                }
            }
            Err(e) => tracing::warn!("watch: {}", e.message()),
        }
        tokio::select! {
            () = tokio::time::sleep(Duration::from_secs(30)) => {}
            () = state.watch_wake.notified() => {}
        }
    }
}

async fn desired(state: &AppState) -> AppResult<HashMap<String, Spec>> {
    let mut out = HashMap::new();
    for root in watched_roots(state).await? {
        let (mode, interval) = settings(state, &root.mapping.root_id).await?;
        out.insert(
            root.mapping.root_id.clone(),
            Spec {
                container_path: root.mapping.container_path.clone(),
                mode,
                interval,
                subfolders: subfolders(state, &root.mapping.root_id).await?,
            },
        );
    }
    Ok(out)
}

/// Collapses changed paths into the fewest folder scopes (a parent covers its children).
fn collapse(paths: &BTreeSet<String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for p in paths {
        if out.last().is_some_and(|last| {
            p.starts_with(last.as_str()) && p.as_bytes().get(last.len()) == Some(&b'/')
        }) {
            continue;
        }
        out.push(p.clone());
    }
    out
}

fn within(path: &str, folder: &str) -> bool {
    folder.is_empty()
        || path == folder
        || path
            .strip_prefix(folder)
            .is_some_and(|rest| rest.starts_with('/'))
}

struct ScopeSchedule {
    path: String,
    excluded: Vec<String>,
    effective: WatchMode,
    interval: Duration,
    next: Instant,
}

fn schedules(spec: &Spec, network: bool) -> Vec<ScopeSchedule> {
    let mut rules = vec![SubfolderWatchSettings {
        path: String::new(),
        mode: spec.mode,
        poll_interval_secs: spec.interval,
    }];
    rules.extend(spec.subfolders.clone());
    rules
        .iter()
        .map(|rule| ScopeSchedule {
            path: rule.path.clone(),
            excluded: rules
                .iter()
                .filter(|child| child.path != rule.path && within(&child.path, &rule.path))
                .map(|child| child.path.clone())
                .collect(),
            effective: match rule.mode {
                WatchMode::Auto if network => WatchMode::Poll,
                WatchMode::Auto => WatchMode::Native,
                mode => mode,
            },
            interval: Duration::from_secs(u64::from(rule.poll_interval_secs)),
            next: Instant::now(),
        })
        .collect()
}

impl ScopeSchedule {
    fn scope(&self) -> Option<&str> {
        (!self.path.is_empty()).then_some(self.path.as_str())
    }

    fn owns(&self, path: &str) -> bool {
        within(path, &self.path) && !self.excluded.iter().any(|folder| within(path, folder))
    }

    fn reschedule(&mut self) {
        self.next = Instant::now()
            + if self.effective == WatchMode::Native {
                NATIVE_SAFETY_PASS
            } else {
                self.interval
            };
    }
}

fn rel_from_event(bases: &[PathBuf], path: &Path) -> Option<String> {
    bases.iter().find_map(|b| {
        let rel = path.strip_prefix(b).ok()?;
        let parts: Option<Vec<&str>> = rel.components().map(|c| c.as_os_str().to_str()).collect();
        Some(parts?.join("/"))
    })
}

struct Task {
    state: AppState,
    root_id: String,
    effective: WatchMode,
    interval: Duration,
    mode_warning: Option<String>,
    paused: bool,
}

impl Task {
    async fn root(&self) -> AppResult<Root> {
        files::root(&self.state.db, &self.root_id).await
    }

    async fn run_pass(&mut self, scope: Option<&str>) -> AppResult<()> {
        self.run_filtered_pass(scope, &[]).await
    }

    async fn run_filtered_pass(
        &mut self,
        scope: Option<&str>,
        excluded: &[String],
    ) -> AppResult<()> {
        if self.paused && scope.is_some() {
            return Ok(());
        }
        let root = self.root().await?;
        let outcome = pass_excluding(&self.state, &root, scope, excluded).await?;
        let mut status = load_status(&self.state, &self.root_id).await?;
        status.effective_mode = Some(mode_str(self.effective).to_owned());
        status.warnings = self.mode_warning.iter().cloned().collect();
        match outcome {
            PassOutcome::Paused(reason) => {
                if !self.paused {
                    tracing::warn!(root = %root.name, "{reason}");
                }
                self.paused = true;
                status.paused = true;
                status.warnings.push(reason);
            }
            PassOutcome::Baseline => {
                self.paused = false;
                status.paused = false;
                status.last_pass_at = Some(crate::db::now());
            }
            PassOutcome::Changes(changes) => {
                self.paused = false;
                status.paused = false;
                status.last_pass_at = Some(crate::db::now());
                let outside = handle(&self.state, &root, changes).await?;
                if !outside.is_empty() {
                    tracing::info!(root = %root.name, changes = outside.len(), "outside changes detected");
                    status.last_change_at = Some(crate::db::now());
                }
            }
        }
        status.files = sqlx::query_scalar("SELECT COUNT(*) FROM watch_snapshot WHERE root_id = $1")
            .bind(&self.root_id)
            .fetch_one(&self.state.db)
            .await?;
        save_status(&self.state, &self.root_id, &status).await
    }

    async fn manual_sync(&mut self) -> AppResult<()> {
        let generation: Option<i64> =
            sqlx::query_scalar("SELECT generation FROM mapping_sync_requests WHERE root_id = $1")
                .bind(&self.root_id)
                .fetch_optional(&self.state.db)
                .await?;
        let Some(generation) = generation else {
            return Ok(());
        };
        self.run_pass(None).await?;
        if self.paused {
            return Err(AppError::root_unavailable(&self.root_id));
        }
        let root = self.root().await?;
        if let (Some(server), Some(library)) = (&root.server_id, &root.library_id) {
            let rel = files::parse_rel("")?;
            let path = root
                .immich_path(&rel)
                .ok_or_else(|| AppError::invalid_location("mapping has no Immich import path"))?;
            scheduler::request_priority_work(
                &self.state,
                server,
                library,
                &[scheduler::Work {
                    path,
                    kind: scheduler::WorkKind::Folder,
                }],
            )
            .await?;
        }
        for share in crate::peers::shares(&self.state).await? {
            if share.enabled && share.root_id == self.root_id {
                self.state
                    .share_changes
                    .lock()
                    .map_err(AppError::internal)?
                    .insert(share.id, std::time::Instant::now());
                self.state.share_wake.notify_one();
            }
        }
        sqlx::query("DELETE FROM mapping_sync_requests WHERE root_id = $1 AND generation = $2")
            .bind(&self.root_id)
            .bind(generation)
            .execute(&self.state.db)
            .await?;
        self.state.emit(ServerEvent::WatchChanged);
        Ok(())
    }
}

async fn root_task(state: AppState, root_id: String, spec: Spec) {
    let base = PathBuf::from(&spec.container_path);
    let (fs_type, network) = {
        let base = base.clone();
        tokio::task::spawn_blocking(move || fstype::detect(&base))
            .await
            .unwrap_or((None, false))
    };
    let mut task = Task {
        state: state.clone(),
        root_id: root_id.clone(),
        effective: match spec.mode {
            WatchMode::Auto if network => WatchMode::Poll,
            WatchMode::Auto => WatchMode::Native,
            m => m,
        },
        interval: Duration::from_secs(u64::from(spec.interval)),
        mode_warning: None,
        paused: false,
    };
    let mut scopes = schedules(&spec, network);
    if let Ok(mut status) = load_status(&state, &root_id).await {
        status.fs_type = fs_type;
        let _ = save_status(&state, &root_id, &status).await;
    }
    let (tx, mut rx) = mpsc::channel(4096);
    let mut watcher = None;
    if scopes
        .iter()
        .any(|scope| scope.effective == WatchMode::Native)
    {
        match native::start(&base, tx) {
            Ok(w) => watcher = Some(w),
            Err(e) => {
                task.fallback(format!(
                    "native change events unavailable ({e}); polling instead"
                ));
                for scope in &mut scopes {
                    scope.effective = WatchMode::Poll;
                }
            }
        }
    }
    let bases: Vec<PathBuf> = [Some(base.clone()), std::fs::canonicalize(&base).ok()]
        .into_iter()
        .flatten()
        .collect();
    let gap = state.config.timing.full_pass_gap;
    let mut last_full: Option<Instant> = None;
    let mut next_full = Instant::now();
    if let Err(e) = task.run_pass(None).await {
        tracing::warn!(root = %root_id, "initial watch pass failed: {}", e.message());
    }
    for scope in &mut scopes {
        scope.reschedule();
    }
    loop {
        // Register before reading the durable request so a concurrent click cannot be lost.
        let wake = state.mapping_sync_wake.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        let manual_failed = match task.manual_sync().await {
            Ok(()) => false,
            Err(e) => {
                tracing::warn!(root = %root_id, "manual sync deferred: {}", e.message());
                true
            }
        };
        if task.paused
            && Instant::now() >= next_full
            && let Err(e) = task.run_pass(None).await
        {
            tracing::warn!(root = %root_id, "watch pass failed: {}", e.message());
        }
        for scope in &mut scopes {
            if !task.paused && Instant::now() >= scope.next {
                if let Err(e) = task.run_filtered_pass(scope.scope(), &scope.excluded).await {
                    tracing::warn!(root = %root_id, "watch pass failed: {}", e.message());
                }
                scope.reschedule();
                if let Err(e) = task.manual_sync().await {
                    tracing::warn!(root = %root_id, "manual sync deferred: {}", e.message());
                }
            }
        }
        last_full.get_or_insert_with(Instant::now);
        next_full = if task.paused {
            Instant::now() + PAUSED_RETRY.min(task.interval)
        } else {
            scopes
                .iter()
                .map(|scope| scope.next)
                .min()
                .unwrap_or_else(Instant::now)
        };
        if manual_failed {
            next_full = next_full.min(Instant::now() + PAUSED_RETRY);
        }
        let mut pending = BTreeSet::new();
        let mut full = false;
        tokio::select! {
            () = tokio::time::sleep_until(next_full) => continue,
            () = &mut wake => continue,
            event = rx.recv(), if watcher.is_some() => match event {
                Some(event) => full |= task.collect(event, &bases, &mut pending, &mut watcher),
                None => continue,
            },
        }
        // Debounce: let a burst of events arrive, then look once.
        tokio::time::sleep(state.config.timing.watch_debounce).await;
        while let Ok(event) = rx.try_recv() {
            full |= task.collect(event, &bases, &mut pending, &mut watcher);
        }
        full |= watcher
            .as_ref()
            .is_some_and(native::NativeWatcher::take_overflow);
        if watcher.is_none() {
            for scope in &mut scopes {
                scope.effective = WatchMode::Poll;
                scope.next = scope.next.min(Instant::now() + scope.interval);
            }
        }
        let changed = collapse(&pending);
        if full || changed.len() > MAX_SCOPES || changed.iter().any(String::is_empty) {
            let earliest = last_full.map_or_else(Instant::now, |t| t + gap);
            for scope in &mut scopes {
                if scope.effective == WatchMode::Native {
                    scope.next = scope.next.min(earliest.max(Instant::now()));
                }
            }
            last_full = Some(Instant::now());
            continue;
        }
        for path in changed {
            for scope in &scopes {
                if scope.effective != WatchMode::Native {
                    continue;
                }
                let path = if scope.owns(&path) {
                    path.as_str()
                } else if within(&scope.path, &path) {
                    scope.path.as_str()
                } else {
                    continue;
                };
                if let Err(e) = task.run_filtered_pass(Some(path), &scope.excluded).await {
                    tracing::warn!(root = %root_id, "watch pass failed: {}", e.message());
                }
                if let Err(e) = task.manual_sync().await {
                    tracing::warn!(root = %root_id, "manual sync deferred: {}", e.message());
                }
            }
        }
    }
}

impl Task {
    fn fallback(&mut self, warning: String) {
        tracing::warn!(root = %self.root_id, "{warning}");
        self.effective = WatchMode::Poll;
        self.mode_warning = Some(warning);
    }

    /// Adds an event's paths; true when a full pass is needed.
    fn collect(
        &mut self,
        event: native::NativeEvent,
        bases: &[PathBuf],
        pending: &mut BTreeSet<String>,
        watcher: &mut Option<native::NativeWatcher>,
    ) -> bool {
        match event {
            native::NativeEvent::Paths(paths) => {
                for p in paths {
                    match rel_from_event(bases, &p) {
                        Some(rel) if rel.is_empty() => return true,
                        Some(rel)
                            if !ignore::ignored(&rel)
                                && !self.state.junk_rules().path_is_junk(&rel) =>
                        {
                            pending.insert(rel);
                        }
                        _ => {}
                    }
                }
                false
            }
            native::NativeEvent::Rescan => true,
            native::NativeEvent::Failed(e) => {
                *watcher = None;
                self.fallback(format!(
                    "native change events failed ({e}); polling instead"
                ));
                true
            }
        }
    }
}

#[cfg(test)]
mod tests;
