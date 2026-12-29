//! Receiver-owned activity from the durable fresh-sync work ledger.

use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use futures_util::{StreamExt, stream};
use ism_core::dto::{Location, SyncActivity, SyncPage, SyncProgress};
use sqlx::{PgConnection, Row};

use super::net;
use crate::error::{AppError, AppResult};
use crate::state::AppState;

const SIZE: &str = "COALESCE((w.desired_json::jsonb->>'size')::bigint,0)";
const WINDOW: Duration = Duration::from_secs(60);
const PAGE_SIZE: i64 = 250;

#[derive(Default)]
pub(crate) struct ReceiveRates(HashMap<String, Rate>);

struct Rate {
    started: Instant,
    samples: VecDeque<(Instant, u64)>,
}

impl ReceiveRates {
    pub(crate) fn record(&mut self, peer: &str, bytes: u64, started: Instant, now: Instant) {
        let rate = self.0.entry(peer.to_owned()).or_insert_with(|| Rate {
            started,
            samples: VecDeque::new(),
        });
        rate.samples
            .retain(|(at, _)| now.duration_since(*at) < WINDOW);
        if rate.samples.is_empty() {
            rate.started = started;
        }
        if let Some((at, count)) = rate.samples.back_mut()
            && now.duration_since(*at) < Duration::from_secs(1)
        {
            *count += bytes;
        } else {
            rate.samples.push_back((now, bytes));
        }
    }

    fn speed(&mut self, peer: Option<&str>, now: Instant) -> f64 {
        self.0
            .iter_mut()
            .filter(|(id, _)| peer.is_none_or(|peer| peer == id.as_str()))
            .map(|(_, rate)| {
                rate.samples
                    .retain(|(at, _)| now.duration_since(*at) < WINDOW);
                let elapsed = now
                    .duration_since(rate.started)
                    .min(WINDOW)
                    .as_secs_f64()
                    .max(1.0);
                rate.samples
                    .iter()
                    .map(|(_, bytes)| *bytes as f64)
                    .sum::<f64>()
                    / elapsed
            })
            .sum()
    }
}

fn estimate(progress: &mut SyncProgress) {
    let remaining = progress.bytes_total.saturating_sub(progress.bytes_done);
    progress.eta_seconds = (progress.inventory_complete
        && remaining > 0
        && progress.bytes_per_second > 0.0
        && progress.running > 0)
        .then(|| (remaining as f64 / progress.bytes_per_second).ceil() as u64);
}

fn status(phase: &str) -> &str {
    match phase {
        "complete" => "completed",
        "downloading" => "running",
        "staged" | "publishing" => "publishing",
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
            s.root_id,s.path AS share_path,m.container_path,o.status AS operation_status
         FROM sync_work w LEFT JOIN peers p ON p.id=w.peer_id
         LEFT JOIN shares s ON s.id=w.share_id LEFT JOIN mappings m ON m.root_id=s.root_id
         LEFT JOIN operations o ON o.id=w.operation_id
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
                source_path: Some(row.try_get("source_path")?),
                source_local: Some(row.try_get("source_local")?),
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
                phase: Some(match row.try_get::<String, _>("phase")?.as_str() {
                    "verifying" => "Verifying files and Immich effects".into(),
                    "publishing" => match row
                        .try_get::<Option<String>, _>("operation_status")?
                        .as_deref()
                    {
                        Some("queued") => "Queued for managed publication".into(),
                        Some("running") => "Publishing through managed operation".into(),
                        Some("waiting_maintenance") => "Waiting for maintenance admission".into(),
                        Some("completed") => "Waiting for final verification".into(),
                        _ => "Checking managed publication".into(),
                    },
                    "staged" => "Preparing managed publication".into(),
                    phase => phase.replace('_', " "),
                }),
                updated_at: Some(row.try_get("updated_at")?),
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?;
    Ok((rows, total))
}

async fn progress(conn: &mut PgConnection, peer: Option<&str>) -> AppResult<SyncProgress> {
    let inventory_complete: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM shares s LEFT JOIN sync_scans c ON c.share_id=s.id
         WHERE s.enabled AND ($1::text IS NULL OR s.peer_ids_json::jsonb ? $1)
         AND (c.ready IS DISTINCT FROM TRUE OR c.error IS NOT NULL))",
    )
    .bind(peer)
    .fetch_one(&mut *conn)
    .await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) AS files_total,
            COUNT(*) FILTER (WHERE w.phase='complete') AS files_completed,
            COALESCE(SUM(CASE WHEN w.kind='copy' AND NOT w.source_local
                THEN {SIZE} ELSE 0 END),0)::bigint AS bytes_total,
            COALESCE(SUM(CASE WHEN w.kind!='copy' OR w.source_local THEN 0
                WHEN w.phase='complete' THEN {SIZE}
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
        inventory_complete,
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
    peer_id: Option<&str>,
) -> AppResult<SyncPage> {
    validate(status, limit, offset)?;
    if let Some(peer_id) = peer_id {
        let peer = net::peer(state, peer_id).await?;
        return remote(state, &peer, status, limit, offset, id)
            .await
            .map_err(|error| AppError::conflict("receiver_unavailable", error));
    }
    if id.is_some() {
        return read(state, status, limit, offset, id, None).await;
    }
    let local = read(state, status, PAGE_SIZE, 0, None, None).await?;
    let mut progress = local.progress.clone();
    let mut warnings = local.warnings.clone();
    let mut total = local.total;
    let mut feeds = vec![Feed::new(None, local)];
    let peers = net::peers(state).await?;
    let pages = stream::iter(peers.into_iter().map(|peer| async move {
        let page = remote(state, &peer, status, PAGE_SIZE, 0, None).await;
        (peer, page)
    }))
    .buffer_unordered(4)
    .collect::<Vec<_>>()
    .await;
    for (peer, page) in pages {
        match page {
            Ok(page) => {
                total += page.total;
                add_progress(&mut progress, &page.progress);
                warnings.extend(
                    page.warnings
                        .iter()
                        .map(|warning| format!("{}: {warning}", peer.name)),
                );
                feeds.push(Feed::new(Some(peer), page));
            }
            Err(error) => warnings.push(format!(
                "Outgoing sync with {} is unavailable: {error}",
                peer.name
            )),
        }
    }
    let mut rows = Vec::new();
    let mut position = 0i64;
    while rows.len() < limit as usize {
        let next = feeds
            .iter()
            .enumerate()
            .filter_map(|(index, feed)| feed.rows.front().map(|row| (index, row)))
            .min_by(|(_, a), (_, b)| compare(a, b))
            .map(|(index, _)| index);
        let Some(next) = next else { break };
        let feed = &mut feeds[next];
        if let Some(row) = feed.rows.pop_front() {
            if position >= offset {
                rows.push(row);
            }
            position += 1;
        }
        if rows.len() < limit as usize && feed.rows.is_empty() && feed.fetched < feed.total {
            let page = if let Some(peer) = &feed.peer {
                remote(state, peer, status, PAGE_SIZE, feed.fetched, None).await
            } else {
                read(state, status, PAGE_SIZE, feed.fetched, None, None)
                    .await
                    .map_err(|error| error.message().to_owned())
            };
            match page {
                Ok(page) if !page.rows.is_empty() => {
                    feed.fetched += page.rows.len() as i64;
                    feed.total = page.total;
                    feed.rows = page.rows.into();
                }
                Ok(_) => {
                    warnings.push(
                        "Sync activity changed during pagination; reload to refresh the queue."
                            .into(),
                    );
                    feed.total = feed.fetched;
                }
                Err(error) => {
                    warnings.push(format!("Could not read the rest of sync activity: {error}"));
                    feed.total = feed.fetched;
                }
            }
        }
    }
    estimate(&mut progress);
    if !warnings.is_empty() {
        progress.eta_seconds = None;
    }
    Ok(SyncPage {
        rows,
        total,
        progress,
        warnings,
    })
}

struct Feed {
    peer: Option<net::Peer>,
    rows: VecDeque<SyncActivity>,
    fetched: i64,
    total: i64,
}

impl Feed {
    fn new(peer: Option<net::Peer>, page: SyncPage) -> Self {
        Self {
            peer,
            fetched: page.rows.len() as i64,
            total: page.total,
            rows: page.rows.into(),
        }
    }
}

fn compare(a: &SyncActivity, b: &SyncActivity) -> Ordering {
    fn rank(status: &str) -> u8 {
        match status {
            "running" => 0,
            "publishing" | "verifying" => 1,
            "decision" => 2,
            "waiting" => 3,
            "queued" => 4,
            _ => 5,
        }
    }
    rank(&a.status)
        .cmp(&rank(&b.status))
        .then_with(|| b.finished_at.cmp(&a.finished_at))
        .then_with(|| a.queued_at.cmp(&b.queued_at))
        .then_with(|| a.id.cmp(&b.id))
        .then_with(|| a.outgoing.cmp(&b.outgoing))
        .then_with(|| a.peer_id.cmp(&b.peer_id))
}

fn add_progress(total: &mut SyncProgress, page: &SyncProgress) {
    total.inventory_complete &= page.inventory_complete;
    total.files_total += page.files_total;
    total.files_completed += page.files_completed;
    total.bytes_total += page.bytes_total;
    total.bytes_done += page.bytes_done;
    total.bytes_per_second += page.bytes_per_second;
    total.queued += page.queued;
    total.running += page.running;
    total.publishing += page.publishing;
    total.failed += page.failed;
}

async fn remote(
    state: &AppState,
    peer: &net::Peer,
    status: &str,
    limit: i64,
    offset: i64,
    id: Option<&str>,
) -> Result<SyncPage, String> {
    let mut path =
        format!("/api/peer/v2/sync-activity?status={status}&limit={limit}&offset={offset}");
    if let Some(id) = id {
        path.push_str(&format!("&id={}", super::reconcile::encode(id)));
    }
    let mut page: SyncPage =
        net::get_json_within(state, peer, &path, Some(Duration::from_secs(3))).await?;
    if page.total < page.rows.len() as i64
        || page.rows.len() > limit as usize
        || (page.rows.is_empty() && page.total > offset)
        || !page.progress.bytes_per_second.is_finite()
        || page.progress.bytes_per_second < 0.0
        || page.progress.bytes_done > page.progress.bytes_total
        || page.progress.files_completed > page.progress.files_total
        || page
            .rows
            .iter()
            .any(|row| row.outgoing || id.is_some_and(|id| id != row.id))
        || page
            .rows
            .windows(2)
            .any(|pair| compare(&pair[0], &pair[1]).is_gt())
    {
        return Err("invalid receiver activity response".into());
    }
    for row in &mut page.rows {
        row.outgoing = true;
        row.peer_id.clone_from(&peer.id);
    }
    Ok(page)
}

pub async fn peer_page(
    state: &AppState,
    peer: &str,
    status: &str,
    limit: i64,
    offset: i64,
    id: Option<&str>,
) -> AppResult<SyncPage> {
    read(state, status, limit, offset, id, Some(peer)).await
}

fn validate(status: &str, limit: i64, offset: i64) -> AppResult<()> {
    if !matches!(status, "active" | "attention" | "completed" | "all")
        || !(1..=5000).contains(&limit)
        || offset < 0
    {
        return Err(AppError::bad_request(
            "invalid_page",
            "invalid sync activity query",
        ));
    }
    Ok(())
}

async fn read(
    state: &AppState,
    status: &str,
    limit: i64,
    offset: i64,
    id: Option<&str>,
    peer: Option<&str>,
) -> AppResult<SyncPage> {
    validate(status, limit, offset)?;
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
    let mut progress = progress(&mut tx, peer).await?;
    progress.bytes_per_second = state.sync_rates.lock().await.speed(peer, Instant::now());
    estimate(&mut progress);
    tx.commit().await?;
    Ok(SyncPage {
        rows,
        total,
        progress,
        warnings: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rates_measure_received_bytes_by_peer_and_expire_when_transfers_stop() {
        let start = Instant::now();
        let mut rates = ReceiveRates::default();
        rates.record("alpha", 1_000, start, start + Duration::from_secs(1));
        rates.record("beta", 3_000, start, start + Duration::from_secs(1));
        assert_eq!(
            rates.speed(Some("alpha"), start + Duration::from_secs(2)),
            500.0
        );
        assert_eq!(rates.speed(None, start + Duration::from_secs(2)), 2_000.0);
        assert_eq!(rates.speed(None, start + Duration::from_secs(62)), 0.0);
        rates.record(
            "alpha",
            200,
            start + Duration::from_secs(70),
            start + Duration::from_secs(71),
        );
        assert_eq!(
            rates.speed(Some("alpha"), start + Duration::from_secs(72)),
            100.0
        );
    }

    #[test]
    fn eta_uses_combined_outstanding_bytes_and_requires_running_transfers() {
        let mut progress = SyncProgress {
            inventory_complete: true,
            bytes_total: 1_000,
            bytes_done: 600,
            bytes_per_second: 80.0,
            running: 1,
            ..Default::default()
        };
        let other = SyncProgress {
            inventory_complete: true,
            bytes_total: 2_000,
            bytes_done: 1_400,
            bytes_per_second: 120.0,
            running: 1,
            ..Default::default()
        };
        add_progress(&mut progress, &other);
        estimate(&mut progress);
        assert_eq!(progress.eta_seconds, Some(5));
        progress.running = 0;
        estimate(&mut progress);
        assert_eq!(progress.eta_seconds, None);
        progress.running = 1;
        progress.bytes_per_second = 0.0;
        estimate(&mut progress);
        assert_eq!(progress.eta_seconds, None);
    }

    #[test]
    fn phases_remain_distinguishable() {
        assert_eq!(super::status("downloading"), "running");
        assert_eq!(super::status("verifying"), "verifying");
        assert_eq!(super::status("waiting"), "waiting");
        assert_eq!(super::status("decision"), "decision");
        assert_eq!(super::status("complete"), "completed");
    }
}
