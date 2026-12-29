//! Checkpointed anti-entropy. Every peer and share gets an independent comparison pass.

use std::collections::HashMap;
use std::time::Duration;

use ism_core::reconcile::{Plan, compare};
use serde::Serialize;

use super::{Entry, Kind, Share, inventory, net};
use crate::db;
use crate::error::{AppError, AppResult};
use crate::files;
use crate::state::AppState;

pub(crate) fn encode(value: &str) -> String {
    let mut serializer =
        reqwest::Url::parse("http://sync.example").unwrap_or_else(|_| unreachable!());
    serializer.query_pairs_mut().append_pair("v", value);
    serializer
        .query()
        .unwrap_or("")
        .strip_prefix("v=")
        .unwrap_or("")
        .to_owned()
}

#[derive(Serialize)]
struct Mapping<'a> {
    root_id: &'a str,
    container_path: &'a str,
    immich_import_path: Option<&'a str>,
    opm_prefix: Option<&'a str>,
    server_id: Option<&'a str>,
    library_id: Option<&'a str>,
    share: &'a str,
    path: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    settings: Option<&'a ism_core::dto::FileSettings>,
}

pub(crate) async fn mapping(state: &AppState, share: &Share) -> AppResult<String> {
    binding(state, share, true).await
}

pub(crate) async fn inventory_mapping(state: &AppState, share: &Share) -> AppResult<String> {
    binding(state, share, false).await
}

async fn binding(state: &AppState, share: &Share, policy: bool) -> AppResult<String> {
    let root = files::root(&state.db, &share.root_id).await?;
    Ok(serde_json::to_string(&Mapping {
        root_id: &root.mapping.root_id,
        container_path: &root.mapping.container_path,
        immich_import_path: root.mapping.immich_import_path.as_deref(),
        opm_prefix: root.mapping.opm_prefix.as_deref(),
        server_id: root.server_id.as_deref(),
        library_id: root.library_id.as_deref(),
        share: &share.name,
        path: share.path.as_str(),
        settings: policy.then_some(&state.shared_settings().settings.files),
    })?)
}

pub(crate) struct Intent<'a> {
    pub kind: &'a str,
    pub source: &'a str,
    pub local: bool,
    pub desired: &'a Entry,
    pub expected: Option<&'a Entry>,
    pub dependency: Option<&'a str>,
}

pub(crate) async fn enqueue(
    state: &AppState,
    peer: &net::Peer,
    share: &Share,
    intent: Intent<'_>,
) -> AppResult<String> {
    let mapping = mapping(state, share).await?;
    enqueue_bound(state, peer, share, intent, &mapping).await
}

async fn enqueue_bound(
    state: &AppState,
    peer: &net::Peer,
    share: &Share,
    intent: Intent<'_>,
    mapping: &str,
) -> AppResult<String> {
    intent
        .desired
        .validate()
        .map_err(|error| AppError::conflict("invalid_inventory", error))?;
    let desired = serde_json::to_string(intent.desired)?;
    let expected = intent.expected.map(serde_json::to_string).transpose()?;
    let identity = serde_json::to_string(&(
        &peer.id,
        &share.id,
        &mapping,
        intent.kind,
        intent.source,
        intent.local,
        &desired,
        &expected,
    ))?;
    let id = format!("sync_{}", crate::crypto::sha256_hex(identity.as_bytes()));
    let now = db::now();
    sqlx::query(
        "INSERT INTO sync_work(id,peer_id,share_id,rel_path,source_path,desired_json,expected_json,mapping_json,
            kind,source_local,depends_on,phase,next_attempt_at,created_at,updated_at)
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$13,$13) ON CONFLICT(id) DO NOTHING",
    ).bind(&id).bind(&peer.id).bind(&share.id).bind(&intent.desired.path).bind(intent.source)
        .bind(desired).bind(expected).bind(mapping).bind(intent.kind)
        .bind(intent.local).bind(intent.dependency)
        .bind(if intent.kind=="decision" {"decision"} else {"queued"}).bind(now)
        .execute(&state.db).await?;
    state.sync_wake.notify_one();
    Ok(id)
}

async fn materialize(
    state: &AppState,
    peer: &net::Peer,
    share: &Share,
    entry: &Entry,
    local: Option<&Entry>,
    mapping: &str,
) -> AppResult<()> {
    if entry.deleted && entry.move_to.is_some() && entry.kind == Kind::File {
        // A rename or verified destination copy must finish before its source can disappear.
        let destination =
            inventory::get(state, &share.id, entry.move_to.as_deref().unwrap_or("")).await?;
        if destination.is_none_or(|destination| {
            !matches!(
                destination.vv.compare(&entry.vv),
                ism_core::version::Causality::Equal | ism_core::version::Causality::Dominates
            )
        }) {
            return Ok(());
        }
    }
    let mut kind = if entry.deleted {
        "delete"
    } else if entry.kind == Kind::Directory {
        "mkdir"
    } else {
        "copy"
    };
    let mut source = entry.path.as_str();
    if !entry.deleted
        && entry.kind == Kind::File
        && local.is_none_or(|entry| entry.deleted)
        && let (Some(from), Some(version)) = (&entry.move_from, &entry.move_vv)
        && let Some(previous) = inventory::get(state, &share.id, from).await?
        && !previous.deleted
        && previous.sha256 == entry.sha256
        && matches!(
            previous.vv.compare(version),
            ism_core::version::Causality::Equal | ism_core::version::Causality::DominatedBy
        )
    {
        kind = "move";
        source = from;
    }
    enqueue_bound(
        state,
        peer,
        share,
        Intent {
            kind,
            source,
            local: false,
            desired: entry,
            expected: local,
            dependency: None,
        },
        mapping,
    )
    .await?;
    Ok(())
}

struct Comparison {
    blocked: Vec<String>,
    local: HashMap<String, Entry>,
    mapping: String,
}

impl Comparison {
    async fn load(state: &AppState, share: &Share, entries: &[Entry]) -> AppResult<Self> {
        inventory::require_binding(state, share).await?;
        let paths: Vec<&str> = entries.iter().map(|entry| entry.path.as_str()).collect();
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT rel_path,entry_json FROM sync_files WHERE share_id=$1 AND rel_path=ANY($2)",
        )
        .bind(&share.id)
        .bind(&paths)
        .fetch_all(&state.db)
        .await?;
        Ok(Self {
            blocked: super::blocked_footprints(state, share).await?,
            local: rows
                .into_iter()
                .map(|(path, raw)| Ok((path, serde_json::from_str(&raw)?)))
                .collect::<AppResult<_>>()?,
            mapping: mapping(state, share).await?,
        })
    }
}

async fn entry_with_evidence(
    state: &AppState,
    peer: &net::Peer,
    share: &Share,
    remote: &Entry,
    evidence: &Comparison,
) -> AppResult<()> {
    remote
        .validate()
        .map_err(|error| AppError::conflict("invalid_inventory", error))?;
    if super::excluded_path(&remote.path, &share.junk) {
        return Ok(());
    }
    share.root_rel(&remote.path)?;
    if evidence
        .blocked
        .iter()
        .any(|blocked| crate::ops::footprints::overlaps(blocked, &remote.path))
    {
        return Ok(());
    }
    let local = evidence.local.get(&remote.path);
    sqlx::query("UPDATE sync_work SET phase='superseded',finished_at=$1,updated_at=$1
        WHERE peer_id=$2 AND share_id=$3 AND rel_path=$4 AND phase='decision' AND operation_id IS NULL
        AND (expected_json IS DISTINCT FROM $5 OR desired_json<>$6)")
        .bind(db::now()).bind(&peer.id).bind(&share.id).bind(&remote.path)
        .bind(local.map(serde_json::to_string).transpose()?)
        .bind(serde_json::to_string(remote)?).execute(&state.db).await?;
    let limit = usize::from(state.shared_settings().settings.files.name_max_len);
    let plan = compare(local, remote, limit).unwrap_or_else(Plan::Decision);
    match plan {
        Plan::Unchanged => {}
        Plan::Adopt(merged) => {
            if local != Some(&merged) {
                enqueue_bound(
                    state,
                    peer,
                    share,
                    Intent {
                        kind: "adopt",
                        source: &remote.path,
                        local: true,
                        desired: &merged,
                        expected: local,
                        dependency: None,
                    },
                    &evidence.mapping,
                )
                .await?;
            }
        }
        Plan::Materialize(wanted) => {
            materialize(state, peer, share, &wanted, local, &evidence.mapping).await?
        }
        Plan::Decision(reason) => {
            let id = enqueue_bound(
                state,
                peer,
                share,
                Intent {
                    kind: "decision",
                    source: &remote.path,
                    local: false,
                    desired: remote,
                    expected: local,
                    dependency: None,
                },
                &evidence.mapping,
            )
            .await?;
            sqlx::query("UPDATE sync_work SET error=$1 WHERE id=$2 AND phase='decision'")
                .bind(reason)
                .bind(id)
                .execute(&state.db)
                .await?;
        }
        Plan::PreserveBoth {
            canonical,
            preserved,
        } => {
            let existing = inventory::get(state, &share.id, &preserved.path).await?;
            if existing
                .as_ref()
                .is_some_and(|entry| !entry.same_content(&preserved))
            {
                let id = enqueue_bound(
                    state,
                    peer,
                    share,
                    Intent {
                        kind: "decision",
                        source: &remote.path,
                        local: false,
                        desired: remote,
                        expected: local,
                        dependency: None,
                    },
                    &evidence.mapping,
                )
                .await?;
                sqlx::query("UPDATE sync_work SET error='deterministic conflict-copy path is occupied by different content' WHERE id=$1")
                    .bind(id).execute(&state.db).await?;
                return Ok(());
            }
            let preserve_id = enqueue_bound(
                state,
                peer,
                share,
                Intent {
                    kind: "copy",
                    source: &remote.path,
                    local: local
                        .as_ref()
                        .is_some_and(|entry| entry.sha256 == preserved.sha256),
                    desired: &preserved,
                    expected: existing.as_ref(),
                    dependency: None,
                },
                &evidence.mapping,
            )
            .await?;
            let canonical_is_local = local
                .as_ref()
                .is_some_and(|entry| entry.sha256 == canonical.sha256);
            enqueue_bound(
                state,
                peer,
                share,
                Intent {
                    kind: if canonical_is_local { "adopt" } else { "copy" },
                    source: &remote.path,
                    local: canonical_is_local,
                    desired: &canonical,
                    expected: local,
                    dependency: Some(&preserve_id),
                },
                &evidence.mapping,
            )
            .await?;
        }
    }
    Ok(())
}

pub(super) async fn compare_share(
    state: &AppState,
    peer: &net::Peer,
    share: &Share,
) -> AppResult<()> {
    let cursor: Option<(Option<i64>, Option<String>, String)> = sqlx::query_as(
        "SELECT generation,after_path,next_at FROM sync_cursors WHERE peer_id=$1 AND share_id=$2",
    )
    .bind(&peer.id)
    .bind(&share.id)
    .fetch_optional(&state.db)
    .await?;
    if cursor
        .as_ref()
        .is_some_and(|(_, _, next)| next > &db::now())
    {
        return Ok(());
    }
    let (generation, after) = cursor
        .map(|(generation, after, _)| (generation, after))
        .unwrap_or_default();
    let mut path = format!("/api/peer/v2/inventory?share={}", encode(&share.name));
    if let Some(after) = &after {
        path.push_str(&format!("&after={}", encode(after)));
        if let Some(generation) = generation {
            path.push_str(&format!("&generation={generation}"));
        }
    }
    let page: inventory::Page = match net::get_json(state, peer, &path).await {
        Ok(page) => page,
        Err(error) => {
            sqlx::query("INSERT INTO sync_cursors(peer_id,share_id,next_at,error) VALUES($1,$2,$3,$4)
                ON CONFLICT(peer_id,share_id) DO UPDATE SET generation=NULL,after_path=NULL,next_at=excluded.next_at,error=excluded.error")
                .bind(&peer.id).bind(&share.id)
                .bind(db::ts(chrono::Utc::now()+chrono::Duration::seconds(5))).bind(&error)
                .execute(&state.db).await?;
            return Err(AppError::conflict("inventory_unavailable", error));
        }
    };
    if page.entries.len() > 500
        || page.generation < 0
        || (after.is_some() && generation != Some(page.generation))
        || page
            .entries
            .windows(2)
            .any(|entries| entries[0].path >= entries[1].path)
        || page
            .entries
            .first()
            .is_some_and(|entry| after.as_ref().is_some_and(|after| entry.path <= *after))
        || page.next.as_ref().is_some_and(|next| {
            after.as_ref().is_some_and(|after| next <= after)
                || page.entries.last().is_some_and(|entry| entry.path > *next)
                || files::parse_rel(next).is_err()
        })
    {
        return Err(AppError::conflict(
            "invalid_inventory",
            "peer returned an invalid inventory page",
        ));
    }
    for candidate in &page.entries {
        candidate
            .validate()
            .map_err(|error| AppError::conflict("invalid_inventory", error))?;
        if !super::excluded_path(&candidate.path, &share.junk) {
            share.root_rel(&candidate.path)?;
        }
    }
    let mut errors = Vec::new();
    for batch in page.entries.chunks(32) {
        let _gate = state.replication_operation_lock.lock_scoped().await;
        let evidence = Comparison::load(state, share, batch).await?;
        for candidate in batch {
            if let Err(error) = entry_with_evidence(state, peer, share, candidate, &evidence).await
            {
                tracing::warn!(peer=%peer.name,share=%share.name,path=%candidate.path,error=%error.message(),"inventory item cannot yet reconcile");
                if errors.len() < 3 {
                    errors.push(error.message().to_owned());
                }
            }
        }
    }
    // Independent entries proceed, but a failed entry is retried in the next complete pass.
    let next_at = if page.next.is_some() {
        db::now()
    } else {
        db::ts(chrono::Utc::now() + chrono::Duration::seconds(15))
    };
    sqlx::query(
        "INSERT INTO sync_cursors(peer_id,share_id,generation,after_path,next_at,error) VALUES($1,$2,$3,$4,$5,$6)
         ON CONFLICT(peer_id,share_id) DO UPDATE SET generation=excluded.generation,after_path=excluded.after_path,next_at=excluded.next_at,error=excluded.error",
    ).bind(&peer.id).bind(&share.id).bind(page.next.as_ref().map(|_|page.generation))
        .bind(&page.next).bind(next_at).bind(if errors.is_empty(){None}else{Some(errors.join("; "))})
        .execute(&state.db).await?;
    Ok(())
}

async fn peer_loop(state: AppState, peer: net::Peer) {
    loop {
        let hello: Result<net::Hello, String> =
            net::get_json(&state, &peer, "/api/peer/v2/hello").await;
        let outcome = match hello {
            Ok(hello)
                if hello.protocol == super::PROTOCOL
                    && peer.instance_id.as_deref() == Some(&hello.instance_id) =>
            {
                net::record_file_counts(&state, &peer.id, &hello).await;
                net::mark(&state, &peer.id, Ok(())).await;
                if let Ok(settings) = net::get_json::<ism_core::file_settings::SharedSettings>(
                    &state,
                    &peer,
                    "/api/peer/v2/settings",
                )
                .await
                    && let Err(error) = crate::settings::merge_remote(&state, &settings).await
                {
                    tracing::warn!(peer=%peer.name,error=%error.message(),"shared settings could not be reconciled");
                }
                match super::shares(&state).await {
                    Ok(shares) => {
                        let mut first = None;
                        for share in shares.into_iter().filter(|share| share.includes(&peer.id)) {
                            if let Err(error) = compare_share(&state, &peer, &share).await {
                                first.get_or_insert(error);
                            }
                        }
                        if let Some(error) = first {
                            Err(error.message().to_owned())
                        } else {
                            Ok(())
                        }
                    }
                    Err(error) => Err(error.message().to_owned()),
                }
            }
            Ok(_) => {
                Err("peer identity or sync protocol does not match; upgrade both instances".into())
            }
            Err(error) => {
                net::mark(&state, &peer.id, Err(error.clone())).await;
                Err(error)
            }
        };
        if let Err(error) = &outcome {
            tracing::warn!(peer=%peer.name,%error,"peer reconciliation will retry");
        }
        net::mark_processing_result(&state, &peer.id, outcome.as_ref().err().map(String::as_str))
            .await;
        tokio::select! {
            ()=state.replication_wake.notified()=>{},
            ()=tokio::time::sleep(Duration::from_secs(2))=>{},
        }
    }
}

pub async fn run(state: AppState) {
    let mut tasks = tokio::task::JoinSet::new();
    let mut active = HashMap::<String, (net::Peer, tokio::task::AbortHandle)>::new();
    loop {
        match net::peers(&state).await {
            Ok(peers) => {
                active.retain(|id, (identity, handle)| {
                    let keep = peers.iter().any(|peer| peer.id == *id && identity == peer);
                    if !keep {
                        handle.abort();
                    }
                    keep
                });
                for peer in peers {
                    if !active.contains_key(&peer.id) {
                        let id = peer.id.clone();
                        let identity = peer.clone();
                        let handle = tasks.spawn(peer_loop(state.clone(), peer));
                        active.insert(id, (identity, handle));
                    }
                }
            }
            Err(error) => tracing::error!(error=%error.message(),"cannot load sync peers"),
        }
        tokio::select! {
            Some(result)=tasks.join_next_with_id(),if !tasks.is_empty()=>{
                let id=match result {Ok((id,()))=>id,Err(error)=>{
                    tracing::error!(%error,"peer comparison worker exited; it will be restarted");error.id()
                }};
                active.retain(|_,(_,handle)|handle.id()!=id);
            }
            ()=state.replication_wake.notified()=>{},
            ()=tokio::time::sleep(Duration::from_secs(5))=>{},
        }
    }
}
