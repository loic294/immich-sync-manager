//! Real PostgreSQL, mapped filesystems and signed HTTP; no legacy event machinery.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use super::{Entry, Kind, admin, inventory, net, reconcile, work};
use crate::config::Config;
use crate::crypto::SecretBox;
use crate::state::AppState;
use ism_core::dto::{Location, PeerAcceptInput, ShareInput};
use ism_core::version::VersionVector;

struct Instance {
    _dir: tempfile::TempDir,
    state: AppState,
    url: String,
    shared: PathBuf,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}
impl Drop for Instance {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn instance(name: &str) -> Instance {
    let dir = tempfile::tempdir().unwrap();
    let pool = crate::db::connect(dir.path()).await.unwrap();
    let state = AppState::new(
        Config::for_tests(dir.path()),
        pool,
        SecretBox::open_or_create(dir.path()).unwrap(),
    )
    .await
    .unwrap();
    crate::db::set_setting(&state.db, "instance_name", name)
        .await
        .unwrap();
    let root = dir.path().join("photos");
    let shared = root.join("shared");
    std::fs::create_dir_all(&shared).unwrap();
    std::fs::write(root.join(".ism-root"), "photos\n").unwrap();
    sqlx::query("INSERT INTO mappings(root_id,name,container_path,created_at) VALUES('photos','Photos',$1,$2)")
        .bind(root.to_str().unwrap()).bind(crate::db::now()).execute(&state.db).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = crate::routes::router(state.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    Instance {
        _dir: dir,
        state,
        url,
        shared,
        tasks: vec![server],
    }
}

async fn pair() -> (Instance, Instance) {
    let a = instance("Alpha").await;
    let b = instance("Beta").await;
    let invite = admin::create_invite(&a.state).await.unwrap();
    admin::accept(
        &b.state,
        PeerAcceptInput {
            name: String::new(),
            url: a.url.clone(),
            invite: invite.invite,
            callback_url: b.url.clone(),
        },
    )
    .await
    .unwrap();
    for me in [&a, &b] {
        let peer = net::peers(&me.state).await.unwrap().remove(0);
        admin::create_share(
            &me.state,
            ShareInput {
                name: "Archive".into(),
                location: Location {
                    root_id: "photos".into(),
                    path: "shared".into(),
                },
                peer_ids: vec![peer.id],
                enabled: true,
            },
        )
        .await
        .unwrap();
    }
    (a, b)
}

fn write(path: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(60))
        .unwrap();
}

async fn scan(me: &Instance) {
    for share in super::shares(&me.state).await.unwrap() {
        inventory::scan_share(&me.state, &share).await.unwrap();
    }
}

async fn compare(me: &Instance) {
    let peer = net::peers(&me.state).await.unwrap().remove(0);
    let share = super::shares(&me.state).await.unwrap().remove(0);
    sqlx::query("UPDATE sync_cursors SET next_at=$1 WHERE peer_id=$2 AND share_id=$3")
        .bind(crate::db::now())
        .bind(&peer.id)
        .bind(&share.id)
        .execute(&me.state.db)
        .await
        .unwrap();
    loop {
        reconcile::compare_share(&me.state, &peer, &share)
            .await
            .unwrap();
        let after: Option<String> = sqlx::query_scalar(
            "SELECT after_path FROM sync_cursors WHERE peer_id=$1 AND share_id=$2",
        )
        .bind(&peer.id)
        .bind(&share.id)
        .fetch_one(&me.state.db)
        .await
        .unwrap();
        if after.is_none() {
            break;
        }
    }
}

fn workers(me: &mut Instance) {
    me.tasks.push(tokio::spawn(work::run(me.state.clone())));
    me.tasks
        .push(tokio::spawn(crate::ops::exec::run(me.state.clone())));
}

async fn drained(me: &Instance) {
    for _ in 0..400 {
        let pending:i64=sqlx::query_scalar(
            "SELECT count(*) FROM sync_work WHERE phase NOT IN ('complete','superseded','decision')",
        ).fetch_one(&me.state.db).await.unwrap();
        if pending == 0 {
            return;
        }
        me.state.sync_wake.notify_one();
        me.state.ops_wake.notify_one();
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let diagnostics: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT rel_path,phase,error FROM sync_work WHERE phase NOT IN ('complete','superseded')",
    )
    .fetch_all(&me.state.db)
    .await
    .unwrap();
    panic!("sync did not converge: {diagnostics:?}");
}

#[tokio::test]
async fn completed_publication_does_not_wait_for_an_unrelated_mutating_operation() {
    let (a, b) = pair().await;
    write(&a.shared.join("independent.jpg"), b"verified publication");
    scan(&a).await;
    scan(&b).await;
    compare(&b).await;
    let id: String = sqlx::query_scalar("SELECT id FROM sync_work WHERE kind='copy'")
        .fetch_one(&b.state.db)
        .await
        .unwrap();
    work::execute(&b.state, &id).await.unwrap();
    let operation: String = sqlx::query_scalar("SELECT operation_id FROM sync_work WHERE id=$1")
        .bind(&id)
        .fetch_one(&b.state.db)
        .await
        .unwrap();
    crate::ops::exec::run_operation(&b.state, &operation)
        .await
        .unwrap();
    let admitted = b
        .state
        .replication_operation_lock
        .lock_operation("unrelated")
        .await;
    let registration = b
        .state
        .replication_operation_lock
        .register(&admitted, "unrelated");
    drop(admitted);
    registration.begin_mutating().await;
    tokio::time::timeout(Duration::from_secs(2), work::execute(&b.state, &id))
        .await
        .expect("unrelated mutation blocked completed publication")
        .unwrap();
    let phase: String = sqlx::query_scalar("SELECT phase FROM sync_work WHERE id=$1")
        .bind(&id)
        .fetch_one(&b.state.db)
        .await
        .unwrap();
    assert_eq!(phase, "complete");
}

#[tokio::test]
async fn real_inventory_reports_progress_reuses_verified_files_and_keeps_its_epoch() {
    let me = instance("Archive").await;
    admin::create_share(
        &me.state,
        ShareInput {
            name: "Archive".into(),
            location: Location {
                root_id: "photos".into(),
                path: "shared".into(),
            },
            peer_ids: Vec::new(),
            enabled: true,
        },
    )
    .await
    .unwrap();
    write(&me.shared.join("photo.jpg"), b"unchanged");
    let held = me
        .state
        .inventory_reads
        .clone()
        .acquire_many_owned(2)
        .await
        .unwrap();
    let state = me.state.clone();
    let scanning = tokio::spawn(async move {
        let share = super::shares(&state).await.unwrap().remove(0);
        inventory::scan_share(&state, &share).await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let page = crate::activity::page(&me.state, 100, 0).await.unwrap();
            let rows: Vec<_> = page
                .current
                .iter()
                .filter(|row| row.task_key.starts_with("share-scan:"))
                .collect();
            if rows
                .iter()
                .any(|row| row.phase == "Waiting for inventory I/O capacity")
            {
                assert_eq!(
                    rows.len(),
                    1,
                    "scan and attention projection duplicated the live row"
                );
                assert_eq!(rows[0].done, 1);
                assert_eq!(rows[0].total, None);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("actual scanner did not report its wait in Operations");
    drop(held);
    scanning.await.unwrap().unwrap();
    let first = crate::activity::page(&me.state, 100, 0).await.unwrap();
    let scan_activity = first
        .current
        .iter()
        .chain(&first.history)
        .find(|row| {
            row.task_key.starts_with("share-scan:")
                && row.status == ism_core::dto::BackgroundStatus::Completed
        })
        .expect("real scanner did not report an Operations activity");
    assert_eq!(
        scan_activity.status,
        ism_core::dto::BackgroundStatus::Completed
    );
    assert_eq!(scan_activity.done, 1);
    assert!(scan_activity.examples.iter().any(
        |example| example.resource == "Bytes hashed" && example.detail.as_deref() == Some("9")
    ));
    let epoch: String = sqlx::query_scalar("SELECT epoch FROM sync_scans")
        .fetch_one(&me.state.db)
        .await
        .unwrap();
    // Simulate a restart before the whole scan's completion timestamp was saved.
    sqlx::query("DELETE FROM settings WHERE key LIKE 'inventory-verified:%'")
        .execute(&me.state.db)
        .await
        .unwrap();
    let restarted = AppState::new(
        me.state.config.clone(),
        me.state.db.clone(),
        SecretBox::open_or_create(me._dir.path()).unwrap(),
    )
    .await
    .unwrap();
    let share = super::shares(&restarted).await.unwrap().remove(0);
    inventory::scan_share(&restarted, &share).await.unwrap();
    let second = crate::activity::page(&restarted, 100, 0).await.unwrap();
    let resumed = second
        .current
        .iter()
        .chain(&second.history)
        .find(|row| {
            row.task_key.starts_with("share-scan:")
                && row.status == ism_core::dto::BackgroundStatus::Completed
        })
        .unwrap();
    assert!(resumed.examples.iter().any(
        |example| example.resource == "Bytes hashed" && example.detail.as_deref() == Some("0")
    ));
    let next_epoch: String = sqlx::query_scalar("SELECT epoch FROM sync_scans")
        .fetch_one(&me.state.db)
        .await
        .unwrap();
    assert_eq!(epoch, next_epoch, "ordinary scans changed causal identity");
    // Same-size edits with the old mtime must invalidate the durable hash checkpoint.
    let path = me.shared.join("photo.jpg");
    let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::write(&path, b"new bytes").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(mtime)
        .unwrap();
    inventory::scan_share(&restarted, &share).await.unwrap();
    let edited = inventory::get(&restarted, &share.id, "photo.jpg")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        edited.sha256.as_deref(),
        Some(crate::crypto::sha256_hex(b"new bytes").as_str())
    );
}

#[tokio::test]
async fn blocked_transfer_does_not_consume_the_adoption_lane() {
    let (a, mut b) = pair().await;
    write(&a.shared.join("download.jpg"), b"remote content");
    write(&a.shared.join("same.jpg"), b"same content");
    write(&b.shared.join("same.jpg"), b"same content");
    scan(&a).await;
    scan(&b).await;
    compare(&b).await;
    let mut config = b.state.config.clone();
    config.peer_transfer_concurrency = 1;
    let state = AppState::new(
        config,
        b.state.db.clone(),
        SecretBox::open_or_create(b._dir.path()).unwrap(),
    )
    .await
    .unwrap();
    let mut lock = b.state.db.begin().await.unwrap();
    sqlx::query("LOCK TABLE uploads IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    b.tasks.push(tokio::spawn(work::run(state)));
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let complete: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM sync_work WHERE kind='adopt' AND phase='complete')",
            )
            .fetch_one(&b.state.db)
            .await
            .unwrap();
            if complete {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("transfer wait consumed the adoption lane");
    assert!(!b.shared.join("download.jpg").exists());
    lock.rollback().await.unwrap();
}

#[tokio::test]
async fn publication_reserves_both_move_paths_until_inventory_commit() {
    let (_a, b) = pair().await;
    write(&b.shared.join("start.jpg"), b"move content");
    scan(&b).await;
    let share = super::shares(&b.state).await.unwrap().remove(0);
    let peer = net::peers(&b.state).await.unwrap().remove(0);
    let source = inventory::get(&b.state, &share.id, "start.jpg")
        .await
        .unwrap()
        .unwrap();
    let mut desired = source.clone();
    desired.path = "finish.jpg".into();
    desired.move_from = Some("start.jpg".into());
    desired.move_vv = Some(source.vv.clone());
    desired.vv.increment("remote:epoch");
    let id = reconcile::enqueue(
        &b.state,
        &peer,
        &share,
        reconcile::Intent {
            kind: "move",
            source: "start.jpg",
            local: false,
            desired: &desired,
            expected: None,
            dependency: None,
        },
    )
    .await
    .unwrap();
    work::execute(&b.state, &id).await.unwrap();
    let operation: String = sqlx::query_scalar("SELECT operation_id FROM sync_work WHERE id=$1")
        .bind(&id)
        .fetch_one(&b.state.db)
        .await
        .unwrap();
    crate::ops::exec::run_operation(&b.state, &operation)
        .await
        .unwrap();
    sqlx::query("UPDATE sync_work SET phase='waiting' WHERE id=$1")
        .bind(&id)
        .execute(&b.state.db)
        .await
        .unwrap();
    let blocked = super::blocked_footprints(&b.state, &share).await.unwrap();
    assert!(blocked.iter().any(|path| path == "start.jpg"));
    assert!(blocked.iter().any(|path| path == "finish.jpg"));
    let mut tx = b.state.db.begin().await.unwrap();
    let conflicting = crate::ops::insert_in(
        &mut tx,
        &crate::auth::Principal::Admin {
            username: "operator".into(),
        },
        &ism_core::dto::OperationRequest {
            idempotency_key: "overlapping-source".into(),
            label: None,
            actions: vec![ism_core::dto::OperationAction::CreateFolder {
                target: share.location("start.jpg").unwrap(),
            }],
            allow_owner_transfer: false,
            allow_partial: false,
        },
        None,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let error = work::validate_operation(&b.state, &conflicting.operation_id)
        .await
        .unwrap_err();
    assert_eq!(error.code(), "path_busy");
    work::execute(&b.state, &id).await.unwrap();
    assert!(b.shared.join("finish.jpg").is_file());
    assert!(!b.shared.join("start.jpg").exists());
}

#[tokio::test]
async fn activity_merges_receiver_pages_and_keeps_remote_details_scoped() {
    let (a, mut b) = pair().await;
    for index in 0..260 {
        write(&a.shared.join(format!("alpha-{index:03}.jpg")), b"alpha");
    }
    for index in 0..2 {
        write(&b.shared.join(format!("beta-{index}.jpg")), b"beta");
    }
    scan(&a).await;
    scan(&b).await;
    compare(&a).await;
    compare(&b).await;
    let page = super::activity::page(&a.state, "active", 500, 0, None, None)
        .await
        .unwrap();
    assert!(page.warnings.is_empty(), "{:?}", page.warnings);
    assert_eq!(page.total, 262);
    assert_eq!(page.rows.len(), 262);
    assert_eq!(page.rows.iter().filter(|row| row.outgoing).count(), 260);
    assert_eq!(page.progress.files_total, 262);
    assert_eq!(page.progress.bytes_total, 260 * 5 + 2 * 4);
    let outgoing = page.rows.iter().find(|row| row.outgoing).unwrap();
    assert_eq!(outgoing.source, "ISM: Alpha");
    assert_eq!(outgoing.destination, "ISM: Beta");
    let detail = super::activity::page(
        &a.state,
        "all",
        1,
        0,
        Some(&outgoing.id),
        Some(&outgoing.peer_id),
    )
    .await
    .unwrap();
    assert_eq!(detail.rows.len(), 1);
    assert!(detail.rows[0].outgoing);
    assert_eq!(detail.rows[0].id, outgoing.id);
    assert_eq!(detail.rows[0].peer_id, outgoing.peer_id);
    let boundary = super::activity::page(&a.state, "active", 10, 248, None, None)
        .await
        .unwrap();
    assert_eq!(
        boundary.rows.iter().map(|row| &row.id).collect::<Vec<_>>(),
        page.rows[248..258]
            .iter()
            .map(|row| &row.id)
            .collect::<Vec<_>>()
    );
    let receiver_peer = net::peers(&b.state).await.unwrap().remove(0);
    let absent =
        super::activity::peer_page(&b.state, &receiver_peer.id, "all", 1, 0, Some("not-owned"))
            .await
            .unwrap();
    assert!(absent.rows.is_empty());
    b.tasks.remove(0).abort();
    let partial = super::activity::page(&a.state, "active", 10, 0, None, None)
        .await
        .unwrap();
    assert_eq!(partial.rows.len(), 2);
    assert_eq!(partial.progress.files_total, 2);
    assert!(
        partial
            .warnings
            .iter()
            .any(|warning| warning.contains("Outgoing sync with Beta is unavailable"))
    );
    assert_eq!(partial.progress.eta_seconds, None);
}

#[tokio::test]
async fn peer_previews_expose_only_enabled_shared_files_and_metadata_does_not_wait_for_hours() {
    let (a, b) = pair().await;
    write(&b.shared.join("photo.jpg"), b"synthetic-photo");
    write(&b.shared.join("photo.jpg.xmp"), b"synthetic-sidecar");
    let peer = net::peers(&a.state).await.unwrap().remove(0);
    crate::db::set_setting(
        &b.state.db,
        "sync_schedule",
        &serde_json::json!({
            "timezone":"UTC", "windows":[{"days":[],"start":"00:00","end":"00:00"}]
        })
        .to_string(),
    )
    .await
    .unwrap();
    let details: ism_core::dto::SyncFileDetails = net::get_json(
        &a.state,
        &peer,
        "/api/peer/v2/files?share=Archive&path=photo.jpg",
    )
    .await
    .unwrap();
    assert_eq!(details.files.len(), 2);
    assert!(
        details
            .files
            .iter()
            .any(|file| file.path.ends_with("photo.jpg.xmp"))
    );
    let denied = net::get_json::<serde_json::Value>(
        &a.state,
        &peer,
        "/api/peer/v2/thumbnail?share=Archive&path=photo.jpg",
    )
    .await
    .unwrap_err();
    assert!(
        denied.contains("preview_outside_transfer_hours"),
        "{denied}"
    );
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path},
    };
    let immich = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "assets":{"items":[{"id":"photo","originalPath":"/library/shared/photo.jpg"}]}
        })))
        .mount(&immich)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/photo/thumbnail"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_bytes(b"synthetic-thumbnail".to_vec())
                .insert_header("content-type", "image/jpeg"),
        )
        .mount(&immich)
        .await;
    let now = crate::db::now();
    sqlx::query(
        "INSERT INTO immich_servers(id,name,url,maintenance_json,created_at)
        VALUES('preview-server','Preview',$1,$3,$2)",
    )
    .bind(immich.uri())
    .bind(&now)
    .bind(serde_json::to_string(&ism_core::maintenance::MaintenanceState::default()).unwrap())
    .execute(&b.state.db)
    .await
    .unwrap();
    let key = b
        .state
        .secrets
        .encrypt(
            crate::immich::registry::API_KEY_PURPOSE,
            "synthetic-thumbnail-key",
        )
        .unwrap();
    sqlx::query("INSERT INTO immich_accounts(id,server_id,label,email,immich_user_id,is_admin,api_key_enc,status,created_at)
        VALUES('preview-account','preview-server','Preview','preview@ism.example','preview-user',FALSE,$1,'ok',$2)")
        .bind(key).bind(&now).execute(&b.state.db).await.unwrap();
    sqlx::query("INSERT INTO immich_libraries(id,server_id,name,owner_user_id,import_paths_json,refreshed_at)
        VALUES('preview-library','preview-server','Preview','preview-user','[\"/library\"]',$1)")
        .bind(&now).execute(&b.state.db).await.unwrap();
    sqlx::query("UPDATE mappings SET server_id='preview-server',library_id='preview-library',immich_import_path='/library'")
        .execute(&b.state.db).await.unwrap();
    crate::db::set_setting(
        &b.state.db,
        "sync_schedule",
        r#"{"timezone":"UTC","windows":[]}"#,
    )
    .await
    .unwrap();
    let response = net::request(
        &a.state,
        &peer.url,
        &peer.secret,
        reqwest::Method::GET,
        "/api/peer/v2/thumbnail?share=Archive&path=photo.jpg",
        None,
    )
    .send()
    .await
    .unwrap();
    let status = response.status();
    let content_type = response.headers()["content-type"].clone();
    let bytes = response.bytes().await.unwrap();
    assert!(
        status.is_success(),
        "{status}: {}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(content_type, "image/jpeg");
    assert_eq!(bytes.as_ref(), b"synthetic-thumbnail");
    for path in ["../outside.jpg", ".ism-root", "@eaDir/photo.jpg"] {
        let path = format!(
            "/api/peer/v2/files?share=Archive&path={}",
            reconcile::encode(path)
        );
        assert!(
            net::get_json::<serde_json::Value>(&a.state, &peer, &path)
                .await
                .is_err()
        );
    }
    sqlx::query("UPDATE shares SET enabled=FALSE")
        .execute(&b.state.db)
        .await
        .unwrap();
    assert!(
        net::get_json::<serde_json::Value>(
            &a.state,
            &peer,
            "/api/peer/v2/files?share=Archive&path=photo.jpg"
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn baseline_unions_inventories_and_preserves_both_versions_before_replacement() {
    let (mut a, mut b) = pair().await;
    write(&a.shared.join("alpha.jpg"), b"alpha only");
    write(&b.shared.join("beta.jpg"), b"beta only");
    write(&a.shared.join("nested/collision.jpg"), b"alpha version");
    write(&b.shared.join("nested/collision.jpg"), b"beta version");
    scan(&a).await;
    scan(&b).await;
    compare(&a).await;
    compare(&b).await;
    let first = crate::crypto::sha256_hex(b"alpha version");
    let second = crate::crypto::sha256_hex(b"beta version");
    let alpha_wins = first < second;
    let (canonical, preserved, hash) = if alpha_wins {
        (
            b"alpha version".as_slice(),
            b"beta version".as_slice(),
            second,
        )
    } else {
        (
            b"beta version".as_slice(),
            b"alpha version".as_slice(),
            first,
        )
    };
    let loser = if alpha_wins { &b } else { &a };
    let loser_state = loser.state.clone();
    let loser_path = loser.shared.join("nested/collision.jpg");
    let preserved_path =
        ism_core::reconcile::conflict_path("nested/collision.jpg", &hash, 255).unwrap();
    let dependency: String = sqlx::query_scalar(
        "SELECT depends_on FROM sync_work WHERE rel_path='nested/collision.jpg'",
    )
    .fetch_one(&loser.state.db)
    .await
    .unwrap();
    sqlx::query("UPDATE sync_work SET phase='decision' WHERE id=$1")
        .bind(&dependency)
        .execute(&loser.state.db)
        .await
        .unwrap();
    workers(&mut a);
    workers(&mut b);
    for _ in 0..200 {
        if a.shared.join("beta.jpg").exists() && b.shared.join("alpha.jpg").exists() {
            break;
        }
        a.state.sync_wake.notify_one();
        b.state.sync_wake.notify_one();
        a.state.ops_wake.notify_one();
        b.state.ops_wake.notify_one();
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(a.shared.join("beta.jpg").exists() && b.shared.join("alpha.jpg").exists());
    assert_eq!(
        std::fs::read(loser_path).unwrap(),
        preserved,
        "replacement must wait for verified preservation"
    );
    sqlx::query("UPDATE sync_work SET phase='queued',next_attempt_at=$1 WHERE id=$2")
        .bind(crate::db::now())
        .bind(&dependency)
        .execute(&loser_state.db)
        .await
        .unwrap();
    loser_state.sync_wake.notify_one();
    drained(&a).await;
    drained(&b).await;
    for me in [&a, &b] {
        assert_eq!(
            std::fs::read(me.shared.join("alpha.jpg")).unwrap(),
            b"alpha only"
        );
        assert_eq!(
            std::fs::read(me.shared.join("beta.jpg")).unwrap(),
            b"beta only"
        );
        assert_eq!(
            std::fs::read(me.shared.join("nested/collision.jpg")).unwrap(),
            canonical
        );
        assert_eq!(
            std::fs::read(me.shared.join(&preserved_path)).unwrap(),
            preserved
        );
        let legacy:i64=sqlx::query_scalar("SELECT count(*) FROM information_schema.tables
            WHERE table_schema='public' AND table_name IN ('peer_inbox','transfers','sync_recovery','event_log')")
            .fetch_one(&me.state.db).await.unwrap();
        assert_eq!(legacy, 0);
    }
    compare(&a).await;
    compare(&b).await;
    drained(&a).await;
    drained(&b).await;
}

#[tokio::test]
async fn restart_resumes_verified_ranges_without_replacing_the_work_identity() {
    let (a, mut b) = pair().await;
    let bytes = vec![42u8; 32_768];
    write(&a.shared.join("resume.jpg"), &bytes);
    scan(&a).await;
    scan(&b).await;
    compare(&b).await;
    let id: String = sqlx::query_scalar("SELECT id FROM sync_work WHERE rel_path='resume.jpg'")
        .fetch_one(&b.state.db)
        .await
        .unwrap();
    let root = b.shared.parent().unwrap();
    write(&root.join(".ism-staging/sync").join(&id), &bytes[..12_345]);
    sqlx::query(
        "UPDATE sync_work SET phase='downloading',bytes_done=12345,next_attempt_at='2999-01-01'",
    )
    .execute(&b.state.db)
    .await
    .unwrap();
    let reconnected = crate::db::connect(b._dir.path()).await.unwrap();
    let retained: i64 = sqlx::query_scalar("SELECT count(*) FROM sync_work WHERE id=$1")
        .bind(&id)
        .fetch_one(&reconnected)
        .await
        .unwrap();
    assert_eq!(
        retained, 1,
        "the reset must run only once, not on later restarts"
    );
    reconnected.close().await;
    workers(&mut b);
    drained(&b).await;
    assert_eq!(std::fs::read(b.shared.join("resume.jpg")).unwrap(), bytes);
    let sender = net::peers(&b.state).await.unwrap().remove(0);
    let progress = super::activity::peer_page(&b.state, &sender.id, "all", 10, 0, None)
        .await
        .unwrap()
        .progress;
    assert_eq!(progress.bytes_total, bytes.len() as u64);
    assert_eq!(progress.bytes_done, bytes.len() as u64);
    assert!(
        progress.bytes_per_second > 0.0,
        "real range downloads must record throughput"
    );
    assert!(
        progress.bytes_per_second <= (bytes.len() - 12_345) as f64,
        "resumed staging must not be counted as newly received bytes"
    );
    let (phase, operation, upload, done): (String, Option<String>, Option<String>, i64) =
        sqlx::query_as("SELECT phase,operation_id,upload_id,bytes_done FROM sync_work WHERE id=$1")
            .bind(&id)
            .fetch_one(&b.state.db)
            .await
            .unwrap();
    assert_eq!(phase, "complete");
    assert!(operation.is_some());
    assert!(upload.is_some());
    assert_eq!(done, 32_768);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM operations WHERE id=$1")
        .bind(operation)
        .fetch_one(&b.state.db)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn pinned_inventory_finishes_over_a_thousand_entries_despite_continuous_updates() {
    let (a, b) = pair().await;
    scan(&a).await;
    scan(&b).await;
    let share = super::shares(&a.state).await.unwrap().remove(0);
    let peer = net::peers(&a.state).await.unwrap().remove(0);
    let mut tx = a.state.db.begin().await.unwrap();
    for n in 0..1101 {
        inventory::put_in(
            &mut tx,
            &share.id,
            &Entry {
                path: format!("file-{n:05}.jpg"),
                kind: Kind::File,
                sha256: Some("a".repeat(64)),
                size: 1,
                mtime_ns: 0,
                deleted: false,
                vv: VersionVector([("alpha".into(), 1)].into()),
                move_from: None,
                move_to: None,
                move_vv: None,
            },
            0,
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    let first = inventory::page(&a.state, &peer, "Archive", None, None)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 500);
    let original = inventory::get(&a.state, &share.id, "file-01000.jpg")
        .await
        .unwrap()
        .unwrap();
    let mut changed = original.clone();
    changed.sha256 = Some("b".repeat(64));
    changed.vv.increment("alpha");
    inventory::put(&a.state, &share.id, &changed).await.unwrap();
    let mut total = first.entries.len();
    let mut after = first.next;
    while let Some(path) = after {
        let page = inventory::page(
            &a.state,
            &peer,
            "Archive",
            Some(&path),
            Some(first.generation),
        )
        .await
        .unwrap();
        if let Some(found) = page
            .entries
            .iter()
            .find(|entry| entry.path == original.path)
        {
            assert_eq!(found, &original);
        }
        total += page.entries.len();
        after = page.next;
    }
    assert_eq!(total, 1101);
    assert_eq!(
        inventory::get(&a.state, &share.id, &original.path)
            .await
            .unwrap(),
        Some(changed)
    );
    drop(b);
}

#[tokio::test]
async fn mount_loss_never_becomes_a_mass_deletion_and_transient_waits_do_not_hide_other_files() {
    let (a, mut b) = pair().await;
    write(&a.shared.join("ready.jpg"), b"ready");
    write(&a.shared.join("unavailable.jpg"), b"unavailable");
    scan(&a).await;
    scan(&b).await;
    compare(&b).await;
    // An unavailable source is a per-file wait, not a head-of-line block.
    std::fs::remove_file(a.shared.join("unavailable.jpg")).unwrap();
    workers(&mut b);
    for _ in 0..200 {
        let unavailable_waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sync_work
             WHERE rel_path='unavailable.jpg' AND error IS NOT NULL)",
        )
        .fetch_one(&b.state.db)
        .await
        .unwrap();
        if b.shared.join("ready.jpg").exists() && unavailable_waiting {
            break;
        }
        b.state.sync_wake.notify_one();
        b.state.ops_wake.notify_one();
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(std::fs::read(b.shared.join("ready.jpg")).unwrap(), b"ready");
    let (phase, error): (String, Option<String>) =
        sqlx::query_as("SELECT phase,error FROM sync_work WHERE rel_path='unavailable.jpg'")
            .fetch_one(&b.state.db)
            .await
            .unwrap();
    assert_ne!(phase, "complete");
    assert!(error.is_some());
    let share = super::shares(&a.state).await.unwrap().remove(0);
    std::fs::remove_file(a.shared.parent().unwrap().join(".ism-root")).unwrap();
    assert!(inventory::scan_share(&a.state, &share).await.is_err());
    assert!(
        !inventory::get(&a.state, &share.id, "ready.jpg")
            .await
            .unwrap()
            .unwrap()
            .deleted
    );
    assert!(
        !inventory::get(&a.state, &share.id, "unavailable.jpg")
            .await
            .unwrap()
            .unwrap()
            .deleted
    );
}

#[tokio::test]
async fn successive_managed_moves_keep_current_lineage_and_replicate_as_moves() {
    use ism_core::dto::{OperationAction, OperationRequest};
    let (mut a, mut b) = pair().await;
    write(&a.shared.join("start.jpg"), b"move content");
    scan(&a).await;
    scan(&b).await;
    compare(&b).await;
    workers(&mut a);
    workers(&mut b);
    drained(&b).await;
    let location = |path: &str| Location {
        root_id: "photos".into(),
        path: format!("shared/{path}"),
    };
    for (from, to) in [("start.jpg", "middle.jpg"), ("middle.jpg", "final.jpg")] {
        let accepted = crate::ops::submit(
            &a.state,
            &crate::auth::Principal::Admin {
                username: "operator".into(),
            },
            OperationRequest {
                idempotency_key: format!("move:{from}"),
                label: None,
                actions: vec![OperationAction::Move {
                    source: location(from),
                    target: location(to),
                    expected_revision: None,
                }],
                allow_owner_transfer: false,
                allow_partial: false,
            },
        )
        .await
        .unwrap();
        for _ in 0..200 {
            let status: String = sqlx::query_scalar("SELECT status FROM operations WHERE id=$1")
                .bind(&accepted.operation_id)
                .fetch_one(&a.state.db)
                .await
                .unwrap();
            if status == "completed" {
                break;
            }
            a.state.ops_wake.notify_one();
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let (operation, _) = crate::ops::load(&a.state, &accepted.operation_id)
            .await
            .unwrap();
        assert_eq!(operation.status, ism_core::dto::OperationStatus::Completed);
        compare(&b).await;
        drained(&b).await;
    }
    let share = super::shares(&a.state).await.unwrap().remove(0);
    let final_entry = inventory::get(&a.state, &share.id, "final.jpg")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_entry.move_from.as_deref(), Some("middle.jpg"));
    let source = inventory::get(&a.state, &share.id, "start.jpg")
        .await
        .unwrap()
        .unwrap();
    assert!(source.deleted);
    assert_eq!(source.move_to.as_deref(), Some("middle.jpg"));
    compare(&b).await;
    drained(&b).await;
    assert_eq!(
        std::fs::read(b.shared.join("final.jpg")).unwrap(),
        b"move content"
    );
    assert!(!b.shared.join("start.jpg").exists());
    assert!(!b.shared.join("middle.jpg").exists());
    let kind: String = sqlx::query_scalar(
        "SELECT kind FROM sync_work WHERE rel_path='final.jpg' AND phase='complete'",
    )
    .fetch_one(&b.state.db)
    .await
    .unwrap();
    assert_eq!(kind, "move");
}

#[tokio::test]
async fn remapping_starts_a_baseline_instead_of_exporting_old_folder_deletions() {
    let (a, _b) = pair().await;
    write(&a.shared.join("old.jpg"), b"old root");
    scan(&a).await;
    let share = super::shares(&a.state).await.unwrap().remove(0);
    let mut previous = inventory::get(&a.state, &share.id, "old.jpg")
        .await
        .unwrap()
        .unwrap();
    previous.deleted = true;
    for counter in previous.vv.0.values_mut() {
        *counter += 1;
    }
    let root = a
        .shared
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("replacement");
    std::fs::create_dir_all(root.join("shared")).unwrap();
    std::fs::write(root.join(".ism-root"), "photos\n").unwrap();
    write(&root.join("shared/new.jpg"), b"new root");
    write(&root.join("shared/old.jpg"), b"new incarnation");
    sqlx::query("UPDATE mappings SET container_path=$1 WHERE root_id='photos'")
        .bind(root.to_str().unwrap())
        .execute(&a.state.db)
        .await
        .unwrap();
    scan(&a).await;
    let share = super::shares(&a.state).await.unwrap().remove(0);
    let current = inventory::get(&a.state, &share.id, "old.jpg")
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            ism_core::reconcile::compare(Some(&current), &previous, 255).unwrap(),
            ism_core::reconcile::Plan::Decision(_)
        ),
        "an old epoch must not authorize deleting a fresh file"
    );
    assert!(
        !inventory::get(&a.state, &share.id, "new.jpg")
            .await
            .unwrap()
            .unwrap()
            .deleted
    );
    assert!(a.shared.join("old.jpg").exists());
}

#[tokio::test]
async fn upgrade_deletes_all_old_work_preserves_files_trash_and_configuration_and_scans_fresh() {
    let me = instance("Upgrade").await;
    let database: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&me.state.db)
        .await
        .unwrap();
    assert!(database.starts_with("ism_test_"));
    let mut connection = me.state.db.acquire().await.unwrap();
    sqlx::raw_sql(
        "DROP SCHEMA IF EXISTS sync_archive CASCADE; DROP SCHEMA public CASCADE; CREATE SCHEMA public;",
    )
    .execute(&mut *connection)
    .await
    .unwrap();
    for migration in [
        include_str!("../../migrations/0001_init.sql"),
        include_str!("../../migrations/0002_folder_scheduling.sql"),
        include_str!("../../migrations/0003_immich_api_only.sql"),
    ] {
        sqlx::raw_sql(migration)
            .execute(&mut *connection)
            .await
            .unwrap();
    }
    let request = serde_json::to_string(&ism_core::dto::OperationRequest {
        idempotency_key: "old".into(),
        label: None,
        actions: vec![],
        allow_owner_transfer: false,
        allow_partial: false,
    })
    .unwrap();
    for (id, status) in [
        ("old-queued", "queued"),
        ("old-running", "running"),
        ("old-completed", "completed"),
    ] {
        sqlx::query("INSERT INTO operations(id,principal,source,idempotency_key,request_json,status,created_at)
            VALUES($1,'peer:retired','peer',$1,$2,$3,$4)")
            .bind(id).bind(&request).bind(status).bind(crate::db::now())
            .execute(&mut *connection).await.unwrap();
    }
    for id in ["old-running", "old-completed"] {
        sqlx::query(
            "INSERT INTO operation_items(operation_id,idx,kind,action_json,status,journal_json)
            VALUES($1,0,'create_folder','{}','running','{}')",
        )
        .bind(id)
        .execute(&mut *connection)
        .await
        .unwrap();
    }
    for (id, key) in [
        ("sync-failure", "transfer:old"),
        ("normal-failure", "watch:photos"),
    ] {
        sqlx::query(
            "INSERT INTO background_activity(id,task_key,status,revision,updated_at,activity_json)
            VALUES($1,$2,'failed',1,$3,'{}')",
        )
        .bind(id)
        .bind(key)
        .bind(crate::db::now())
        .execute(&mut *connection)
        .await
        .unwrap();
    }
    sqlx::raw_sql(include_str!("../../migrations/0004_fresh_sync.sql"))
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO mappings(root_id,name,container_path,created_at)
        VALUES('photos','Photos',$1,$2)",
    )
    .bind(me.shared.parent().unwrap().to_str().unwrap())
    .bind(crate::db::now())
    .execute(&mut *connection)
    .await
    .unwrap();
    sqlx::raw_sql(
        "INSERT INTO peers(id,name,url,instance_id,secret_enc,status,created_at)
             VALUES('peer-retained','Retained','http://peer.example','peer-instance','synthetic','online','2026-01-01');
         INSERT INTO shares(id,name,root_id,path,peer_ids_json,enabled)
             VALUES('share-retained','Archive','photos','shared','[\"peer-retained\"]',TRUE);
         INSERT INTO settings(key,value) VALUES('retained-setting','retained'),('inventory-verified:share-retained','2026-01-01');
         INSERT INTO uploads(id,principal,request_json,status,operation_id,created_at)
             VALUES('old-upload','peer:retired','{}','publishing','old-running','2026-01-01');
         INSERT INTO trash(id,root_id,path,quarantine_rel,is_folder,size,trashed_at,operation_id)
             VALUES('retained-trash','photos','removed.jpg','.ism-trash/retained/removed.jpg',FALSE,7,'2026-01-01','old-running');
         INSERT INTO immich_servers(id,name,url,maintenance_json,created_at)
             VALUES('retained-server','Immich','https://immich.example',
                 '{\"phase\":\"recovery_required\",\"active_ops\":1,\"unresolved_recoveries\":1,\"queue_paused_by_ism\":true,\"message\":\"old operation\",\"drift\":\"retained drift\"}',
                 '2026-01-01');
         INSERT INTO sync_scans(share_id,generation,ready,mapping_json,epoch,updated_at)
             VALUES('share-retained',10,TRUE,'old-mapping','old-epoch','2026-01-01');
         INSERT INTO sync_files(share_id,rel_path,entry_json,generation)
             VALUES('share-retained','obsolete.jpg','{}',10);",
    ).execute(&mut *connection).await.unwrap();
    write(&me.shared.join("fresh.jpg"), b"fresh file");
    let trash_file = me
        .shared
        .parent()
        .unwrap()
        .join(".ism-trash/retained/removed.jpg");
    write(&trash_file, b"trashed");
    sqlx::raw_sql(include_str!("../../migrations/0005_delete_old_work.sql"))
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!(
        "../../migrations/0006_verification_checkpoints.sql"
    ))
    .execute(&mut *connection)
    .await
    .unwrap();
    for table in [
        "operations",
        "operation_items",
        "operation_events",
        "uploads",
        "sync_work",
        "sync_files",
        "sync_scans",
        "sync_inventory_versions",
        "sync_inventory_readers",
        "sync_cursors",
        "sync_recorded_operations",
        "background_activity",
        "scan_work",
        "scan_schedule",
    ] {
        let count: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
                .fetch_one(&mut *connection)
                .await
                .unwrap();
        assert_eq!(
            count, 0,
            "old {table} must be deleted, not retained or archived"
        );
    }
    let obsolete:bool=sqlx::query_scalar("SELECT to_regnamespace('sync_archive') IS NOT NULL
        OR to_regclass('sync_cutover') IS NOT NULL OR to_regclass('sync_cutover_items') IS NOT NULL")
        .fetch_one(&mut *connection).await.unwrap();
    assert!(!obsolete);
    let retained:(i64,i64,i64,i64)=sqlx::query_as(
        "SELECT (SELECT count(*) FROM peers),(SELECT count(*) FROM shares),
            (SELECT count(*) FROM mappings),(SELECT count(*) FROM trash WHERE operation_id IS NULL)",
    ).fetch_one(&mut *connection).await.unwrap();
    assert_eq!(retained, (1, 1, 1, 1));
    drop(connection);
    assert_eq!(
        crate::db::get_setting(&me.state.db, "retained-setting")
            .await
            .unwrap()
            .as_deref(),
        Some("retained")
    );
    assert!(
        crate::db::get_setting(&me.state.db, "inventory-verified:share-retained")
            .await
            .unwrap()
            .is_none()
    );
    crate::maintenance::recover_after_restart(&me.state)
        .await
        .unwrap();
    let maintenance = crate::immich::registry::server(&me.state, "retained-server")
        .await
        .unwrap()
        .maintenance;
    assert_eq!(maintenance.phase, ism_core::maintenance::Phase::Resuming);
    assert_eq!(maintenance.unresolved_recoveries, 0);
    assert_eq!(maintenance.active_ops, 0);
    assert!(maintenance.queue_paused_by_ism);
    assert_eq!(maintenance.drift.as_deref(), Some("retained drift"));
    scan(&me).await;
    assert!(
        inventory::get(&me.state, "share-retained", "fresh.jpg")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        inventory::get(&me.state, "share-retained", "obsolete.jpg")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        std::fs::read(me.shared.join("fresh.jpg")).unwrap(),
        b"fresh file"
    );
    assert_eq!(std::fs::read(trash_file).unwrap(), b"trashed");
}

#[tokio::test]
async fn excluded_history_cannot_block_inventory_paging_or_count_as_pending_files() {
    let (a, b) = pair().await;
    write(&a.shared.join("visible.jpg"), b"visible");
    scan(&a).await;
    scan(&b).await;
    let share = super::shares(&a.state).await.unwrap().remove(0);
    let peer = net::peers(&a.state).await.unwrap().remove(0);
    let visible = inventory::get(&a.state, &share.id, "visible.jpg")
        .await
        .unwrap()
        .unwrap();
    let mut tx = a.state.db.begin().await.unwrap();
    for n in 0..501 {
        let mut ignored = visible.clone();
        ignored.path = format!("@eaDir/{n:04}.jpg");
        inventory::put_in(&mut tx, &share.id, &ignored, 0)
            .await
            .unwrap();
    }

    tx.commit().await.unwrap();
    let first = inventory::page(&a.state, &peer, "Archive", None, None)
        .await
        .unwrap();
    assert!(first.entries.is_empty());
    assert!(first.next.is_some());
    let final_page = inventory::page(
        &a.state,
        &peer,
        "Archive",
        first.next.as_deref(),
        Some(first.generation),
    )
    .await
    .unwrap();
    assert_eq!(final_page.entries, vec![visible.clone()]);
    assert!(final_page.next.is_none());
    compare(&b).await;
    let queued: Vec<String> = sqlx::query_scalar("SELECT rel_path FROM sync_work")
        .fetch_all(&b.state.db)
        .await
        .unwrap();
    assert_eq!(queued, vec!["visible.jpg"]);
    scan(&a).await;
    assert_eq!(
        super::file_counts(&a.state).await.unwrap().get(&share.id),
        Some(&1)
    );
    assert_eq!(
        inventory::get(&a.state, &share.id, "visible.jpg")
            .await
            .unwrap()
            .unwrap()
            .vv,
        visible.vv
    );
}

#[tokio::test]
async fn invalid_hours_block_bytes_but_not_management_and_explicit_overrides_restore_progress() {
    let (a, mut b) = pair().await;
    write(&a.shared.join("scheduled.jpg"), b"scheduled bytes");
    std::fs::create_dir(a.shared.join("management")).unwrap();
    scan(&a).await;
    scan(&b).await;
    for me in [&a, &b] {
        crate::db::set_setting(
            &me.state.db,
            admin::SCHEDULE_KEY,
            r#"{"timezone":"invalid","windows":[]}"#,
        )
        .await
        .unwrap();
    }
    compare(&b).await;
    workers(&mut b);
    for _ in 0..200 {
        if b.shared.join("management").is_dir() {
            break;
        }
        b.state.sync_wake.notify_one();
        b.state.ops_wake.notify_one();
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(b.shared.join("management").is_dir());
    assert!(!b.shared.join("scheduled.jpg").exists());
    for me in [&a, &b] {
        admin::create_override(
            &me.state,
            ism_core::dto::OverrideInput {
                share_id: None,
                peer_id: None,
                minutes: 10,
                reason: "explicit test window".into(),
            },
        )
        .await
        .unwrap();
    }
    let id: String = sqlx::query_scalar("SELECT id FROM sync_work WHERE rel_path='scheduled.jpg'")
        .fetch_one(&b.state.db)
        .await
        .unwrap();
    work::retry(&b.state, &id).await.unwrap();
    drained(&b).await;
    assert_eq!(
        std::fs::read(b.shared.join("scheduled.jpg")).unwrap(),
        b"scheduled bytes"
    );
}

#[tokio::test]
async fn vanished_preservation_source_retires_dependent_replacement_without_blocking_other_files() {
    let (a, mut b) = pair().await;
    let (canonical, loser) =
        if crate::crypto::sha256_hex(b"alpha") < crate::crypto::sha256_hex(b"beta") {
            (b"alpha".as_slice(), b"beta".as_slice())
        } else {
            (b"beta".as_slice(), b"alpha".as_slice())
        };
    write(&a.shared.join("collision.jpg"), canonical);
    write(&b.shared.join("collision.jpg"), loser);
    write(&a.shared.join("independent.jpg"), b"independent");
    scan(&a).await;
    scan(&b).await;
    compare(&b).await;
    std::fs::remove_file(b.shared.join("collision.jpg")).unwrap();
    workers(&mut b);
    drained(&b).await;
    let stale: Vec<String> = sqlx::query_scalar(
        "SELECT phase FROM sync_work WHERE rel_path='collision.jpg' OR source_local",
    )
    .fetch_all(&b.state.db)
    .await
    .unwrap();
    assert_eq!(stale.len(), 2);
    assert!(stale.iter().all(|phase| phase == "superseded"));
    assert!(!b.shared.join("collision.jpg").exists());
    assert_eq!(
        std::fs::read(b.shared.join("independent.jpg")).unwrap(),
        b"independent"
    );
}

#[tokio::test]
async fn fully_staged_preservation_survives_restart_after_original_source_disappears() {
    let (a, mut b) = pair().await;
    let (canonical, loser) =
        if crate::crypto::sha256_hex(b"alpha") < crate::crypto::sha256_hex(b"beta") {
            (b"alpha".as_slice(), b"beta".as_slice())
        } else {
            (b"beta".as_slice(), b"alpha".as_slice())
        };
    write(&a.shared.join("collision.jpg"), canonical);
    write(&b.shared.join("collision.jpg"), loser);
    scan(&a).await;
    scan(&b).await;
    compare(&b).await;
    let (id, path): (String, String) =
        sqlx::query_as("SELECT id,rel_path FROM sync_work WHERE source_local")
            .fetch_one(&b.state.db)
            .await
            .unwrap();
    write(
        &b.shared
            .parent()
            .unwrap()
            .join(".ism-staging/sync")
            .join(&id),
        loser,
    );
    std::fs::remove_file(b.shared.join("collision.jpg")).unwrap();
    workers(&mut b);
    drained(&b).await;
    assert_eq!(std::fs::read(b.shared.join(path)).unwrap(), loser);
    let phase: String = sqlx::query_scalar("SELECT phase FROM sync_work WHERE id=$1")
        .bind(id)
        .fetch_one(&b.state.db)
        .await
        .unwrap();
    assert_eq!(phase, "complete");
    assert!(!b.shared.join("collision.jpg").exists());
}

#[tokio::test]
async fn causal_deletions_use_the_verified_local_type_without_removing_unannounced_children() {
    let (a, mut b) = pair().await;
    write(&b.shared.join("file.jpg"), b"file");
    std::fs::create_dir(b.shared.join("empty")).unwrap();
    write(&b.shared.join("populated/child.jpg"), b"unannounced child");
    scan(&a).await;
    scan(&b).await;
    let a_share = super::shares(&a.state).await.unwrap().remove(0);
    let b_share = super::shares(&b.state).await.unwrap().remove(0);
    for path in ["file.jpg", "empty", "populated"] {
        let mut removed = inventory::get(&b.state, &b_share.id, path)
            .await
            .unwrap()
            .unwrap();
        removed.kind = if removed.kind == Kind::File {
            Kind::Directory
        } else {
            Kind::File
        };
        removed.deleted = true;
        removed.sha256 = None;
        removed.size = 0;
        removed.vv.increment("newer-layout");
        inventory::put(&a.state, &a_share.id, &removed)
            .await
            .unwrap();
    }
    compare(&b).await;
    workers(&mut b);
    for _ in 0..200 {
        let completed: i64 =
            sqlx::query_scalar("SELECT count(*) FROM sync_work WHERE phase='complete'")
                .fetch_one(&b.state.db)
                .await
                .unwrap();
        if completed == 2 {
            break;
        }
        b.state.sync_wake.notify_one();
        b.state.ops_wake.notify_one();
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(!b.shared.join("file.jpg").exists());
    assert!(!b.shared.join("empty").exists());
    assert_eq!(
        std::fs::read(b.shared.join("populated/child.jpg")).unwrap(),
        b"unannounced child"
    );
    let (phase, error): (String, String) =
        sqlx::query_as("SELECT phase,error FROM sync_work WHERE rel_path='populated'")
            .fetch_one(&b.state.db)
            .await
            .unwrap();
    assert_eq!(phase, "waiting");
    assert!(error.contains("unexpected contents"));
}
