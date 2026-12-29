#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::*;
use ism_core::dto::{Location, PlannedFile};
use std::path::PathBuf;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

struct Fixture {
    _directory: tempfile::TempDir,
    state: AppState,
    base: PathBuf,
    action: OperationAction,
    plan: Plan,
}

impl Fixture {
    async fn new(folder: bool, group: bool) -> Self {
        let directory = tempfile::tempdir_in(".").unwrap();
        let data = directory.path().join("state");
        fs::create_dir(&data).unwrap();
        let base = directory.path().canonicalize().unwrap().join("library");
        fs::create_dir(&base).unwrap();
        fs::write(base.join(files::SENTINEL), "root-1").unwrap();
        let state = AppState::new(
            crate::config::Config::for_tests(&data),
            crate::db::connect(&data).await.unwrap(),
            crate::crypto::SecretBox::open_or_create(&data).unwrap(),
        )
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO mappings(root_id,name,container_path,created_at)
             VALUES('root-1','Synthetic library',$1,$2)",
        )
        .bind(base.to_str().unwrap())
        .bind(db::now())
        .execute(&state.db)
        .await
        .unwrap();
        let source = if folder { "album" } else { "photo.jpg" };
        let target = if folder {
            "moved/album"
        } else {
            "moved/photo.jpg"
        };
        if folder {
            fs::create_dir_all(base.join("album/nested/empty")).unwrap();
            fs::write(base.join("album/nested/photo.jpg"), b"synthetic photo").unwrap();
            fs::write(
                base.join("album/nested/photo.jpg.xmp"),
                b"synthetic sidecar",
            )
            .unwrap();
        } else {
            fs::write(base.join(source), b"synthetic photo").unwrap();
        }
        let location = |path: &str| Location {
            root_id: "root-1".into(),
            path: path.into(),
        };
        let action = if folder {
            OperationAction::MoveFolder {
                source: location(source),
                target: location(target),
            }
        } else {
            OperationAction::Move {
                source: location(source),
                target: location(target),
                expected_revision: None,
            }
        };
        let mut plan = Plan::default();
        for (from, to, role) in
            std::iter::once((source.to_owned(), target.to_owned(), FileRole::Original)).chain(
                group.then_some((
                    "photo.jpg.xmp".into(),
                    "moved/photo.jpg.xmp".into(),
                    FileRole::Sidecar,
                )),
            )
        {
            if role == FileRole::Sidecar {
                fs::write(base.join(&from), b"synthetic sidecar").unwrap();
            }
            plan.files.push(PlannedFile {
                from: Some(location(&from)),
                to: Some(location(&to)),
                role,
                copy: false,
            });
            plan.steps.push(Step::Fs(plan::FsMove {
                from: base.join(from),
                to: base.join(to),
                copy: false,
            }));
        }
        sqlx::query(
            "INSERT INTO operations(id,idempotency_key,principal,source,request_json,status,created_at)
             VALUES('op-1','recovery-test','admin:synthetic','admin','{}','recovery_required',$1)",
        ).bind(db::now()).execute(&state.db).await.unwrap();
        sqlx::query(
            "INSERT INTO operation_items(operation_id,idx,kind,action_json,status)
             VALUES('op-1',0,$1,$2, 'recovery_required')",
        )
        .bind(if folder { "move_folder" } else { "move" })
        .bind(serde_json::to_string(&action).unwrap())
        .execute(&state.db)
        .await
        .unwrap();
        journal(&state, "op-1", 0, &plan).await.unwrap();
        step_progress(&state, "op-1", 0, 0, "failed").await;
        Self {
            _directory: directory,
            state,
            base,
            action,
            plan,
        }
    }

    async fn evidence(&self) -> (serde_json::Value, ism_core::dto::OperationTaskProgress) {
        let (journal, progress): (String, String) = sqlx::query_as(
            "SELECT journal_json,progress_json FROM operation_items WHERE operation_id='op-1'",
        )
        .fetch_one(&self.state.db)
        .await
        .unwrap();
        (
            serde_json::from_str(&journal).unwrap(),
            serde_json::from_str(&progress).unwrap(),
        )
    }

    async fn finish_files(&self) -> AppResult<Vec<usize>> {
        let (journal, progress) = self.evidence().await;
        recover_moves(&self.state, "op-1", 0, &self.action, &journal, &progress).await
    }

    async fn peer_upload(&mut self, server: Option<&MockServer>) -> PathBuf {
        use ism_core::dto::{CreateUpload, OnConflict, OperationRequest, UploadFileSpec};
        if let Some(server) = server {
            self.immich(server).await;
            sqlx::query(
                "INSERT INTO immich_libraries(id,server_id,name,owner_user_id,import_paths_json,refreshed_at)
                 VALUES('library-1','server-1','Synthetic library','owner-1','[\"/library\"]',$1)",
            ).bind(db::now()).execute(&self.state.db).await.unwrap();
        }
        sqlx::query(
            "INSERT INTO peers(id,name,url,instance_id,secret_enc,status,created_at)
             VALUES('peer-1','Synthetic peer','https://peer.example','peer-instance',$1,'offline',$2)",
        ).bind(self.state.secrets.encrypt(crate::peers::net::SECRET_PURPOSE, "synthetic-peer-key").unwrap())
            .bind(db::now()).execute(&self.state.db).await.unwrap();
        sqlx::query(
            "INSERT INTO shares(id,name,root_id,path,peer_ids_json,enabled)
             VALUES('share-1','Synthetic share','root-1','','[\"peer-1\"]',TRUE)",
        )
        .execute(&self.state.db)
        .await
        .unwrap();
        let source = self.base.join("photo.jpg");
        let hash = files::sha256_file(&source).unwrap();
        let size = fs::metadata(&source).unwrap().len();
        let request = CreateUpload {
            idempotency_key: Some("synthetic-transfer".into()),
            target: Location {
                root_id: "root-1".into(),
                path: "moved".into(),
            },
            provenance: None,
            files: vec![UploadFileSpec {
                name: "photo.jpg".into(),
                role: FileRole::Original,
                size,
                sha256: hash.clone(),
                expected_revision: None,
                expected_sha256: None,
            }],
            on_conflict: OnConflict::Fail,
            existing_original: None,
        };
        sqlx::query(
            "INSERT INTO uploads(id,principal,request_json,status,operation_id,created_at)
             VALUES('up-1','peer:peer-1',$1,'failed','op-1',$2)",
        )
        .bind(serde_json::to_string(&request).unwrap())
        .bind(db::now())
        .execute(&self.state.db)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO sync_work(id,operation_id,share_id,rel_path,source_path,desired_json,
                expected_json,mapping_json,peer_id,upload_id,kind,phase,next_attempt_at,created_at,updated_at)
             VALUES('work-1','op-1','share-1','moved/photo.jpg','moved/photo.jpg',$1,
                NULL,'{}','peer-1','up-1','copy','verifying',$2,$2,$2)",
        )
        .bind(json!({
            "path":"moved/photo.jpg","kind":"file","sha256":hash,"size":size,
            "mtime_ns":0,"deleted":false,"vv":{"peer-instance":1},
            "move_from":null,"move_vv":null,
        }).to_string())
        .bind(db::now()).execute(&self.state.db).await.unwrap();
        let root = files::root(&self.state.db, "root-1").await.unwrap();
        let staged = plan::staging_dir(&root, "up-1").unwrap().join("0");
        fs::create_dir_all(staged.parent().unwrap()).unwrap();
        fs::rename(source, &staged).unwrap();
        self.action = OperationAction::PublishUpload {
            upload_id: "up-1".into(),
        };
        let operation_request = OperationRequest {
            idempotency_key: "upload:up-1".into(),
            label: None,
            actions: vec![self.action.clone()],
            allow_owner_transfer: false,
            allow_partial: false,
        };
        sqlx::query(
            "UPDATE operations SET principal='peer:peer-1',source='peer',idempotency_key='upload:up-1',request_json=$1
             WHERE id='op-1'",
        ).bind(serde_json::to_string(&operation_request).unwrap()).execute(&self.state.db).await.unwrap();
        sqlx::query("UPDATE operation_items SET kind='publish_upload',action_json=$1 WHERE operation_id='op-1'")
            .bind(serde_json::to_string(&self.action).unwrap()).execute(&self.state.db).await.unwrap();
        let target = self.base.join("moved/photo.jpg");
        self.plan = Plan {
            files: vec![PlannedFile {
                from: None,
                to: Some(Location {
                    root_id: "root-1".into(),
                    path: "moved/photo.jpg".into(),
                }),
                role: FileRole::Original,
                copy: false,
            }],
            steps: vec![
                Step::Mkdir(self.base.join("moved")),
                Step::CheckHash {
                    path: staged.clone(),
                    expected_size: size,
                    expected_sha256: hash.clone(),
                },
                Step::Fs(plan::FsMove {
                    from: staged.clone(),
                    to: target.clone(),
                    copy: false,
                }),
                Step::CheckHash {
                    path: target,
                    expected_size: size,
                    expected_sha256: hash,
                },
            ],
            upload_done: Some("up-1".into()),
            ..Default::default()
        };
        if server.is_some() {
            self.plan.steps.push(Step::Api(ApiStep {
                server_id: "server-1".into(),
                owner: "owner-1".into(),
                ids: Vec::new(),
                kind: ApiKind::SyncAdd {
                    library_id: "library-1".into(),
                    path: "/library/moved/photo.jpg".into(),
                },
            }));
        }
        journal(&self.state, "op-1", 0, &self.plan).await.unwrap();
        staged
    }

    async fn restart(&mut self) {
        let config = self.state.config.clone();
        let data = config.data_dir.clone();
        self.state.db.close().await;
        self.state = AppState::new(
            config,
            crate::db::connect(&data).await.unwrap(),
            crate::crypto::SecretBox::open_or_create(&data).unwrap(),
        )
        .await
        .unwrap();
        crate::maintenance::recover_after_restart(&self.state)
            .await
            .unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn absence_rejects_symlink_components_and_hidden_paths() {
    let fixture = Fixture::new(false, false).await;
    let root = files::root(&fixture.state.db, "root-1").await.unwrap();
    std::os::unix::fs::symlink("missing", fixture.base.join("link")).unwrap();
    for path in ["link/photo.jpg", "link", ".ism-staging/uploads/foreign/0"] {
        let rel = ism_core::paths::RelPath::parse(path).unwrap();
        assert!(
            verified_file_absence_at_root(&fixture.state, &root, &rel)
                .await
                .is_err(),
            "{path}"
        );
    }
}

#[tokio::test]
async fn desired_deletion_authorizes_only_the_exact_file_not_its_companions() {
    let mut fixture = Fixture::new(false, true).await;
    let staged = fixture.peer_upload(None).await;
    fs::rename(staged, fixture.base.join("photo.jpg")).unwrap();
    let action = OperationAction::Trash {
        source: Location {
            root_id: "root-1".into(),
            path: "photo.jpg".into(),
        },
        expected_revision: None,
    };
    sqlx::query("UPDATE operation_items SET kind='trash',action_json=$1 WHERE operation_id='op-1'")
        .bind(serde_json::to_string(&action).unwrap())
        .execute(&fixture.state.db)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE sync_work SET kind='delete',rel_path='photo.jpg',upload_id=NULL,
         expected_json=jsonb_set(desired_json::jsonb,'{path}','\"photo.jpg\"')::text,
         desired_json=jsonb_set(jsonb_set(desired_json::jsonb,'{deleted}','true'),'{path}','\"photo.jpg\"')::text
         WHERE operation_id='op-1'",
    ).execute(&fixture.state.db).await.unwrap();
    for principal in [
        Principal::Peer {
            peer_id: "peer-1".into(),
        },
        Principal::Admin {
            username: "synthetic".into(),
        },
    ] {
        let ctx = plan::Ctx::for_operation(&fixture.state, &principal, false, "op-1")
            .await
            .unwrap();
        let planned = plan::plan(&ctx, &action).await.unwrap();
        assert!(planned.blockers.is_empty());
        assert_eq!(planned.files.len(), 1);
        assert_eq!(planned.files[0].from.as_ref().unwrap().path, "photo.jpg");
    }
    sqlx::query(
        "UPDATE sync_work SET desired_json=jsonb_set(desired_json::jsonb,'{path}','\"photo.jpg.xmp\"')::text
         WHERE operation_id='op-1'",
    ).execute(&fixture.state.db).await.unwrap();
    let principal = Principal::Peer {
        peer_id: "peer-1".into(),
    };
    assert!(
        plan::Ctx::for_operation(&fixture.state, &principal, false, "op-1")
            .await
            .is_err()
    );
    assert!(fixture.base.join("photo.jpg").is_file());
    assert!(fixture.base.join("photo.jpg.xmp").is_file());
    sqlx::query(
        "UPDATE sync_work SET desired_json=jsonb_set(desired_json::jsonb,'{path}','\"photo.jpg\"')::text
         WHERE operation_id='op-1'",
    ).execute(&fixture.state.db).await.unwrap();
    let ctx = plan::Ctx::for_operation(&fixture.state, &principal, false, "op-1")
        .await
        .unwrap();
    let planned = plan::plan(&ctx, &action).await.unwrap();
    journal(&fixture.state, "op-1", 0, &planned).await.unwrap();
    assert!(execute(&fixture.state, "op-1", 0, &planned).await.is_ok());
    assert!(!fixture.base.join("photo.jpg").exists());
    assert_eq!(
        fs::read(fixture.base.join("photo.jpg.xmp")).unwrap(),
        b"synthetic sidecar"
    );
    let record = planned.trash_new.as_ref().unwrap();
    assert!(
        !fixture
            .base
            .join(&record.quarantine_rel)
            .join("photo.jpg.xmp")
            .exists()
    );
}

#[tokio::test]
async fn sync_file_moves_preserve_unannounced_companions_but_user_moves_keep_grouping() {
    let mut fixture = Fixture::new(false, true).await;
    let stage = fixture.peer_upload(None).await;
    fs::rename(stage, fixture.base.join("photo.jpg")).unwrap();
    let action = OperationAction::Move {
        source: Location {
            root_id: "root-1".into(),
            path: "photo.jpg".into(),
        },
        target: Location {
            root_id: "root-1".into(),
            path: "moved/photo.jpg".into(),
        },
        expected_revision: None,
    };
    sqlx::query("UPDATE operation_items SET kind='move',action_json=$1 WHERE operation_id='op-1'")
        .bind(serde_json::to_string(&action).unwrap())
        .execute(&fixture.state.db)
        .await
        .unwrap();
    for principal in [
        Principal::Peer {
            peer_id: "peer-1".into(),
        },
        Principal::Admin {
            username: "synthetic".into(),
        },
    ] {
        let ctx = plan::Ctx::for_operation(&fixture.state, &principal, false, "op-1")
            .await
            .unwrap();
        let planned = plan::plan(&ctx, &action).await.unwrap();
        assert!(planned.blockers.is_empty());
        assert_eq!(planned.files.len(), 1);
        assert_eq!(planned.files[0].from.as_ref().unwrap().path, "photo.jpg");
    }
    let user = Principal::Admin {
        username: "synthetic".into(),
    };
    let ctx = plan::Ctx::new(&fixture.state, &user, false).await.unwrap();
    assert_eq!(plan::plan(&ctx, &action).await.unwrap().files.len(), 2);
    let peer = Principal::Peer {
        peer_id: "peer-1".into(),
    };
    let ctx = plan::Ctx::new(&fixture.state, &peer, false).await.unwrap();
    let planned = plan::plan(&ctx, &action).await.unwrap();
    assert_eq!(planned.files.len(), 1);
    journal(&fixture.state, "op-1", 0, &planned).await.unwrap();
    assert!(execute(&fixture.state, "op-1", 0, &planned).await.is_ok());
    assert!(!fixture.base.join("photo.jpg").exists());
    assert_eq!(
        fs::read(fixture.base.join("moved/photo.jpg")).unwrap(),
        b"synthetic photo"
    );
    assert_eq!(
        fs::read(fixture.base.join("photo.jpg.xmp")).unwrap(),
        b"synthetic sidecar"
    );
    assert!(!fixture.base.join("moved/photo.jpg.xmp").exists());
}

#[tokio::test]
async fn upload_footprints_resolve_indirect_targets_and_fail_closed_when_missing() {
    let mut fixture = Fixture::new(false, false).await;
    fixture.peer_upload(None).await;
    let request = json!({"actions":[{"kind":"publish_upload","upload_id":"up-1"}]});
    let locations = super::super::footprints::request_locations(&fixture.state, &request)
        .await
        .unwrap();
    assert_eq!(
        locations,
        vec![Location {
            root_id: "root-1".into(),
            path: "moved/photo.jpg".into(),
        }]
    );
    let request = json!({"actions":[{"kind":"publish_upload","upload_id":"missing-upload"}]});
    assert!(
        super::super::footprints::request_locations(&fixture.state, &request)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn desired_directory_deletion_does_not_authorize_new_children() {
    let mut fixture = Fixture::new(false, false).await;
    fixture.peer_upload(None).await;
    fs::create_dir(fixture.base.join("empty")).unwrap();
    let action = OperationAction::TrashFolder {
        source: Location {
            root_id: "root-1".into(),
            path: "empty".into(),
        },
        expected_entries: Some(Vec::new()),
    };
    sqlx::query(
        "UPDATE operation_items SET kind='trash_folder',action_json=$1 WHERE operation_id='op-1'",
    )
    .bind(serde_json::to_string(&action).unwrap())
    .execute(&fixture.state.db)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE sync_work SET kind='delete',rel_path='empty',upload_id=NULL,
         expected_json=(desired_json::jsonb || jsonb_build_object(
             'deleted',false,'path','empty','kind','directory','sha256',NULL,'size',0))::text,
         desired_json=(desired_json::jsonb || jsonb_build_object(
             'deleted',true,'path','empty','kind','directory','sha256',NULL,'size',0))::text
         WHERE operation_id='op-1'",
    )
    .execute(&fixture.state.db)
    .await
    .unwrap();
    let principal = Principal::Peer {
        peer_id: "peer-1".into(),
    };
    let ctx = plan::Ctx::for_operation(&fixture.state, &principal, false, "op-1")
        .await
        .unwrap();
    assert!(plan::plan(&ctx, &action).await.unwrap().blockers.is_empty());
    fs::write(fixture.base.join("empty/new.jpg"), b"new content").unwrap();
    let planned = plan::plan(&ctx, &action).await.unwrap();
    assert!(
        planned
            .blockers
            .iter()
            .any(|issue| issue.code == "revision_changed")
    );
    assert!(fixture.base.join("empty/new.jpg").is_file());
}

#[tokio::test]
async fn peer_folder_restoration_journals_are_not_silently_finalized() {
    let fixture = Fixture::new(true, false).await;
    sqlx::query(
        "UPDATE operation_items SET journal_json=jsonb_set(journal_json::jsonb,'{folder_restore_manifest}','{}')::text
         WHERE operation_id='op-1'",
    ).execute(&fixture.state.db).await.unwrap();
    let error = recover_bookkeeping(&fixture.state, "op-1")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "recovery_unsupported");
    assert!(fixture.base.join("album/nested/photo.jpg").is_file());
    assert!(!fixture.base.join("moved/album").exists());
    fixture.assert_waiting().await;
}

#[tokio::test]
async fn completed_status_does_not_replace_content_verification() {
    let fixture = Fixture::new(false, false).await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    verify_completed(&fixture.state, "op-1").await.unwrap();
    fs::write(fixture.base.join("moved/photo.jpg"), b"changed content").unwrap();
    assert!(verify_completed(&fixture.state, "op-1").await.is_err());
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
}

#[tokio::test]
async fn empty_operations_cannot_acknowledge_unverified_recovery() {
    let fixture = Fixture::new(false, false).await;
    sqlx::query("DELETE FROM operation_items WHERE operation_id='op-1'")
        .execute(&fixture.state.db)
        .await
        .unwrap();
    let error = recover_bookkeeping(&fixture.state, "op-1")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "recovery_evidence_missing");
    let status: String = sqlx::query_scalar("SELECT status FROM operations WHERE id='op-1'")
        .fetch_one(&fixture.state.db)
        .await
        .unwrap();
    assert_eq!(status, "recovery_required");
}

#[tokio::test]
async fn completed_trash_files_finish_the_original_bookkeeping_after_restart() {
    let mut fixture = Fixture::new(false, true).await;
    let principal = Principal::Admin {
        username: "synthetic".into(),
    };
    fixture.action = OperationAction::Trash {
        source: Location {
            root_id: "root-1".into(),
            path: "photo.jpg".into(),
        },
        expected_revision: None,
    };
    let ctx = plan::Ctx::new(&fixture.state, &principal, false)
        .await
        .unwrap();
    fixture.plan = plan::plan(&ctx, &fixture.action).await.unwrap();
    assert!(fixture.plan.blockers.is_empty());
    sqlx::query("UPDATE operation_items SET kind='trash',action_json=$1 WHERE operation_id='op-1'")
        .bind(serde_json::to_string(&fixture.action).unwrap())
        .execute(&fixture.state.db)
        .await
        .unwrap();
    journal(&fixture.state, "op-1", 0, &fixture.plan)
        .await
        .unwrap();
    for (index, step) in fixture.plan.steps.iter().enumerate() {
        assert!(apply(&fixture.state, step).await.is_ok());
        step_progress(&fixture.state, "op-1", 0, index, "done").await;
    }
    fixture.restart().await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    assert!(!fixture.base.join("photo.jpg").exists());
    assert!(!fixture.base.join("photo.jpg.xmp").exists());
    verify_completed(&fixture.state, "op-1").await.unwrap();
    let trash = fixture.plan.trash_new.as_ref().unwrap();
    fs::write(
        fixture.base.join(&trash.quarantine_rel).join("photo.jpg"),
        b"changed",
    )
    .unwrap();
    assert!(verify_completed(&fixture.state, "op-1").await.is_err());
}

#[tokio::test]
async fn untouched_retry_keeps_the_same_id_and_rejects_all_execution_evidence() {
    for contamination in ["none", "journal", "progress", "result", "done", "cancelled"] {
        let fixture = Fixture::new(false, false).await;
        sqlx::query("UPDATE operations SET status='failed' WHERE id='op-1'")
            .execute(&fixture.state.db)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE operation_items SET status='failed',journal_json=NULL,progress_json=NULL,
                result_json=NULL,error_code='synthetic',error_message='synthetic failure'
             WHERE operation_id='op-1'",
        )
        .execute(&fixture.state.db)
        .await
        .unwrap();
        let statement = match contamination {
            "journal" => {
                Some("UPDATE operation_items SET journal_json='{}' WHERE operation_id='op-1'")
            }
            "progress" => {
                Some("UPDATE operation_items SET progress_json='{}' WHERE operation_id='op-1'")
            }
            "result" => {
                Some("UPDATE operation_items SET result_json='{}' WHERE operation_id='op-1'")
            }
            "done" => Some("UPDATE operation_items SET status='done' WHERE operation_id='op-1'"),
            "cancelled" => Some("UPDATE operations SET cancel_requested=TRUE WHERE id='op-1'"),
            _ => None,
        };
        if let Some(statement) = statement {
            sqlx::query(statement)
                .execute(&fixture.state.db)
                .await
                .unwrap();
        }
        if contamination == "none" {
            assert!(!recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
        } else if contamination != "cancelled" {
            assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
        }
        assert_eq!(
            retry_untouched(&fixture.state, "op-1").await.unwrap(),
            contamination == "none"
        );
        let (count, status): (i64, String) =
            sqlx::query_as("SELECT count(*),min(status) FROM operations WHERE id='op-1'")
                .fetch_one(&fixture.state.db)
                .await
                .unwrap();
        assert_eq!(count, 1);
        assert_eq!(
            status,
            if contamination == "none" {
                "queued"
            } else {
                "failed"
            }
        );
    }
}

#[tokio::test]
async fn untouched_retirement_is_terminal_and_releases_only_verified_empty_recovery() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    fixture.immich(&server).await;
    assert!(!retire_untouched(&fixture.state, "op-1").await.unwrap());
    fixture.assert_waiting().await;
    sqlx::query(
        "UPDATE operation_items SET status='recovery_required',journal_json=NULL,progress_json=NULL
         WHERE operation_id='op-1'",
    )
    .execute(&fixture.state.db)
    .await
    .unwrap();
    assert!(retire_untouched(&fixture.state, "op-1").await.unwrap());
    let (status, cancelled, resolved): (String, bool, bool) = sqlx::query_as(
        "SELECT status,cancel_requested,recovery_resolved FROM operations WHERE id='op-1'",
    )
    .fetch_one(&fixture.state.db)
    .await
    .unwrap();
    assert_eq!(status, "cancelled");
    assert!(cancelled);
    assert!(resolved);
    assert!(!retry_untouched(&fixture.state, "op-1").await.unwrap());
    let maintenance = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert_eq!(maintenance.unresolved_recoveries, 0);
    assert_eq!(maintenance.phase, ism_core::maintenance::Phase::Resuming);
    assert!(fixture.base.join("photo.jpg").is_file());
    fixture.restart().await;
    let status: String = sqlx::query_scalar("SELECT status FROM operations WHERE id='op-1'")
        .fetch_one(&fixture.state.db)
        .await
        .unwrap();
    assert_eq!(status, "cancelled");
}

#[tokio::test]
async fn absence_verification_is_read_only_and_rejects_missing_immich_proof() {
    let mut fixture = Fixture::new(false, false).await;
    let root = files::root(&fixture.state.db, "root-1").await.unwrap();
    assert!(
        verified_file_absence_at_root(
            &fixture.state,
            &root,
            &files::parse_rel("missing.jpg").unwrap()
        )
        .await
        .is_ok()
    );
    assert!(
        verified_file_absence_at_root(
            &fixture.state,
            &root,
            &files::parse_rel("photo.jpg").unwrap()
        )
        .await
        .is_err()
    );
    let server = MockServer::start().await;
    fixture.immich(&server).await;
    let root = files::root(&fixture.state.db, "root-1").await.unwrap();
    assert!(
        verified_file_absence_at_root(
            &fixture.state,
            &root,
            &files::parse_rel("missing.jpg").unwrap()
        )
        .await
        .is_err()
    );
    fixture.assert_waiting().await;
    assert_eq!(
        fs::read(fixture.base.join("photo.jpg")).unwrap(),
        b"synthetic photo"
    );
}

#[test]
fn absence_accepts_only_trashed_references_in_the_exact_library_and_owner() {
    let mut asset = AssetRow {
        id: "asset-1".into(),
        owner_id: "owner-1".into(),
        library_id: Some("library-1".into()),
        original_path: "/library/missing.jpg".into(),
        live_photo_video_id: None,
        stack_id: None,
        duplicate_id: None,
        trashed: true,
    };
    assert!(verify_absent_asset(&asset, "library-1", "owner-1").is_ok());
    asset.trashed = false;
    assert!(verify_absent_asset(&asset, "library-1", "owner-1").is_err());
    asset.trashed = true;
    assert!(verify_absent_asset(&asset, "foreign-library", "owner-1").is_err());
    assert!(verify_absent_asset(&asset, "library-1", "foreign-owner").is_err());
}

async fn published_asset(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/api/libraries/library-1/files/references"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets":[{"id":"asset-1","originalPath":"/library/moved/photo.jpg","libraryId":"library-1",
                "ownerId":"owner-1","isTrashed":false}],"sidecars":[],"nextCursor":null,
        }))).mount(server).await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets":{"items":[{"id":"asset-1","originalPath":"/library/moved/photo.jpg"}]},
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/asset-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id":"asset-1","originalPath":"/library/moved/photo.jpg","libraryId":"library-1",
            "ownerId":"owner-1","isTrashed":false,
        })))
        .mount(server)
        .await;
}

#[tokio::test]
async fn terminal_status_wakes_sync_after_the_terminal_state_is_persisted() {
    let fixture = Fixture::new(false, false).await;
    let wake = fixture.state.sync_wake.notified();
    tokio::pin!(wake);
    wake.as_mut().enable();
    let waiting_peer = async {
        wake.await;
        sqlx::query_scalar::<_, String>("SELECT status FROM operations WHERE id='op-1'")
            .fetch_one(&fixture.state.db)
            .await
            .unwrap()
    };
    let (observed, transition) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(
            waiting_peer,
            set_status(&fixture.state, "op-1", OperationStatus::Completed)
        )
    })
    .await
    .expect("terminal persistence did not wake the waiting peer");
    transition.unwrap();
    assert_eq!(observed, "completed");
}

#[tokio::test]
async fn peer_publication_restarts_after_upload_finalization_failure() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    let stage = fixture.peer_upload(Some(&server)).await;
    published_asset(&server).await;
    fail_trigger(
        &fixture.state.db,
        "fail_publication_bookkeeping",
        "uploads",
        "UPDATE OF status",
        Some("NEW.status='committed'"),
        "synthetic bookkeeping interruption",
    )
    .await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    fixture.assert_waiting().await;
    assert!(!stage.exists());
    assert_eq!(
        registry::server(&fixture.state, "server-1")
            .await
            .unwrap()
            .maintenance
            .unresolved_recoveries,
        1
    );
    let status: String = sqlx::query_scalar("SELECT status FROM uploads WHERE id='up-1'")
        .fetch_one(&fixture.state.db)
        .await
        .unwrap();
    assert_eq!(status, "failed");
    fixture.restart().await;
    drop_fail_trigger(&fixture.state.db, "fail_publication_bookkeeping", "uploads").await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sync_work WHERE operation_id='op-1'")
            .fetch_one(&fixture.state.db)
            .await
            .unwrap();
    assert_eq!(pending, 1);
}

#[tokio::test]
async fn indexed_but_invalid_peer_asset_does_not_finalize_or_release_hold() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    fixture.peer_upload(Some(&server)).await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "assets":{"items":[{"id":"asset-1","originalPath":"/library/moved/photo.jpg"}]},
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/assets/asset-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id":"asset-1","originalPath":"/library/moved/photo.jpg","libraryId":"library-1",
            "ownerId":"foreign-owner","isTrashed":false,
        })))
        .mount(&server)
        .await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    fixture.assert_waiting().await;
    let status: String = sqlx::query_scalar("SELECT status FROM uploads WHERE id='up-1'")
        .fetch_one(&fixture.state.db)
        .await
        .unwrap();
    assert_eq!(status, "failed");
    assert_eq!(
        registry::server(&fixture.state, "server-1")
            .await
            .unwrap()
            .maintenance
            .unresolved_recoveries,
        1
    );
}

#[tokio::test]
async fn held_peer_publication_finishes_trusted_stage_after_restart() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    let stage = fixture.peer_upload(Some(&server)).await;
    let (original_journal, _) = fixture.evidence().await;
    published_asset(&server).await;
    fixture.restart().await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    assert!(!stage.parent().unwrap().exists());
    assert_eq!(
        fs::read(fixture.base.join("moved/photo.jpg")).unwrap(),
        b"synthetic photo"
    );
    let (status, asset): (String, Option<String>) = sqlx::query_as(
        "SELECT u.status,(i.result_json::jsonb)->>'asset_id' FROM uploads u
             JOIN operation_items i ON i.operation_id=u.operation_id WHERE u.id='up-1'",
    )
    .fetch_one(&fixture.state.db)
    .await
    .unwrap();
    assert_eq!(status, "committed");
    assert_eq!(asset.as_deref(), Some("asset-1"));
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sync_work WHERE operation_id='op-1'")
            .fetch_one(&fixture.state.db)
            .await
            .unwrap();
    assert_eq!(pending, 1);
    let maintenance = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert_eq!(maintenance.unresolved_recoveries, 0);
    assert_eq!(maintenance.phase, ism_core::maintenance::Phase::Resuming);
    let (mut final_journal, progress) = fixture.evidence().await;
    final_journal
        .as_object_mut()
        .unwrap()
        .remove("recovery_execution");
    assert_eq!(final_journal, original_journal);
    assert!(progress.steps.iter().all(|step| step.status == "done"));
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
}

#[tokio::test]
async fn already_published_peer_upload_retains_verified_redundant_stage() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    let stage = fixture.peer_upload(Some(&server)).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::copy(&stage, fixture.base.join("moved/photo.jpg")).unwrap();
    published_asset(&server).await;
    fixture.finish_files().await.unwrap();
    fixture.restart().await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    let trash = fixture.trash().await;
    assert_eq!(trash.len(), 1);
    assert_eq!(fs::read(&trash[0].0).unwrap(), b"synthetic photo");
    assert_eq!(trash[0].1, "[]");
    assert!(trash[0].2.is_none());
    assert!(!stage.exists());
}

#[tokio::test]
async fn published_peer_upload_without_stage_finishes_after_restart() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    let stage = fixture.peer_upload(Some(&server)).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::rename(&stage, fixture.base.join("moved/photo.jpg")).unwrap();
    published_asset(&server).await;
    fixture.restart().await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    assert!(fixture.trash().await.is_empty());
}

#[tokio::test]
async fn fix_recovers_peer_publication_without_progress() {
    for already_published in [false, true] {
        let server = MockServer::start().await;
        let mut fixture = Fixture::new(false, false).await;
        let stage = fixture.peer_upload(Some(&server)).await;
        if already_published {
            fs::create_dir(fixture.base.join("moved")).unwrap();
            fs::rename(&stage, fixture.base.join("moved/photo.jpg")).unwrap();
        }
        sqlx::query("UPDATE operation_items SET progress_json=NULL WHERE operation_id='op-1'")
            .execute(&fixture.state.db)
            .await
            .unwrap();
        sqlx::query("UPDATE operations SET admitted_server_ids_json='[]' WHERE id='op-1'")
            .execute(&fixture.state.db)
            .await
            .unwrap();
        sqlx::query("UPDATE immich_servers SET maintenance_json=$1 WHERE id='server-1'")
            .bind(
                serde_json::to_string(&ism_core::maintenance::MaintenanceState::default()).unwrap(),
            )
            .execute(&fixture.state.db)
            .await
            .unwrap();
        fixture.restart().await;
        published_asset(&server).await;
        Mock::given(method("GET"))
            .and(path("/api/admin/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "library":{"watch":{"enabled":false},"scan":{"enabled":false}},
            })))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/api/queues/library"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/queues"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
                "name":"library","isPaused":true,"statistics":{"active":0},
            }])))
            .mount(&server)
            .await;
        assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
        assert_eq!(
            fs::read(fixture.base.join("moved/photo.jpg")).unwrap(),
            b"synthetic photo"
        );
        assert!(!stage.exists());
        let (upload, status, asset): (String, String, String) = sqlx::query_as(
            "SELECT u.status,o.status,(i.result_json::jsonb)->>'asset_id'
             FROM uploads u JOIN operations o ON o.id=u.operation_id
             JOIN operation_items i ON i.operation_id=o.id WHERE u.id='up-1'",
        )
        .fetch_one(&fixture.state.db)
        .await
        .unwrap();
        assert_eq!(
            (upload.as_str(), status.as_str(), asset.as_str()),
            ("committed", "completed", "asset-1")
        );
        let (_, progress) = fixture.evidence().await;
        assert!(progress.steps.iter().all(|step| step.status == "done"));
        let pending: i64 =
            sqlx::query_scalar("SELECT count(*) FROM sync_work WHERE operation_id='op-1'")
                .fetch_one(&fixture.state.db)
                .await
                .unwrap();
        assert_eq!(pending, 1);
        assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    }
}

#[tokio::test]
async fn missing_publication_progress_does_not_replace_authentication_or_journal_proof() {
    for corruption in ["owner", "checksum", "execution", "journal"] {
        let server = MockServer::start().await;
        let mut fixture = Fixture::new(false, false).await;
        let stage = fixture.peer_upload(Some(&server)).await;
        sqlx::query("UPDATE operation_items SET progress_json=NULL WHERE operation_id='op-1'")
            .execute(&fixture.state.db)
            .await
            .unwrap();
        match corruption {
            "owner" => {
                sqlx::query("UPDATE uploads SET principal='peer:foreign-peer' WHERE id='up-1'")
                    .execute(&fixture.state.db)
                    .await
                    .unwrap();
            }
            "checksum" | "execution" => {
                let raw: String = sqlx::query_scalar(
                    "SELECT journal_json FROM operation_items WHERE operation_id='op-1'",
                )
                .fetch_one(&fixture.state.db)
                .await
                .unwrap();
                let mut journal: serde_json::Value = serde_json::from_str(&raw).unwrap();
                if corruption == "checksum" {
                    journal["verification"][0]["sha256"] = json!("0".repeat(64));
                } else {
                    journal.as_object_mut().unwrap().remove("execution_steps");
                }
                sqlx::query("UPDATE operation_items SET journal_json=$1 WHERE operation_id='op-1'")
                    .bind(journal.to_string())
                    .execute(&fixture.state.db)
                    .await
                    .unwrap();
            }
            "journal" => {
                sqlx::query(
                    "UPDATE operation_items SET journal_json=NULL WHERE operation_id='op-1'",
                )
                .execute(&fixture.state.db)
                .await
                .unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            recover_bookkeeping(&fixture.state, "op-1").await.is_err(),
            "{corruption}"
        );
        fixture.assert_waiting().await;
        assert_eq!(fs::read(&stage).unwrap(), b"synthetic photo");
        assert!(!fixture.base.join("moved/photo.jpg").exists());
        assert!(fixture.trash().await.is_empty());
    }
}

#[tokio::test]
async fn missing_publication_progress_still_requires_matching_bytes_and_immich_asset() {
    for changed_content in [false, true] {
        let server = MockServer::start().await;
        let mut fixture = Fixture::new(false, false).await;
        let stage = fixture.peer_upload(Some(&server)).await;
        let destination = fixture.base.join("moved/photo.jpg");
        fs::create_dir(destination.parent().unwrap()).unwrap();
        fs::rename(&stage, &destination).unwrap();
        if changed_content {
            fs::write(&destination, b"changed content").unwrap();
        }
        sqlx::query("UPDATE operation_items SET progress_json=NULL WHERE operation_id='op-1'")
            .execute(&fixture.state.db)
            .await
            .unwrap();
        published_asset(&server).await;
        Mock::given(method("POST"))
            .and(path("/api/libraries/library-1/files/references"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "assets":[{"id":"asset-1","originalPath":"/library/moved/photo.jpg","libraryId":"library-1",
                "ownerId":"foreign-owner","isTrashed":false}],"sidecars":[],"nextCursor":null,
            })))
            .with_priority(1)
            .mount(&server)
            .await;
        assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
        fixture.assert_waiting().await;
        assert_eq!(
            fs::read(&destination).unwrap(),
            if changed_content {
                b"changed content".as_slice()
            } else {
                b"synthetic photo".as_slice()
            },
        );
        assert!(fixture.trash().await.is_empty());
        assert_eq!(
            registry::server(&fixture.state, "server-1")
                .await
                .unwrap()
                .maintenance
                .unresolved_recoveries,
            1,
        );
        if !changed_content {
            server.reset().await;
            published_asset(&server).await;
            assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
        }
    }
}

#[tokio::test]
async fn held_peer_publication_retains_barrier_until_immich_effect_is_verified() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    fixture.peer_upload(Some(&server)).await;
    Mock::given(method("POST"))
        .and(path("/api/search/metadata"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"assets":{"items":[]}})))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/api-keys/me"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"id":"key-1","permissions":["all"]})),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/users/me"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"id":"owner-1","isAdmin":true})),
        )
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/libraries/library-1/files/add"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .expect(1)
        .mount(&server)
        .await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    fixture.assert_waiting().await;
    let maintenance = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert!(maintenance.queue_paused_by_ism);
    assert_eq!(maintenance.unresolved_recoveries, 1);
    let status: String = sqlx::query_scalar("SELECT status FROM uploads WHERE id='up-1'")
        .fetch_one(&fixture.state.db)
        .await
        .unwrap();
    assert_eq!(status, "failed");
    fixture.restart().await;
    server.reset().await;
    published_asset(&server).await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
}

#[tokio::test]
async fn changed_peer_stage_or_final_content_never_releases_original_hold() {
    for changed_stage in [true, false] {
        let server = MockServer::start().await;
        let mut fixture = Fixture::new(false, false).await;
        let stage = fixture.peer_upload(Some(&server)).await;
        fs::create_dir(fixture.base.join("moved")).unwrap();
        let final_path = fixture.base.join("moved/photo.jpg");
        fs::write(&final_path, b"synthetic photo").unwrap();
        if changed_stage {
            // Even a shorter matching prefix is not a complete authenticated staging file.
            fs::write(&stage, b"synthetic").unwrap();
        } else {
            fs::write(&final_path, b"changed final bytes").unwrap();
        }
        fixture.restart().await;
        assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
        fixture.assert_waiting().await;
        assert!(stage.exists());
        assert!(final_path.exists());
        assert!(fixture.trash().await.is_empty());
        assert_eq!(
            registry::server(&fixture.state, "server-1")
                .await
                .unwrap()
                .maintenance
                .unresolved_recoveries,
            1
        );
    }
}

#[tokio::test]
async fn foreign_upload_owner_association_root_and_stage_are_refused() {
    for corruption in [
        "owner",
        "association",
        "root",
        "stage",
        "typed-stage",
        "peer",
        "hold",
        "upload_done",
        "principal",
    ] {
        let server = MockServer::start().await;
        let mut fixture = Fixture::new(false, false).await;
        let stage = fixture.peer_upload(Some(&server)).await;
        match corruption {
            "owner" => {
                sqlx::query("UPDATE uploads SET principal='peer:foreign-peer' WHERE id='up-1'")
                    .execute(&fixture.state.db)
                    .await
                    .unwrap();
            }
            "association" => {
                sqlx::query("UPDATE uploads SET operation_id='foreign-operation' WHERE id='up-1'")
                    .execute(&fixture.state.db)
                    .await
                    .unwrap();
            }
            "root" => {
                sqlx::query("UPDATE uploads SET request_json=jsonb_set(request_json::jsonb,'{target,root_id}','\"foreign-root\"')::text WHERE id='up-1'")
                        .execute(&fixture.state.db).await.unwrap();
            }
            "stage" | "typed-stage" => {
                let foreign = stage
                    .parent()
                    .unwrap()
                    .parent()
                    .unwrap()
                    .join("foreign-upload/0");
                fs::create_dir(foreign.parent().unwrap()).unwrap();
                fs::write(&foreign, b"synthetic photo").unwrap();
                let (mut journal, _) = fixture.evidence().await;
                if corruption == "stage" {
                    journal["steps"][2] = json!(format!(
                        "move {} -> {}",
                        foreign.display(),
                        fixture.base.join("moved/photo.jpg").display(),
                    ));
                }
                journal["execution_steps"][2]["Fs"]["from"] = json!(foreign);
                sqlx::query("UPDATE operation_items SET journal_json=$1 WHERE operation_id='op-1'")
                    .bind(journal.to_string())
                    .execute(&fixture.state.db)
                    .await
                    .unwrap();
            }
            "peer" => {
                sqlx::query(
                    "INSERT INTO peers(id,name,url,instance_id,secret_enc,status,created_at)
                     SELECT 'foreign-peer','Foreign peer','https://foreign.example',
                         'foreign-instance',secret_enc,status,created_at FROM peers WHERE id='peer-1'",
                )
                .execute(&fixture.state.db)
                .await
                .unwrap();
                sqlx::query(
                    "UPDATE sync_work SET peer_id='foreign-peer' WHERE operation_id='op-1'",
                )
                .execute(&fixture.state.db)
                .await
                .unwrap();
            }
            "hold" => {
                sqlx::query("UPDATE operations SET admitted_server_ids_json='[]' WHERE id='op-1'")
                    .execute(&fixture.state.db)
                    .await
                    .unwrap();
            }
            "upload_done" => {
                sqlx::query("UPDATE operation_items SET journal_json=jsonb_set(journal_json::jsonb,'{upload_done}','\"foreign-upload\"')::text WHERE operation_id='op-1'")
                    .execute(&fixture.state.db).await.unwrap();
            }
            "principal" => {
                sqlx::query("UPDATE operations SET principal='admin:synthetic',source='admin' WHERE id='op-1'")
                    .execute(&fixture.state.db).await.unwrap();
            }
            _ => unreachable!(),
        }
        assert!(
            recover_bookkeeping(&fixture.state, "op-1").await.is_err(),
            "{corruption}"
        );
        assert_eq!(fs::read(&stage).unwrap(), b"synthetic photo");
        assert!(!fixture.base.join("moved/photo.jpg").exists());
        fixture.assert_waiting().await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn unsafe_or_unknown_peer_stage_entries_are_not_cleaned_up() {
    for symlink in [true, false] {
        let server = MockServer::start().await;
        let mut fixture = Fixture::new(false, false).await;
        let stage = fixture.peer_upload(Some(&server)).await;
        if symlink {
            let foreign = fixture.base.join("foreign.jpg");
            fs::rename(&stage, &foreign).unwrap();
            std::os::unix::fs::symlink(&foreign, &stage).unwrap();
        } else {
            fs::write(
                stage.parent().unwrap().join("foreign.txt"),
                b"unknown bytes",
            )
            .unwrap();
        }
        assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
        assert!(!fixture.base.join("moved/photo.jpg").exists());
        assert!(stage.parent().unwrap().exists());
        fixture.assert_waiting().await;
    }
}

impl Fixture {
    async fn trash(&self) -> Vec<(PathBuf, String, Option<String>)> {
        let records: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
            "SELECT quarantine_rel,path,asset_ids_json,server_id FROM trash ORDER BY id",
        )
        .fetch_all(&self.state.db)
        .await
        .unwrap();
        records
            .into_iter()
            .map(|(quarantine, path, ids, server)| {
                (self.base.join(quarantine).join(path), ids, server)
            })
            .collect()
    }

    async fn assert_waiting(&self) {
        let (status, resolved): (String, bool) =
            sqlx::query_as("SELECT status,recovery_resolved FROM operations WHERE id='op-1'")
                .fetch_one(&self.state.db)
                .await
                .unwrap();
        assert_eq!((status.as_str(), resolved), ("recovery_required", false));
    }

    async fn immich(&mut self, server: &MockServer) {
        let maintenance = ism_core::maintenance::MaintenanceState {
            phase: ism_core::maintenance::Phase::RecoveryRequired,
            unresolved_recoveries: 1,
            queue_paused_by_ism: true,
            ..Default::default()
        };
        sqlx::query(
            "INSERT INTO immich_servers(id,name,url,maintenance_json,created_at)
             VALUES('server-1','Synthetic Immich',$1,$2,$3)",
        )
        .bind(server.uri())
        .bind(serde_json::to_string(&maintenance).unwrap())
        .bind(db::now())
        .execute(&self.state.db)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO immich_accounts(id,server_id,label,email,immich_user_id,is_admin,api_key_enc,status,created_at)
             VALUES('account-1','server-1','Synthetic user','synthetic@example.test','owner-1',TRUE,$1,'ok',$2)",
        ).bind(self.state.secrets.encrypt(registry::API_KEY_PURPOSE, "synthetic-key").unwrap())
            .bind(db::now()).execute(&self.state.db).await.unwrap();
        sqlx::query(
            "UPDATE mappings SET server_id='server-1',library_id='library-1',immich_import_path='/library'
             WHERE root_id='root-1'",
        ).execute(&self.state.db).await.unwrap();
        sqlx::query(
            "UPDATE operations SET admitted_server_ids_json='[\"server-1\"]' WHERE id='op-1'",
        )
        .execute(&self.state.db)
        .await
        .unwrap();
        self.plan.steps.push(Step::Api(ApiStep {
            server_id: "server-1".into(),
            owner: "owner-1".into(),
            ids: vec!["asset-1".into()],
            kind: ApiKind::SyncMove {
                source_library_id: "library-1".into(),
                destination_library_id: None,
                source_path: "/library/photo.jpg".into(),
                destination_path: "/library/moved/photo.jpg".into(),
                asset_id: Some("asset-1".into()),
                from_owner: None,
                to_owner: None,
            },
        }));
        journal(&self.state, "op-1", 0, &self.plan).await.unwrap();
    }
}

#[tokio::test]
async fn interrupted_file_finish_and_repeated_recovery_are_idempotent() {
    let fixture = Fixture::new(false, false).await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    assert!(!fixture.base.join("photo.jpg").exists());
    assert_eq!(
        fs::read(fixture.base.join("moved/photo.jpg")).unwrap(),
        b"synthetic photo"
    );
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    assert!(fixture.trash().await.is_empty());
}

async fn setup_unattached_recovery(fixture: &mut Fixture, server: &MockServer, active: bool) {
    fixture.immich(server).await;
    let maintenance = if active {
        ism_core::maintenance::MaintenanceState {
            phase: ism_core::maintenance::Phase::Active,
            active_ops: 1,
            queue_paused_by_ism: true,
            ..Default::default()
        }
    } else {
        Default::default()
    };
    sqlx::query("UPDATE immich_servers SET maintenance_json=$1 WHERE id='server-1'")
        .bind(serde_json::to_string(&maintenance).unwrap())
        .execute(&fixture.state.db)
        .await
        .unwrap();
    sqlx::query("UPDATE operations SET admitted_server_ids_json='[]' WHERE id='op-1'")
        .execute(&fixture.state.db)
        .await
        .unwrap();
}

async fn admitted_servers(fixture: &Fixture) -> String {
    sqlx::query_scalar("SELECT admitted_server_ids_json FROM operations WHERE id='op-1'")
        .fetch_one(&fixture.state.db)
        .await
        .unwrap()
}

#[tokio::test]
async fn recovery_admission_rolls_back_both_records_on_either_write_failure() {
    for (name, table, when, message) in [
        (
            "reject_operation",
            "operations",
            None,
            "synthetic operation failure",
        ),
        (
            "reject_barrier",
            "immich_servers",
            Some("(NEW.maintenance_json::jsonb)->>'phase'='recovery_required'"),
            "synthetic barrier failure",
        ),
    ] {
        let event = if table == "operations" {
            "UPDATE OF admitted_server_ids_json"
        } else {
            "UPDATE OF maintenance_json"
        };
        let server = MockServer::start().await;
        let mut fixture = Fixture::new(false, false).await;
        setup_unattached_recovery(&mut fixture, &server, true).await;
        let before = registry::server(&fixture.state, "server-1")
            .await
            .unwrap()
            .maintenance;
        fail_trigger(&fixture.state.db, name, table, event, when, message).await;
        let root = files::root(&fixture.state.db, "root-1").await.unwrap();
        assert!(
            recovery_window(&fixture.state, "op-1", &root)
                .await
                .is_err()
        );
        assert_eq!(admitted_servers(&fixture).await, "[]");
        assert_eq!(
            registry::server(&fixture.state, "server-1")
                .await
                .unwrap()
                .maintenance,
            before
        );
        drop_fail_trigger(&fixture.state.db, name, table).await;
        recovery_window(&fixture.state, "op-1", &root)
            .await
            .unwrap();
        let after = registry::server(&fixture.state, "server-1")
            .await
            .unwrap()
            .maintenance;
        assert_eq!(after.active_ops, 1);
        assert_eq!(after.unresolved_recoveries, 1);
        assert_eq!(after.phase, ism_core::maintenance::Phase::RecoveryRequired);
        assert_eq!(admitted_servers(&fixture).await, "[\"server-1\"]");
    }
}

#[tokio::test]
async fn failed_recovery_admission_after_pause_retries_bookkeeping_and_recovers() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    setup_unattached_recovery(&mut fixture, &server, false).await;
    Mock::given(method("GET"))
        .and(path("/api/admin/config"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "library":{"watch":{"enabled":false},"scan":{"enabled":false}},
        })))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path("/api/queues/library"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/queues"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
            "name":"library","isPaused":true,"statistics":{"active":0},
        }])))
        .mount(&server)
        .await;
    fail_trigger(
        &fixture.state.db,
        "reject_operation",
        "operations",
        "UPDATE OF admitted_server_ids_json",
        None,
        "synthetic admission failure",
    )
    .await;
    fail_trigger(
        &fixture.state.db,
        "reject_blocked",
        "immich_servers",
        "UPDATE OF maintenance_json",
        Some("(NEW.maintenance_json::jsonb)->>'phase'='blocked'"),
        "synthetic barrier failure",
    )
    .await;
    let root = files::root(&fixture.state.db, "root-1").await.unwrap();
    assert!(
        recovery_window(&fixture.state, "op-1", &root)
            .await
            .is_err()
    );
    let preparing = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert_eq!(preparing.phase, ism_core::maintenance::Phase::Preparing);
    assert!(preparing.queue_paused_by_ism);
    assert_eq!(preparing.active_ops, 0);
    assert_eq!(preparing.unresolved_recoveries, 0);
    assert_eq!(admitted_servers(&fixture).await, "[]");
    assert!(fixture.base.join("photo.jpg").is_file());
    assert!(!fixture.base.join("moved/photo.jpg").exists());
    drop_fail_trigger(&fixture.state.db, "reject_blocked", "immich_servers").await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if registry::server(&fixture.state, "server-1")
                .await
                .unwrap()
                .maintenance
                .phase
                == ism_core::maintenance::Phase::Blocked
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("failed barrier bookkeeping should be retried");
    let blocked = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert!(blocked.queue_paused_by_ism);
    assert_eq!(blocked.active_ops, 0);
    assert_eq!(blocked.unresolved_recoveries, 0);
    assert_eq!(admitted_servers(&fixture).await, "[]");
    drop_fail_trigger(&fixture.state.db, "reject_operation", "operations").await;
    crate::maintenance::retry(&fixture.state, "server-1")
        .await
        .unwrap();
    let worker = tokio::spawn(crate::maintenance::run(fixture.state.clone()));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if registry::server(&fixture.state, "server-1")
                .await
                .unwrap()
                .maintenance
                .phase
                == ism_core::maintenance::Phase::Idle
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    worker.abort();
    recovery_window(&fixture.state, "op-1", &root)
        .await
        .unwrap();
    let after = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert_eq!(after.phase, ism_core::maintenance::Phase::RecoveryRequired);
    assert_eq!(after.active_ops, 0);
    assert_eq!(after.unresolved_recoveries, 1);
    assert_eq!(admitted_servers(&fixture).await, "[\"server-1\"]");
}

#[tokio::test]
async fn recovery_admission_waits_for_a_concurrent_server_writer() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    setup_unattached_recovery(&mut fixture, &server, true).await;
    let root = files::root(&fixture.state.db, "root-1").await.unwrap();
    let mut writer = fixture.state.db.begin().await.unwrap();
    sqlx::query_scalar::<_, String>("SELECT id FROM immich_servers WHERE id='server-1' FOR UPDATE")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    let state = fixture.state.clone();
    let mut recovery = tokio::spawn(async move { recovery_window(&state, "op-1", &root).await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut recovery)
            .await
            .is_err(),
        "recovery must wait for the writer"
    );
    assert_eq!(admitted_servers(&fixture).await, "[]");
    let before = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert_eq!(before.active_ops, 1);
    assert_eq!(before.unresolved_recoveries, 0);
    writer.commit().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), recovery)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let after = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert_eq!(after.phase, ism_core::maintenance::Phase::RecoveryRequired);
    assert_eq!(after.active_ops, 1);
    assert_eq!(after.unresolved_recoveries, 1);
    assert_eq!(admitted_servers(&fixture).await, "[\"server-1\"]");
}

#[tokio::test]
async fn file_group_finishes_after_only_original_moved() {
    let fixture = Fixture::new(false, true).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::rename(
        fixture.base.join("photo.jpg"),
        fixture.base.join("moved/photo.jpg"),
    )
    .unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    assert_eq!(
        fs::read(fixture.base.join("moved/photo.jpg.xmp")).unwrap(),
        b"synthetic sidecar"
    );
    assert!(!fixture.base.join("photo.jpg.xmp").exists());
}

#[tokio::test]
async fn complete_destination_retains_partially_removed_source_folder() {
    let fixture = Fixture::new(true, false).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::rename(fixture.base.join("album"), fixture.base.join("moved/album")).unwrap();
    fs::create_dir_all(fixture.base.join("album/nested/empty")).unwrap();
    fs::write(
        fixture.base.join("album/nested/photo.jpg.xmp"),
        b"synthetic sidecar",
    )
    .unwrap();
    fixture.finish_files().await.unwrap();
    let trash = fixture.trash().await;
    assert_eq!(trash.len(), 1);
    assert_eq!(
        fs::read(trash[0].0.join("nested/photo.jpg.xmp")).unwrap(),
        b"synthetic sidecar"
    );
    assert!(trash[0].0.join("nested/empty").is_dir());
    assert_eq!(trash[0].1, "[]");
    assert!(trash[0].2.is_none());
    // The operation is still waiting for metadata/bookkeeping, as after a process restart.
    fixture.assert_waiting().await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    assert_eq!(fixture.trash().await.len(), 1);
}

#[tokio::test]
async fn full_source_retains_matching_incomplete_destination_folder() {
    let mut fixture = Fixture::new(true, false).await;
    let (original_journal, _) = fixture.evidence().await;
    fs::create_dir_all(fixture.base.join("moved/album/nested")).unwrap();
    fs::write(
        fixture.base.join("moved/album/nested/photo.jpg"),
        b"synthetic",
    )
    .unwrap();
    fixture.finish_files().await.unwrap();
    // Restart replays the completed archive without confusing the new canonical target with debris.
    fixture.restart().await;
    fixture.finish_files().await.unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    let trash = fixture.trash().await;
    assert_eq!(trash.len(), 1);
    assert_eq!(
        fs::read(trash[0].0.join("nested/photo.jpg")).unwrap(),
        b"synthetic"
    );
    assert!(!trash[0].0.join("nested/photo.jpg.xmp").exists());
    assert_eq!(
        fs::read(fixture.base.join("moved/album/nested/photo.jpg.xmp")).unwrap(),
        b"synthetic sidecar"
    );
    let (mut final_journal, _) = fixture.evidence().await;
    final_journal
        .as_object_mut()
        .unwrap()
        .remove("recovery_execution");
    assert_eq!(final_journal, original_journal);
    let stored_action: String =
        sqlx::query_scalar("SELECT action_json FROM operation_items WHERE operation_id='op-1'")
            .fetch_one(&fixture.state.db)
            .await
            .unwrap();
    assert_eq!(
        stored_action,
        serde_json::to_string(&fixture.action).unwrap()
    );
}

#[tokio::test]
async fn truncated_file_destination_is_retained_only_when_all_bytes_match() {
    let fixture = Fixture::new(false, false).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::write(fixture.base.join("moved/photo.jpg"), b"synthetic").unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    let trash = fixture.trash().await;
    assert_eq!(trash.len(), 1);
    assert_eq!(fs::read(&trash[0].0).unwrap(), b"synthetic");
    assert_eq!(
        fs::read(fixture.base.join("moved/photo.jpg")).unwrap(),
        b"synthetic photo"
    );
}

#[tokio::test]
async fn changed_destination_refuses_the_entire_file_group() {
    let fixture = Fixture::new(false, true).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::write(fixture.base.join("moved/photo.jpg.xmp"), b"tampered").unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    fixture.assert_waiting().await;
    assert_eq!(
        fs::read(fixture.base.join("photo.jpg")).unwrap(),
        b"synthetic photo"
    );
    assert!(!fixture.base.join("moved/photo.jpg").exists());
    assert!(fixture.trash().await.is_empty());
}

#[tokio::test]
async fn unexpected_source_entries_are_never_moved_or_deleted() {
    let fixture = Fixture::new(true, false).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::rename(fixture.base.join("album"), fixture.base.join("moved/album")).unwrap();
    fs::create_dir_all(fixture.base.join("album/nested")).unwrap();
    fs::write(
        fixture.base.join("album/nested/unexpected.txt"),
        b"unknown bytes",
    )
    .unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    assert_eq!(
        fs::read(fixture.base.join("album/nested/unexpected.txt")).unwrap(),
        b"unknown bytes"
    );
    fixture.assert_waiting().await;
    assert!(fixture.trash().await.is_empty());
}

#[tokio::test]
async fn recovery_archive_intent_survives_interruption_after_rename() {
    let fixture = Fixture::new(false, false).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::write(fixture.base.join("moved/photo.jpg"), b"synthetic photo").unwrap();
    fixture.finish_files().await.unwrap();
    let (mut journal, _) = fixture.evidence().await;
    // Simulate a crash after the archive move but before its completion flag was durable.
    journal["recovery_execution"][0]["done"] = json!(false);
    sqlx::query("DELETE FROM trash")
        .execute(&fixture.state.db)
        .await
        .unwrap();
    sqlx::query("UPDATE operation_items SET journal_json=$1 WHERE operation_id='op-1'")
        .bind(journal.to_string())
        .execute(&fixture.state.db)
        .await
        .unwrap();
    fixture.finish_files().await.unwrap();
    assert_eq!(fixture.trash().await.len(), 1);
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
}

#[tokio::test]
async fn missing_content_or_legacy_inventory_never_fabricates_recovery_proof() {
    let fixture = Fixture::new(false, false).await;
    let (mut journal, _) = fixture.evidence().await;
    journal["verification"] = json!([]);
    sqlx::query("UPDATE operation_items SET journal_json=$1 WHERE operation_id='op-1'")
        .bind(journal.to_string())
        .execute(&fixture.state.db)
        .await
        .unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    assert!(fixture.base.join("photo.jpg").is_file());
    fixture.assert_waiting().await;
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_in_partial_folder_is_refused() {
    let fixture = Fixture::new(true, false).await;
    fs::create_dir_all(fixture.base.join("moved/album")).unwrap();
    std::os::unix::fs::symlink("nested", fixture.base.join("moved/album/link")).unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    assert!(fixture.base.join("album/nested/photo.jpg").is_file());
    fixture.assert_waiting().await;
    assert!(fixture.trash().await.is_empty());
}

#[tokio::test]
async fn invalid_immich_effect_keeps_barrier_and_valid_retry_preserves_asset_identity() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    fixture.immich(&server).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::write(fixture.base.join("moved/photo.jpg"), b"synthetic photo").unwrap();
    Mock::given(method("GET")).and(path("/api/assets/asset-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id":"asset-1","originalPath":"/library/photo.jpg","libraryId":"library-1","ownerId":"owner-1",
        }))).mount(&server).await;
    Mock::given(method("POST"))
        .and(path("/api/libraries/library-1/files/move"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    fixture.assert_waiting().await;
    let maintenance = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert!(maintenance.queue_paused_by_ism);
    assert_eq!(maintenance.unresolved_recoveries, 1);
    assert_eq!(
        maintenance.phase,
        ism_core::maintenance::Phase::RecoveryRequired
    );
    assert_eq!(
        fs::read(fixture.base.join("moved/photo.jpg")).unwrap(),
        b"synthetic photo"
    );
    server.reset().await;
    Mock::given(method("GET")).and(path("/api/assets/asset-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id":"asset-1","originalPath":"/library/moved/photo.jpg","libraryId":"library-1","ownerId":"owner-1",
        }))).mount(&server).await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    let maintenance = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert_eq!(maintenance.unresolved_recoveries, 0);
    assert_eq!(maintenance.phase, ism_core::maintenance::Phase::Resuming);
    assert!(maintenance.queue_paused_by_ism);
    let trash = fixture.trash().await;
    assert_eq!(trash.len(), 1);
    assert_eq!(trash[0].1, "[]");
    assert!(trash[0].2.is_none());
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method.as_str() != "DELETE")
    );
}

#[tokio::test]
async fn legacy_journal_with_full_content_proof_still_finishes_file_moves() {
    let mut fixture = Fixture::new(false, false).await;
    let source = fixture.base.join("photo.jpg");
    fixture.plan.steps.insert(
        0,
        Step::CheckHash {
            path: source.clone(),
            expected_size: fs::metadata(&source).unwrap().len(),
            expected_sha256: files::sha256_file(&source).unwrap(),
        },
    );
    journal(&fixture.state, "op-1", 0, &fixture.plan)
        .await
        .unwrap();
    let (mut journal, _) = fixture.evidence().await;
    journal.as_object_mut().unwrap().remove("execution_steps");
    sqlx::query("UPDATE operation_items SET journal_json=$1 WHERE operation_id='op-1'")
        .bind(journal.to_string())
        .execute(&fixture.state.db)
        .await
        .unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    let (_, progress) = fixture.evidence().await;
    assert!(progress.steps.iter().all(|step| step.status == "done"));
}

#[tokio::test]
async fn missing_both_endpoints_and_tampered_retained_trash_stay_waiting() {
    let fixture = Fixture::new(false, false).await;
    fs::remove_file(fixture.base.join("photo.jpg")).unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    fixture.assert_waiting().await;
    let fixture = Fixture::new(false, false).await;
    fs::create_dir(fixture.base.join("moved")).unwrap();
    fs::write(fixture.base.join("moved/photo.jpg"), b"synthetic").unwrap();
    fixture.finish_files().await.unwrap();
    fs::write(&fixture.trash().await[0].0, b"changed retained bytes").unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.is_err());
    fixture.assert_waiting().await;
    assert_eq!(
        fs::read(fixture.base.join("moved/photo.jpg")).unwrap(),
        b"synthetic photo"
    );
}

#[tokio::test]
async fn recovery_preserves_shared_companion_source() {
    let mut fixture = Fixture::new(false, true).await;
    fixture.plan.files[1].copy = true;
    let Step::Fs(companion) = &mut fixture.plan.steps[1] else {
        panic!("expected filesystem step")
    };
    companion.copy = true;
    journal(&fixture.state, "op-1", 0, &fixture.plan)
        .await
        .unwrap();
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    assert_eq!(
        fs::read(fixture.base.join("photo.jpg.xmp")).unwrap(),
        b"synthetic sidecar"
    );
    assert_eq!(
        fs::read(fixture.base.join("moved/photo.jpg.xmp")).unwrap(),
        b"synthetic sidecar"
    );
}

#[tokio::test]
async fn missing_original_maintenance_hold_refuses_filesystem_mutation() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    fixture.immich(&server).await;
    sqlx::query("UPDATE immich_servers SET maintenance_json=$1 WHERE id='server-1'")
        .bind(serde_json::to_string(&ism_core::maintenance::MaintenanceState::default()).unwrap())
        .execute(&fixture.state.db)
        .await
        .unwrap();
    let error = recover_bookkeeping(&fixture.state, "op-1")
        .await
        .unwrap_err();
    assert_eq!(error.code(), "recovery_maintenance");
    assert!(fixture.base.join("photo.jpg").is_file());
    assert!(!fixture.base.join("moved/photo.jpg").exists());
    assert!(fixture.trash().await.is_empty());
    fixture.assert_waiting().await;
}

#[tokio::test]
async fn api_native_interruption_acquires_original_operation_barrier_without_child() {
    let server = MockServer::start().await;
    let mut fixture = Fixture::new(false, false).await;
    fixture.immich(&server).await;
    sqlx::query("UPDATE operations SET admitted_server_ids_json='[]' WHERE id='op-1'")
        .execute(&fixture.state.db)
        .await
        .unwrap();
    sqlx::query("UPDATE immich_servers SET maintenance_json=$1 WHERE id='server-1'")
        .bind(serde_json::to_string(&ism_core::maintenance::MaintenanceState::default()).unwrap())
        .execute(&fixture.state.db)
        .await
        .unwrap();
    Mock::given(method("GET"))
        .and(path("/api/admin/config"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "library":{"watch":{"enabled":false},"scan":{"enabled":false}},
        })))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path("/api/queues/library"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/queues"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([{
            "name":"library","isPaused":true,"statistics":{"active":0},
        }])))
        .mount(&server)
        .await;
    Mock::given(method("GET")).and(path("/api/assets/asset-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id":"asset-1","originalPath":"/library/moved/photo.jpg","libraryId":"library-1","ownerId":"owner-1",
        }))).mount(&server).await;
    fixture.finish_files().await.unwrap();
    let maintenance = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert!(maintenance.queue_paused_by_ism);
    assert_eq!(maintenance.unresolved_recoveries, 1);
    assert_eq!(maintenance.active_ops, 0);
    let admitted: String =
        sqlx::query_scalar("SELECT admitted_server_ids_json FROM operations WHERE id='op-1'")
            .fetch_one(&fixture.state.db)
            .await
            .unwrap();
    assert_eq!(admitted, "[\"server-1\"]");
    fixture.restart().await;
    assert!(recover_bookkeeping(&fixture.state, "op-1").await.unwrap());
    let maintenance = registry::server(&fixture.state, "server-1")
        .await
        .unwrap()
        .maintenance;
    assert_eq!(maintenance.unresolved_recoveries, 0);
    assert_eq!(maintenance.phase, ism_core::maintenance::Phase::Resuming);
    let operations: i64 = sqlx::query_scalar("SELECT count(*) FROM operations")
        .fetch_one(&fixture.state.db)
        .await
        .unwrap();
    assert_eq!(operations, 1);
}

async fn fail_trigger(
    pool: &sqlx::PgPool,
    name: &str,
    table: &str,
    event: &str,
    when: Option<&str>,
    message: &str,
) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION '{message}'; END $$"
    )))
    .execute(pool)
    .await
    .unwrap();
    let when = when
        .map(|when| format!("WHEN ({when})"))
        .unwrap_or_default();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TRIGGER {name} BEFORE {event} ON {table} FOR EACH ROW {when} EXECUTE FUNCTION {name}()"
    )))
    .execute(pool)
    .await
    .unwrap();
}

async fn drop_fail_trigger(pool: &sqlx::PgPool, name: &str, table: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER {name} ON {table}"
    )))
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP FUNCTION {name}()")))
        .execute(pool)
        .await
        .unwrap();
}
