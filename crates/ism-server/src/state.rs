//! Shared application state.

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use ism_core::dto::OperationCommitted;
use serde::Serialize;
use sqlx::PgPool;
use tokio::sync::{Mutex, Notify, Semaphore, broadcast};

use crate::config::Config;
use crate::crypto::SecretBox;

/// Change notifications for UI live snapshots and SSE subscribers.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerEvent {
    ActivityChanged,
    OperationUpdated {
        operation_id: String,
    },
    OperationCommitted(OperationCommitted),
    MaintenanceChanged {
        server_id: String,
    },
    SyncChanged,
    /// Watcher status or the library scan queue changed.
    WatchChanged,
    /// An ISM-requested library scan finished (the library queue went idle). Uploads and peer
    /// copies waiting for Immich asset IDs can look them up now.
    LibraryScanned {
        server_id: String,
        library_id: String,
    },
    /// The shared file settings or the primary instance changed.
    SettingsChanged,
}

pub struct Inner {
    pub activity: crate::activity::Registry,
    pub config: Config,
    pub db: PgPool,
    pub secrets: SecretBox,
    pub instance_id: String,
    pub http: reqwest::Client,
    pub events: broadcast::Sender<ServerEvent>,
    pub(crate) peer_file_counts: Mutex<HashMap<String, crate::peers::net::ShareFileCounts>>,
    pub(crate) sync_rates: Mutex<crate::peers::activity::ReceiveRates>,
    /// Background checksums cannot consume transfer/publication read capacity.
    pub(crate) inventory_reads: Arc<Semaphore>,
    pub(crate) worker_evidence: crate::worker_evidence::Registry,
    pub(crate) wait_logs: Arc<crate::wait_log::WaitLogs>,
    /// Bounds background root probes when a network mount stops responding.
    pub queue_root_probes: Arc<Semaphore>,
    pub(crate) root_probe_results: crate::queue_evidence::RootProbes,
    /// Wakes the operation executor.
    pub ops_wake: Notify,
    /// Wakes the maintenance controller.
    pub maintenance_wake: Notify,
    /// Wakes the replication workers.
    pub sync_wake: Notify,
    /// Dedicated replication wake-ups cannot be consumed by the transfer dispatcher.
    pub(crate) replication_wake: Notify,
    /// Wakes the library scan scheduler (a scan was requested or a barrier released).
    pub scan_wake: Notify,
    /// Single-flight state for deleting acknowledged scan work.
    pub scan_collector: std::sync::Mutex<crate::watch::scheduler::Collector>,
    /// Wakes the watcher supervisor (mappings or watch settings changed).
    pub watch_wake: Notify,
    pub mapping_sync_wake: Notify,
    /// Shares with locally detected changes and when to scan them (after files settle).
    pub share_changes: std::sync::Mutex<HashMap<String, std::time::Instant>>,
    /// Wakes the share scanner when `share_changes` gains an entry.
    pub share_wake: Notify,
    /// Serialises read-modify-write of the per-server maintenance state.
    pub maintenance_lock: Mutex<()>,
    /// Immich servers that recently failed to answer, so work for them is put off right away
    /// instead of every operation waiting for its own timeout.
    pub(crate) immich_breaker: std::sync::Mutex<HashMap<String, crate::maintenance::Breaker>>,
    /// Serializes replica bookkeeping with managed operations.
    /// Operations stay registered while running and exclude scans only while changing files
    /// (`admission.rs`).
    pub replication_operation_lock: crate::admission::OperationGate,
    /// The shared file settings in force; replaced as a whole by `settings::update`.
    pub shared_settings: std::sync::RwLock<Arc<crate::settings::Snapshot>>,
    /// Serializes read-modify-write of the shared file settings.
    pub shared_settings_lock: Mutex<()>,
    pub folder_scan_limit: Arc<Semaphore>,
    request_locks: Mutex<HashMap<String, Weak<Mutex<()>>>>,
}

#[derive(Clone)]
pub struct AppState(pub Arc<Inner>);

impl std::ops::Deref for AppState {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}

impl AppState {
    pub async fn new(config: Config, db: PgPool, secrets: SecretBox) -> anyhow::Result<Self> {
        let instance_id = match crate::db::get_setting(&db, "instance_id").await? {
            Some(id) => id,
            None => {
                let id = crate::crypto::new_id("ism");
                crate::db::set_setting(&db, "instance_id", &id).await?;
                id
            }
        };
        let shared_settings = crate::settings::load(&db, &instance_id).await?;
        let http = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(std::time::Duration::from_secs(120))
            .build()?;
        let (events, _) = broadcast::channel(512);
        let replication_operation_lock =
            crate::admission::OperationGate::with_events(events.clone());
        Ok(Self(Arc::new(Inner {
            activity: crate::activity::Registry::default(),
            config,
            db,
            secrets,
            instance_id,
            http,
            events,
            peer_file_counts: Mutex::new(HashMap::new()),
            sync_rates: Mutex::new(crate::peers::activity::ReceiveRates::default()),
            inventory_reads: Arc::new(Semaphore::new(2)),
            worker_evidence: crate::worker_evidence::Registry::default(),
            wait_logs: Arc::new(crate::wait_log::WaitLogs::default()),
            queue_root_probes: Arc::new(Semaphore::new(crate::queue_evidence::ROOT_PROBE_LIMIT)),
            root_probe_results: crate::queue_evidence::RootProbes::default(),
            ops_wake: Notify::new(),
            maintenance_wake: Notify::new(),
            sync_wake: Notify::new(),
            replication_wake: Notify::new(),
            scan_wake: Notify::new(),
            scan_collector: std::sync::Mutex::default(),
            watch_wake: Notify::new(),
            mapping_sync_wake: Notify::new(),
            share_changes: std::sync::Mutex::new(HashMap::new()),
            share_wake: Notify::new(),
            maintenance_lock: Mutex::new(()),
            immich_breaker: std::sync::Mutex::new(HashMap::new()),
            replication_operation_lock,
            shared_settings: std::sync::RwLock::new(Arc::new(crate::settings::Snapshot::new(
                shared_settings,
            ))),
            shared_settings_lock: Mutex::new(()),
            folder_scan_limit: Arc::new(Semaphore::new(2)),
            request_locks: Mutex::new(HashMap::new()),
        })))
    }

    pub async fn lock_upload(&self, id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_key(id).await
    }

    pub async fn lock_operation_submission(
        &self,
        principal: &str,
        key: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let hash = crate::crypto::sha256_hex(format!("{principal}\0{key}").as_bytes());
        self.lock_key(&format!("operation:{hash}")).await
    }

    async fn lock_key(&self, id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.request_locks.lock().await;
            locks.retain(|_, lock| lock.strong_count() > 0);
            match locks.get(id).and_then(Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(Mutex::new(()));
                    locks.insert(id.to_owned(), Arc::downgrade(&lock));
                    lock
                }
            }
        };
        lock.lock_owned().await
    }

    pub fn emit(&self, event: ServerEvent) {
        self.emit_ui(event);
    }

    /// Mirrored remote status must never wake the peer that supplied it.
    pub fn emit_ui(&self, event: ServerEvent) {
        let _ = self.events.send(event);
    }

    pub(crate) fn announce_replication(&self) {
        self.replication_wake.notify_one();
    }

    /// Call immediately after committing peer credentials or share configuration changes.
    pub fn peer_configuration_changed(&self) {
        self.replication_wake.notify_waiters();
        self.share_wake.notify_one();
    }

    pub async fn instance_name(&self) -> String {
        crate::db::get_setting(&self.db, "instance_name")
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| "Immich Sync Manager".into())
    }
}
