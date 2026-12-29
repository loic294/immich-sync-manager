//! Runtime observations of actual worker exits, never elapsed-time guesses.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Other,
    Operations,
    PeerWorkers,
}

#[derive(Clone)]
pub(crate) struct WorkerFailure {
    pub name: String,
    pub kind: Kind,
    pub message: String,
    pub observed_at: String,
}

struct Worker {
    revision: i64,
    kind: Kind,
    failure: Option<WorkerFailure>,
}

#[derive(Default)]
pub(crate) struct Registry(Mutex<HashMap<String, Worker>>);

impl Registry {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Worker>> {
        match self.0.lock() {
            Ok(state) => state,
            Err(error) => {
                tracing::error!("worker evidence lock poisoned; retaining recorded evidence");
                self.0.clear_poison();
                error.into_inner()
            }
        }
    }

    pub fn started(&self, name: &str, kind: Kind, revision: i64) {
        self.lock().insert(
            name.into(),
            Worker {
                revision,
                kind,
                failure: None,
            },
        );
    }

    pub fn stopped(&self, name: &str, message: &str, observed_at: String) {
        let mut state = self.lock();
        let Some(worker) = state.get_mut(name) else {
            tracing::error!(worker = name, "unregistered worker stopped");
            return;
        };
        worker.failure = Some(WorkerFailure {
            name: name.into(),
            kind: worker.kind,
            message: message.into(),
            observed_at,
        });
    }

    pub fn current_record(&self, key: &str, revision: i64) -> bool {
        let Some(name) = key.strip_prefix("worker:") else {
            return true;
        };
        self.lock()
            .get(name)
            .is_none_or(|worker| revision > worker.revision)
    }

    pub fn stopped_workers(&self) -> Vec<WorkerFailure> {
        let mut workers: Vec<_> = self
            .lock()
            .values()
            .filter_map(|worker| worker.failure.clone())
            .collect();
        workers.sort_by(|a, b| a.name.cmp(&b.name));
        workers
    }
}
