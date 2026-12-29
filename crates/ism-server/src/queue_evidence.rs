//! Bounded, nonblocking mapping availability observations for administration.

use std::collections::HashMap;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use ism_core::mapping::RootMapping;

use crate::state::{AppState, ServerEvent};

pub(crate) const ROOT_PROBE_LIMIT: usize = 4;
const ROOT_PROBE_TIMEOUT: Duration = Duration::from_millis(250);
const ROOT_OBSERVATION_MAX_AGE: Duration = Duration::from_secs(30);
const ROOT_DISCONNECT_GRACE: Duration = Duration::from_secs(15);

#[derive(Clone, Copy)]
struct RootObservation {
    at: tokio::time::Instant,
    available: bool,
    missing_since: Option<tokio::time::Instant>,
    was_available: bool,
}

impl RootObservation {
    fn record(previous: Option<Self>, available: bool, at: tokio::time::Instant) -> Self {
        let previous = previous.filter(|previous| at - previous.at < ROOT_OBSERVATION_MAX_AGE);
        Self {
            at,
            available,
            missing_since: if available {
                None
            } else {
                Some(
                    previous
                        .and_then(|previous| previous.missing_since)
                        .unwrap_or(at),
                )
            },
            was_available: available || previous.is_some_and(|previous| previous.was_available),
        }
    }

    fn status(self, now: tokio::time::Instant) -> RootAvailability {
        if now - self.at >= ROOT_OBSERVATION_MAX_AGE {
            return RootAvailability::Unknown;
        }
        if let Some(since) = self.missing_since {
            let elapsed = now - since;
            if self.at - since < ROOT_DISCONNECT_GRACE {
                return RootAvailability::Confirming {
                    remaining: ROOT_DISCONNECT_GRACE.saturating_sub(elapsed),
                    was_available: self.was_available,
                };
            }
        }
        RootAvailability::Known(self.available)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RootAvailability {
    Known(bool),
    Confirming {
        remaining: Duration,
        was_available: bool,
    },
    Unknown,
}

impl RootAvailability {
    pub(crate) fn available(self) -> Option<bool> {
        match self {
            Self::Known(available) => Some(available),
            Self::Confirming {
                was_available: true,
                ..
            } => Some(true),
            Self::Confirming { .. } | Self::Unknown => None,
        }
    }
}

struct RootProbe {
    path: String,
    result: tokio::sync::watch::Receiver<Option<RootObservation>>,
    running: bool,
}

#[derive(Default)]
pub(crate) struct RootProbes(tokio::sync::Mutex<HashMap<String, RootProbe>>);

#[cfg(test)]
impl RootProbes {
    pub(crate) async fn clear(&self) {
        self.0.lock().await.clear();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) async fn confirm_missing_for_test(state: &AppState) {
    root_availability(
        state,
        crate::files::load_roots(&state.db)
            .await
            .unwrap()
            .into_iter()
            .map(|root| (root.mapping.root_id, Some(root.mapping.container_path)))
            .collect(),
    )
    .await;
    for probe in state.root_probe_results.0.lock().await.values_mut() {
        let observation = *probe.result.borrow();
        if let Some(mut observation) = observation.filter(|observation| !observation.available) {
            observation.missing_since = Some(tokio::time::Instant::now() - ROOT_DISCONNECT_GRACE);
            probe.result = tokio::sync::watch::channel(Some(observation)).1;
            probe.running = false;
        }
    }
}

fn recent_root_result(
    result: &tokio::sync::watch::Receiver<Option<RootObservation>>,
) -> RootAvailability {
    (*result.borrow())
        .map(|observation| observation.status(tokio::time::Instant::now()))
        .unwrap_or(RootAvailability::Unknown)
}

async fn root_available(
    state: &AppState,
    root_id: String,
    path: String,
    deadline: tokio::time::Instant,
) -> RootAvailability {
    let mut probes = state.root_probe_results.0.lock().await;
    let entry = probes.entry(root_id.clone()).or_insert_with(|| RootProbe {
        path: path.clone(),
        result: tokio::sync::watch::channel(None).1,
        running: false,
    });
    if entry.path != path {
        *entry = RootProbe {
            path: path.clone(),
            result: tokio::sync::watch::channel(None).1,
            running: false,
        };
    }
    if entry.running && entry.result.has_changed().is_err() {
        entry.running = false;
    }
    let mut result = entry.result.clone();
    if entry.running {
        drop(probes);
        let _ = tokio::time::timeout_at(deadline, result.changed()).await;
        return recent_root_result(&result);
    }
    let permit = match state.queue_root_probes.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => return recent_root_result(&result),
    };
    let (sender, receiver) = tokio::sync::watch::channel(*result.borrow());
    entry.result = receiver.clone();
    entry.running = true;
    result = receiver;
    drop(probes);
    let root = crate::files::Root {
        mapping: RootMapping {
            root_id,
            container_path: path,
            immich_import_path: None,
            opm_prefix: None,
        },
        name: String::new(),
        server_id: None,
        library_id: None,
    };
    let events = state.events.clone();
    let probe = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let available = root.available();
        let previous = *sender.borrow();
        let now = tokio::time::Instant::now();
        let observation = RootObservation::record(previous, available, now);
        let changed = previous.is_none_or(|previous| {
            previous.available != available
                || previous.status(now).available() != observation.status(now).available()
        });
        sender.send_replace(Some(observation));
        if changed {
            let _ = events.send(ServerEvent::WatchChanged);
        }
    });
    match tokio::time::timeout_at(deadline, probe).await {
        Ok(Ok(())) => recent_root_result(&result),
        Ok(Err(error)) => {
            tracing::error!(error = %crate::error::redact(&error.to_string()), "root availability probe failed");
            RootAvailability::Unknown
        }
        Err(_) => recent_root_result(&result),
    }
}

pub(crate) async fn root_availability(
    state: &AppState,
    roots: HashMap<String, Option<String>>,
) -> HashMap<String, RootAvailability> {
    let deadline = tokio::time::Instant::now() + ROOT_PROBE_TIMEOUT;
    stream::iter(roots.into_iter().map(|(root_id, path)| async move {
        let available = match path {
            Some(path) => root_available(state, root_id.clone(), path, deadline).await,
            None => RootAvailability::Known(false),
        };
        (root_id, available)
    }))
    .buffer_unordered(ROOT_PROBE_LIMIT)
    .collect()
    .await
}
