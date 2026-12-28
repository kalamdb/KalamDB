//! Interface observations are supplied by the host OS. The latest state wins.
//! No background timer, network poll or per-subscription observer is needed.
use std::{sync::Arc, time::Duration};

use tokio::sync::watch;

use super::builder::build_http_client;
use crate::{error::Result, models::HttpVersion};

/// A lightweight handle for OS callbacks. Owns no client credentials,
/// subscription registry or socket task. Clones publish to the same client.
#[derive(Clone)]
pub struct Network {
    state: watch::Sender<NetworkState>,
    pool: Arc<PoolSettings>,
}

pub(super) struct PoolSettings {
    pub timeout: Duration,
    pub connect_timeout: Duration,
    pub max_idle: usize,
    pub version: HttpVersion,
}

pub(crate) struct NetworkState {
    interfaces: Option<Vec<String>>,
    http: reqwest::Client,
}

impl NetworkState {
    pub(crate) fn offline(&self) -> bool {
        self.interfaces.as_ref().is_some_and(Vec::is_empty)
    }
}

impl Network {
    pub(super) fn new(pool: PoolSettings) -> Result<Self> {
        let http = build_http_client(&pool)?;
        let (state, _) = watch::channel(NetworkState {
            interfaces: None,
            http,
        });
        Ok(Self {
            state,
            pool: Arc::new(pool),
        })
    }

    pub(crate) fn http(&self) -> reqwest::Client {
        self.state.borrow().http.clone()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<NetworkState> {
        self.state.subscribe()
    }

    /// Supply active interface names, an empty list when offline, or None
    /// when the observer is unavailable. Returns true on a published change.
    pub fn update(&self, mut paths: Option<Vec<String>>) -> Result<bool> {
        if let Some(paths) = &mut paths {
            paths.sort_unstable();
            paths.dedup();
        }
        let mut failure = None;
        let changed = self.state.send_if_modified(|state| {
            if paths == state.interfaces {
                return false;
            }
            // An initial usable observation establishes the baseline. Losing the
            // observer restores normal socket policy, including after offline.
            let wake = match (&state.interfaces, &paths) {
                (None, Some(paths)) => paths.is_empty(),
                (_, None) => state.offline(),
                _ => true,
            };
            if wake && !paths.as_ref().is_some_and(Vec::is_empty) {
                match build_http_client(&self.pool) {
                    Ok(http) => state.http = http,
                    Err(error) => {
                        failure = Some(error);
                        return false;
                    },
                }
            }
            state.interfaces = paths;
            wake
        });
        failure.map_or(Ok(changed), Err)
    }
}
