//! Watches: tell an orchestrator (Hermes) when a session needs it.
//!
//! A watch belongs to one session. Its watcher looks at the fleet state and
//! records a notification whenever a turn finished, input is needed, the
//! session ended or its box went away. State lives in the database
//! (`hub_hosts`, `hub_watches`, `hub_notifications`), so a restart resumes
//! where it stopped.
//!
//! Notification loop: watcher persists a boundary (exactly once per watch and
//! boundary) → deliverer POSTs it to the webhook → the woken Hermes turn acks
//! it → until then the deliverer replays it after `ack_timeout`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify};
use tokio::task::AbortHandle;

pub mod deliver;
pub mod store;
pub mod watcher;
pub mod webhook;

#[derive(Clone)]
pub struct Hub {
    /// HTTP client for webhook POSTs.
    pub client: reqwest::Client,
    /// Wakes the deliverer as soon as a notification is enqueued.
    pub delivery_wake: Arc<Notify>,
    tasks: Arc<Mutex<HashMap<String, AbortHandle>>>,
}

impl Default for Hub {
    fn default() -> Self {
        Self::new()
    }
}

impl Hub {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .pool_idle_timeout(Duration::from_secs(90))
            .user_agent(concat!("po-k/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("reqwest client");
        Self {
            client,
            delivery_wake: Arc::new(Notify::new()),
            tasks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Track a watcher task by watch id, aborting any previous task with the
    /// same id.
    pub async fn register_task(&self, id: &str, handle: AbortHandle) {
        if let Some(old) = self.tasks.lock().await.insert(id.to_string(), handle) {
            old.abort();
        }
    }

    pub async fn abort_task(&self, id: &str) -> bool {
        match self.tasks.lock().await.remove(id) {
            Some(h) => {
                h.abort();
                true
            }
            None => false,
        }
    }

    /// Stop every watcher (the server is shutting down).
    pub async fn abort_all(&self) {
        for (_, h) in self.tasks.lock().await.drain() {
            h.abort();
        }
    }

    pub async fn forget_task(&self, id: &str) {
        self.tasks.lock().await.remove(id);
    }

    pub async fn running_task_ids(&self) -> Vec<String> {
        self.tasks.lock().await.keys().cloned().collect()
    }
}
