//! What the sessions have to tell the server, in order.
//!
//! Sessions never wait for the network: they note *that* something happened
//! and the link reads the details when it gets there. Without a connection
//! nothing is queued, because a new connection starts by comparing logs.

use pok_proto::Delta;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// Live text is dropped when the link is this far behind; the finished
/// message follows as an event anyway.
const MAX_QUEUE: usize = 2000;

#[derive(Debug, Clone, PartialEq)]
pub enum Up {
    /// The session's event log grew.
    Events(String),
    /// The session's details changed.
    Session(String),
    Delta(String, Delta),
    /// The box's details changed.
    Host,
}

#[derive(Clone, Default)]
pub struct Uplink(Arc<Inner>);

#[derive(Default)]
struct Inner {
    /// `None` while disconnected.
    queue: Mutex<Option<VecDeque<Up>>>,
    watched: Mutex<HashSet<String>>,
    /// The server accepted this connection.
    welcome: std::sync::atomic::AtomicBool,
    notify: Notify,
}

impl Uplink {
    pub fn connected(&self) {
        *self.0.queue.lock().unwrap() = Some(VecDeque::new());
        self.0.watched.lock().unwrap().clear();
    }

    pub fn welcomed(&self) {
        self.0.welcome.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Is there a connection the server accepted?
    pub fn is_up(&self) -> bool {
        self.0.welcome.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn disconnected(&self) {
        self.0.welcome.store(false, std::sync::atomic::Ordering::Relaxed);
        *self.0.queue.lock().unwrap() = None;
        self.0.watched.lock().unwrap().clear();
    }

    pub fn watch(&self, sid: &str, on: bool) {
        let mut w = self.0.watched.lock().unwrap();
        if on {
            w.insert(sid.into());
        } else {
            w.remove(sid);
        }
    }

    pub fn events(&self, sid: &str) {
        self.push(Up::Events(sid.into()));
    }

    pub fn session(&self, sid: &str) {
        self.push(Up::Session(sid.into()));
    }

    pub fn host(&self) {
        self.push(Up::Host);
    }

    pub fn delta(&self, sid: &str, delta: Delta) {
        if self.0.watched.lock().unwrap().contains(sid) {
            self.push(Up::Delta(sid.into(), delta));
        }
    }

    fn push(&self, up: Up) {
        if let Some(q) = self.0.queue.lock().unwrap().as_mut() {
            if matches!(up, Up::Delta(..)) && q.len() >= MAX_QUEUE {
                return;
            }
            // The link sends everything new at once; one mark is enough.
            if q.back() == Some(&up) && !matches!(up, Up::Delta(..)) {
                return;
            }
            q.push_back(up);
        }
        self.0.notify.notify_one();
    }

    /// Next thing to send. Cancel-safe.
    pub async fn next(&self) -> Up {
        loop {
            if let Some(up) = self.try_next() {
                return up;
            }
            self.0.notify.notified().await;
        }
    }

    pub fn try_next(&self) -> Option<Up> {
        self.0.queue.lock().unwrap().as_mut().and_then(VecDeque::pop_front)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn keeps_order_merges_marks_and_drops_unwatched_deltas() {
        let u = Uplink::default();
        u.events("lost"); // not connected
        u.connected();
        let text = |t: &str| Delta::Text { text: t.into() };
        u.delta("a", text("unwatched"));
        u.watch("a", true);
        u.events("a");
        u.events("a");
        u.delta("a", text("x"));
        u.delta("a", text("x"));
        u.events("a");
        assert_eq!(u.next().await, Up::Events("a".into()));
        assert_eq!(u.next().await, Up::Delta("a".into(), text("x")));
        assert_eq!(u.next().await, Up::Delta("a".into(), text("x")));
        assert_eq!(u.next().await, Up::Events("a".into()));
        let more = tokio::time::timeout(std::time::Duration::from_millis(20), u.next()).await;
        assert!(more.is_err());
    }
}
