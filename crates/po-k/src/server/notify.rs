//! Push notifications to people: a message to an [ntfy](https://ntfy.sh) topic
//! whenever a session stops, for whatever reason. It reaches a phone, and
//! works where browsers refuse notifications (plain http).
//!
//! Agents have watches ([`super::hub`]), which are signed, acknowledged and
//! repeated. This is the simple thing for humans: one POST with a title and a
//! line of text. A topic may be public, so it says which session stopped and
//! why, but nothing Claude or the user wrote.

use anyhow::{Context, Result};
use pok_proto::{SessionView, Status, UiFrame};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;

use super::fleet::Fleet;
use crate::defaults;

const TIMEOUT: Duration = Duration::from_secs(15);
const RETRY_AFTER: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(60)];

#[derive(Clone)]
struct Ntfy {
    url: reqwest::Url,
    http: reqwest::Client,
}

impl Ntfy {
    /// Deliver in the background; errors only end up in the log.
    fn push(&self, title: String, body: String) {
        let me = self.clone();
        tokio::spawn(async move {
            for wait in RETRY_AFTER.iter().map(Some).chain([None]) {
                let sent = me.http.post(me.url.clone()).header("title", &title).body(body.clone()).send().await;
                match sent.and_then(|r| r.error_for_status()) {
                    Ok(_) => return tracing::info!(%title, "notification sent"),
                    // The address may contain a password.
                    Err(e) => tracing::warn!(%title, error = %e.without_url(), retry_in = ?wait, "cannot send the notification"),
                }
                match wait {
                    Some(w) => tokio::time::sleep(*w).await,
                    None => return,
                }
            }
        });
    }
}

/// Start sending to `url`.
pub fn spawn(fleet: Fleet, url: &str) -> Result<tokio::task::JoinHandle<()>> {
    let url: reqwest::Url = url.parse().context("server.notify_url is not a URL")?;
    if !matches!(url.scheme(), "http" | "https") {
        anyhow::bail!("server.notify_url has to start with http:// or https://");
    }
    tracing::info!(host = url.host_str(), "sending a notification whenever a session stops");
    let http = reqwest::Client::builder().timeout(TIMEOUT).build()?;
    Ok(tokio::spawn(run(fleet, Ntfy { url, http })))
}

async fn run(fleet: Fleet, ntfy: Ntfy) {
    let mut news = fleet.subscribe();
    let by_id = |all: Vec<SessionView>| all.into_iter().map(|s| (s.info.session_id.clone(), s)).collect::<HashMap<_, _>>();
    let mut seen = by_id(fleet.sessions(None));
    let tell = |before: Option<&SessionView>, now: &SessionView| {
        if let Some(stopped) = before.and_then(|b| now.stopped_since(b)) {
            ntfy.push(stopped.headline(&now.info.name), format!("on {}", now.host));
        }
    };
    loop {
        match news.recv().await {
            Ok(b) => match &*b.frame {
                UiFrame::Session { session } => {
                    let before = seen.insert(session.info.session_id.clone(), (**session).clone());
                    tell(before.as_ref(), session);
                }
                UiFrame::SessionRemoved { sid } => {
                    seen.remove(sid);
                }
                UiFrame::Host { host } if !host.connected => {
                    let (fleet, ntfy, host) = (fleet.clone(), ntfy.clone(), host.info.host.clone());
                    tokio::spawn(async move {
                        tokio::time::sleep(defaults::CONNECTION_LOST_AFTER).await;
                        if let Some(body) = gone(&fleet, &host) {
                            ntfy.push(format!("{host} is not connected"), body);
                        }
                    });
                }
                _ => {}
            },
            Err(RecvError::Lagged(_)) => {
                let now = by_id(fleet.sessions(None));
                now.values().for_each(|s| tell(seen.get(&s.info.session_id), s));
                seen = now;
            }
            Err(RecvError::Closed) => return,
        }
    }
}

/// A box that stays away takes the work on it along. `None` when it is back,
/// or went away again only just now, or nothing was going on there.
fn gone(fleet: &Fleet, host: &str) -> Option<String> {
    // A hair less than the pause, so that the two clocks cannot disagree.
    fleet.offline_for(host).filter(|d| *d + Duration::from_secs(1) >= defaults::CONNECTION_LOST_AFTER)?;
    let working: Vec<String> = fleet.sessions(Some(host)).into_iter().filter(|s| s.status == Status::Working).map(|s| s.info.name).collect();
    (!working.is_empty()).then(|| format!("It was working on: {}", working.join(", ")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::http::test_support::{connect, report, test_state};
    use axum::http::HeaderMap;
    use tokio::sync::mpsc;

    /// A stand-in for ntfy: what it was sent, as `title | body`.
    async fn topic() -> (String, mpsc::UnboundedReceiver<String>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let app = axum::Router::new().route(
            "/topic",
            axum::routing::post(move |h: HeaderMap, body: String| async move {
                let _ = tx.send(format!("{} | {body}", h["title"].to_str().unwrap()));
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/topic", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await });
        (url, rx)
    }

    #[tokio::test]
    async fn every_stop_is_told_once() {
        let state = test_state().await;
        let c = connect(&state, "box", &["api"]).await;
        report(&state, &c, "box", "api", &["user_prompt", "stop"]).await;
        let (url, mut rx) = topic().await;
        spawn(state.fleet.clone(), &url).unwrap();
        tokio::task::yield_now().await;
        for (kinds, want) in [
            (&["prompt_queued", "user_prompt", "assistant_message", "turn_end", "stop"][..], "api is done | on box"),
            (&["user_prompt", "user_question"], "api has a question | on box"),
            (&["permission_decision", "turn_interrupted"], "api was cut off | on box"),
            (&["cc_exited"], "api has ended | on box"),
        ] {
            report(&state, &c, "box", "api", kinds).await;
            let got = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.expect(want).unwrap();
            assert_eq!(got, want);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err(), "what was over before is not news");
    }

    #[tokio::test]
    async fn bad_addresses_are_refused_at_startup() {
        let f = test_state().await.fleet;
        for bad in ["my-topic", "ftp://x/y", ""] {
            assert!(spawn(f.clone(), bad).is_err(), "{bad:?}");
        }
    }
}
