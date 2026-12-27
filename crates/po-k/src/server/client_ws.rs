//! `GET /client`: the WebSocket boxes keep open. See `pok_proto` for the
//! frames and `client/link.rs` for the other end.

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::response::{IntoResponse, Response};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use futures::{SinkExt, StreamExt};
use pok_proto::{image_type, is_image_id, ClientFrame, ServerFrame, MAX_FRAME_BYTES, MAX_IMAGE_BYTES, PROTO_VERSION};
use sha2::{Digest, Sha256};
use std::time::Duration;

use super::AppState;
use crate::auth::ClientGrant;

const HELLO_TIMEOUT: Duration = Duration::from_secs(15);
const PING_EVERY: Duration = Duration::from_secs(15);
/// The client pings too, so this much silence means it is gone.
const DEAD_AFTER: Duration = Duration::from_secs(45);
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
/// On top of that, time for a large frame (files): slower than this many bytes
/// per second is not worth waiting for.
const SLOWEST: u64 = 100 * 1024;

/// Who the box is gets decided before the WebSocket is accepted, from the
/// request that asks for it.
pub async fn handler(State(state): State<AppState>, req: Request) -> Response {
    let (mut parts, _) = req.into_parts();
    let grant = match state.auth.client(&parts) {
        Ok(g) => g,
        Err(denied) => {
            tracing::warn!(error = %denied.error, "client not let in");
            return denied.into_response();
        }
    };
    let ws = match WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
        Ok(ws) => ws,
        Err(e) => return e.into_response(),
    };
    ws.max_message_size(MAX_FRAME_BYTES).max_frame_size(MAX_FRAME_BYTES).on_upgrade(move |ws| run(state, ws, grant))
}

fn text(frame: &ServerFrame) -> Message {
    Message::Text(serde_json::to_string(frame).expect("frame").into())
}

async fn run(state: AppState, mut ws: WebSocket, grant: ClientGrant) {
    let hello = match tokio::time::timeout(HELLO_TIMEOUT, ws.recv()).await {
        Ok(Some(Ok(Message::Text(t)))) => match serde_json::from_str(&t) {
            Ok(ClientFrame::Hello(h)) if h.proto == PROTO_VERSION => *h,
            Ok(ClientFrame::Hello(h)) => {
                let error = format!("protocol mismatch: server {PROTO_VERSION}, client {}; deploy the same build to both", h.proto);
                return refuse(ws, error).await;
            }
            _ => return refuse(ws, "expected a hello frame".into()).await,
        },
        _ => return,
    };
    let host = grant.host.clone().unwrap_or_else(|| hello.info.host.clone());
    let accepted = match state.fleet.connect_as(hello, &grant).await {
        Ok(a) => a,
        Err(error) => {
            tracing::warn!(%host, %error, "client refused");
            return refuse(ws, error).await;
        }
    };
    let conn = accepted.conn;
    let mut frames = accepted.frames;
    tracing::info!(%host, sessions = accepted.have.len(), "client connected");

    // Writing has its own task: a client busy sending a long replay must not
    // keep us from reading it.
    let (mut sink, mut stream) = ws.split();
    let (ack_tx, mut acks) = tokio::sync::mpsc::unbounded_channel::<ServerFrame>();
    let writer = tokio::spawn(async move {
        let mut ping = tokio::time::interval(PING_EVERY);
        loop {
            let msg = tokio::select! {
                f = frames.recv() => match f {
                    Some(f) => text(&f),
                    None => break, // a newer connection took over
                },
                Some(f) = acks.recv() => text(&f),
                _ = ping.tick() => Message::Ping(Default::default()),
            };
            let extra = match &msg {
                Message::Text(t) => Duration::from_secs(t.len() as u64 / SLOWEST),
                _ => Duration::ZERO,
            };
            match tokio::time::timeout(SEND_TIMEOUT + extra, sink.send(msg)).await {
                Ok(Ok(())) => {}
                _ => break,
            }
        }
        let _ = sink.close().await;
    });
    tokio::pin!(writer);

    let mut picture = Picture::default();
    let mut recheck = tokio::time::interval(state.client_recheck);
    recheck.tick().await;
    let why = loop {
        let m = tokio::select! {
            _ = &mut writer => break "writer ended".to_string(),
            _ = recheck.tick() => {
                if !state.auth.still_valid(&grant) {
                    // The writer may be busy; this goes past it.
                    let _ = ack_tx.send(ServerFrame::Refused { error: "this box is no longer let in".into() });
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    break "no longer let in".to_string();
                }
                continue;
            }
            m = tokio::time::timeout(DEAD_AFTER, stream.next()) => m,
        };
        let t = match m {
            Err(_) => break format!("silent for {} s", DEAD_AFTER.as_secs()),
            Ok(None) | Ok(Some(Ok(Message::Close(_)))) => break "closed".into(),
            Ok(Some(Err(e))) => break e.to_string(),
            Ok(Some(Ok(Message::Text(t)))) => t,
            Ok(Some(Ok(_))) => continue,
        };
        match serde_json::from_str(&t) {
            Err(e) => break format!("unreadable frame: {e}"),
            Ok(ClientFrame::Hello(_)) => break "second hello".into(),
            Ok(ClientFrame::Host { info }) => state.fleet.host_changed(&host, conn, *info).await,
            Ok(ClientFrame::Session { session }) => state.fleet.session_changed(&host, conn, *session).await,
            Ok(ClientFrame::Image { sid, id, offset, data, last }) => match picture.add(&sid, &id, offset, &data, last) {
                Err(why) => tracing::warn!(%host, sid, image = id, why, "picture refused"),
                Ok(None) => {}
                Ok(Some((media_type, bytes))) => {
                    if let Err(e) = state.fleet.save_image(&host, conn, &sid, &id, media_type, &bytes).await {
                        break format!("cannot store a picture: {e:#}");
                    }
                }
            },
            Ok(ClientFrame::Delta { sid, delta }) => state.fleet.delta(&host, sid, delta),
            Ok(ClientFrame::Reply { id, reply }) => state.fleet.replied(&host, conn, id, reply),
            Ok(ClientFrame::Events { sid, events }) => match state.fleet.ingest(&host, conn, &sid, events).await {
                Ok(None) => {}
                Ok(Some(seq)) => {
                    let _ = ack_tx.send(ServerFrame::Ack { sid, seq });
                }
                // Dropping the connection makes the client start over from
                // what is really stored.
                Err(e) => break format!("cannot store events: {e:#}"),
            },
        }
    };
    writer.abort();
    tracing::info!(%host, %why, "client disconnected");
    state.fleet.disconnected(&host, conn).await;
}

async fn refuse(mut ws: WebSocket, error: String) {
    let _ = ws.send(text(&ServerFrame::Refused { error })).await;
    let _ = ws.send(Message::Close(None)).await;
}

/// The picture whose parts are arriving: one at a time per connection.
#[derive(Default)]
struct Picture {
    sid: String,
    id: String,
    bytes: Vec<u8>,
}

impl Picture {
    /// Take a part. With the last one: the picture, if it is what its id
    /// says and a picture Claude sees. `Err` drops what arrived of it.
    fn add(&mut self, sid: &str, id: &str, offset: u64, data: &str, last: bool) -> Result<Option<(&'static str, Vec<u8>)>, &'static str> {
        if offset == 0 {
            *self = Picture { sid: sid.into(), id: id.into(), bytes: Vec::new() };
        } else if (self.sid.as_str(), self.id.as_str(), self.bytes.len() as u64) != (sid, id, offset) {
            return Err(self.reset("a part out of order"));
        }
        match STANDARD.decode(data) {
            Ok(b) if self.bytes.len() + b.len() <= MAX_IMAGE_BYTES => self.bytes.extend(b),
            Ok(_) => return Err(self.reset("too large")),
            Err(_) => return Err(self.reset("not base64")),
        }
        if !last {
            return Ok(None);
        }
        let bytes = std::mem::take(&mut self.bytes);
        self.reset("");
        let hash: String = Sha256::digest(&bytes).iter().map(|b| format!("{b:02x}")).collect();
        if !is_image_id(id) || hash != id {
            return Err("not what its id says");
        }
        let media_type = image_type(&bytes).ok_or("not a picture")?;
        Ok(Some((media_type, bytes)))
    }

    fn reset(&mut self, why: &'static str) -> &'static str {
        *self = Picture::default();
        why
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pictures_are_put_together_and_checked() {
        let png = [b"\x89PNG\r\n\x1a\n".as_slice(), &[7; 100]].concat();
        let id: String = Sha256::digest(&png).iter().map(|b| format!("{b:02x}")).collect();
        let b64 = |b: &[u8]| STANDARD.encode(b);
        let mut p = Picture::default();
        assert_eq!(p.add("s", &id, 0, &b64(&png[..60]), false), Ok(None));
        assert_eq!(p.add("s", &id, 60, &b64(&png[60..]), true), Ok(Some(("image/png", png.clone()))));
        assert_eq!(p.add("s", &id, 60, &b64(&png[60..]), true), Err("a part out of order"), "it is done");

        assert_eq!(p.add("s", &id, 0, &b64(&png[..60]), false), Ok(None));
        assert_eq!(p.add("s", &id, 50, &b64(&png[50..]), true), Err("a part out of order"));
        assert_eq!(p.add("s", &id, 0, &b64(&png[..60]), false), Ok(None));
        assert_eq!(p.add("other", &id, 60, &b64(&png[60..]), true), Err("a part out of order"));
        assert_eq!(p.add("s", &id, 0, "%%", true), Err("not base64"));

        assert_eq!(p.add("s", &id, 0, &b64(&png[..60]), true), Err("not what its id says"));
        assert_eq!(p.add("s", "../x", 0, &b64(&png), true), Err("not what its id says"));
        let svg = b"<svg/>";
        let svg_id: String = Sha256::digest(svg).iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(p.add("s", &svg_id, 0, &b64(svg), true), Err("not a picture"));
        assert_eq!(p.add("s", &id, 0, &b64(&vec![0; MAX_IMAGE_BYTES + 1]), false), Err("too large"));
    }
}
