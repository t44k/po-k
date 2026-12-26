//! `GET /client`: the WebSocket boxes keep open. See `pok_proto` for the
//! frames and `client/link.rs` for the other end.

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::response::{IntoResponse, Response};
use futures::{SinkExt, StreamExt};
use pok_proto::{ClientFrame, ServerFrame, MAX_FRAME_BYTES, PROTO_VERSION};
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
