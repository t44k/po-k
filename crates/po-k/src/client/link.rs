//! The connection to `po-k serve`: dial, introduce, replay what the server
//! lacks, then pass events up and commands down. Reconnects forever.

use anyhow::{Context, Result};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use futures::{SinkExt, StreamExt};
use pok_proto::{ClientFrame, Event, Hello, Reply, ServerFrame, CLIENT_WS_PATH, IMAGE_PART_BYTES, MAX_FRAME_BYTES, PROTO_VERSION};
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

use super::uplink::Up;
use super::{images, Client};
use crate::version;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const PING_EVERY: Duration = Duration::from_secs(15);
/// No traffic at all (not even a pong) for this long means the line is dead.
const DEAD_AFTER: Duration = Duration::from_secs(45);
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
/// On top of that, time for a large frame: slower than this many bytes per
/// second is not worth waiting for.
const SLOWEST: u64 = 100 * 1024;
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// Wait this long after a refusal that a retry will not fix by itself.
const REFUSED_BACKOFF: Duration = Duration::from_secs(60);
/// Events per frame, by count and by size.
const BATCH: usize = 200;
const BATCH_BYTES: usize = 1024 * 1024;

/// `po-k serve` did not let us in.
#[derive(Debug, thiserror::Error)]
#[error("{text}")]
struct Refused {
    text: String,
    /// Because it runs another version of po-k (or of the protocol).
    mismatch: bool,
}

/// Turn what a person types (`box`, `box:13658`, `http://…`, `wss://…/pok`)
/// into the WebSocket URL.
pub fn ws_url(server: &str) -> Result<String> {
    let s = server.trim().trim_end_matches('/');
    if s.is_empty() {
        anyhow::bail!("no server given");
    }
    let (scheme, rest) = match s.split_once("://") {
        Some(("ws" | "http", r)) => ("ws", r),
        Some(("wss" | "https", r)) => ("wss", r),
        Some((other, _)) => anyhow::bail!("unsupported scheme {other}:// in {server:?}; use ws:// or wss://"),
        None => ("ws", s),
    };
    let (authority, path) = match rest.find('/') {
        Some(i) => rest.split_at(i),
        None => (rest, ""),
    };
    // `[::1]:80` has its port after the bracket.
    let has_port = authority.rsplit(']').next().is_some_and(|t| t.contains(':'));
    let port = if has_port || scheme == "wss" { String::new() } else { format!(":{}", crate::defaults::PORT) };
    let path = path.strip_suffix(CLIENT_WS_PATH).unwrap_or(path);
    Ok(format!("{scheme}://{authority}{port}{path}{CLIENT_WS_PATH}"))
}

/// Stay connected until the future is dropped.
pub async fn run(client: Arc<Client>, url: String, token: String) {
    run_inner(client, url, token, false).await;
}

/// Like [`run`], but returns the server's words as soon as it turns this
/// client away for running another version of po-k. A program that can be
/// updated in place starts again, as the newer build.
pub async fn run_until_mismatch(client: Arc<Client>, url: String, token: String) -> String {
    run_inner(client, url, token, true).await.unwrap_or_default()
}

async fn run_inner(client: Arc<Client>, url: String, token: String, stop_on_mismatch: bool) -> Option<String> {
    let mut backoff = Duration::from_secs(1);
    loop {
        let started = Instant::now();
        let end = connect(&client, &url, &token).await;
        client.uplink.disconnected();
        // A connection that held for a while starts the backoff over.
        if started.elapsed() > DEAD_AFTER {
            backoff = Duration::from_secs(1);
        }
        let wait = match end {
            Ok(()) => {
                tracing::warn!(%url, "server closed the connection");
                backoff
            }
            Err(e) if e.is::<Refused>() => {
                tracing::error!(%url, error = %e, "the server refused this client");
                if let Some(r) = e.downcast_ref::<Refused>().filter(|r| r.mismatch && stop_on_mismatch) {
                    return Some(r.text.clone());
                }
                REFUSED_BACKOFF
            }
            Err(e) => {
                tracing::warn!(%url, error = %format!("{e:#}"), retry_in = ?backoff, "no connection to the server");
                backoff
            }
        };
        // Up to 25 % jitter, so a fleet does not come back in one instant.
        tokio::time::sleep(wait.mul_f64(1.0 + rand::random::<f64>() / 4.0)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// A TCP stream that knows when something last came in. A large frame can take
/// longer than [`DEAD_AFTER`], and counts only once it is complete; its bytes
/// show that the line is alive.
struct Heard {
    tcp: TcpStream,
    last: Arc<Mutex<Instant>>,
}

impl AsyncRead for Heard {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let r = Pin::new(&mut self.tcp).poll_read(cx, buf);
        if buf.filled().len() > before {
            *self.last.lock().unwrap() = Instant::now();
        }
        r
    }
}

impl AsyncWrite for Heard {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<Heard>>;

async fn dial(req: Request, last: Arc<Mutex<Instant>>) -> Result<Ws, WsError> {
    let uri = req.uri();
    let host = uri.host().unwrap_or_default().trim_matches(['[', ']']).to_string();
    let port = uri.port_u16().unwrap_or(if uri.scheme_str() == Some("wss") { 443 } else { 80 });
    let tcp = TcpStream::connect((host, port)).await.map_err(WsError::Io)?;
    // A prompt with files arrives as one frame.
    let limits = WebSocketConfig::default().max_message_size(Some(MAX_FRAME_BYTES)).max_frame_size(Some(MAX_FRAME_BYTES));
    Ok(tokio_tungstenite::client_async_tls_with_config(req, Heard { tcp, last }, Some(limits), None).await?.0)
}

async fn connect(client: &Arc<Client>, url: &str, token: &str) -> Result<()> {
    let mut req = url.into_client_request().with_context(|| format!("invalid server URL {url}"))?;
    req.headers_mut().insert("authorization", format!("Bearer {token}").parse().context("the token is not a valid header value")?);
    req.headers_mut().insert(version::HEADER, version::VERSION.parse().expect("version"));
    let last_heard = Arc::new(Mutex::new(Instant::now()));
    let ws = match tokio::time::timeout(CONNECT_TIMEOUT, dial(req, last_heard.clone())).await {
        Err(_) => anyhow::bail!("no answer within {} s", CONNECT_TIMEOUT.as_secs()),
        Ok(Err(WsError::Http(resp))) => {
            let status = resp.status();
            let body = resp.body().as_ref().map(|b| String::from_utf8_lossy(b).into_owned()).unwrap_or_default();
            let error = serde_json::from_str::<serde_json::Value>(&body).ok().and_then(|v| v["error"].as_str().map(str::to_string));
            let text = format!("HTTP {status}: {}", error.unwrap_or(body));
            if status.is_client_error() {
                return Err(Refused { text, mismatch: status == 409 }.into());
            }
            anyhow::bail!(text)
        }
        Ok(r) => r?,
    };
    let (mut tx, mut rx) = ws.split();

    // Collect changes from here on; what came before is in the Hello.
    client.uplink.connected();
    let hello = Hello { proto: PROTO_VERSION, instance: client.instance.clone(), info: client.info(), sessions: client.sessions() };
    send(&mut tx, &ClientFrame::Hello(Box::new(hello))).await?;

    let mut sent = Sent::default();
    let mut welcome = false;
    let (reply_tx, mut replies) = mpsc::unbounded_channel::<(u64, Reply)>();
    let mut ping = tokio::time::interval(PING_EVERY);
    loop {
        tokio::select! {
            m = rx.next() => {
                let text = match m {
                    None | Some(Ok(Message::Close(_))) => return Ok(()),
                    Some(Err(e)) => return Err(e.into()),
                    Some(Ok(Message::Text(t))) => t,
                    Some(Ok(_)) => continue,
                };
                match serde_json::from_str(&text).context("unreadable frame from the server")? {
                    ServerFrame::Refused { error } => {
                        let mismatch = error.starts_with("protocol mismatch");
                        return Err(Refused { text: error, mismatch }.into());
                    }
                    ServerFrame::Welcome { have } => {
                        welcome = true;
                        client.uplink.welcomed();
                        tracing::info!(%url, host = %client.info().host, sessions = client.sessions().len(), "connected");
                        sent.cursors = have.into_iter().collect();
                        for s in client.sessions() {
                            let sid = &s.session_id;
                            if let (Some(have), Some(shared)) = (sent.cursors.get(sid), client.shared(sid)) {
                                shared.log.lock().unwrap().skip_to(*have);
                                client.acked(sid, *have);
                            }
                            send_events(client, &mut tx, &mut sent, sid).await?;
                        }
                    }
                    ServerFrame::Ack { sid, seq } => client.acked(&sid, seq),
                    ServerFrame::Watch { sid, on } => client.uplink.watch(&sid, on),
                    ServerFrame::Command { id, command } => {
                        let answer = client.execute(command);
                        let reply_tx = reply_tx.clone();
                        tokio::spawn(async move {
                            let _ = reply_tx.send((id, answer.await));
                        });
                    }
                }
            }
            up = client.uplink.next(), if welcome => forward(client, &mut tx, &mut sent, up).await?,
            Some((id, reply)) = replies.recv() => {
                // What the command caused goes first: whoever sees the reply
                // can rely on finding its events.
                while let Some(up) = client.uplink.try_next() {
                    forward(client, &mut tx, &mut sent, up).await?;
                }
                send(&mut tx, &ClientFrame::Reply { id, reply }).await?;
            }
            _ = ping.tick() => {
                if last_heard.lock().unwrap().elapsed() > DEAD_AFTER {
                    anyhow::bail!("the server has been silent for {} s", DEAD_AFTER.as_secs());
                }
                tokio::time::timeout(SEND_TIMEOUT, tx.send(Message::Ping(Default::default()))).await.context("send timed out")??;
            }
        }
    }
}

type Tx = futures::stream::SplitSink<Ws, Message>;

/// What this connection has sent.
#[derive(Default)]
struct Sent {
    /// Per session: the last event.
    cursors: HashMap<String, i64>,
    /// `(sid, image id)`
    images: HashSet<(String, String)>,
}

async fn send(tx: &mut Tx, frame: &ClientFrame) -> Result<()> {
    let text = serde_json::to_string(frame)?;
    let timeout = SEND_TIMEOUT + Duration::from_secs(text.len() as u64 / SLOWEST);
    tokio::time::timeout(timeout, tx.send(Message::Text(text.into()))).await.context("send timed out")??;
    Ok(())
}

async fn forward(client: &Client, tx: &mut Tx, sent: &mut Sent, up: Up) -> Result<()> {
    match up {
        Up::Events(sid) => send_events(client, tx, sent, &sid).await,
        Up::Session(sid) => match client.shared(&sid) {
            Some(s) => {
                sent.cursors.entry(sid).or_insert(0);
                send(tx, &ClientFrame::Session { session: Box::new(s.info()) }).await
            }
            None => Ok(()),
        },
        Up::Delta(sid, delta) => send(tx, &ClientFrame::Delta { sid, delta }).await,
        Up::Host => send(tx, &ClientFrame::Host { info: Box::new(client.info()) }).await,
    }
}

/// Send everything after the session's cursor. Replay after a reconnect and
/// live events take this same path, so order and completeness do not depend
/// on when the connection dropped.
///
/// The server takes events only for sessions it has heard of, so one without
/// a cursor on this connection is introduced first. The pictures events refer
/// to go before them.
async fn send_events(client: &Client, tx: &mut Tx, sent: &mut Sent, sid: &str) -> Result<()> {
    let Some(shared) = client.shared(sid) else { return Ok(()) };
    if !sent.cursors.contains_key(sid) {
        send(tx, &ClientFrame::Session { session: Box::new(shared.info()) }).await?;
    }
    loop {
        let cursor = *sent.cursors.entry(sid.to_string()).or_insert(0);
        let events = shared.log.lock().unwrap().since(cursor, BATCH)?;
        if events.is_empty() {
            return Ok(());
        }
        for events in split_by_size(events) {
            for id in events.iter().flat_map(|e| images::ids(&e.payload)) {
                if sent.images.insert((sid.to_string(), id.clone())) {
                    send_image(tx, &shared.dir, sid, &id).await?;
                }
            }
            let last = events.last().map(|e| e.seq).unwrap_or(cursor);
            send(tx, &ClientFrame::Events { sid: sid.into(), events }).await?;
            sent.cursors.insert(sid.to_string(), last);
        }
    }
}

async fn send_image(tx: &mut Tx, dir: &std::path::Path, sid: &str, id: &str) -> Result<()> {
    let Some(bytes) = images::read(dir, id) else {
        tracing::warn!(sid, image = id, "a picture of the conversation is missing");
        return Ok(());
    };
    for (offset, part, last) in parts(&bytes) {
        let frame = ClientFrame::Image { sid: sid.into(), id: id.into(), offset, data: STANDARD.encode(part), last };
        send(tx, &frame).await?;
    }
    Ok(())
}

/// `(offset, bytes, last)`
fn parts(bytes: &[u8]) -> impl Iterator<Item = (u64, &[u8], bool)> {
    let n = bytes.len().div_ceil(IMAGE_PART_BYTES).max(1);
    (0..n).map(move |i| {
        let start = i * IMAGE_PART_BYTES;
        (start as u64, &bytes[start..(start + IMAGE_PART_BYTES).min(bytes.len())], i + 1 == n)
    })
}

fn split_by_size(events: Vec<Event>) -> Vec<Vec<Event>> {
    let mut out: Vec<Vec<Event>> = Vec::new();
    let mut size = 0;
    for e in events {
        let n = e.payload.to_string().len();
        if out.is_empty() || size + n > BATCH_BYTES {
            out.push(Vec::new());
            size = 0;
        }
        size += n;
        out.last_mut().expect("pushed").push(e);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn server_addresses_people_type() {
        for (input, url) in [
            ("box", "ws://box:13658/client"),
            ("box:80", "ws://box:80/client"),
            ("http://box:13658/", "ws://box:13658/client"),
            ("ws://127.0.0.1:7000", "ws://127.0.0.1:7000/client"),
            ("https://pok.example.com", "wss://pok.example.com/client"),
            ("wss://example.com/pok/", "wss://example.com/pok/client"),
            ("wss://example.com/pok/client", "wss://example.com/pok/client"),
            ("[::1]", "ws://[::1]:13658/client"),
            ("[::1]:99", "ws://[::1]:99/client"),
        ] {
            assert_eq!(ws_url(input).unwrap(), url, "{input}");
        }
        assert!(ws_url("ftp://x").is_err());
        assert!(ws_url("  ").is_err());
    }

    #[test]
    fn pictures_travel_in_parts() {
        let bytes: Vec<u8> = (0..IMAGE_PART_BYTES * 2 + 5).map(|i| i as u8).collect();
        let p: Vec<_> = parts(&bytes).collect();
        assert_eq!(p.iter().map(|(o, b, l)| (*o, b.len(), *l)).collect::<Vec<_>>(), [
            (0, IMAGE_PART_BYTES, false),
            (IMAGE_PART_BYTES as u64, IMAGE_PART_BYTES, false),
            (2 * IMAGE_PART_BYTES as u64, 5, true),
        ]);
        assert_eq!(p.iter().flat_map(|(_, b, _)| b.iter().copied()).collect::<Vec<_>>(), bytes);
        assert_eq!(parts(b"small").map(|(o, b, l)| (o, b.len(), l)).collect::<Vec<_>>(), [(0, 5, true)]);
        assert_eq!(parts(&[0; IMAGE_PART_BYTES]).count(), 1);
    }

    #[test]
    fn big_events_travel_in_their_own_frames() {
        let ev = |seq, n: usize| Event { seq, ts: String::new(), kind: "k".into(), payload: json!("x".repeat(n)) };
        let parts = split_by_size(vec![ev(1, 10), ev(2, BATCH_BYTES), ev(3, 10), ev(4, 10)]);
        assert_eq!(parts.iter().map(|p| p.iter().map(|e| e.seq).collect::<Vec<_>>()).collect::<Vec<_>>(), [vec![1], vec![2], vec![3, 4]]);
    }
}
