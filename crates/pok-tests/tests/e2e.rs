//! The whole thing: a real server and a real client in this process, talking
//! over a real WebSocket, with `fake-claude` child processes.

use axum::extract::State;
use axum::routing::post;
use futures::{SinkExt, StreamExt};
use po_k::auth::Token;
use po_k::client::{link, Client, Options};
use po_k::config::Config;
use po_k::server::{db, http, AppState};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const TOKEN: &str = "test-token";

/// Cut-off for anything that should happen promptly.
const SOON: Duration = Duration::from_secs(20);

struct Server {
    addr: SocketAddr,
    db: PathBuf,
    state: AppState,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(db: &Path, addr: &str) -> Server {
        let state = AppState::new(Token::new(TOKEN), Config::default(), db::open(db).await.unwrap()).await.unwrap();
        state.start_background().await;
        let listener = TcpListener::bind(addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = http::router(state.clone()).into_make_service_with_connect_info::<SocketAddr>();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Server { addr, db: db.into(), state, task }
    }
}

/// A TCP relay in front of the server whose connections can be cut.
struct Relay {
    addr: SocketAddr,
    conns: Arc<Mutex<Vec<JoinHandle<()>>>>,
    target: Arc<Mutex<Option<SocketAddr>>>,
    accept: JoinHandle<()>,
}

impl Relay {
    async fn start(to: SocketAddr) -> Relay {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let conns: Arc<Mutex<Vec<JoinHandle<()>>>> = Default::default();
        let target = Arc::new(Mutex::new(Some(to)));
        let (c, t) = (conns.clone(), target.clone());
        let accept = tokio::spawn(async move {
            while let Ok((mut a, _)) = listener.accept().await {
                let Some(to) = *t.lock().unwrap() else { continue };
                c.lock().unwrap().push(tokio::spawn(async move {
                    if let Ok(mut b) = TcpStream::connect(to).await {
                        let _ = tokio::io::copy_bidirectional(&mut a, &mut b).await;
                    }
                }));
            }
        });
        Relay { addr, conns, target, accept }
    }

    /// Cut every connection and refuse new ones.
    fn cut(&self) {
        *self.target.lock().unwrap() = None;
        self.conns.lock().unwrap().drain(..).for_each(|c| c.abort());
    }

    fn restore(&self, to: SocketAddr) {
        *self.target.lock().unwrap() = Some(to);
    }
}

struct Box_ {
    client: Arc<Client>,
    link: JoinHandle<()>,
    probe: JoinHandle<()>,
}

impl Box_ {
    async fn start(state_dir: &Path, server: SocketAddr) -> Box_ {
        Self::named("box", state_dir, server).await
    }

    async fn named(host: &str, state_dir: &Path, server: SocketAddr) -> Box_ {
        // A child process that another test is just forking holds our lock
        // file for a moment.
        let client = eventually("the state directory", || async {
            Client::open(Options { host: host.into(), state_dir: state_dir.into(), claude: env!("CARGO_BIN_EXE_fake-claude").into() }).ok()
        })
        .await;
        let c = client.clone();
        let probe = tokio::spawn(async move { c.probe().await });
        let link = tokio::spawn(link::run(client.clone(), link::ws_url(&server.to_string()).unwrap(), TOKEN.into()));
        Box_ { client, link, probe }
    }

    /// What `po-k` does on SIGTERM.
    async fn stop(self) {
        for task in [self.link, self.probe] {
            task.abort();
            let _ = task.await; // it holds the client, which holds the lock
        }
        self.client.shutdown().await;
    }
}

struct World {
    dir: tempfile::TempDir,
    server: Server,
    box_: Box_,
    http: reqwest::Client,
}

impl World {
    async fn new() -> World {
        // RUST_LOG=po_k=debug shows both sides of a failing test.
        let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).with_test_writer().try_init();
        let dir = tempfile::tempdir().unwrap();
        let server = Server::start(&dir.path().join("server.db"), "127.0.0.1:0").await;
        let box_ = Box_::start(&dir.path().join("state"), server.addr).await;
        let w = World { dir, server, box_, http: reqwest::Client::new() };
        w.until_connected(true).await;
        w
    }

    fn cwd(&self) -> String {
        self.dir.path().join("work").display().to_string()
    }

    async fn call(&self, method: &str, path: &str, body: Value) -> (u16, Value) {
        let url = format!("http://{}{path}", self.server.addr);
        let req = self.http.request(method.parse().unwrap(), url).bearer_auth(TOKEN).body(body.to_string());
        let r = req.send().await.unwrap();
        (r.status().as_u16(), r.json().await.unwrap_or(Value::Null))
    }

    /// `(status, content type, body)`, with the token or a dashboard cookie.
    async fn raw(&self, path: &str, cookie: Option<&str>) -> (u16, String, Vec<u8>) {
        let mut req = self.http.get(format!("http://{}{path}", self.server.addr));
        req = match cookie {
            Some(c) => req.header("cookie", c),
            None => req.bearer_auth(TOKEN),
        };
        let r = req.send().await.unwrap();
        let kind = r.headers().get("content-type").map(|v| v.to_str().unwrap().to_string()).unwrap_or_default();
        (r.status().as_u16(), kind, r.bytes().await.unwrap().to_vec())
    }

    async fn get(&self, path: &str) -> Value {
        let (s, v) = self.call("GET", path, Value::Null).await;
        assert_eq!(s, 200, "GET {path}: {v}");
        v
    }

    async fn until_connected(&self, want: bool) {
        eventually("connection state", || async {
            let (_, v) = self.call("GET", "/hosts", Value::Null).await;
            (v[0]["connected"] == json!(want)).then_some(())
        })
        .await
    }

    async fn create(&self, extra: Value) -> String {
        let mut body = json!({ "cwd": self.cwd(), "model": "haiku" });
        body.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        let (s, v) = self.call("POST", "/hosts/box/sessions", body).await;
        assert_eq!(s, 201, "{v}");
        v["session_id"].as_str().unwrap().into()
    }

    /// Send a prompt; returns the cursor for `wait`.
    async fn send(&self, sid: &str, text: &str) -> i64 {
        let (s, v) = self.call("POST", &format!("/sessions/{sid}/messages"), json!({ "text": text })).await;
        assert_eq!(s, 200, "{v}");
        v["cursor"].as_i64().unwrap()
    }

    async fn wait(&self, sid: &str, since: i64, status: &str) -> Value {
        let v = self.get(&format!("/sessions/{sid}/wait?since={since}&timeout=20")).await;
        assert_eq!(v["status"], status, "{v}\n{:#?}", self.kinds(sid).await);
        assert!(v.get("timed_out").is_none(), "{v}");
        v
    }

    async fn ask(&self, sid: &str, text: &str) -> String {
        let cursor = self.send(sid, text).await;
        self.wait(sid, cursor, "idle").await;
        self.last(sid, "stop").await["last_assistant_message"].as_str().unwrap_or_default().to_string()
    }

    async fn events(&self, sid: &str) -> Vec<Value> {
        self.get(&format!("/sessions/{sid}/events?offset=0&size=1000&wait=0")).await["events"].as_array().unwrap().clone()
    }

    async fn kinds(&self, sid: &str) -> Vec<String> {
        self.events(sid).await.iter().map(|e| e["kind"].as_str().unwrap().to_string()).collect()
    }

    async fn last(&self, sid: &str, kind: &str) -> Value {
        self.events(sid).await.into_iter().rev().find(|e| e["kind"] == kind).unwrap_or_else(|| panic!("no {kind}"))
    }

    async fn restart_box(self) -> World {
        let World { dir, server, box_, http } = self;
        box_.stop().await;
        let box_ = Box_::start(&dir.path().join("state"), server.addr).await;
        let w = World { dir, server, box_, http };
        eventually("the new client", || async { w.box_.client.uplink.is_up().then_some(()) }).await;
        w
    }
}

async fn eventually<T, F: std::future::Future<Output = Option<T>>>(what: &str, mut f: impl FnMut() -> F) -> T {
    let end = tokio::time::Instant::now() + SOON;
    loop {
        if let Some(v) = f().await {
            return v;
        }
        assert!(tokio::time::Instant::now() < end, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

fn assert_gapless(events: &[Value]) {
    let seqs: Vec<i64> = events.iter().map(|e| e["seq"].as_i64().unwrap()).collect();
    assert_eq!(seqs, (1..=seqs.len() as i64).collect::<Vec<_>>(), "events must be complete and unique");
}

#[tokio::test(flavor = "multi_thread")]
async fn create_prompt_and_read_the_answer() {
    let w = World::new().await;
    let (s, v) = w.call("POST", "/hosts/box/sessions", json!({ "cwd": w.cwd(), "model": "haiku", "prompt": "echo hello there" })).await;
    assert_eq!(s, 201, "{v}");
    let sid = v["session_id"].as_str().unwrap();
    assert_eq!((v["name"].as_str(), v["host"].as_str(), v["running"].as_bool()), (Some("work"), Some("box"), Some(true)));
    let st = w.wait(sid, v["cursor"].as_i64().unwrap(), "idle").await;
    assert_eq!(st["deciding_event"]["kind"], "stop");
    assert_eq!(
        w.kinds(sid).await,
        ["cc_started", "prompt_queued", "cc_init", "user_prompt", "assistant_message", "turn_end", "stop"]
    );
    assert_eq!(w.last(sid, "stop").await["last_assistant_message"], "hello there");
    let page = w.get(&format!("/hosts/box/sessions/{sid}/messages?offset=-1&size=10&wait=0")).await;
    assert_eq!(page["messages"].as_array().unwrap().len(), 3);
    assert_eq!(w.ask(sid, "echo again").await, "again");
    let cost = w.get(&format!("/sessions/{sid}/cost")).await;
    assert!((cost["total_cost_usd"].as_f64().unwrap() - 0.02).abs() < 1e-9, "running total, not a sum of totals: {cost}");
    let caps = w.get(&format!("/sessions/{sid}/capabilities")).await;
    assert_eq!(caps["capabilities"]["tools"], json!(["Bash"]));

    // Second session with the same name: refused, and it says which one.
    let (s, v) = w.call("POST", "/hosts/box/sessions", json!({ "cwd": w.cwd() })).await;
    assert_eq!((s, v["session_id"].as_str()), (409, Some(sid)));

    // The box describes itself, without saying whose login it is.
    let hosts = eventually("the probe", || async { Some(w.get("/hosts").await).filter(|h| h[0]["claude_version"].is_string()) }).await;
    assert_eq!((hosts[0]["claude_version"].as_str(), hosts[0]["models"][0]["value"].as_str()), (Some("0.0.0-fake"), Some("haiku")));
    assert!(!hosts.to_string().contains("private@example.com"));
    assert!(w.get("/hosts/box/profiles").await["profiles"].as_array().unwrap().iter().any(|p| p["name"] == "research"));
    let dirs = w.get(&format!("/hosts/box/dirs?path={}", w.dir.path().display())).await;
    assert!(dirs["dirs"].as_array().unwrap().contains(&json!("work")));

    let (s, _) = w.call("DELETE", &format!("/sessions/{sid}"), Value::Null).await;
    assert_eq!(s, 200);
    assert_eq!(w.get(&format!("/sessions/{sid}/status")).await["status"], "ended");
    eventually("the box to forget it", || async {
        let left = std::fs::read_dir(w.dir.path().join("state/sessions")).unwrap().count();
        (left == 0).then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_that_cannot_start_says_why() {
    let w = World::new().await;
    let (s, v) = w.call("POST", "/hosts/box/sessions", json!({ "cwd": w.cwd(), "plugins": ["/not/there"] })).await;
    assert_eq!(s, 400, "{v}");
    assert!(v["error"].as_str().unwrap().contains("/not/there"));
    // The process itself fails: its stderr is the answer.
    let dir = w.dir.path().join("work/.fake-claude");
    std::fs::create_dir_all(&dir).unwrap();
    let (s, v) = w.call("POST", "/hosts/box/sessions", json!({ "cwd": "/proc/nope" })).await;
    assert_eq!(s, 400, "{v}");
    assert_eq!(w.get("/sessions").await, json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn permissions_and_questions() {
    let w = World::new().await;
    let sid = w.create(json!({ "permission_mode": "default" })).await;
    let answer = |rid: &Value, body: Value| {
        let path = format!("/sessions/{sid}/permission_requests/{}", rid.as_str().unwrap());
        let w = &w;
        async move { w.call("POST", &path, body).await }
    };

    let cursor = w.send(&sid, "permission").await;
    let st = w.wait(&sid, cursor, "awaiting_input").await;
    let d = &st["deciding_event"];
    assert_eq!((d["kind"].as_str(), d["payload"]["tool"].as_str()), (Some("permission_request"), Some("Bash")));
    let rid = &d["payload"]["request_id"];
    assert_eq!(answer(rid, json!({ "behavior": "maybe" })).await.0, 400);
    assert_eq!(answer(rid, json!({ "behavior": "allow", "remember": true })).await.0, 200);
    assert_eq!(answer(rid, json!({ "behavior": "allow" })).await.0, 404, "answered once only");
    w.wait(&sid, st["boundary_cursor"].as_i64().unwrap(), "idle").await;
    assert_eq!(w.last(&sid, "stop").await["last_assistant_message"], "allow - updates=true");

    let cursor = w.send(&sid, "permission").await;
    let st = w.wait(&sid, cursor, "awaiting_input").await;
    answer(&st["deciding_event"]["payload"]["request_id"], json!({ "behavior": "deny", "message": "too risky" })).await;
    w.wait(&sid, st["boundary_cursor"].as_i64().unwrap(), "idle").await;
    assert_eq!(w.last(&sid, "stop").await["last_assistant_message"], "deny too risky updates=false");

    let cursor = w.send(&sid, "question").await;
    let st = w.wait(&sid, cursor, "awaiting_input").await;
    assert_eq!(st["deciding_event"]["payload"]["questions"][0]["options"][1]["label"], "Coffee");
    let rid = &st["deciding_event"]["payload"]["request_id"];
    assert_eq!(answer(rid, json!({ "behavior": "allow" })).await.0, 400, "a question needs answers");
    answer(rid, json!({ "behavior": "allow", "answers": { "Tea or coffee?": "Coffee" } })).await;
    w.wait(&sid, st["boundary_cursor"].as_i64().unwrap(), "idle").await;
    assert_eq!(w.last(&sid, "stop").await["last_assistant_message"], "picked Coffee");

    // A plain message answers an open question.
    let cursor = w.send(&sid, "question").await;
    w.wait(&sid, cursor, "awaiting_input").await;
    let cursor = w.send(&sid, "water, please").await;
    w.wait(&sid, cursor, "idle").await;
    assert_eq!(w.last(&sid, "stop").await["last_assistant_message"], "picked water, please");
    assert_eq!(w.get(&format!("/sessions/{sid}/status")).await["open_requests"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn unanswered_requests_can_time_out() {
    let w = World::new().await;
    let sid = w.create(json!({ "permission_timeout_secs": 1 })).await;
    let cursor = w.send(&sid, "permission").await;
    let st = w.wait(&sid, cursor, "awaiting_input").await;
    w.wait(&sid, st["boundary_cursor"].as_i64().unwrap(), "idle").await;
    assert_eq!(w.last(&sid, "permission_decision").await["behavior"], "deny");
    assert!(w.last(&sid, "stop").await["last_assistant_message"].as_str().unwrap().starts_with("deny "));
}

#[tokio::test(flavor = "multi_thread")]
async fn interrupt_clear_and_settings() {
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    let cursor = w.send(&sid, "sleep 30000").await;
    eventually("the tool call", || async { w.kinds(&sid).await.contains(&"tool_use".to_string()).then_some(()) }).await;
    assert_eq!(w.call("POST", &format!("/sessions/{sid}/interrupt"), json!({})).await.0, 200);
    w.wait(&sid, cursor, "idle").await;
    let stop = w.last(&sid, "stop").await;
    assert_eq!((stop["interrupted"].as_bool(), stop.get("is_error")), (Some(true), None));

    w.ask(&sid, "remember walnut").await;
    let before = w.get(&format!("/sessions/{sid}")).await;
    assert_eq!(w.call("POST", &format!("/sessions/{sid}/model"), json!({ "model": "opus" })).await.0, 200);
    assert_eq!(w.call("POST", &format!("/sessions/{sid}/permission_mode"), json!({ "mode": "plan" })).await.0, 200);
    assert_eq!(w.call("POST", &format!("/sessions/{sid}/permission_mode"), json!({ "mode": "yolo" })).await.0, 400);
    w.ask(&sid, "echo x").await;
    assert_eq!(w.last(&sid, "cc_init").await["model"], "opus");

    assert_eq!(w.call("POST", &format!("/sessions/{sid}/clear"), json!({})).await.0, 200);
    assert_eq!(w.ask(&sid, "recall").await, "nothing");
    let after = w.get(&format!("/sessions/{sid}")).await;
    assert_ne!(before["cc_session_id"], after["cc_session_id"]);
    assert_eq!((after["model"].as_str(), after["permission_mode"].as_str()), (Some("opus"), Some("plan")), "settings outlive the process");
    assert!(after["cost_usd"].as_f64().unwrap() > before["cost_usd"].as_f64().unwrap());
    let args = w.ask(&sid, "args").await;
    assert!(args.contains("--model opus") && args.contains("--permission-mode plan"), "{args}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_turn_is_visible() {
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    let cursor = w.send(&sid, "fail").await;
    let st = w.wait(&sid, cursor, "idle").await;
    assert_eq!(st["deciding_event"]["is_error"], true);
    assert!(st["deciding_event"]["error"].as_str().unwrap().contains("529"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_background_task_wakes_the_session() {
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    let cursor = w.send(&sid, "background").await;
    let first = w.wait(&sid, cursor, "idle").await["boundary_cursor"].as_i64().unwrap();
    w.wait(&sid, first, "idle").await;
    assert_eq!(w.last(&sid, "turn_start").await["reason"], "build finished");
    assert_eq!(w.last(&sid, "stop").await["last_assistant_message"], "the build is done");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crash_is_reported_and_the_session_goes_on() {
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    w.ask(&sid, "remember walnut").await;
    let cursor = w.send(&sid, "crash").await;
    let st = w.wait(&sid, cursor, "awaiting_input").await;
    assert_eq!(st["deciding_event"]["kind"], "turn_interrupted");
    assert!(st["deciding_event"]["payload"]["reason"].as_str().unwrap().contains("crashed on request"), "{st}");
    assert_eq!(w.get(&format!("/sessions/{sid}")).await["running"], false);
    assert_eq!(w.ask(&sid, "recall").await, "walnut", "the next prompt resumes the conversation");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_client_resumes_its_sessions() {
    let w = World::new().await;
    let idle = w.create(json!({ "name": "idle" })).await;
    w.ask(&idle, "remember walnut").await;
    let busy = w.create(json!({ "name": "busy" })).await;
    let cursor = w.send(&busy, "sleep 30000").await;
    eventually("the tool call", || async { w.kinds(&busy).await.contains(&"tool_use".to_string()).then_some(()) }).await;
    let waiting = w.create(json!({ "name": "waiting" })).await;
    let c2 = w.send(&waiting, "permission").await;
    w.wait(&waiting, c2, "awaiting_input").await;

    let w = w.restart_box().await;
    // Cut off in the middle: somebody has to know.
    let st = w.wait(&busy, cursor, "awaiting_input").await;
    assert_eq!(st["deciding_event"]["kind"], "turn_interrupted");
    let st = eventually("the void request", || async {
        Some(w.get(&format!("/sessions/{waiting}/status")).await).filter(|s| s["deciding_event"]["kind"] == "turn_interrupted")
    })
    .await;
    assert_eq!(st["open_requests"], json!([]), "a request of a dead process cannot be answered");

    let s = w.get(&format!("/sessions/{idle}")).await;
    assert_eq!((s["status"].as_str(), s["running"].as_bool()), (Some("idle"), Some(false)));
    assert_eq!(w.ask(&idle, "recall").await, "walnut");
    assert!(w.kinds(&idle).await.contains(&"cc_recovered".to_string()));
    for sid in [&idle, &busy, &waiting] {
        assert_gapless(&w.events(sid).await);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_lost_or_doubled_when_the_connection_drops() {
    let mut w = World::new().await;
    // Put a relay between the two.
    let relay = Relay::start(w.server.addr).await;
    w.box_.stop().await;
    w.box_ = Box_::start(&w.dir.path().join("state"), relay.addr).await;
    eventually("the client behind the relay", || async { w.box_.client.uplink.is_up().then_some(()) }).await;

    let sid = w.create(json!({})).await;
    w.send(&sid, "sleep 1500").await;
    for i in 0..5 {
        w.send(&sid, &format!("echo queued {i}")).await;
    }
    relay.cut();
    w.until_connected(false).await;
    let (s, v) = w.call("POST", &format!("/sessions/{sid}/messages"), json!({ "text": "x" })).await;
    assert_eq!(s, 502, "{v}");
    // Claude works on through the outage.
    let shared = w.box_.client.shared(&sid).unwrap();
    eventually("the work to finish", || async { (!shared.log.lock().unwrap().status().in_turn()).then_some(()) }).await;
    assert!(!w.kinds(&sid).await.contains(&"stop".to_string()), "the server cannot know yet");
    relay.restore(w.server.addr);

    eventually("the replay", || async { w.kinds(&sid).await.contains(&"stop".to_string()).then_some(()) }).await;
    let events = w.events(&sid).await;
    assert_gapless(&events);
    let said: Vec<&str> = events.iter().filter(|e| e["kind"] == "assistant_message").map(|e| e["text"].as_str().unwrap()).collect();
    assert_eq!(said, ["slept", "queued 0", "queued 1", "queued 2", "queued 3", "queued 4"]);

    // The same when the server itself restarts.
    let (db, addr) = (w.server.db.clone(), w.server.addr);
    relay.cut();
    w.server.task.abort();
    let _ = (&mut w.server.task).await;
    w.server = Server::start(&db, "127.0.0.1:0").await;
    assert_ne!(w.server.addr, addr);
    relay.restore(w.server.addr);
    w.until_connected(true).await;
    assert_eq!(w.ask(&sid, "echo after").await, "after");
    assert_gapless(&w.events(&sid).await);
    relay.accept.abort();
}

/// Collects webhook posts.
async fn webhook() -> (String, Arc<Mutex<Vec<Value>>>) {
    let got: Arc<Mutex<Vec<Value>>> = Default::default();
    let app = axum::Router::new()
        .route(
            "/hook",
            post(|State(g): State<Arc<Mutex<Vec<Value>>>>, body: String| async move {
                g.lock().unwrap().push(serde_json::from_str(&body).unwrap());
                "{}"
            }),
        )
        .with_state(got.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, got)
}

#[tokio::test(flavor = "multi_thread")]
async fn queued_prompts_give_one_finished_webhook() {
    let w = World::new().await;
    let (url, got) = webhook().await;
    let secret = w.dir.path().join("secret");
    std::fs::write(&secret, "s").unwrap();
    let wake = json!({ "wake": true, "webhook": { "url": url, "secret_file": secret }, "meta": { "unrouted": true, "chat_id": "c" } });
    let (s, v) = w.call("POST", "/hosts/box/sessions", {
        let mut b = json!({ "cwd": w.cwd() });
        b.as_object_mut().unwrap().extend(wake.as_object().unwrap().clone());
        b
    })
    .await;
    assert_eq!(s, 201, "{v}");
    assert!(v["watch"]["id"].is_string(), "{v}");
    let sid = v["session_id"].as_str().unwrap();
    let cursor = w.send(sid, "sleep 400").await;
    w.send(sid, "echo one").await;
    w.send(sid, "echo two").await;
    w.wait(sid, cursor, "idle").await;
    eventually("the webhook", || async { (!got.lock().unwrap().is_empty()).then_some(()) }).await;

    let cursor = w.send(sid, "question").await;
    w.wait(sid, cursor, "awaiting_input").await;
    eventually("the second webhook", || async { (got.lock().unwrap().len() >= 2).then_some(()) }).await;
    w.call("DELETE", &format!("/sessions/{sid}"), Value::Null).await;
    eventually("the third webhook", || async { (got.lock().unwrap().len() >= 3).then_some(()) }).await;

    let got = got.lock().unwrap().clone();
    let events: Vec<&str> = got.iter().map(|g| g["event"].as_str().unwrap()).collect();
    assert_eq!(events, ["finished", "needs_input", "ended"]);
    assert_eq!((got[0]["host"].as_str(), got[0]["origin"]["chat_id"].as_str()), (Some("box"), Some("c")));
    assert!(!got[0].to_string().contains("two"), "webhooks carry no transcript text");
}

#[tokio::test(flavor = "multi_thread")]
async fn autopilot_runs_its_rounds_and_survives_a_restart() {
    let w = World::new().await;
    let autopilot = |rounds: u32, prompt: &str| json!({ "autopilot": { "max_rounds": rounds, "pause_secs": 0, "done_marker": "ALL DONE", "continue_prompt": prompt } });
    let sid = w.create(autopilot(3, "echo round {round}")).await;
    assert_eq!(w.ask(&sid, "echo start").await, "round 3");
    let kinds = w.kinds(&sid).await;
    let count = |k: &str| kinds.iter().filter(|x| *x == k).count();
    assert_eq!((count("autopilot_round"), count("autopilot_done"), count("stop")), (2, 1, 1));
    assert_eq!(w.last(&sid, "autopilot_done").await["reason"], "max_rounds");
    assert_eq!(w.last(&sid, "user_prompt").await["source"], "autopilot");
    // The run is over; the session is an ordinary one now.
    assert_eq!(w.ask(&sid, "echo plain").await, "plain");

    let mut body = autopilot(9, "echo ALL DONE");
    body["name"] = json!("marker");
    let sid = w.create(body).await;
    w.ask(&sid, "echo start").await;
    assert_eq!(w.last(&sid, "autopilot_done").await["reason"], "done_marker");

    let mut body = autopilot(9, "echo ALL DONE");
    body["name"] = json!("restart");
    let sid = w.create(body).await;
    let cursor = w.send(&sid, "sleep 30000").await;
    eventually("the tool call", || async { w.kinds(&sid).await.contains(&"tool_use".to_string()).then_some(()) }).await;
    let w = w.restart_box().await;
    w.wait(&sid, cursor, "idle").await;
    assert_eq!(w.last(&sid, "autopilot_done").await["reason"], "done_marker");
    assert!(!w.kinds(&sid).await.contains(&"turn_interrupted".to_string()), "nobody needs to be told");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_dashboard_sees_live_text_and_can_answer() {
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    let origin = format!("http://{}", w.server.addr);
    let login = w.http.post(format!("{origin}/ui/login")).header("origin", &origin).body(json!({ "token": TOKEN }).to_string()).send().await.unwrap();
    let cookie = login.headers()["set-cookie"].to_str().unwrap().split(';').next().unwrap().to_string();

    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};
    let dial = |origin: String, cookie: String| {
        let mut req = format!("ws://{}/ui/ws", w.server.addr).into_client_request().unwrap();
        req.headers_mut().insert("origin", origin.parse().unwrap());
        req.headers_mut().insert("cookie", cookie.parse().unwrap());
        tokio_tungstenite::connect_async(req)
    };
    assert!(dial("http://evil.example".into(), cookie.clone()).await.is_err(), "another site must not get in");
    assert!(dial(origin.clone(), "pok_ui=1.2".into()).await.is_err());
    let (mut ws, _) = dial(origin, cookie).await.unwrap();

    // Everything received so far, oldest first.
    let mut seen: Vec<Value> = Vec::new();
    macro_rules! until {
        ($what:expr, $pred:expr) => {{
            let pred = $pred;
            loop {
                if let Some(v) = seen.iter().find(|v| pred(v)) {
                    break v.clone();
                }
                let m = tokio::time::timeout(SOON, ws.next()).await.expect($what).unwrap().unwrap();
                if let Message::Text(t) = m {
                    seen.push(serde_json::from_str(&t).unwrap());
                }
            }
        }};
    }
    let snap = until!("snapshot", |v: &Value| v["type"] == "snapshot");
    assert_eq!((snap["hosts"][0]["host"].as_str(), snap["sessions"][0]["session_id"].as_str()), (Some("box"), Some(sid.as_str())));
    ws.send(Message::Text(json!({ "type": "open", "sid": sid, "since": null }).to_string().into())).await.unwrap();
    let page = until!("page", |v: &Value| v["type"] == "page");
    assert_eq!((page["events"][0]["kind"].as_str(), page["more"].as_bool()), (Some("cc_started"), Some(false)));

    let cmd = |id: u64, c: Value| Message::Text(json!({ "type": "command", "id": id, "host": "box", "command": c }).to_string().into());
    ws.send(cmd(1, json!({ "cmd": "send", "sid": sid, "text": "question" }))).await.unwrap();
    assert_eq!(until!("reply", |v: &Value| v["type"] == "reply" && v["id"] == 1)["reply"]["status"], 200);
    let is = |v: &Value, kind: &str| v["type"] == "events" && v["events"].as_array().unwrap().iter().any(|e| e["kind"] == kind);
    let q = until!("question", |v: &Value| is(v, "user_question"));
    let rid = q["events"].as_array().unwrap().iter().find(|e| e["kind"] == "user_question").unwrap()["payload"]["request_id"].clone();
    ws.send(cmd(2, json!({ "cmd": "answer", "sid": sid, "request_id": rid, "answer": { "behavior": "allow", "answers": { "Tea or coffee?": "Tea" } } }))).await.unwrap();
    until!("live text", |v: &Value| v["type"] == "delta" && v["delta"]["type"] == "text" && v["delta"]["text"] == "Tea");
    until!("the end", |v: &Value| is(v, "stop"));
    until!("idle", |v: &Value| v["type"] == "session" && v["session"]["status"] == "idle" && v["session"]["boundary_cursor"].as_i64() > Some(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_token_or_a_taken_name_is_refused() {
    let w = World::new().await;
    let state = w.dir.path().join("other-state");
    let other = Box_::start(&state, w.server.addr).await; // also calls itself "box"
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!other.client.uplink.is_up());
    assert!(w.box_.client.uplink.is_up());
    other.stop().await;
    let client = eventually("the state directory", || async {
        Client::open(Options { host: "x".into(), state_dir: state.clone(), claude: "/bin/false".into() }).ok()
    })
    .await;
    let bad = tokio::spawn(link::run(client.clone(), link::ws_url(&w.server.addr.to_string()).unwrap(), "wrong".into()));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!client.uplink.is_up());
    assert_eq!(w.get("/hosts").await.as_array().unwrap().len(), 1);
    bad.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_box_keeps_its_sessions() {
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    w.ask(&sid, "remember walnut").await;
    let World { dir, server, box_, http } = w;
    box_.stop().await;
    let box_ = Box_::named("new-name", &dir.path().join("state"), server.addr).await;
    let w = World { dir, server, box_, http };
    eventually("the session under its new name", || async { (w.get(&format!("/sessions/{sid}")).await["host"] == "new-name").then_some(()) }).await;
    assert_eq!(w.ask(&sid, "recall").await, "walnut");
    assert_gapless(&w.events(&sid).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn files_reach_claude_and_the_box() {
    use base64::Engine;
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    let png = b"\x89PNG\r\n\x1a\nrest";
    let w = World::new().await;
    let body = json!({ "cwd": w.cwd(), "model": "haiku", "prompt": "see", "files": [{ "filename": "image.png", "content_base64": b64(png) }] });
    let (s, v) = w.call("POST", "/hosts/box/sessions", body).await;
    assert_eq!(s, 201, "{v}");
    let sid = v["session_id"].as_str().unwrap().to_string();
    w.wait(&sid, v["cursor"].as_i64().unwrap(), "idle").await;
    let said = w.last(&sid, "stop").await["last_assistant_message"].as_str().unwrap().to_string();
    let inbox = format!("{}/.po-k-inbox", w.cwd());
    assert_eq!(said, format!("image/png | see | Attached files, saved on this machine:\n- {inbox}/image.png"));
    assert_eq!(std::fs::read(format!("{inbox}/image.png")).unwrap(), png);

    // The log says which files, not what is in them.
    let p = w.last(&sid, "user_prompt").await;
    assert_eq!((p["text"].as_str(), p["files"][0]["name"].as_str(), p["files"][0]["image"].as_bool()), (Some("see"), Some("image.png"), Some(true)));
    assert!(!json!(w.events(&sid).await).to_string().contains(&b64(png)));

    // A large one, above the 2 MB axum allows by default and the 16 MB a
    // WebSocket frame may have by default. And no words at all.
    let big = vec![b'x'; 15 * 1024 * 1024];
    let path = format!("/sessions/{sid}/messages");
    let (s, v) = w.call("POST", &path, json!({ "files": [{ "filename": "big.txt", "content_base64": b64(&big) }] })).await;
    assert_eq!((s, v["files"][0].as_str()), (200, Some(format!("{inbox}/big.txt").as_str())), "{v}");
    w.wait(&sid, v["cursor"].as_i64().unwrap(), "idle").await;
    assert_eq!(std::fs::metadata(format!("{inbox}/big.txt")).unwrap().len(), big.len() as u64);

    for (files, want) in [
        (json!([{ "filename": "../x", "content_base64": "aGk=" }]), 400),
        (json!([{ "filename": "x", "content_base64": "%" }]), 400),
        (json!([{ "filename": "x" }]), 400),
        (json!([]), 400),
        (json!([{ "filename": "a", "content_base64": b64(&vec![0; 11 << 20]) }, { "filename": "b", "content_base64": b64(&vec![0; 10 << 20]) }]), 413),
    ] {
        let (s, v) = w.call("POST", &path, json!({ "files": files })).await;
        // Too much for the box's check, or already for the server's.
        assert!(s == want || want == 413 && s == 400 && v["error"].as_str().unwrap().contains("limit"), "{s} {v}");
    }

    // While a question is open, the message is its answer and names the file.
    let cursor = w.send(&sid, "question").await;
    w.wait(&sid, cursor, "awaiting_input").await;
    let (_, v) = w.call("POST", &path, json!({ "text": "this one", "files": [{ "filename": "tea.txt", "content_base64": "aGk=" }] })).await;
    w.wait(&sid, v["cursor"].as_i64().unwrap(), "idle").await;
    let said = w.last(&sid, "stop").await["last_assistant_message"].as_str().unwrap().to_string();
    assert!(said.starts_with("picked this one\n\nAttached files") && said.ends_with("/tea.txt"), "{said}");
}

#[tokio::test(flavor = "multi_thread")]
async fn pictures_reach_the_transcript() {
    use base64::Engine;
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    // What fake-claude's `picture <n>` shows. This one needs several parts.
    let n = 2_000_000;
    let shot: Vec<u8> = b"\x89PNG\r\n\x1a\n".iter().copied().chain((0..n).map(|i| (i % 251) as u8)).collect();
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    assert_eq!(w.ask(&sid, &format!("picture {n}")).await, "looked");

    // The event names the picture; the server has it.
    let block = w.last(&sid, "tool_result").await["content"][0].clone();
    assert_eq!((block["type"].as_str(), block["media_type"].as_str(), block["bytes"].as_u64()), (Some("image"), Some("image/png"), Some(shot.len() as u64)), "{block}");
    let id = block["image_id"].as_str().unwrap().to_string();
    assert!(!json!(w.events(&sid).await).to_string().contains(&b64(&shot[..300])), "events carry ids, not pictures");
    let png = |r: (u16, String, Vec<u8>)| (r.0, r.1, r.2.len());
    let want = (200, "image/png".to_string(), shot.len());
    assert_eq!(png(w.raw(&format!("/sessions/{sid}/images/{id}"), None).await), want);
    assert_eq!(w.raw(&format!("/sessions/{sid}/images/{id}"), None).await.2, shot);
    assert_eq!(png(w.raw(&format!("/hosts/box/sessions/{sid}/images/{id}"), None).await), want);
    for path in [format!("/sessions/{sid}/images/{}", "0".repeat(64)), format!("/sessions/{sid}/images/nope"), format!("/sessions/other/images/{id}")] {
        assert_eq!(w.raw(&path, None).await.0, 404, "{path}");
    }
    let anonymous = w.http.get(format!("http://{}/sessions/{sid}/images/{id}", w.server.addr)).send().await.unwrap();
    assert_eq!(anonymous.status().as_u16(), 401);

    // The dashboard fetches it with its cookie.
    let origin = format!("http://{}", w.server.addr);
    let login = w.http.post(format!("{origin}/ui/login")).header("origin", &origin).body(json!({ "token": TOKEN }).to_string()).send().await.unwrap();
    let cookie = login.headers()["set-cookie"].to_str().unwrap().split(';').next().unwrap().to_string();
    assert_eq!(png(w.raw(&format!("/ui/images/{sid}/{id}"), Some(&cookie)).await), want);
    assert_eq!(w.raw(&format!("/ui/images/{sid}/{id}"), Some("pok_ui=1.x")).await.0, 401);
    assert_eq!(w.raw(&format!("/ui/images/other/{id}"), Some(&cookie)).await.0, 404);

    // A picture sent with a prompt is there too.
    let cat = b"\xff\xd8\xff\xe0 a cat";
    let (s, v) = w.call("POST", &format!("/sessions/{sid}/messages"), json!({ "text": "see", "files": [{ "filename": "cat.jpg", "content_base64": b64(cat) }] })).await;
    assert_eq!(s, 200, "{v}");
    w.wait(&sid, v["cursor"].as_i64().unwrap(), "idle").await;
    let file = w.last(&sid, "user_prompt").await["files"][0].clone();
    let (s, kind, body) = w.raw(&format!("/sessions/{sid}/images/{}", file["image_id"].as_str().unwrap()), None).await;
    assert_eq!((s, kind.as_str(), body.as_slice()), (200, "image/jpeg", cat.as_slice()), "{file}");

    // They outlive the box's copy, and go with the transcript.
    let w = w.restart_box().await;
    assert_eq!(w.raw(&format!("/sessions/{sid}/images/{id}"), None).await.0, 200);
    w.call("DELETE", &format!("/sessions/{sid}"), Value::Null).await;
    eventually("the box to forget it", || async { (std::fs::read_dir(w.dir.path().join("state/sessions")).unwrap().count() == 0).then_some(()) }).await;
    assert_eq!(w.raw(&format!("/sessions/{sid}/images/{id}"), None).await.0, 200);
    assert_eq!(w.call("DELETE", &format!("/sessions/{sid}?purge=1"), Value::Null).await.0, 200);
    assert_eq!(w.raw(&format!("/sessions/{sid}/images/{id}"), None).await.0, 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn background_tasks_can_be_watched() {
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    assert_eq!(w.ask(&sid, "task 1500").await, "started");
    let path = format!("/sessions/{sid}");
    let task = w.get(&path).await["tasks"][0].clone();
    assert_eq!((task["state"].as_str(), task["description"].as_str(), task["kind"].as_str()), (Some("running"), Some("count"), Some("local_bash")), "{task}");
    let output = format!("{path}/tasks/{}", task["id"].as_str().unwrap());

    // While it runs, and from where the last look ended.
    let first = eventually("some output", || async { Some(w.get(&output).await).filter(|p| p["text"] != "") }).await;
    assert!(first["text"].as_str().unwrap().starts_with("line 1\n"));
    assert_eq!(first["task"]["state"], "running");
    let mut text = first["text"].as_str().unwrap().to_string();
    let mut from = first["to"].as_u64().unwrap();
    eventually("the end", || async { (w.get(&path).await["tasks"][0]["state"] == "completed").then_some(()) }).await;
    loop {
        let p = w.get(&format!("{output}?from={from}")).await;
        text += p["text"].as_str().unwrap();
        from = p["to"].as_u64().unwrap();
        if p["more"] == false {
            break;
        }
    }
    assert_eq!(text, (1..=30).map(|i| format!("line {i}\n")).collect::<String>());
    assert_eq!(w.get(&path).await["tasks"][0]["summary"], "counted");
    assert_eq!(w.call("GET", &format!("{path}/tasks/nope"), Value::Null).await.0, 404);
    assert_eq!(w.call("GET", &format!("{output}?from=x"), Value::Null).await.0, 400);

    // A task ends with its process, and stays visible after a restart.
    w.ask(&sid, "task 60000").await;
    let w = w.restart_box().await;
    let tasks = eventually("the stopped task", || async { Some(w.get(&path).await["tasks"].clone()).filter(|t| t[1]["state"] == "stopped") }).await;
    assert_eq!(tasks[0]["state"], "completed");
    assert!(w.get(&format!("{path}/tasks/{}", tasks[1]["id"].as_str().unwrap())).await["text"].as_str().unwrap().contains("line 1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_says_since_when_and_why() {
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    let view = || async { w.get(&format!("/sessions/{sid}")).await };
    assert_eq!(view().await["stopped"], Value::Null, "nothing happened yet");
    w.send(&sid, "sleep 60000").await;
    let v = eventually("work", || async { Some(view().await).filter(|v| v["status"] == "working") }).await;
    assert!(v["since"].as_str().unwrap() >= v["started_at"].as_str().unwrap());
    assert_eq!(v["stopped"], Value::Null);
    let cursor = view().await["boundary_cursor"].as_i64().unwrap();
    w.call("POST", &format!("/sessions/{sid}/interrupt"), json!({})).await;
    w.wait(&sid, cursor, "idle").await;
    assert_eq!(view().await["stopped"]["reason"], "interrupted");
    for (prompt, status, reason, text) in [
        ("echo all good", "idle", "finished", "all good"),
        ("fail", "idle", "failed", "API Error: 529 Overloaded"),
        ("question", "awaiting_input", "question", "Tea or coffee?"),
        ("crash", "awaiting_input", "cut_off", "fake-claude: crashed on request"),
    ] {
        let cursor = w.send(&sid, prompt).await;
        w.wait(&sid, cursor, status).await;
        let s = view().await["stopped"].clone();
        assert_eq!(s["reason"], reason, "{s}");
        assert!(s["text"].as_str().unwrap().contains(text), "{s}");
        if reason == "question" {
            let cursor = w.send(&sid, "tea").await;
            w.wait(&sid, cursor, "idle").await;
        }
    }
    w.call("DELETE", &format!("/sessions/{sid}"), Value::Null).await;
    assert_eq!(view().await["stopped"]["reason"], "ended");
}

// ---- the job socket, `GET /agent` ----

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>;

async fn dial_agent(addr: SocketAddr, token: Option<&str>) -> Result<Ws, tokio_tungstenite::tungstenite::Error> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut req = format!("ws://{addr}/agent").into_client_request().unwrap();
    if let Some(t) = token {
        req.headers_mut().insert("authorization", format!("Bearer {t}").parse().unwrap());
    }
    tokio_tungstenite::connect_async(req).await.map(|(ws, _)| ws)
}

/// Synoo's end of the job socket.
struct Agent {
    ws: Ws,
    /// Every frame so far, for failure messages.
    seen: Vec<Value>,
}

impl Agent {
    /// Connected, and greeted.
    async fn open(addr: SocketAddr) -> Agent {
        let mut a = Agent::dial(addr).await;
        a.send(json!({ "type": "hello", "proto": 1, "client": "synoo-test" })).await;
        let h = a.next().await;
        assert_eq!((h["type"].as_str(), h["proto"].as_u64()), (Some("hello"), Some(1)), "{h}");
        a
    }

    async fn dial(addr: SocketAddr) -> Agent {
        Agent { ws: dial_agent(addr, Some(TOKEN)).await.unwrap(), seen: Vec::new() }
    }

    async fn send(&mut self, v: Value) {
        use tokio_tungstenite::tungstenite::Message;
        self.ws.send(Message::Text(v.to_string().into())).await.unwrap();
    }

    async fn watch(&mut self, jobs: &[&str]) {
        self.send(json!({ "type": "watch", "jobs": jobs })).await;
    }

    /// The next frame; `Null` once the server has closed.
    async fn next(&mut self) -> Value {
        use tokio_tungstenite::tungstenite::Message;
        // One deadline: the server's pings must not keep it waiting forever.
        let end = tokio::time::Instant::now() + SOON;
        loop {
            let Ok(m) = tokio::time::timeout_at(end, self.ws.next()).await else { panic!("no frame; so far {:#?}", self.seen) };
            match m {
                Some(Ok(Message::Text(t))) => {
                    let v: Value = serde_json::from_str(&t).unwrap();
                    self.seen.push(v.clone());
                    return v;
                }
                Some(Ok(Message::Close(_)) | Err(_)) | None => return Value::Null,
                Some(Ok(_)) => continue,
            }
        }
    }

    /// Read on to the first frame that passes.
    async fn until(&mut self, what: &str, pred: impl Fn(&Value) -> bool) -> Value {
        loop {
            let v = self.next().await;
            assert!(!v.is_null(), "closed while waiting for {what}; so far {:#?}", self.seen);
            if pred(&v) {
                return v;
            }
        }
    }

    /// The next state of this job that passes.
    async fn state(&mut self, job: &str, pred: impl Fn(&Value) -> bool) -> Value {
        self.until(job, |v| v["type"] == "job" && v["job"] == job && pred(v)).await
    }
}

fn s(v: &str) -> String {
    v.to_string()
}

fn cursor(v: &Value) -> i64 {
    v["cursor"].as_i64().unwrap_or_else(|| panic!("no cursor: {v}"))
}

/// Points 1 to 3: the login, the hello, a job nobody has.
#[tokio::test(flavor = "multi_thread")]
async fn job_socket_login_hello_and_unknown_jobs() {
    let w = World::new().await;
    for token in [None, Some("wrong")] {
        match dial_agent(w.server.addr, token).await {
            Err(tokio_tungstenite::tungstenite::Error::Http(r)) => assert_eq!(r.status().as_u16(), 401, "{token:?}"),
            other => panic!("{token:?} got in: {:?}", other.map(|_| ())),
        }
    }

    let mut a = Agent::open(w.server.addr).await;
    assert_eq!(a.seen[0]["server"], format!("po-k {}", po_k::version::VERSION));
    for (first, error) in [
        (json!({ "type": "hello", "proto": 99 }), "protocol 99 is not supported; this server speaks 1"),
        (json!({ "type": "watch", "jobs": ["x"] }), "hello comes first"),
    ] {
        let mut b = Agent::dial(w.server.addr).await;
        b.send(first).await;
        assert_eq!(b.next().await, json!({ "type": "refused", "error": error }));
        assert_eq!(b.next().await, Value::Null, "then it closes");
    }

    a.watch(&["no-such-job"]).await;
    let v = a.state("no-such-job", |_| true).await;
    assert_eq!(v, json!({ "type": "job", "job": "no-such-job", "state": "unknown", "cursor": 0, "online": false }));
    a.send(json!({ "type": "what is this", "jobs": 7 })).await;
    a.watch(&["no-such-job"]).await;
    assert_eq!(a.state("no-such-job", |_| true).await["state"], "unknown", "unknown frames are ignored; watching again says it again");
}

/// Point 4, and the states as the work goes on.
#[tokio::test(flavor = "multi_thread")]
async fn job_socket_tells_the_state_at_once_and_every_change() {
    let w = World::new().await;
    let (s, v) = w.call("POST", "/hosts/box/sessions", json!({ "cwd": w.cwd(), "prompt": "echo done long ago" })).await;
    assert_eq!(s, 201, "{v}");
    let old = v["session_id"].as_str().unwrap().to_string();
    let boundary = w.wait(&old, cursor(&v), "idle").await["boundary_cursor"].as_i64().unwrap();
    let mut a = Agent::open(w.server.addr).await;
    a.watch(&[&old]).await;
    let f = a.state(&old, |_| true).await;
    assert_eq!((f["state"].as_str(), cursor(&f), f["online"].as_bool()), (Some("finished"), boundary, Some(true)), "{f}");
    assert_eq!((f["host"].as_str(), f["name"].as_str(), f["detail"]["kind"].as_str()), (Some("box"), Some("work"), Some("stop")), "{f}");
    assert!(f.get("offline_since").is_none());
    assert!(!f.to_string().contains("long ago"), "never what Claude wrote: {f}");

    // Nothing has happened in a new one yet: no boundary.
    let sid = w.create(json!({ "name": "new" })).await;
    let other = w.create(json!({ "name": "other" })).await;
    a.watch(&[&sid]).await;
    let f = a.state(&sid, |_| true).await;
    assert_eq!((f["state"].as_str(), cursor(&f), f.get("detail")), (Some("finished"), 0, None), "{f}");
    a.watch(&[&other]).await;
    a.state(&other, |_| true).await;
    a.send(json!({ "type": "unwatch", "jobs": [other] })).await;

    let c = w.send(&sid, "sleep 800").await;
    let working = a.state(&sid, |f| f["state"] == "working").await;
    assert!(cursor(&working) > c && working.get("detail").is_none(), "{working}");
    let done = a.state(&sid, |f| f["state"] == "finished").await;
    assert!(cursor(&done) > cursor(&working), "{done}");

    w.send(&other, "echo nobody listens").await;
    w.send(&sid, "question").await;
    let q = a.state(&sid, |f| f["state"] == "needs_input").await;
    assert!(cursor(&q) > cursor(&done));
    assert_eq!((q["detail"]["kind"].as_str(), q["detail"]["payload"]["questions"][0]["options"][1]["label"].as_str()), (Some("user_question"), Some("Coffee")), "{q}");
    w.send(&sid, "tea").await;
    let answered = a.state(&sid, |f| f["state"] == "finished").await;
    assert!(cursor(&answered) > cursor(&q));

    w.send(&sid, "fail").await;
    let failed = a.state(&sid, |f| f["state"] == "finished" && cursor(f) > cursor(&answered)).await;
    assert!(failed["detail"]["error"].as_str().unwrap().contains("529"), "the error of a failed turn: {failed}");

    w.call("DELETE", &format!("/sessions/{sid}"), Value::Null).await;
    let ended = a.state(&sid, |f| f["state"] == "ended").await;
    assert!(cursor(&ended) > cursor(&failed));
    assert_eq!(a.seen.iter().filter(|f| f["job"] == other.as_str()).count(), 1, "unwatched: {:#?}", a.seen);
}

/// Points 5 and 8: the box goes and comes back; cancel.
#[tokio::test(flavor = "multi_thread")]
async fn job_socket_hears_a_box_go_and_come_back_and_cancels() {
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    let mut a = Agent::open(w.server.addr).await;
    a.watch(&[&sid]).await;
    a.state(&sid, |_| true).await;

    w.send(&sid, "sleep 30000").await;
    let working = a.state(&sid, |f| f["state"] == "working").await;
    a.send(json!({ "type": "cancel", "id": 7, "job": sid })).await;
    assert_eq!(a.until("the result", |f| f["type"] == "result").await, json!({ "type": "result", "id": 7, "ok": true }));
    let stopped = a.state(&sid, |f| f["state"] == "finished").await;
    assert!(cursor(&stopped) > cursor(&working));
    assert_eq!(w.last(&sid, "stop").await["interrupted"], true, "cancel is interrupt");
    assert_eq!(w.get(&format!("/sessions/{sid}")).await["status"], "idle", "the job stays");
    a.send(json!({ "type": "cancel", "id": "x", "job": "no-such-job" })).await;
    let r = a.until("the result", |f| f["type"] == "result").await;
    assert_eq!((r["id"].as_str(), r["ok"].as_bool()), (Some("x"), Some(false)));
    assert!(r["error"].as_str().unwrap().contains("unknown"), "{r}");

    // The box's client is killed: at once, not after some tick.
    let World { dir, server, box_, http } = w;
    let t = std::time::Instant::now();
    box_.stop().await;
    let gone = a.state(&sid, |f| f["online"] == false).await;
    assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
    assert_eq!((gone["state"].as_str(), cursor(&gone)), (Some("finished"), cursor(&stopped)), "the last known state: {gone}");
    assert!(po_k::util::parse_iso(gone["offline_since"].as_str().unwrap()).is_some(), "{gone}");

    let t = std::time::Instant::now();
    a.send(json!({ "type": "cancel", "id": 8, "job": sid })).await;
    let r = a.until("the result", |f| f["type"] == "result").await;
    assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
    assert_eq!((r["id"].as_u64(), r["ok"].as_bool()), (Some(8), Some(false)), "{r}");
    assert!(r["error"].as_str().unwrap().contains("not connected"), "{r}");

    let box_ = Box_::start(&dir.path().join("state"), server.addr).await;
    let back = a.state(&sid, |f| f["online"] == true).await;
    assert!(back.get("offline_since").is_none(), "{back}");
    let w = World { dir, server, box_, http };
    w.until_connected(true).await;
}

/// Points 6 and 7: what happened while nobody was connected, also across a
/// restart of the server.
#[tokio::test(flavor = "multi_thread")]
async fn job_socket_tells_what_happened_meanwhile() {
    let mut w = World::new().await;
    let relay = Relay::start(w.server.addr).await;
    w.box_.stop().await;
    w.box_ = Box_::start(&w.dir.path().join("state"), relay.addr).await;
    eventually("the client behind the relay", || async { w.box_.client.uplink.is_up().then_some(()) }).await;
    let sid = w.create(json!({})).await;

    let mut a = Agent::open(w.server.addr).await;
    a.watch(&[&sid]).await;
    let c = w.send(&sid, "sleep 1000").await;
    let working = a.state(&sid, |f| f["state"] == "working").await;
    drop(a);
    w.wait(&sid, c, "idle").await;
    let mut a = Agent::open(w.server.addr).await;
    a.watch(&[&sid]).await;
    let f = a.state(&sid, |_| true).await;
    assert_eq!(f["state"], "finished", "{f}");
    assert!(cursor(&f) > cursor(&working), "{f}");

    // Again, and the work ends while the server is down.
    w.send(&sid, "sleep 1500").await;
    let working = a.state(&sid, |f| f["state"] == "working").await;
    drop(a);
    relay.cut();
    w.server.task.abort();
    let _ = (&mut w.server.task).await;
    let shared = w.box_.client.shared(&sid).unwrap();
    eventually("the work to finish", || async { (!shared.log.lock().unwrap().status().in_turn()).then_some(()) }).await;
    w.server = Server::start(&w.server.db.clone(), "127.0.0.1:0").await;
    relay.restore(w.server.addr);
    w.until_connected(true).await;

    let mut a = Agent::open(w.server.addr).await;
    a.watch(&[&sid]).await;
    let f = a.state(&sid, |f| f["state"] == "finished").await;
    assert!(cursor(&f) > cursor(&working), "{f}");
    assert_eq!(cursor(&f), w.get(&format!("/sessions/{sid}/status")).await["boundary_cursor"].as_i64().unwrap());
    relay.accept.abort();
}

/// Point 9: a client that stops answering, pongs included, is dropped after
/// 45 s, and its watches with it. The server pinged meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn job_socket_drops_a_silent_client() {
    use tokio::io::AsyncReadExt;
    let w = World::new().await;
    let sid = w.create(json!({})).await;
    let mut a = Agent::open(w.server.addr).await;
    a.watch(&[&sid, "no-such-job"]).await;
    let mut told = Vec::new();
    while told.len() < 2 {
        told.push(a.until("a state", |f| f["type"] == "job").await["job"].as_str().unwrap().to_string());
    }
    let mut want = vec![s("no-such-job"), sid.clone()];
    told.sort();
    want.sort();
    assert_eq!(told, want);
    let agents = w.server.state.agents.clone();
    assert_eq!((agents.connections(), agents.jobs()), (1, 2));

    // From here on nobody reads, so not even a pong goes back.
    let silent = std::time::Instant::now();
    while agents.connections() > 0 {
        assert!(silent.elapsed() < Duration::from_secs(60), "still connected");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let after = silent.elapsed();
    assert!(after > Duration::from_secs(43) && after < Duration::from_secs(50), "dropped after {after:?}");
    assert_eq!(agents.jobs(), 0, "its watches went with it");

    let tokio_tungstenite::MaybeTlsStream::Plain(tcp) = a.ws.get_mut() else { unreachable!() };
    let mut rest = Vec::new();
    tokio::time::timeout(SOON, tcp.read_to_end(&mut rest)).await.unwrap().unwrap();
    let ops = opcodes(&rest);
    assert!(ops.iter().filter(|o| **o == 0x9).count() >= 2, "a ping every 15 s: {ops:?}");
    assert_eq!(ops.last(), Some(&0x8), "a close: {ops:?}");
}

/// The opcodes of the frames a server sent (they are not masked).
fn opcodes(mut b: &[u8]) -> Vec<u8> {
    let mut ops = Vec::new();
    while b.len() >= 2 {
        let (head, len) = match b[1] & 0x7f {
            126 => (4, u16::from_be_bytes([b[2], b[3]]) as usize),
            127 => (10, u64::from_be_bytes(b[2..10].try_into().unwrap()) as usize),
            n => (2, n as usize),
        };
        ops.push(b[0] & 0x0f);
        b = &b[(head + len).min(b.len())..];
    }
    ops
}
