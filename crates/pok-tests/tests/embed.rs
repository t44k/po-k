//! po-k inside another program: the router under `/pok`, an `Auth` that knows
//! owners and hands boxes their names, real clients with `fake-claude`.

use axum::http::request::Parts;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use futures::{SinkExt, StreamExt};
use po_k::auth::{bearer, Auth, ClientGrant, Denied, Principal};
use po_k::client::{link, Client, Options};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

const SOON: Duration = Duration::from_secs(20);

/// People: `Bearer ann`, `Bearer bob`, `Bearer root` (sees all); the
/// dashboard: `cookie: who=<name>`. Boxes: `Bearer box:<name>:<owner>`.
#[derive(Default)]
struct Owners {
    /// Boxes, and people, no longer let in.
    withdrawn: Mutex<HashSet<String>>,
}

fn person(name: &str) -> Result<Principal, Denied> {
    match name {
        "root" => Ok(Principal::all("root")),
        "ann" | "bob" => Ok(Principal::owner(name)),
        _ => Err(Denied::unauthorized("who are you?")),
    }
}

impl Auth for Owners {
    fn api(&self, req: &Parts) -> Result<Principal, Denied> {
        let name = bearer(&req.headers).unwrap_or_default();
        match self.withdrawn.lock().unwrap().contains(name) {
            true => Err(Denied::unauthorized("signed out")),
            false => person(name),
        }
    }

    fn dashboard(&self, req: &Parts) -> Result<Principal, Denied> {
        let cookie = req.headers.get("cookie").and_then(|v| v.to_str().ok()).unwrap_or_default();
        person(cookie.strip_prefix("who=").unwrap_or_default())
    }

    fn client(&self, req: &Parts) -> Result<ClientGrant, Denied> {
        let token = bearer(&req.headers).unwrap_or_default();
        match token.split(':').collect::<Vec<_>>()[..] {
            ["box", name, owner] => Ok(ClientGrant { host: Some(name.into()), owner: Some(owner.into()) }),
            _ => Err(Denied::unauthorized("not a box")),
        }
    }

    fn still_valid(&self, grant: &ClientGrant) -> bool {
        !self.withdrawn.lock().unwrap().contains(grant.host.as_deref().unwrap_or_default())
    }

    fn login_url(&self) -> Option<String> {
        Some("/signin?next=/pok/".into())
    }
}

/// The outer program's page around the dashboard, for somebody signed in.
struct Around;

impl po_k::server::ui::Frame for Around {
    fn frame(&self, req: &Parts) -> Option<po_k::server::ui::PageFrame> {
        let who = Owners::default().dashboard(req).ok()?;
        Some(po_k::server::ui::PageFrame {
            head: "<title>Sessions · outer</title><meta name=\"pok-name\" content=\"Sessions\">".into(),
            top: format!("<header>the outer program, {}<form method=post action=/signout></form></header>", who.label),
        })
    }
}

struct World {
    dir: tempfile::TempDir,
    addr: SocketAddr,
    owners: Arc<Owners>,
    http: reqwest::Client,
    _server: JoinHandle<()>,
}

struct Box_ {
    client: Arc<Client>,
    link: JoinHandle<()>,
}

impl Box_ {
    async fn stop(self) {
        self.link.abort();
        let _ = self.link.await;
        self.client.shutdown().await;
    }
}

impl World {
    async fn new() -> World {
        let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).with_test_writer().try_init();
        let dir = tempfile::tempdir().unwrap();
        let owners = Arc::new(Owners::default());
        let pok = po_k::server::start(po_k::server::Options {
            db: dir.path().join("pok.db"),
            auth: owners.clone(),
            notify_url: None,
            client_hint: Some("Boxes connect by themselves.".into()),
            client_recheck: Some(Duration::from_millis(300)),
            frame: Some(Arc::new(Around)),
        })
        .await
        .unwrap();
        let app = Router::new()
            .route("/", get(|| async { "the outer program" }))
            // Turns every client away as if it ran another po-k.
            .route("/old/client", get(|| async { (StatusCode::CONFLICT, Json(json!({ "error": "version mismatch: …" }))) }))
            .nest_service("/pok", pok.router());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        World { dir, addr, owners, http: reqwest::Client::new(), _server: server }
    }

    /// A box that calls itself `wrong-name`: the server names it.
    async fn start_box(&self, name: &str, owner: &str, state: &str) -> Box_ {
        let state_dir = self.dir.path().join(state);
        let client = Client::open(Options { host: "wrong-name".into(), state_dir: state_dir.clone(), claude: env!("CARGO_BIN_EXE_fake-claude").into() }).unwrap();
        let url = link::ws_url(&format!("http://{}/pok", self.addr)).unwrap();
        let link = tokio::spawn(link::run(client.clone(), url, format!("box:{name}:{owner}")));
        Box_ { client, link }
    }

    fn cwd(&self) -> String {
        let d = self.dir.path().join("work");
        std::fs::create_dir_all(&d).unwrap();
        d.display().to_string()
    }

    async fn call(&self, who: &str, method: &str, path: &str, body: Value) -> (u16, Value) {
        let url = format!("http://{}/pok{path}", self.addr);
        let r = self.http.request(method.parse().unwrap(), url).bearer_auth(who).body(body.to_string()).send().await.unwrap();
        (r.status().as_u16(), r.json().await.unwrap_or(Value::Null))
    }

    async fn hosts(&self, who: &str) -> Vec<(String, bool)> {
        let (_, v) = self.call(who, "GET", "/hosts", Value::Null).await;
        v.as_array().unwrap().iter().map(|h| (h["host"].as_str().unwrap().to_string(), h["connected"] == true)).collect()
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

fn s(v: &str) -> String {
    v.to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn under_a_prefix_everybody_sees_their_own_boxes() {
    let w = World::new().await;
    let _a = w.start_box("a1", "ann", "a").await;
    let _b = w.start_box("b1", "bob", "b").await;
    eventually("both boxes", || async { (w.hosts("root").await.len() == 2).then_some(()) }).await;
    assert_eq!(w.hosts("ann").await, [(s("a1"), true)]);
    assert_eq!(w.hosts("bob").await, [(s("b1"), true)]);
    assert_eq!(w.call("nobody", "GET", "/hosts", Value::Null).await.0, 401);

    // ann works on her box.
    let (st, v) = w.call("ann", "POST", "/hosts/a1/sessions", json!({ "cwd": w.cwd(), "prompt": "echo hi" })).await;
    assert_eq!(st, 201, "{v}");
    let sid = v["session_id"].as_str().unwrap().to_string();
    let (st, v) = w.call("ann", "GET", &format!("/sessions/{sid}/wait?since=0&timeout=20"), Value::Null).await;
    assert_eq!((st, v["status"].as_str()), (200, Some("idle")), "{v}");
    assert_eq!(w.call("ann", "GET", &format!("/hosts/a1/sessions/{sid}/status"), Value::Null).await.0, 200);

    // bob does not see any of it: not the box, not the session, under no path.
    for (method, path) in [
        ("GET", format!("/sessions/{sid}")),
        ("GET", format!("/sessions/{sid}/messages?offset=0&size=10&wait=0")),
        ("POST", format!("/sessions/{sid}/messages")),
        ("DELETE", format!("/sessions/{sid}")),
        ("GET", "/hosts/a1".into()),
        ("GET", "/hosts/a1/sessions".into()),
        ("POST", "/hosts/a1/sessions".into()),
        ("GET", "/hosts/a1/dirs".into()),
        ("GET", format!("/hosts/a1/sessions/{sid}/status")),
        ("GET", format!("/hosts/b1/sessions/{sid}/status")),
    ] {
        let (st, v) = w.call("bob", method, &path, json!({ "text": "hi", "cwd": "/tmp" })).await;
        assert_eq!(st, 404, "{method} {path}: {v}");
        assert!(!v.to_string().to_lowercase().contains("known hosts"), "{method} {path} lists boxes: {v}");
    }
    assert_eq!(w.call("bob", "GET", "/sessions?all=1", Value::Null).await.1, json!([]));
    assert_eq!(w.call("root", "GET", "/sessions?all=1", Value::Null).await.1.as_array().unwrap().len(), 1);

    // Watches and webhooks are the whole fleet's.
    for (method, path) in [("GET", "/watches"), ("POST", "/watches"), ("GET", "/notifications"), ("POST", "/hosts")] {
        assert_eq!(w.call("ann", method, path, json!({})).await.0, 403, "{method} {path}");
    }
    let (st, v) = w.call("ann", "POST", "/hosts/a1/sessions", json!({ "cwd": w.cwd(), "wake": true })).await;
    assert_eq!(st, 403, "{v}");
    assert_eq!(w.call("root", "GET", "/watches", Value::Null).await.0, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_dashboard_works_under_the_prefix_and_shows_ones_own() {
    let w = World::new().await;
    let _a = w.start_box("a1", "ann", "a").await;
    let _b = w.start_box("b1", "bob", "b").await;
    eventually("both boxes", || async { (w.hosts("root").await.len() == 2).then_some(()) }).await;
    let (_, v) = w.call("ann", "POST", "/hosts/a1/sessions", json!({ "cwd": w.cwd() })).await;
    let ann_sid = v["session_id"].as_str().unwrap().to_string();

    // The page: the prefix gets its slash, the settings are in it.
    let base = format!("http://{}", w.addr);
    let no_redirect = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let r = no_redirect.get(format!("{base}/pok")).send().await.unwrap();
    assert_eq!((r.status().as_u16(), r.headers()["location"].to_str().unwrap()), (308, "/pok/"));
    assert_eq!(w.http.get(format!("{base}/")).send().await.unwrap().text().await.unwrap(), "the outer program");
    let page = w.http.get(format!("{base}/pok/")).send().await.unwrap().text().await.unwrap();
    if page.contains("</head>") {
        assert!(page.contains(r#"<meta name="pok-login" content="/signin?next=/pok/" />"#), "{page}");
        assert!(page.contains(r#"<meta name="pok-client-hint" content="Boxes connect by themselves." />"#), "{page}");
        assert!(page.contains("<title>po-k</title>") && !page.contains("the outer program"), "nobody signed in: po-k's own page");
        // Signed in: the outer program's page, the dashboard below its header.
        let r = w.http.get(format!("{base}/pok/")).header("cookie", "who=bob").send().await.unwrap();
        let policy = r.headers()["content-security-policy"].to_str().unwrap().to_string();
        let page = r.text().await.unwrap();
        assert!(page.contains("<title>Sessions · outer</title>") && !page.contains("<title>po-k</title>"), "{page}");
        assert!(page.contains(r#"<meta name="pok-client-hint""#), "po-k's settings stay: {page}");
        let (header, root) = (page.find("<header>the outer program, bob").unwrap(), page.find(r#"<div id="pok">"#).unwrap());
        assert!(header < root, "{page}");
        assert!(policy.contains("form-action 'self'"), "{policy}");
    }
    let who = |cookie: &'static str| w.http.get(format!("{base}/pok/ui/session")).header("cookie", cookie).send();
    let v: Value = who("who=bob").await.unwrap().json().await.unwrap();
    assert_eq!((v["logged_in"].as_bool(), v["login_url"].as_str()), (Some(true), Some("/signin?next=/pok/")));
    let v: Value = who("who=nobody").await.unwrap().json().await.unwrap();
    assert_eq!(v["logged_in"], false);
    let r = w.http.post(format!("{base}/pok/ui/login")).header("origin", &base).body(r#"{"token":"x"}"#).send().await.unwrap();
    assert_eq!(r.status().as_u16(), 404, "this dashboard signs in elsewhere");

    // bob's live view: his box, nothing of ann's, and no way to reach it.
    let mut req = format!("ws://{}/pok/ui/ws", w.addr).into_client_request().unwrap();
    req.headers_mut().insert("origin", base.parse().unwrap());
    req.headers_mut().insert("cookie", "who=bob".parse().unwrap());
    let (ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    let (mut ws, mut frames) = ws.split();
    let mut next = async || loop {
        let m = tokio::time::timeout(SOON, frames.next()).await.expect("a frame").unwrap().unwrap();
        if let Message::Text(t) = m {
            break serde_json::from_str::<Value>(&t).unwrap();
        }
    };
    let snap = next().await;
    assert_eq!(snap["type"], "snapshot");
    let hosts: Vec<&str> = snap["hosts"].as_array().unwrap().iter().map(|h| h["host"].as_str().unwrap()).collect();
    assert_eq!((hosts, snap["sessions"].as_array().unwrap().len()), (vec!["b1"], 0));
    let send = |v: Value| Message::Text(v.to_string().into());
    ws.send(send(json!({ "type": "open", "sid": ann_sid, "since": null }))).await.unwrap();
    ws.send(send(json!({ "type": "command", "id": 1, "host": "a1", "command": { "cmd": "list_dir", "path": "/" } }))).await.unwrap();
    ws.send(send(json!({ "type": "command", "id": 2, "host": "b1", "command": { "cmd": "send", "sid": ann_sid, "text": "hi" } }))).await.unwrap();
    // ann starts another session meanwhile; bob must not hear of it.
    w.call("ann", "POST", "/hosts/a1/sessions", json!({ "cwd": w.cwd() })).await;
    ws.send(send(json!({ "type": "command", "id": 3, "host": "b1", "command": { "cmd": "list_dir", "path": "/" } }))).await.unwrap();
    let mut replies = Vec::new();
    while replies.len() < 3 {
        let f = next().await;
        // A reply may name what bob asked for; nothing else may name ann's.
        assert!(f["type"] == "reply" || !f.to_string().contains("a1"), "bob heard of ann's box: {f}");
        if f["type"] == "reply" {
            replies.push((f["id"].as_u64().unwrap(), f["reply"]["status"].as_u64().unwrap()));
        }
    }
    replies.sort();
    assert_eq!(replies, [(1, 404), (2, 404), (3, 200)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_box_is_let_go_and_its_name_can_change_hands() {
    let w = World::new().await;
    let a = w.start_box("x", "ann", "a").await;
    eventually("ann's box", || async { (w.hosts("ann").await == [(s("x"), true)]).then_some(()) }).await;
    let (_, v) = w.call("ann", "POST", "/hosts/x/sessions", json!({ "cwd": w.cwd() })).await;
    let sid = v["session_id"].as_str().unwrap().to_string();

    // The box was deleted: its connection ends within a recheck.
    w.owners.withdrawn.lock().unwrap().insert("x".into());
    eventually("the box let go", || async { (w.hosts("ann").await == [(s("x"), false)]).then_some(()) }).await;
    a.stop().await;
    w.owners.withdrawn.lock().unwrap().clear();

    // A new box of bob's gets the name: ann's transcript does not come with it.
    let _b = w.start_box("x", "bob", "b").await;
    eventually("bob's box", || async { (w.hosts("bob").await == [(s("x"), true)]).then_some(()) }).await;
    assert_eq!(w.hosts("ann").await, []);
    assert_eq!(w.call("ann", "GET", &format!("/sessions/{sid}"), Value::Null).await.0, 404);
    assert_eq!(w.call("root", "GET", &format!("/sessions/{sid}"), Value::Null).await.0, 404, "deleted, not hidden");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_can_stop_when_the_server_runs_another_version() {
    let w = World::new().await;
    let client = Client::open(Options { host: "c".into(), state_dir: w.dir.path().join("c"), claude: "/bin/false".into() }).unwrap();
    let url = link::ws_url(&format!("http://{}/old", w.addr)).unwrap();
    let said = tokio::time::timeout(SOON, link::run_until_mismatch(client, url, "box:c:ann".into())).await.expect("it gives up");
    assert!(said.contains("version mismatch"), "{said}");
}

/// `po-k mcp`'s tools in the embedding program: built from `po_k::mcp`,
/// calling the API under the prefix with a person's token, from a task of
/// the program's own (the calls are `Send`).
#[tokio::test(flavor = "multi_thread")]
async fn the_agent_tools_serve_an_embedder() {
    use po_k::mcp::{AgentOptions, AgentTools};
    let w = World::new().await;
    let _a = w.start_box("a1", "ann", "a").await;
    let _b = w.start_box("b1", "bob", "b").await;
    eventually("both boxes", || async { (w.hosts("root").await.len() == 2).then_some(()) }).await;

    let tools = |token: &str| {
        Arc::new(AgentTools::new(
            reqwest::Client::new(),
            AgentOptions { base: format!("http://{}/pok/", w.addr), token: token.into(), ..Default::default() },
        ))
    };
    let ann = tools("ann");
    let names: Vec<String> = ann.tool_list().iter().map(|t| t["name"].as_str().unwrap().to_string()).collect();
    assert_eq!(names.len(), 28, "{names:?}");
    assert!(names.iter().any(|n| n == "create") && names.iter().any(|n| n == "ack"));

    let call = |t: Arc<AgentTools>, name: &'static str, args: Value| tokio::spawn(async move { t.call_tool(name, args).await.unwrap() });
    let hosts = call(ann.clone(), "hosts", json!({})).await.unwrap();
    assert_eq!(hosts["isError"], false, "{hosts}");
    let seen: Vec<&str> = hosts["structuredContent"]["items"].as_array().unwrap().iter().map(|h| h["host"].as_str().unwrap()).collect();
    assert_eq!(seen, ["a1"]);

    let made = call(ann.clone(), "create", json!({ "host": "a1", "cwd": w.cwd(), "prompt": "echo hi", "wake": false })).await.unwrap();
    assert_eq!(made["isError"], false, "{made}");
    let sid = made["structuredContent"]["session_id"].as_str().unwrap().to_string();
    let waited = call(ann.clone(), "wait", json!({ "host": "a1", "session_id": sid, "since": 0, "timeout": 20 })).await.unwrap();
    assert_eq!(waited["structuredContent"]["status"], "idle", "{waited}");

    // the hub stays the whole fleet's, and bob does not see ann's box
    let watches = call(ann.clone(), "watches", json!({})).await.unwrap();
    assert_eq!(watches["isError"], true, "{watches}");
    let bobs = call(tools("bob"), "status", json!({ "host": "a1", "session_id": sid })).await.unwrap();
    assert_eq!(bobs["isError"], true, "{bobs}");
    assert!(tools("root").call_tool("watches", json!({})).await.unwrap()["isError"] == false);
    assert!(matches!(ann.call_tool("nope", json!({})).await, Err(po_k::mcp::ToolError::UnknownTool(_))));
}

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The job socket under the prefix, with a person's login, greeted.
async fn job_socket(w: &World, who: &str) -> Ws {
    let mut req = format!("ws://{}/pok/agent", w.addr).into_client_request().unwrap();
    req.headers_mut().insert("authorization", format!("Bearer {who}").parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    ws.send(text(json!({ "type": "hello", "proto": 1 }))).await.unwrap();
    assert_eq!(frame(&mut ws).await["type"], "hello");
    ws
}

fn text(v: Value) -> Message {
    Message::Text(v.to_string().into())
}

/// The next text frame; `Null` when closed.
async fn frame(ws: &mut Ws) -> Value {
    let end = tokio::time::Instant::now() + SOON;
    loop {
        match tokio::time::timeout_at(end, ws.next()).await.expect("a frame") {
            Some(Ok(Message::Text(t))) => return serde_json::from_str(&t).unwrap(),
            Some(Ok(Message::Close(_)) | Err(_)) | None => return Value::Null,
            Some(Ok(_)) => {}
        }
    }
}

fn watch(jobs: &[&str]) -> Message {
    text(json!({ "type": "watch", "jobs": jobs }))
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owner_follows_their_own_job_on_the_job_socket() {
    let w = World::new().await;
    let _a = w.start_box("a1", "ann", "a").await;
    eventually("ann's box", || async { (w.hosts("ann").await == [(s("a1"), true)]).then_some(()) }).await;
    let (_, v) = w.call("ann", "POST", "/hosts/a1/sessions", json!({ "cwd": w.cwd(), "prompt": "echo hi" })).await;
    let sid = v["session_id"].as_str().unwrap().to_string();
    let (_, v) = w.call("ann", "GET", &format!("/sessions/{sid}/wait?since=0&timeout=20"), Value::Null).await;
    assert_eq!(v["status"], "idle", "{v}");

    let mut req = format!("ws://{}/pok/agent", w.addr).into_client_request().unwrap();
    req.headers_mut().insert("authorization", "Bearer nobody".parse().unwrap());
    assert!(tokio_tungstenite::connect_async(req).await.is_err(), "nobody gets in");

    // An owner-limited login is welcome here, unlike at /watches.
    let mut ws = job_socket(&w, "ann").await;
    ws.send(watch(&[&sid])).await.unwrap();
    let f = frame(&mut ws).await;
    assert_eq!((f["job"].as_str(), f["state"].as_str(), f["host"].as_str(), f["online"].as_bool()), (Some(sid.as_str()), Some("finished"), Some("a1"), Some(true)), "{f}");
    assert_eq!(f["cursor"], v["boundary_cursor"], "{f}");

    // Her login is withdrawn: the socket ends within a recheck.
    w.owners.withdrawn.lock().unwrap().insert("ann".into());
    assert_eq!(frame(&mut ws).await, json!({ "type": "refused", "error": "this login is no longer valid" }));
    assert_eq!(frame(&mut ws).await, Value::Null);
}

#[tokio::test(flavor = "multi_thread")]
async fn another_owners_job_is_unknown_on_the_job_socket() {
    let w = World::new().await;
    let _a = w.start_box("a1", "ann", "a").await;
    let _b = w.start_box("b1", "bob", "b").await;
    eventually("both boxes", || async { (w.hosts("root").await.len() == 2).then_some(()) }).await;
    let (_, v) = w.call("bob", "POST", "/hosts/b1/sessions", json!({ "cwd": w.cwd() })).await;
    let bobs = v["session_id"].as_str().unwrap().to_string();

    let mut ws = job_socket(&w, "ann").await;
    ws.send(watch(&[&bobs])).await.unwrap();
    assert_eq!(frame(&mut ws).await, json!({ "type": "job", "job": bobs, "state": "unknown", "cursor": 0, "online": false }), "not forbidden: unknown");
    ws.send(text(json!({ "type": "cancel", "id": 1, "job": bobs }))).await.unwrap();
    let r = frame(&mut ws).await;
    assert_eq!((r["type"].as_str(), r["ok"].as_bool()), (Some("result"), Some(false)), "{r}");
    assert!(!r.to_string().contains("b1"), "{r}");

    // root sees it.
    let mut ws = job_socket(&w, "root").await;
    ws.send(watch(&[&bobs])).await.unwrap();
    let f = frame(&mut ws).await;
    assert_eq!((f["state"].as_str(), f["host"].as_str()), (Some("finished"), Some("b1")), "{f}");
}
