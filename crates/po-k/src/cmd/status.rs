//! `po-k status` — config, token, and whether a server answers.

use anyhow::Result;
use std::time::Duration;

use crate::client::link;
use crate::config;

pub async fn run() -> Result<()> {
    let cfg_path = config::default_config_path();
    let cfg = config::load_from(&cfg_path)?;
    let token_path = config::expand_path(&cfg.auth.bearer_token_file);
    let server = std::env::var("POK_SERVER").unwrap_or_else(|_| cfg.client.server_url.clone());
    let (role, url) = if server.trim().is_empty() {
        let port = cfg.server.socket_addr()?.port();
        ("server", format!("http://127.0.0.1:{port}/health"))
    } else {
        let ws = link::ws_url(&server)?;
        ("client", format!("{}/health", ws.replacen("ws", "http", 1).trim_end_matches(pok_proto::CLIENT_WS_PATH)))
    };
    let http = reqwest::Client::builder().timeout(Duration::from_secs(3)).build()?;
    let live = match http.get(&url).send().await {
        Ok(r) if r.status().is_success() => {
            let v: serde_json::Value = r.json().await.unwrap_or_default();
            format!("server v{} · {} boxes · {} sessions · {} watches", v["version"].as_str().unwrap_or("?"), v["hosts"], v["sessions"], v["watches"])
        }
        Ok(r) => format!("HTTP {}", r.status()),
        Err(_) => "no answer".to_string(),
    };
    println!("po-k {} ({role})", crate::version::VERSION);
    println!("  config {}", if cfg_path.exists() { cfg_path.display().to_string() } else { "defaults".into() });
    println!("  token  {} ({})", token_path.display(), if token_path.exists() { "ok" } else { "MISSING" });
    println!("  {url}: {live}");
    Ok(())
}
