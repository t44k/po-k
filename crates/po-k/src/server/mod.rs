//! `po-k serve`: the one place everything is visible and steered from. It runs
//! no Claude itself; boxes connect to it ([`client_ws`]), people use the
//! dashboard ([`ui`]), agents the HTTP API ([`http`]), webhooks ([`hub`]) and
//! the job socket ([`agent_ws`]).
//!
//! Another program can run it inside its own: [`start`] gives a router to
//! mount (under any prefix) and a handle that stops the background work.

use anyhow::Result;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle;

use crate::auth::{Auth, Token, TokenAuth};
use crate::config::Config;

pub mod agent_ws;
pub mod client_ws;
pub mod db;
pub mod event_bus;
pub mod fleet;
pub mod http;
pub mod hub;
pub mod notify;
pub mod query;
pub mod ui;

/// Shared service state, cloned into every handler and background task.
#[derive(Clone)]
pub struct AppState {
    pub auth: Arc<dyn Auth>,
    pub config: Arc<Config>,
    pub db: db::Db,
    pub fleet: fleet::Fleet,
    /// Watches and webhook delivery.
    pub hub: hub::Hub,
    /// What the dashboard tells a person whose boxes are not connected yet.
    /// `None`: the `po-k --server …` command.
    pub client_hint: Option<Arc<str>>,
    /// How often [`Auth::still_valid`] is asked about each connected box, and
    /// [`Auth::api`] about each open job socket.
    pub client_recheck: Duration,
    /// The embedding program's page around the dashboard; `None`: po-k's own.
    pub frame: Option<Arc<dyn ui::Frame>>,
    /// The job sockets that are open ([`agent_ws`]).
    pub agents: agent_ws::Agents,
    background: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl AppState {
    /// Standalone: one token for everything.
    pub async fn new(token: Token, config: Config, db: db::Db) -> Result<Self> {
        Self::with_auth(Arc::new(TokenAuth(token)), config, db).await
    }

    pub async fn with_auth(auth: Arc<dyn Auth>, config: Config, db: db::Db) -> Result<Self> {
        Ok(Self {
            auth,
            config: Arc::new(config),
            fleet: fleet::Fleet::load(db.clone()).await?,
            db,
            hub: hub::Hub::new(),
            client_hint: None,
            client_recheck: Duration::from_secs(60),
            frame: None,
            agents: Default::default(),
            background: Default::default(),
        })
    }

    /// Resume watches and webhook delivery from the database.
    pub async fn start_background(&self) {
        hub::watcher::respawn_all(self).await;
        let deliver = hub::deliver::spawn(self.clone());
        self.background.lock().unwrap().push(deliver);
    }

    /// Send a notification to this ntfy topic whenever a session stops.
    pub fn notify_to(&self, url: &str) -> Result<()> {
        let task = notify::spawn(self.fleet.clone(), url)?;
        self.background.lock().unwrap().push(task);
        Ok(())
    }

    /// Stop the background work: webhook delivery, watches, notifications.
    pub async fn stop_background(&self) {
        for task in self.background.lock().unwrap().drain(..) {
            task.abort();
        }
        self.hub.abort_all().await;
    }
}

/// What a program that embeds the server decides.
pub struct Options {
    /// The database; a file of its own (po-k's tables have plain names).
    pub db: PathBuf,
    pub auth: Arc<dyn Auth>,
    /// An ntfy topic told about every session that stops. Everybody's
    /// sessions go there: leave it out where people should not see each
    /// other's.
    pub notify_url: Option<String>,
    /// See [`AppState::client_hint`].
    pub client_hint: Option<String>,
    /// See [`AppState::client_recheck`]; `None`: every minute.
    pub client_recheck: Option<Duration>,
    /// Puts the dashboard into the embedding program's own page: its header
    /// above, its title, icon and styles ([`ui::Frame`]). `None`: po-k's page.
    pub frame: Option<Arc<dyn ui::Frame>>,
}

/// A running server, for a program that embeds it.
pub struct Server {
    state: AppState,
}

/// Open the database, load the fleet and start the background work. Serve
/// [`Server::router`] wherever you like; the dashboard works under any path
/// prefix (`Router::nest_service("/pok", server.router())`).
pub async fn start(opts: Options) -> Result<Server> {
    let db = db::open(&opts.db).await?;
    let mut state = AppState::with_auth(opts.auth, Config::default(), db).await?;
    state.client_hint = opts.client_hint.filter(|h| !h.trim().is_empty()).map(Arc::from);
    state.frame = opts.frame;
    if let Some(every) = opts.client_recheck {
        state.client_recheck = every;
    }
    state.start_background().await;
    if let Some(url) = opts.notify_url.as_deref().map(str::trim).filter(|u| !u.is_empty()) {
        state.notify_to(url)?;
    }
    Ok(Server { state })
}

impl Server {
    pub fn router(&self) -> axum::Router {
        http::router(self.state.clone())
    }

    pub fn fleet(&self) -> &fleet::Fleet {
        &self.state.fleet
    }

    pub fn state(&self) -> &AppState {
        &self.state
    }

    /// Stop the background work. Connections end with the HTTP server that
    /// serves the router.
    pub async fn shutdown(&self) {
        self.state.stop_background().await;
    }
}
