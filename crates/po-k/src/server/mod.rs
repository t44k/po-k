//! `po-k serve`: the one place everything is visible and steered from. It runs
//! no Claude itself; boxes connect to it ([`client_ws`]), people use the
//! dashboard ([`ui`]), agents the HTTP API ([`http`]) and webhooks ([`hub`]).

use anyhow::Result;
use std::sync::Arc;

use crate::auth::Token;
use crate::config::Config;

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
    pub token: Token,
    pub config: Arc<Config>,
    pub db: db::Db,
    pub fleet: fleet::Fleet,
    /// Watches and webhook delivery.
    pub hub: hub::Hub,
}

impl AppState {
    pub async fn new(token: Token, config: Config, db: db::Db) -> Result<Self> {
        Ok(Self { token, config: Arc::new(config), fleet: fleet::Fleet::load(db.clone()).await?, db, hub: hub::Hub::new() })
    }

    /// Resume watches and webhook delivery from the database.
    pub async fn start_background(&self) {
        hub::watcher::respawn_all(self).await;
        hub::deliver::spawn(self.clone());
    }
}
