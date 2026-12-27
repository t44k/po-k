//! SQLite: what the fleet reported. Written by [`super::fleet`] only.
//!
//! The box that runs a session numbers its events; `(sid, seq)` is the primary
//! key, so a replay after a reconnect cannot store anything twice.

use anyhow::{Context, Result};
use pok_proto::{Event, HostInfo, SessionInfo};
use serde_json::Value;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::SqlitePool;
use std::path::Path;
use std::time::Duration;

use super::fleet::{Fold, Row};

pub type Db = SqlitePool;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS sessions (
    sid      TEXT PRIMARY KEY,
    host     TEXT NOT NULL,
    info     TEXT NOT NULL,
    fold     TEXT NOT NULL,
    last_seq INTEGER NOT NULL DEFAULT 0,
    lost_at  TEXT,
    owner    TEXT
);
CREATE TABLE IF NOT EXISTS events (
    sid     TEXT NOT NULL,
    seq     INTEGER NOT NULL,
    ts      TEXT NOT NULL,
    kind    TEXT NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (sid, seq)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS events_by_kind ON events (sid, kind, seq);
CREATE TABLE IF NOT EXISTS images (
    sid        TEXT NOT NULL,
    id         TEXT NOT NULL,
    media_type TEXT NOT NULL,
    data       BLOB NOT NULL,
    PRIMARY KEY (sid, id)
);
CREATE TABLE IF NOT EXISTS clients (
    host         TEXT PRIMARY KEY,
    info         TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    owner        TEXT
);
"#;

/// Columns added after a table was first made: `(table, column, type)`.
const ADDED: &[(&str, &str, &str)] = &[("sessions", "owner", "TEXT"), ("clients", "owner", "TEXT")];

pub async fn open(path: &Path) -> Result<Db> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .busy_timeout(Duration::from_secs(5));
    let db = SqlitePoolOptions::new().max_connections(8).connect_with(opts).await.with_context(|| format!("opening {}", path.display()))?;
    // Transcripts hold whatever Claude read on the boxes.
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    sqlx::raw_sql(SCHEMA).execute(&db).await.context("creating tables")?;
    for (table, column, kind) in ADDED {
        let have: Vec<(String,)> = sqlx::query_as(&format!("SELECT name FROM pragma_table_info('{table}')")).fetch_all(&db).await?;
        if !have.iter().any(|(c,)| c == column) {
            sqlx::raw_sql(&format!("ALTER TABLE {table} ADD COLUMN {column} {kind}")).execute(&db).await.with_context(|| format!("adding {table}.{column}"))?;
        }
    }
    super::hub::store::apply_schema(&db).await?;
    Ok(db)
}

// ---- clients ----

/// Every box: what it reported, its owner, when it was last seen.
pub async fn load_clients(db: &Db) -> Result<Vec<(HostInfo, Option<String>, String)>> {
    let rows: Vec<(String, Option<String>, String)> =
        sqlx::query_as("SELECT info, owner, last_seen_at FROM clients").fetch_all(db).await.context("reading clients")?;
    Ok(rows.into_iter().filter_map(|(i, owner, seen)| Some((serde_json::from_str(&i).ok()?, owner, seen))).collect())
}

pub async fn save_client(db: &Db, info: &HostInfo, owner: Option<&str>, seen: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO clients (host, info, last_seen_at, owner) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(host) DO UPDATE SET info = ?2, last_seen_at = ?3, owner = ?4",
    )
        .bind(&info.host)
        .bind(serde_json::to_string(info)?)
        .bind(seen)
        .bind(owner)
        .execute(db)
        .await
        .context("saving client")?;
    Ok(())
}

pub async fn delete_client(db: &Db, host: &str) -> Result<()> {
    sqlx::query("DELETE FROM clients WHERE host = ?1").bind(host).execute(db).await.context("deleting client")?;
    Ok(())
}

// ---- sessions ----

pub async fn load_sessions(db: &Db) -> Result<Vec<Row>> {
    type Columns = (String, Option<String>, String, String, i64, Option<String>);
    let rows: Vec<Columns> =
        sqlx::query_as("SELECT host, owner, info, fold, last_seq, lost_at FROM sessions").fetch_all(db).await.context("reading sessions")?;
    rows.into_iter()
        .map(|(host, owner, info, fold, last_seq, lost_at)| {
            let info: SessionInfo = serde_json::from_str(&info).context("session info")?;
            let fold: Fold = serde_json::from_str(&fold).context("session state")?;
            Ok(Row { host, owner, info, fold, last_seq, lost_at })
        })
        .collect()
}

/// Store a session with the events that led to this state, all or nothing.
pub async fn save_session(db: &Db, row: &Row, events: &[Event]) -> Result<()> {
    let mut tx = db.begin().await.context("begin")?;
    for e in events {
        sqlx::query("INSERT OR IGNORE INTO events (sid, seq, ts, kind, payload) VALUES (?1, ?2, ?3, ?4, ?5)")
            .bind(&row.info.session_id)
            .bind(e.seq)
            .bind(&e.ts)
            .bind(&e.kind)
            .bind(serde_json::to_string(&e.payload)?)
            .execute(&mut *tx)
            .await
            .context("storing event")?;
    }
    sqlx::query(
        "INSERT INTO sessions (sid, host, info, fold, last_seq, lost_at, owner) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(sid) DO UPDATE SET host = ?2, info = ?3, fold = ?4, last_seq = ?5, lost_at = ?6, owner = ?7",
    )
    .bind(&row.info.session_id)
    .bind(&row.host)
    .bind(serde_json::to_string(&row.info)?)
    .bind(serde_json::to_string(&row.fold)?)
    .bind(row.last_seq)
    .bind(&row.lost_at)
    .bind(&row.owner)
    .execute(&mut *tx)
    .await
    .context("storing session")?;
    tx.commit().await.context("commit")
}

pub async fn delete_session(db: &Db, sid: &str) -> Result<()> {
    let mut tx = db.begin().await?;
    sqlx::query("DELETE FROM events WHERE sid = ?1").bind(sid).execute(&mut *tx).await?;
    sqlx::query("DELETE FROM images WHERE sid = ?1").bind(sid).execute(&mut *tx).await?;
    sqlx::query("DELETE FROM sessions WHERE sid = ?1").bind(sid).execute(&mut *tx).await?;
    tx.commit().await.context("deleting session")
}

// ---- events ----

#[derive(sqlx::FromRow)]
struct Raw {
    seq: i64,
    ts: String,
    kind: String,
    payload: String,
}

impl From<Raw> for Event {
    fn from(r: Raw) -> Self {
        Event { seq: r.seq, ts: r.ts, kind: r.kind, payload: serde_json::from_str(&r.payload).unwrap_or(Value::Null) }
    }
}

/// Which events a reader wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum View {
    All,
    /// The conversation only, see [`pok_proto::kinds::TRANSCRIPT_KINDS`].
    Transcript,
}

impl View {
    fn filter(self) -> String {
        match self {
            View::All => String::new(),
            View::Transcript => {
                let kinds: Vec<String> = pok_proto::kinds::TRANSCRIPT_KINDS.iter().map(|k| format!("'{k}'")).collect();
                format!("AND kind IN ({})", kinds.join(", "))
            }
        }
    }
}

/// Up to `limit` events after `seq`, oldest first.
pub async fn events_after(db: &Db, sid: &str, view: View, seq: i64, limit: i64) -> Result<Vec<Event>> {
    let q = format!("SELECT seq, ts, kind, payload FROM events WHERE sid = ?1 AND seq > ?2 {} ORDER BY seq LIMIT ?3", view.filter());
    let rows: Vec<Raw> = sqlx::query_as(&q).bind(sid).bind(seq).bind(limit).fetch_all(db).await.context("reading events")?;
    Ok(rows.into_iter().map(Event::from).collect())
}

/// The last `limit` events before `seq`, oldest first.
pub async fn events_before(db: &Db, sid: &str, view: View, seq: i64, limit: i64) -> Result<Vec<Event>> {
    let q = format!("SELECT seq, ts, kind, payload FROM events WHERE sid = ?1 AND seq < ?2 {} ORDER BY seq DESC LIMIT ?3", view.filter());
    let mut rows: Vec<Raw> = sqlx::query_as(&q).bind(sid).bind(seq).bind(limit).fetch_all(db).await.context("reading events")?;
    rows.reverse();
    Ok(rows.into_iter().map(Event::from).collect())
}

pub async fn event(db: &Db, sid: &str, seq: i64) -> Result<Option<Event>> {
    let row: Option<Raw> =
        sqlx::query_as("SELECT seq, ts, kind, payload FROM events WHERE sid = ?1 AND seq = ?2").bind(sid).bind(seq).fetch_optional(db).await?;
    Ok(row.map(Event::from))
}

pub async fn latest_of_kind(db: &Db, sid: &str, kind: &str) -> Result<Option<Event>> {
    let row: Option<Raw> = sqlx::query_as("SELECT seq, ts, kind, payload FROM events WHERE sid = ?1 AND kind = ?2 ORDER BY seq DESC LIMIT 1")
        .bind(sid)
        .bind(kind)
        .fetch_optional(db)
        .await?;
    Ok(row.map(Event::from))
}

// ---- pictures ----

/// Keep a picture of a session's conversation. The id is its hash, so one
/// that is there already is the same.
pub async fn save_image(db: &Db, sid: &str, id: &str, media_type: &str, data: &[u8]) -> Result<()> {
    sqlx::query("INSERT OR IGNORE INTO images (sid, id, media_type, data) VALUES (?1, ?2, ?3, ?4)")
        .bind(sid)
        .bind(id)
        .bind(media_type)
        .bind(data)
        .execute(db)
        .await
        .context("storing a picture")?;
    Ok(())
}

/// `(media type, bytes)`
pub async fn image(db: &Db, sid: &str, id: &str) -> Result<Option<(String, Vec<u8>)>> {
    sqlx::query_as("SELECT media_type, data FROM images WHERE sid = ?1 AND id = ?2").bind(sid).bind(id).fetch_optional(db).await.context("reading a picture")
}
