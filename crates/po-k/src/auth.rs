//! Who may do what.
//!
//! Standalone, one token opens everything ([`TokenAuth`]): server, clients,
//! agents and the dashboard login. Loaded from `auth.bearer_token_file`;
//! `POK_TOKEN` can seed that file at startup. Every route except `/health`,
//! `/help`, `/docs` and the dashboard's files requires
//! `Authorization: Bearer <token>`.
//!
//! A program that embeds the server brings its own [`Auth`]: it says who a
//! request comes from, which boxes they may see ([`Scope`]), and under which
//! name and owner a connecting box is let in ([`ClientGrant`]).

use anyhow::{Context, Result};
use axum::body::Body;
use axum::extract::State;
use axum::http::request::Parts;
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use hmac::{Hmac, Mac};
use serde_json::json;
use sha2::Sha256;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use crate::util::now_epoch;

// ---- the token ----

#[derive(Debug, Clone)]
pub struct Token {
    value: Arc<String>,
}

impl Token {
    pub fn new(value: impl Into<String>) -> Self {
        Self { value: Arc::new(value.into()) }
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading {}", path.display()))?;
        let trimmed = raw.trim().to_string();
        if trimmed.is_empty() {
            anyhow::bail!(
                "{} is empty — run `po-k init` or set POK_TOKEN to generate one",
                path.display()
            );
        }
        Ok(Self {
            value: Arc::new(trimmed),
        })
    }

    /// The raw secret. Treat as sensitive.
    pub fn raw(&self) -> &str {
        &self.value
    }

    /// Constant-time-ish equality (no early exit on the first mismatch).
    pub fn matches(&self, candidate: &str) -> bool {
        let a = self.value.as_bytes();
        let b = candidate.as_bytes();
        if a.len() != b.len() {
            return false;
        }
        let mut diff: u8 = 0;
        for (x, y) in a.iter().zip(b.iter()) {
            diff |= x ^ y;
        }
        diff == 0
    }
}

/// 32 random bytes, hex-encoded (64 chars).
pub fn generate_hex_token() -> String {
    use rand::RngCore;
    let mut buf = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut buf);
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

/// Write a token file with mode 0600 (creating parent dirs).
pub fn write_token_file(path: &Path, value: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    std::fs::write(path, value.trim()).with_context(|| format!("writing {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("chmod 0600 {}", path.display()))?;
    Ok(())
}

/// Extract the bearer from an `Authorization` header value (`Bearer x` or
/// `bearer x`).
pub fn bearer_from_header(value: &str) -> Option<&str> {
    value
        .strip_prefix("Bearer ")
        .or_else(|| value.strip_prefix("bearer "))
        .map(str::trim)
}

/// The bearer of a request, if it has one.
pub fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(bearer_from_header)
}

// ---- who, and what they see ----

/// Which boxes somebody sees. A box's owner comes from its [`ClientGrant`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    /// Every box, and the parts that are not about one box: watches,
    /// webhooks, notifications.
    All,
    /// Only the boxes of this owner, and their sessions.
    Owner(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    /// For logs: who this is.
    pub label: String,
    pub scope: Scope,
}

impl Principal {
    pub fn all(label: impl Into<String>) -> Self {
        Self { label: label.into(), scope: Scope::All }
    }

    pub fn owner(owner: impl Into<String>) -> Self {
        let owner = owner.into();
        Self { label: owner.clone(), scope: Scope::Owner(owner) }
    }

    pub fn sees_all(&self) -> bool {
        self.scope == Scope::All
    }

    /// May this principal see a box (or session) with this owner?
    pub fn permits(&self, owner: Option<&str>) -> bool {
        match &self.scope {
            Scope::All => true,
            Scope::Owner(o) => owner == Some(o.as_str()),
        }
    }
}

/// What a connecting box is let in as.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientGrant {
    /// The name the box gets, whatever it calls itself. `None`: its own.
    pub host: Option<String>,
    /// Whose box it is; see [`Scope::Owner`].
    pub owner: Option<String>,
}

/// A refusal, with the status and message to answer with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Denied {
    pub status: StatusCode,
    pub error: String,
}

impl Denied {
    pub fn unauthorized(error: impl Into<String>) -> Self {
        Self { status: StatusCode::UNAUTHORIZED, error: error.into() }
    }

    pub fn forbidden(error: impl Into<String>) -> Self {
        Self { status: StatusCode::FORBIDDEN, error: error.into() }
    }
}

impl IntoResponse for Denied {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.error }))).into_response()
    }
}

/// Decides who a request comes from. All methods see the request head only.
pub trait Auth: Send + Sync + 'static {
    /// The HTTP API (and `po-k mcp`, which uses it).
    fn api(&self, req: &Parts) -> Result<Principal, Denied>;

    /// The dashboard: `GET /ui/session` and its WebSocket.
    fn dashboard(&self, req: &Parts) -> Result<Principal, Denied>;

    /// A box's client, at `GET /client`, before the WebSocket is accepted.
    fn client(&self, req: &Parts) -> Result<ClientGrant, Denied>;

    /// Asked every minute while a box stays connected; `false` ends the
    /// connection (its grant was withdrawn, say the box was deleted).
    fn still_valid(&self, _grant: &ClientGrant) -> bool {
        true
    }

    /// `POST /ui/login`: exchange a token typed into the dashboard for the
    /// value of the login cookie.
    fn login(&self, _token: &str) -> Result<String, Denied> {
        Err(Denied { status: StatusCode::NOT_FOUND, error: "this dashboard signs in elsewhere".into() })
    }

    /// Where the dashboard sends a browser that is not signed in. `None`: the
    /// dashboard asks for the token itself.
    fn login_url(&self) -> Option<String> {
        None
    }
}

// ---- standalone: one token ----

/// The dashboard's login cookie.
pub const COOKIE: &str = "pok_ui";
pub const LOGIN_DAYS: u64 = 30;

/// One token for everything, everybody sees everything, boxes name themselves.
#[derive(Debug, Clone)]
pub struct TokenAuth(pub Token);

impl TokenAuth {
    fn check_bearer(&self, headers: &HeaderMap) -> Result<(), Denied> {
        let Some(presented) = bearer(headers) else {
            return Err(Denied::unauthorized(
                "missing or malformed Authorization header — expected `Authorization: Bearer <token>` (token at ~/.config/po-k/auth.token)",
            ));
        };
        if !self.0.matches(presented) {
            return Err(Denied::unauthorized("invalid bearer token"));
        }
        Ok(())
    }
}

impl Auth for TokenAuth {
    fn api(&self, req: &Parts) -> Result<Principal, Denied> {
        self.check_bearer(&req.headers).map(|()| Principal::all("token"))
    }

    fn dashboard(&self, req: &Parts) -> Result<Principal, Denied> {
        match cookie(&req.headers).is_some_and(|v| cookie_valid(&self.0, v, now_epoch())) {
            true => Ok(Principal::all("dashboard")),
            false => Err(Denied::unauthorized("log in first")),
        }
    }

    fn client(&self, req: &Parts) -> Result<ClientGrant, Denied> {
        self.check_bearer(&req.headers).map(|()| ClientGrant::default())
    }

    fn login(&self, token: &str) -> Result<String, Denied> {
        match self.0.matches(token.trim()) {
            true => Ok(cookie_value(&self.0, now_epoch() + LOGIN_DAYS * 86_400)),
            false => Err(Denied::unauthorized("invalid token")),
        }
    }
}

fn mac(token: &Token, expires: u64) -> Hmac<Sha256> {
    let mut m = Hmac::<Sha256>::new_from_slice(token.raw().as_bytes()).expect("any key length");
    m.update(format!("po-k dashboard login {expires}").as_bytes());
    m
}

/// `<expiry>.<hmac>`: nothing to store, and a new fleet token logs everybody out.
pub fn cookie_value(token: &Token, expires: u64) -> String {
    let tag: String = mac(token, expires).finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect();
    format!("{expires}.{tag}")
}

pub fn cookie_valid(token: &Token, value: &str, now: u64) -> bool {
    let Some((expires, tag)) = value.split_once('.') else { return false };
    let Ok(expires) = expires.parse::<u64>() else { return false };
    if expires <= now || tag.len() != 64 {
        return false;
    }
    let bytes: Option<Vec<u8>> = (0..32).map(|i| u8::from_str_radix(tag.get(i * 2..i * 2 + 2)?, 16).ok()).collect();
    bytes.is_some_and(|b| mac(token, expires).verify_slice(&b).is_ok())
}

/// The value of the login cookie, if the request has one.
fn cookie(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|c| c.trim().split_once('='))
        .find(|(k, _)| *k == COOKIE)
        .map(|(_, v)| v)
}

// ---- middleware ----

/// The API's gate: asks [`Auth::api`] and hands the [`Principal`] to the
/// handlers as a request extension.
pub async fn require_api(State(auth): State<Arc<dyn Auth>>, req: Request<Body>, next: Next) -> Response {
    let (mut parts, body) = req.into_parts();
    match auth.api(&parts) {
        Ok(principal) => {
            parts.extensions.insert(principal);
            next.run(Request::from_parts(parts, body)).await
        }
        Err(denied) => denied.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(pairs: &[(&str, &str)]) -> Parts {
        let mut req = Request::builder();
        for (k, v) in pairs {
            req = req.header(*k, *v);
        }
        req.body(()).unwrap().into_parts().0
    }

    #[test]
    fn matches_exact() {
        let t = Token::new("abc");
        assert!(t.matches("abc"));
        assert!(!t.matches("abd"));
        assert!(!t.matches("ab"));
        assert!(!t.matches("abcd"));
    }

    #[test]
    fn generated_token_is_64_hex_chars() {
        let t = generate_hex_token();
        assert_eq!(t.len(), 64);
        assert!(t.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn bearer_prefix_is_case_tolerant() {
        assert_eq!(bearer_from_header("Bearer x"), Some("x"));
        assert_eq!(bearer_from_header("bearer x"), Some("x"));
        assert_eq!(bearer_from_header("Basic x"), None);
    }

    #[test]
    fn token_file_round_trip_is_0600() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("sub").join("auth.token");
        write_token_file(&p, "  tok \n").unwrap();
        assert_eq!(Token::from_file(&p).unwrap().raw(), "tok");
        let mode = std::fs::metadata(&p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[test]
    fn login_cookies_expire_and_depend_on_the_token() {
        let t = Token::new("secret");
        let v = cookie_value(&t, 1000);
        assert!(cookie_valid(&t, &v, 999));
        assert!(!cookie_valid(&t, &v, 1000));
        assert!(!cookie_valid(&Token::new("other"), &v, 999));
        assert!(!cookie_valid(&t, &v.replacen("1000", "9999", 1), 999), "the expiry is signed");
        for junk in ["", ".", "1000.", "x.y", "9999.zz", &format!("9999.{}", "é".repeat(32))] {
            assert!(!cookie_valid(&t, junk, 1), "{junk:?}");
        }
    }

    #[test]
    fn the_token_opens_everything_and_names_nobody() {
        let a = TokenAuth(Token::new("t"));
        assert_eq!(a.api(&parts(&[("authorization", "Bearer t")])).unwrap().scope, Scope::All);
        assert_eq!(a.api(&parts(&[])).unwrap_err().status, StatusCode::UNAUTHORIZED);
        assert_eq!(a.api(&parts(&[("authorization", "Bearer x")])).unwrap_err().error, "invalid bearer token");
        assert_eq!(a.client(&parts(&[("authorization", "Bearer t")])).unwrap(), ClientGrant::default());
        let cookie = format!("{COOKIE}={}", a.login("t").unwrap());
        assert!(a.dashboard(&parts(&[("cookie", &cookie)])).unwrap().sees_all());
        assert!(a.dashboard(&parts(&[("authorization", "Bearer t")])).is_err(), "the dashboard wants its cookie");
        assert_eq!(a.login("x").unwrap_err().status, StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn an_owner_sees_their_own_only() {
        let p = Principal::owner("ann");
        assert!(p.permits(Some("ann")));
        assert!(!p.permits(Some("bob")));
        assert!(!p.permits(None), "a box without owner is nobody's to see but All");
        assert!(Principal::all("x").permits(None));
    }
}
