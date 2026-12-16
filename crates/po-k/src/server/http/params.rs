//! Query-string parsing shared by the page and wait endpoints. Kept
//! hand-rolled so the exact 400 messages stay stable.

use crate::server::query;

pub struct Page {
    pub offset: i64,
    pub size: i64,
    pub wait: u64,
    pub follow: bool,
}

/// Required `offset` + `size` (and optional `wait`, `follow`). `offset >= -1`
/// (`-1` = tail), `size > 0`. `follow=1` pins a tail request to the session's
/// current cursor so it long-polls for *new* events.
pub fn page(q: &str) -> Result<Page, String> {
    let offset = qget(q, "offset").and_then(|s| s.parse::<i64>().ok());
    let size = qget(q, "size").and_then(|s| s.parse::<i64>().ok());
    let wait = qget(q, "wait").and_then(|s| s.parse().ok()).unwrap_or(query::DEFAULT_WAIT);
    match (offset, size) {
        (Some(offset), Some(size)) if offset >= -1 && size > 0 => Ok(Page { offset, size, wait, follow: flag(q, "follow") }),
        (Some(_), Some(_)) => Err("offset must be >= -1 and size must be > 0".into()),
        _ => Err("offset and size query parameters are required".into()),
    }
}

/// `since` (default 0) and `timeout` for `/wait`.
pub fn wait(q: &str) -> (i64, u64) {
    (since(q), qget(q, "timeout").and_then(|s| s.parse().ok()).unwrap_or(query::BOUNDARY_WAIT_DEFAULT))
}

pub fn since(q: &str) -> i64 {
    qget(q, "since").and_then(|s| s.parse().ok()).unwrap_or(0)
}

pub fn flag(q: &str, key: &str) -> bool {
    matches!(qget(q, key).as_deref(), Some("1" | "true" | "yes"))
}

pub fn qget(query: &str, key: &str) -> Option<String> {
    serde_urlencoded::from_str::<Vec<(String, String)>>(query)
        .ok()?
        .into_iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsing() {
        assert_eq!(qget("offset=5&wait=0", "offset"), Some("5".into()));
        let p = page("offset=7&size=100&wait=10").unwrap();
        assert_eq!((p.offset, p.size, p.wait, p.follow), (7, 100, 10, false));
        let p = page("offset=-1&size=50&follow=1").unwrap();
        assert_eq!((p.offset, p.size, p.wait, p.follow), (-1, 50, query::DEFAULT_WAIT, true));
        assert!(!page("offset=-1&size=5&follow=off").unwrap().follow);
        for bad in ["size=10", "offset=0", "offset=0&size=0", "offset=-2&size=10", "offset=x&size=1"] {
            assert!(page(bad).is_err_and(|e| e.contains("offset")), "{bad}");
        }
        assert_eq!(wait("since=4&timeout=9"), (4, 9));
        assert_eq!(wait(""), (0, 60));
    }
}
