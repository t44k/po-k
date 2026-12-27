//! Pictures in a conversation: what tools hand Claude, and what people attach.
//!
//! They are kept next to the event log, as `<session dir>/images/<id>`, named
//! by the SHA-256 of their bytes. Events refer to them as `image_id`, and the
//! link sends them to the server before those events (see `link.rs`).

use pok_proto::{image_type, is_image_id, MAX_IMAGE_BYTES};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

const DIR: &str = "images";

fn path(dir: &Path, id: &str) -> PathBuf {
    dir.join(DIR).join(id)
}

/// The id of a picture: its SHA-256, hex.
pub fn id_of(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

/// Keep a picture of the session in `dir`. Its id, unless it is no picture
/// Claude can see, too large, or cannot be written.
pub fn keep(dir: &Path, bytes: &[u8]) -> Option<String> {
    if bytes.len() > MAX_IMAGE_BYTES || image_type(bytes).is_none() {
        return None;
    }
    let id = id_of(bytes);
    let target = path(dir, &id);
    if target.exists() {
        return Some(id);
    }
    // Whole or not at all: the link may read it at any moment.
    let part = target.with_extension("part");
    let written = std::fs::create_dir_all(dir.join(DIR)).and_then(|_| std::fs::write(&part, bytes)).and_then(|_| std::fs::rename(&part, &target));
    match written {
        Ok(()) => Some(id),
        Err(e) => {
            tracing::warn!(path = %target.display(), error = %e, "cannot keep a picture of the conversation");
            None
        }
    }
}

/// A picture kept in `dir`.
pub fn read(dir: &Path, id: &str) -> Option<Vec<u8>> {
    if !is_image_id(id) {
        return None;
    }
    std::fs::read(path(dir, id)).ok()
}

/// The pictures an event refers to, in order, each once.
pub fn ids(payload: &Value) -> Vec<String> {
    fn walk(v: &Value, out: &mut Vec<String>) {
        match v {
            Value::Array(a) => a.iter().for_each(|v| walk(v, out)),
            Value::Object(o) => {
                if let Some(id) = o.get("image_id").and_then(Value::as_str).filter(|id| is_image_id(id)) {
                    if !out.iter().any(|have| have == id) {
                        out.push(id.to_string());
                    }
                }
                o.values().for_each(|v| walk(v, out));
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(payload, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\nrest";

    #[test]
    fn pictures_are_kept_under_their_hash() {
        let dir = tempfile::tempdir().unwrap();
        let id = keep(dir.path(), PNG).unwrap();
        assert_eq!(id, id_of(PNG));
        assert!(is_image_id(&id));
        assert_eq!(keep(dir.path(), PNG).as_deref(), Some(id.as_str()), "the same picture twice is one file");
        assert_eq!(read(dir.path(), &id).unwrap(), PNG);
        assert_eq!(std::fs::read_dir(dir.path().join(DIR)).unwrap().count(), 1);
        assert_eq!(keep(dir.path(), b"<svg/>"), None, "not a picture Claude sees");
        assert_eq!(read(dir.path(), "../../etc/passwd"), None);
        assert_eq!(read(dir.path(), &id_of(b"other")), None);
    }

    #[test]
    fn events_name_their_pictures() {
        let (a, b) = ("a".repeat(64), "b".repeat(64));
        let p = json!({
            "content": [{ "type": "image", "image_id": a }, { "type": "text", "text": "x" }, { "type": "image", "image_id": a }],
            "files": [{ "name": "x.png", "image_id": b }, { "name": "y.png", "image_id": "../y" }],
        });
        assert_eq!(ids(&p), [a, b]);
        assert!(ids(&json!({ "text": "no pictures" })).is_empty());
    }
}
