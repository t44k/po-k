//! Files that come with a prompt. They are saved to `<cwd>/.po-k-inbox/`, so
//! Claude can read them with its own tools; images also go into the prompt
//! itself, so it sees them right away. (Claude Code scales large images down
//! and leaves out damaged ones.)

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use pok_proto::{image_type, Attachment, MAX_FILES_BYTES};
use serde_json::{json, Value};
use std::io::Write;
use std::path::{Path, PathBuf};

const INBOX: &str = ".po-k-inbox";

/// `(status, message)` of a refused file.
pub type Refused = (u16, String);

#[derive(Debug, Clone)]
pub struct Saved {
    pub name: String,
    pub path: PathBuf,
    pub bytes: usize,
    /// `(media type, base64)` if Claude can look at it directly.
    image: Option<(&'static str, String)>,
    /// Where the conversation keeps a copy of the picture, see `images.rs`.
    pub image_id: Option<String>,
}

impl Saved {
    /// `(media type, base64)` if the agent can look at the picture directly.
    pub fn image_for_grok(&self) -> Option<(&'static str, &str)> {
        self.image.as_ref().map(|(t, d)| (*t, d.as_str()))
    }
}

/// The name becomes a path and a line in the prompt.
fn check_name(name: &str) -> Result<(), Refused> {
    if name.is_empty() || name == "." || name == ".." || name.len() > 200 || name.contains(['/', '\\']) || name.contains(char::is_control) {
        return Err((400, format!("filename {name:?} must be a bare name (no slashes)")));
    }
    Ok(())
}

fn decode(name: &str, content_base64: &str) -> Result<Vec<u8>, Refused> {
    STANDARD.decode(content_base64).map_err(|e| (400, format!("{name}: content_base64: {e}")))
}

/// The inbox directory. It keeps itself out of git.
fn inbox(cwd: &str) -> std::io::Result<PathBuf> {
    let dir = Path::new(cwd).join(INBOX);
    std::fs::create_dir_all(&dir)?;
    match std::fs::OpenOptions::new().write(true).create_new(true).open(dir.join(".gitignore")) {
        Ok(mut f) => f.write_all(b"*\n")?,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    Ok(dir)
}

/// Write a file under exactly this name, replacing an older one.
pub fn upload(cwd: &str, name: &str, content_base64: &str) -> Result<(PathBuf, usize), Refused> {
    check_name(name)?;
    let bytes = decode(name, content_base64)?;
    let target = Path::new(cwd).join(INBOX).join(name);
    inbox(cwd).and_then(|_| std::fs::write(&target, &bytes)).map_err(|e| (500, format!("writing {}: {e}", target.display())))?;
    Ok((target, bytes.len()))
}

/// Save what came with a prompt. All or nothing is checked before the first
/// file is written. Every pasted picture is called `image.png`, so a taken
/// name gets a number instead of being replaced. `keep` gets the pictures,
/// for the transcript, and says under which id it keeps them.
pub fn save(cwd: &str, files: Vec<Attachment>, mut keep: impl FnMut(&[u8]) -> Option<String>) -> Result<Vec<Saved>, Refused> {
    let mut decoded = Vec::new();
    let mut total = 0;
    for f in files {
        check_name(&f.filename)?;
        let bytes = decode(&f.filename, &f.content_base64)?;
        total += bytes.len();
        if total > MAX_FILES_BYTES {
            return Err((413, format!("the files of one message may have {} MB together", MAX_FILES_BYTES >> 20)));
        }
        decoded.push((f, bytes));
    }
    decoded
        .into_iter()
        .map(|(f, bytes)| {
            let (name, path) = create(cwd, &f.filename, &bytes).map_err(|e| (500, format!("saving {}: {e}", f.filename)))?;
            let image = image_type(&bytes).map(|t| (t, f.content_base64));
            let image_id = image.as_ref().and_then(|_| keep(&bytes));
            Ok(Saved { name, path, bytes: bytes.len(), image, image_id })
        })
        .collect()
}

fn create(cwd: &str, name: &str, bytes: &[u8]) -> std::io::Result<(String, PathBuf)> {
    let dir = inbox(cwd)?;
    let (stem, ext) = match name.rfind('.') {
        Some(i) if i > 0 => name.split_at(i),
        _ => (name, ""),
    };
    for n in 1.. {
        let name = if n == 1 { name.to_string() } else { format!("{stem}-{n}{ext}") };
        let path = dir.join(&name);
        match std::fs::OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(mut f) => return f.write_all(bytes).map(|_| (name, path)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    unreachable!("numbers do not run out")
}

/// Tells Claude where the files are.
pub fn list(files: &[Saved]) -> String {
    let lines: Vec<String> = files.iter().map(|f| format!("- {}", f.path.display())).collect();
    format!("Attached files, saved on this machine:\n{}", lines.join("\n"))
}

/// The `content` of the user message: pictures first, as the API likes it.
pub fn content(text: &str, files: &[Saved]) -> Value {
    if files.is_empty() {
        return json!(text);
    }
    let images = files.iter().filter_map(|f| f.image.as_ref()).map(|(media_type, data)| {
        json!({ "type": "image", "source": { "type": "base64", "media_type": media_type, "data": data } })
    });
    let texts = [text, &list(files)].into_iter().filter(|t| !t.trim().is_empty()).map(|t| json!({ "type": "text", "text": t })).collect::<Vec<_>>();
    images.chain(texts).collect()
}

/// What the event log keeps: where they are, not what is in them.
pub fn for_event(files: &[Saved]) -> Value {
    files
        .iter()
        .map(|f| {
            let mut e = json!({ "name": f.name, "path": f.path, "bytes": f.bytes, "image": f.image.is_some() });
            if let Some(id) = &f.image_id {
                e["image_id"] = json!(id);
            }
            e
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const PNG: &[u8] = b"\x89PNG\r\n\x1a\nrest";

    fn file(name: &str, bytes: &[u8]) -> Attachment {
        Attachment { filename: name.into(), content_base64: STANDARD.encode(bytes) }
    }

    #[test]
    fn uploads_stay_in_the_inbox() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_str().unwrap();
        for bad in ["", ".", "..", "a/b", "../x", "a\\b", "a\nb", "a\0"] {
            assert_eq!(upload(cwd, bad, "aGk=").unwrap_err().0, 400, "{bad:?}");
            assert_eq!(save(cwd, vec![file(bad, b"hi")], |_| None).unwrap_err().0, 400, "{bad:?}");
        }
        assert_eq!(upload(cwd, "a.txt", "%%").unwrap_err().0, 400);
        assert!(!dir.path().join(INBOX).exists(), "nothing is written for a refused file");
        assert_eq!(upload(cwd, "a..b.txt", "aGk=").unwrap().1, 2);
        upload(cwd, "a..b.txt", "aG8=").unwrap();
        assert_eq!(std::fs::read(dir.path().join(".po-k-inbox/a..b.txt")).unwrap(), b"ho");
        assert_eq!(std::fs::read(dir.path().join(".po-k-inbox/.gitignore")).unwrap(), b"*\n");
    }

    #[test]
    fn pasted_pictures_do_not_replace_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_str().unwrap();
        let names = |files| save(cwd, files, |_| None).unwrap().into_iter().map(|s| s.name).collect::<Vec<_>>();
        assert_eq!(names(vec![file("image.png", PNG), file("image.png", b"2")]), ["image.png", "image-2.png"]);
        assert_eq!(names(vec![file("image.png", b"3"), file("Makefile", b""), file("Makefile", b"")]), ["image-3.png", "Makefile", "Makefile-2"]);
        assert_eq!(std::fs::read(dir.path().join(".po-k-inbox/image.png")).unwrap(), PNG);
    }

    #[test]
    fn claude_sees_pictures_and_reads_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_str().unwrap();
        assert_eq!(content("hi", &[]), json!("hi"));
        // A text file that calls itself a picture is not shown as one.
        let mut kept = Vec::new();
        let keep = |b: &[u8]| {
            kept.push(b.to_vec());
            Some("id".to_string())
        };
        let saved = save(cwd, vec![file("data.csv", b"a,b"), file("shot.jpg", PNG), file("fake.png", b"text")], keep).unwrap();
        assert_eq!(kept, [PNG], "only the picture is kept for the transcript");
        let c = content("look", &saved);
        let types: Vec<&str> = c.as_array().unwrap().iter().map(|b| b["type"].as_str().unwrap()).collect();
        assert_eq!(types, ["image", "text", "text"]);
        assert_eq!(c[0]["source"]["media_type"], "image/png");
        assert_eq!(c[1]["text"], "look");
        let list = c[2]["text"].as_str().unwrap();
        assert!(list.contains(&format!("- {cwd}/.po-k-inbox/data.csv")) && list.contains("shot.jpg") && list.contains("fake.png"), "{list}");
        assert_eq!(content(" ", &saved).as_array().unwrap().len(), 2, "no empty text block");
        let e = for_event(&saved);
        assert_eq!((e[1]["name"].as_str(), e[1]["bytes"].as_u64(), e[1]["image"].as_bool()), (Some("shot.jpg"), Some(12), Some(true)));
        assert_eq!((e[1]["image_id"].as_str(), e[0].get("image_id")), (Some("id"), None));
        assert!(!e.to_string().contains(&STANDARD.encode(PNG)));
    }

    #[test]
    fn too_much_is_refused_before_anything_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let half = vec![0u8; MAX_FILES_BYTES / 2 + 1];
        let r = save(dir.path().to_str().unwrap(), vec![file("a", &half), file("b", &half)], |_| None);
        assert_eq!(r.unwrap_err().0, 413);
        assert!(!dir.path().join(INBOX).exists());
    }
}
