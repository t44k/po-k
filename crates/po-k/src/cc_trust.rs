//! Pre-trust a session directory for Claude Code.
//!
//! Interactive CC asks "Do you trust the files in this folder?" the first time
//! it starts in a directory and exits when the answer is No. Nobody can answer
//! that dialog in a po-k pane (worse: its `❯` selection arrow looks like the
//! input prompt, so a typed prompt + Enter would pick "No, exit"). CC records
//! the decision in `~/.claude.json` under `projects.<cwd>.hasTrustDialogAccepted`,
//! so po-k records it before launching — consistent with driving CC in
//! `bypassPermissions` mode in a directory the orchestrator chose.

use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

pub fn claude_json_path() -> PathBuf {
    crate::config::expand_path("~/.claude.json")
}

/// Mark `cwd` trusted in `file` (creating a minimal file if missing).
/// Returns `true` when the file was changed.
pub fn ensure_trusted_in(file: &Path, cwd: &str) -> Result<bool> {
    let mut root: Value = match std::fs::read_to_string(file) {
        Ok(text) if !text.trim().is_empty() => {
            serde_json::from_str(&text).with_context(|| format!("parsing {}", file.display()))?
        }
        Ok(_) => json!({}),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => json!({}),
        Err(e) => return Err(e).with_context(|| format!("reading {}", file.display())),
    };
    if !root.is_object() {
        anyhow::bail!("{} is not a JSON object", file.display());
    }
    let projects = root
        .as_object_mut()
        .unwrap()
        .entry("projects")
        .or_insert_with(|| json!({}));
    if !projects.is_object() {
        *projects = json!({});
    }
    let entry = projects
        .as_object_mut()
        .unwrap()
        .entry(cwd.to_string())
        .or_insert_with(|| json!({}));
    if !entry.is_object() {
        *entry = json!({});
    }
    let obj = entry.as_object_mut().unwrap();
    if obj.get("hasTrustDialogAccepted").and_then(Value::as_bool) == Some(true) {
        return Ok(false);
    }
    // The shape CC writes itself for a fresh project entry.
    for (k, v) in [
        ("allowedTools", json!([])),
        ("mcpContextUris", json!([])),
        ("mcpServers", json!({})),
        ("enabledMcpjsonServers", json!([])),
        ("disabledMcpjsonServers", json!([])),
        ("hasClaudeMdExternalIncludesApproved", json!(false)),
        ("hasClaudeMdExternalIncludesWarningShown", json!(false)),
    ] {
        obj.entry(k.to_string()).or_insert(v);
    }
    obj.insert("hasTrustDialogAccepted".into(), json!(true));

    if let Some(parent) = file.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    let tmp = file.with_extension("json.po-k.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&root).context("serialising ~/.claude.json")?)
        .with_context(|| format!("writing {}", tmp.display()))?;
    std::fs::rename(&tmp, file).with_context(|| format!("replacing {}", file.display()))?;
    Ok(true)
}

pub fn ensure_trusted(cwd: &str) -> Result<bool> {
    ensure_trusted_in(&claude_json_path(), cwd)
}

/// The `~/.claude.json` key CC keeps Fable usage-credits consent under: a map
/// of `<organizationUuid>` / `acct:<accountUuid>` → `true`, keyed by the
/// `oauthAccount` stored in the same file.
const FABLE_CONSENT_KEY: &str = "fableOverageConsentV2";

/// Pre-record consent to Fable's usage credits in `file`.
///
/// CC shows "Fable 5.1 now uses usage credits — Switch to Sonnet 5 / Continue
/// with Fable 5.1" before the first send of a fable session and refuses to
/// send until it is answered; in a po-k pane nobody answers, so the run
/// stalls. `Ok(Some(true))` = written, `Ok(Some(false))` = already present,
/// `Ok(None)` = the file has no `oauthAccount` ids to key the consent by.
pub fn ensure_fable_consent_in(file: &Path) -> Result<Option<bool>> {
    let mut root: Value = match std::fs::read_to_string(file) {
        Ok(text) if !text.trim().is_empty() => {
            serde_json::from_str(&text).with_context(|| format!("parsing {}", file.display()))?
        }
        Ok(_) => return Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("reading {}", file.display())),
    };
    let account = root.get("oauthAccount").cloned().unwrap_or(Value::Null);
    let mut keys: Vec<String> = Vec::new();
    if let Some(org) = account.get("organizationUuid").and_then(Value::as_str).filter(|s| !s.is_empty()) {
        keys.push(org.to_string());
    }
    if let Some(acct) = account.get("accountUuid").and_then(Value::as_str).filter(|s| !s.is_empty()) {
        keys.push(format!("acct:{acct}"));
    }
    if keys.is_empty() {
        return Ok(None);
    }
    let obj = root
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("{} is not a JSON object", file.display()))?;
    let consent = obj.entry(FABLE_CONSENT_KEY).or_insert_with(|| json!({}));
    if !consent.is_object() {
        *consent = json!({});
    }
    let map = consent.as_object_mut().unwrap();
    let mut changed = false;
    for k in keys {
        if map.get(&k).and_then(Value::as_bool) != Some(true) {
            map.insert(k, Value::Bool(true));
            changed = true;
        }
    }
    if !changed {
        return Ok(Some(false));
    }
    let text = serde_json::to_string_pretty(&root)?;
    std::fs::write(file, text).with_context(|| format!("writing {}", file.display()))?;
    Ok(Some(true))
}

pub fn ensure_fable_consent() -> Result<Option<bool>> {
    ensure_fable_consent_in(&claude_json_path())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adds_trust_and_preserves_everything_else() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join(".claude.json");
        std::fs::write(
            &f,
            r#"{"hasCompletedOnboarding": true, "projects": {"/old": {"hasTrustDialogAccepted": false, "lastCost": 1.5}}}"#,
        )
        .unwrap();
        assert!(ensure_trusted_in(&f, "/old").unwrap());
        assert!(ensure_trusted_in(&f, "/new dir").unwrap());
        // Already trusted → untouched.
        assert!(!ensure_trusted_in(&f, "/new dir").unwrap());
        let v: Value = serde_json::from_str(&std::fs::read_to_string(&f).unwrap()).unwrap();
        assert_eq!(v["hasCompletedOnboarding"], true);
        assert_eq!(v["projects"]["/old"]["hasTrustDialogAccepted"], true);
        assert_eq!(v["projects"]["/old"]["lastCost"], 1.5);
        assert_eq!(v["projects"]["/new dir"]["hasTrustDialogAccepted"], true);
        assert_eq!(v["projects"]["/new dir"]["allowedTools"], json!([]));
        assert!(!dir.path().join(".claude.json.po-k.tmp").exists());
    }

    #[test]
    fn creates_a_minimal_file_when_missing() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("sub").join(".claude.json");
        assert!(ensure_trusted_in(&f, "/w").unwrap());
        let v: Value = serde_json::from_str(&std::fs::read_to_string(&f).unwrap()).unwrap();
        assert_eq!(v["projects"]["/w"]["hasTrustDialogAccepted"], true);
    }

    #[test]
    fn fable_consent_is_keyed_by_the_oauth_account() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join(".claude.json");
        std::fs::write(&f, r#"{"oauthAccount": {"organizationUuid": "org-1", "accountUuid": "acct-1"}}"#).unwrap();
        assert_eq!(ensure_fable_consent_in(&f).unwrap(), Some(true));
        let v: Value = serde_json::from_str(&std::fs::read_to_string(&f).unwrap()).unwrap();
        assert_eq!(v["fableOverageConsentV2"]["org-1"], true);
        assert_eq!(v["fableOverageConsentV2"]["acct:acct-1"], true);
        assert_eq!(v["oauthAccount"]["accountUuid"], "acct-1", "rest of the file untouched");
        assert_eq!(ensure_fable_consent_in(&f).unwrap(), Some(false), "idempotent");
    }

    #[test]
    fn fable_consent_needs_an_account() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join(".claude.json");
        assert_eq!(ensure_fable_consent_in(&f).unwrap(), None, "missing file");
        std::fs::write(&f, r#"{"hasCompletedOnboarding": true}"#).unwrap();
        assert_eq!(ensure_fable_consent_in(&f).unwrap(), None, "no oauthAccount");
    }
}
