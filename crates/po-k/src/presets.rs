//! Named session presets ("profiles").
//!
//! `POST /sessions {"profile": "research", ...}` fills every field the request
//! leaves unset from the preset. Explicit request fields win; a request
//! `system_prompt` is appended after the preset's so both apply. Lookup order:
//! `~/.config/po-k/profiles/<name>.json` (this box), then
//! `/zirzen/base/po-k/profiles/<name>.json` (the fleet-wide base layer), then
//! the built-ins compiled into po-k. A file with a built-in's name overrides it.
//!
//! Built-in `research`: Fable at maximum effort, the single-variable research
//! method as system prompt, and autopilot (24 rounds / 8 hours) so the run
//! keeps going without an orchestrator typing "continue".

use anyhow::{Context, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;

use crate::autopilot::AutopilotConfig;
use crate::core::sessions::CreateRequest;

pub const BUILTIN_NAMES: &[&str] = &["research"];

/// Where profile files are looked up, first match wins.
pub fn search_dirs() -> Vec<PathBuf> {
    vec![
        crate::config::expand_path("~/.config/po-k/profiles"),
        PathBuf::from("/zirzen/base/po-k/profiles"),
    ]
}

/// One preset. Same field meanings as the create request; everything optional.
#[derive(Debug, Clone, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct Preset {
    pub description: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub permission_mode: Option<String>,
    /// Plugin dirs/URLs added to the request's. Paths missing on this box are skipped with a warning.
    pub plugins: Vec<String>,
    pub add_dirs: Vec<String>,
    pub system_prompt: Option<String>,
    pub autopilot: Option<AutopilotConfig>,
}

#[derive(Debug, Clone)]
pub struct Loaded {
    pub name: String,
    /// `builtin` or the file path.
    pub source: String,
    pub preset: Preset,
}

pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

pub fn builtin(name: &str) -> Option<Preset> {
    match name {
        "research" => Some(Preset {
            description: "Autonomous multi-round research: Fable at max effort, one-variable-at-a-time method, lab notebook, autopilot (24 rounds / 8 h)".into(),
            model: Some("fable".into()),
            effort: Some("max".into()),
            permission_mode: Some("bypassPermissions".into()),
            plugins: Vec::new(),
            add_dirs: Vec::new(),
            system_prompt: Some(RESEARCH_SYSTEM_PROMPT.to_string()),
            autopilot: Some(AutopilotConfig::default()),
        }),
        _ => None,
    }
}

/// Resolve a profile by name: files first, then built-ins. `Ok(None)` = unknown.
pub fn load(name: &str) -> Result<Option<Loaded>> {
    if !valid_name(name) {
        anyhow::bail!("profile name must match [A-Za-z0-9._-]+ and not start with '.', got {name:?}");
    }
    for dir in search_dirs() {
        let path = dir.join(format!("{name}.json"));
        if path.is_file() {
            let text = std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
            let preset: Preset =
                serde_json::from_str(&text).with_context(|| format!("parsing profile {}", path.display()))?;
            return Ok(Some(Loaded { name: name.to_string(), source: path.display().to_string(), preset }));
        }
    }
    Ok(builtin(name).map(|preset| Loaded { name: name.to_string(), source: "builtin".into(), preset }))
}

/// Every profile visible on this box (files shadow built-ins of the same name).
pub fn list() -> Vec<Value> {
    let mut seen: Vec<String> = Vec::new();
    let mut out = Vec::new();
    for dir in search_dirs() {
        let Ok(entries) = std::fs::read_dir(&dir) else { continue };
        let mut names: Vec<String> = entries
            .flatten()
            .filter_map(|e| {
                let p = e.path();
                let stem = p.file_stem()?.to_str()?.to_string();
                (p.extension().and_then(|x| x.to_str()) == Some("json") && valid_name(&stem)).then_some(stem)
            })
            .collect();
        names.sort();
        for name in names {
            if seen.contains(&name) {
                continue;
            }
            match load(&name) {
                Ok(Some(l)) => {
                    seen.push(name);
                    out.push(summary(&l));
                }
                Ok(None) => {}
                Err(e) => out.push(json!({ "name": name, "source": dir.join(format!("{name}.json")).display().to_string(), "error": e.to_string() })),
            }
        }
    }
    for name in BUILTIN_NAMES {
        if !seen.iter().any(|s| s == name) {
            if let Some(preset) = builtin(name) {
                out.push(summary(&Loaded { name: name.to_string(), source: "builtin".into(), preset }));
            }
        }
    }
    out
}

fn summary(l: &Loaded) -> Value {
    json!({
        "name": l.name,
        "source": l.source,
        "description": l.preset.description,
        "model": l.preset.model,
        "effort": l.preset.effort,
        "permission_mode": l.preset.permission_mode,
        "plugins": l.preset.plugins,
        "add_dirs": l.preset.add_dirs,
        "autopilot": l.preset.autopilot,
        "system_prompt_chars": l.preset.system_prompt.as_ref().map(|s| s.len()).unwrap_or(0),
    })
}

/// Fill unset request fields from the preset. Request values win; the
/// request's `system_prompt` is appended after the preset's; preset plugins
/// and add_dirs are appended when not already present.
pub fn apply(preset: &Preset, req: &mut CreateRequest) {
    if req.model.is_none() {
        req.model = preset.model.clone();
    }
    if req.effort.is_none() {
        req.effort = preset.effort.clone();
    }
    if req.permission_mode.is_none() {
        req.permission_mode = preset.permission_mode.clone();
    }
    if req.autopilot.is_none() {
        req.autopilot = preset.autopilot.clone();
    }
    if let Some(base) = &preset.system_prompt {
        req.system_prompt = Some(match req.system_prompt.take().filter(|s| !s.trim().is_empty()) {
            Some(extra) => format!("{}\n\n{}", base.trim_end(), extra.trim()),
            None => base.clone(),
        });
    }
    for p in &preset.plugins {
        if req.plugins.contains(p) {
            continue;
        }
        if p.starts_with("http://") || p.starts_with("https://") || std::path::Path::new(p).exists() {
            req.plugins.push(p.clone());
        } else {
            tracing::warn!(plugin = %p, "profile plugin missing on this box; skipped");
        }
    }
    for d in &preset.add_dirs {
        if !req.add_dirs.contains(d) && std::path::Path::new(d).is_dir() {
            req.add_dirs.push(d.clone());
        }
    }
}

/// The research method, appended to CC's system prompt by the `research` profile.
pub const RESEARCH_SYSTEM_PROMPT: &str = r#"# Research mode (po-k `research` profile)

You are running an autonomous, multi-round empirical investigation that may last hours. Nobody watches in real time and nobody answers questions: decide, act, measure, and document. Work only inside the working directory.

## Method — one variable at a time
1. Frame first. Restate the research question, the success metric(s), the exact command that measures each, and what result would settle the question.
2. Baseline before any change. Measure the untouched system at least twice to learn its noise band and write the band down. A change is an effect only if it clears that band.
3. One round = one hypothesis → exactly one change → the same measurement → recorded result → decision (keep or revert). Never stack untested changes; never tune two knobs in one round; revert what did not help before the next change.
4. Controls. Keep everything else fixed: data, seeds, versions, machine state, warm-up. If a measurement is not repeatable, fix the measurement before continuing.
5. Pre-register. Write the hypothesis and its acceptance threshold before running the experiment; do not move the goalposts after seeing the result. Report negative results as fully as positive ones.
6. Reproducibility. Every experiment lives under research/experiments/NNN-<slug>/ as a script or exact command plus its raw output. Anyone must be able to rerun it.

## Lab notebook — research/NOTEBOOK.md
Create it in the first round and keep it current every round. Sections, in this order: Question · Metric & measurement procedure · Baseline (values, noise band) · Experiment log (table: round | hypothesis | single change | result | vs baseline | decision) · Current best configuration (exactly how to reproduce it) · Dead ends · Open questions / next experiments · Final summary (only when done).
The notebook is your memory between rounds: at the start of every round read it before doing anything else, then continue from its next planned experiment.

## Round discipline
- Time-box: one round ≈ one experiment, aim for 30–45 minutes. Long measurements: run, wait, record — do not start the next change while a measurement runs.
- End every round with the notebook updated and a short reply: what was tested, the result with numbers, the decision, and the next planned experiment.
- Stop when (a) the question is answered with evidence, (b) three consecutive rounds show no improvement beyond noise, or (c) the remaining budget cannot fit another meaningful round. Then write the Final summary — answer, evidence, best configuration, limitations, what to try next — and make the last line of your reply exactly `RESEARCH COMPLETE`. Never emit that line otherwise.

## Boundaries
- Do not ask questions. When something is ambiguous, choose the most defensible interpretation, log it under Open questions, and proceed.
- No git commits, pushes, publishing, messaging, or deployments unless the task explicitly asks; keep variants as patches under research/ or on a local branch if the task allows.
- No destructive operations outside the working directory; no credentials or secrets in the notebook or experiment outputs."#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_research_is_listed_and_loads() {
        let l = load("research").unwrap().expect("research is built in");
        assert_eq!(l.source, "builtin");
        assert_eq!(l.preset.model.as_deref(), Some("fable"));
        assert_eq!(l.preset.effort.as_deref(), Some("max"));
        assert!(l.preset.autopilot.is_some());
        assert!(list().iter().any(|p| p["name"] == "research"));
        assert!(load("nope").unwrap().is_none());
        assert!(load("../evil").is_err());
    }

    #[test]
    fn apply_fills_only_unset_fields_and_appends_system_prompt() {
        let preset = builtin("research").unwrap();
        let mut req = CreateRequest {
            cwd: "/workspace".into(),
            model: Some("opus".into()),
            system_prompt: Some("Task: measure X.".into()),
            ..Default::default()
        };
        apply(&preset, &mut req);
        assert_eq!(req.model.as_deref(), Some("opus"), "request wins");
        assert_eq!(req.effort.as_deref(), Some("max"), "filled from preset");
        assert_eq!(req.permission_mode.as_deref(), Some("bypassPermissions"));
        assert_eq!(req.autopilot, preset.autopilot);
        let sp = req.system_prompt.unwrap();
        assert!(sp.starts_with("# Research mode"));
        assert!(sp.ends_with("Task: measure X."));
    }

    #[test]
    fn apply_skips_plugins_missing_on_this_box() {
        let preset = Preset { plugins: vec!["/definitely/not/here".into(), "https://x/y.zip".into()], ..Default::default() };
        let mut req = CreateRequest { cwd: "/w".into(), ..Default::default() };
        apply(&preset, &mut req);
        assert_eq!(req.plugins, vec!["https://x/y.zip".to_string()]);
    }
}
