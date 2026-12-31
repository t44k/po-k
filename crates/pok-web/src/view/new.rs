//! Start a session.

use gloo_timers::future::TimeoutFuture;
use leptos::prelude::*;
use leptos::task::spawn_local;
use pok_proto::{AutopilotConfig, Command, CreateRequest, DEFAULT_EFFORT, DEFAULT_MODEL, DEFAULT_PERMISSION_MODE, EFFORTS, PERMISSION_MODES};
use serde_json::Value;

use super::files::{AttachButton, Chips, DropArea, Files};
use crate::app::{app, Route};
use crate::transcript::mode_name;

/// Directories on the box below what is typed.
#[derive(Debug, Clone, Default, PartialEq)]
struct Dirs {
    /// The directory these are in, ending in `/`.
    base: String,
    names: Vec<String>,
    error: Option<String>,
}

/// `/a/b/cd` → (`/a/b/`, `cd`)
fn split(path: &str) -> (&str, &str) {
    path.rfind('/').map(|i| path.split_at(i + 1)).unwrap_or(("", path))
}

fn expand(path: &str, home: &str) -> String {
    match path.trim().strip_prefix('~') {
        Some(rest) if rest.is_empty() || rest.starts_with('/') => format!("{home}{rest}"),
        _ => path.trim().to_string(),
    }
}

/// For any kind of work; po-k's own default is about research.
const NEXT_ROUND: &str = "Round {round} of {max_rounds}. Go on with the next step. When everything is done, end your reply with the line {done_marker}.";
const DONE: &str = "ALL DONE";

fn optional(s: &str) -> Option<String> {
    Some(s.trim().to_string()).filter(|s| !s.is_empty())
}

#[component]
pub fn New(host: Option<String>, cwd: Option<String>) -> impl IntoView {
    let app = app();
    let online = Memo::new(move |_| app.hosts.with(|h| h.values().filter(|h| h.connected).map(|h| h.info.host.clone()).collect::<Vec<_>>()));
    let picked = RwSignal::new(host);
    let host = Memo::new(move |_| picked.get().or_else(|| online.with(|o| o.first().cloned())).unwrap_or_default());
    let info = Memo::new(move |_| app.hosts.with(|h| h.get(&host.get()).map(|h| h.info.clone())).unwrap_or_default());
    let home = Memo::new(move |_| info.with(|i| i.home.clone()));

    let dir = RwSignal::new(cwd.unwrap_or_else(|| "~/".into()));
    let (prompt, name, system_prompt) = (RwSignal::new(String::new()), RwSignal::new(String::new()), RwSignal::new(String::new()));
    let (model, effort, mode, profile, backend) = (RwSignal::new(String::new()), RwSignal::new(String::new()), RwSignal::new(String::new()), RwSignal::new(String::new()), RwSignal::new(String::new()));
    let (skills, autopilot) = (RwSignal::new(true), RwSignal::new(false));
    let (rounds, hours) = (RwSignal::new("24".to_string()), RwSignal::new("8".to_string()));
    let next_round = RwSignal::new(NEXT_ROUND.to_string());
    let files = Files::new(Vec::new());
    let error = RwSignal::new(None::<String>);
    let busy = RwSignal::new(false);

    // List the directory that is being typed, once typing pauses.
    let dirs = RwSignal::new(Dirs::default());
    let wanted = Memo::new(move |_| (host.get(), split(&expand(&dir.get(), &home.get())).0.to_string()));
    Effect::new(move |_| {
        let (h, base) = wanted.get();
        if h.is_empty() || !base.starts_with('/') {
            dirs.set(Dirs::default());
            return;
        }
        spawn_local(async move {
            TimeoutFuture::new(120).await;
            if wanted.try_get_untracked() != Some((h.clone(), base.clone())) {
                return;
            }
            let r = app.command(&h, Command::ListDir { path: base.clone() }).await;
            if wanted.try_get_untracked() != Some((h, base.clone())) {
                return; // an older answer
            }
            dirs.set(match r {
                Ok(v) => Dirs { base, names: v["dirs"].as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_string).collect(), error: None },
                Err(e) => Dirs { base, names: vec![], error: Some(e) },
            });
        });
    });
    let matching = Memo::new(move |_| {
        let typed = expand(&dir.get(), &home.get());
        let (base, part) = split(&typed);
        let part = part.to_lowercase();
        dirs.with(|d| {
            let fits = |n: &&String| n.to_lowercase().starts_with(&part) && (part.starts_with('.') || !n.starts_with('.'));
            if d.base == base { d.names.iter().filter(fits).cloned().collect::<Vec<_>>() } else { vec![] }
        })
    });
    let is_new = Memo::new(move |_| {
        let typed = expand(&dir.get(), &home.get());
        let (base, part) = split(&typed);
        dirs.with(|d| d.base == base && (d.error.is_some() || !part.is_empty() && !d.names.iter().any(|n| n == part)))
    });
    let enter = move |name: &str| {
        let typed = dir.get_untracked();
        dir.set(format!("{}{name}/", split(&typed).0));
    };
    let up = move |_| {
        let full = expand(&dir.get_untracked(), &home.get_untracked());
        let base = split(&full).0.trim_end_matches('/').to_string();
        dir.set(split(&base).0.to_string());
    };

    let chosen = Memo::new(move |_| info.with(|i| i.profiles.iter().find(|p| p.name == profile.get()).cloned()));
    // What "leave it" means, which depends on the profile.
    let leave = move |of_profile: fn(&pok_proto::ProfileInfo) -> Option<String>, default: &str| match chosen.get().and_then(|p| of_profile(&p)) {
        Some(v) => format!("From the profile ({v})"),
        None => format!("Default ({default})"),
    };

    let submit = move |e: leptos::ev::SubmitEvent| {
        e.prevent_default();
        let full = expand(&dir.get_untracked(), &home.get_untracked());
        let cwd = match full.trim_end_matches('/') {
            "" if !full.is_empty() => "/".to_string(),
            c => c.to_string(),
        };
        let mut request = CreateRequest {
            cwd,
            name: optional(&name.get_untracked()),
            model: optional(&model.get_untracked()),
            effort: optional(&effort.get_untracked()),
            permission_mode: optional(&mode.get_untracked()),
            profile: optional(&profile.get_untracked()),
            system_prompt: optional(&system_prompt.get_untracked()),
            prompt: optional(&prompt.get_untracked()),
            files: Files::attachments(&files.list.get_untracked()),
            slash_commands: skills.get_untracked(),
            backend: optional(&backend.get_untracked()),
            ..Default::default()
        };
        if autopilot.get_untracked() {
            let (Ok(max_rounds), Ok(max_hours)) = (rounds.get_untracked().trim().parse(), hours.get_untracked().trim().parse()) else {
                error.set(Some("Rounds and hours have to be numbers".into()));
                return;
            };
            request.autopilot = Some(AutopilotConfig { max_rounds, max_hours, continue_prompt: Some(next_round.get_untracked()), done_marker: DONE.into(), ..Default::default() });
        }
        if let Err(e) = request.check() {
            error.set(Some(e));
            return;
        }
        error.set(None);
        busy.set(true);
        spawn_local(async move {
            match app.command(&host.get_untracked(), Command::Create { request: Box::new(request) }).await {
                Ok(v) => app.go(Route::Session(v["session_id"].as_str().unwrap_or_default().into())),
                Err(e) => {
                    let _ = error.try_set(Some(e));
                }
            }
            let _ = busy.try_set(false);
        });
    };

    view! {
        <article class="page">
            <h1>"New session"</h1>
            <Show when=move || !online.with(Vec::is_empty) fallback=|| view! { <p>"No box is connected, so there is nowhere to start one."</p> }>
                <form class="new" on:submit=submit>
                    <div class="field">
                        <label for="box">"Box"</label>
                        <select id="box" on:change=move |e| picked.set(Some(event_target_value(&e)))>
                            {move || online.get().into_iter().map(|h| {
                                let (mine, label) = (h.clone(), h.clone());
                                view! { <option value=h selected=move || host.get() == mine>{label}</option> }
                            }).collect_view()}
                        </select>
                        {move || info.with(|i| i.claude_error.clone()).map(|e| view! { <p class="error">"Claude Code cannot be used there: "{e}</p> })}
                        {move || info.with(|i| i.grok_error.clone()).map(|e| view! { <p class="error">"Grok Build cannot be used there: "{e}</p> })}
                    </div>
                    <div class="field">
                        <label for="backend">"Agent"</label>
                        <select id="backend" bind:value=backend>
                            <option value="">"Claude Code"</option>
                            <option value="grok">"Grok Build"</option>
                        </select>
                    </div>
                    <div class="field">
                        <label for="dir">"Directory"</label>
                        <input id="dir" class="mono" type="text" required autocomplete="off" autocapitalize="off" spellcheck="false" bind:value=dir />
                        {move || is_new.get().then(|| view! { <p class="hint">"This directory does not exist yet. It will be created."</p> })}
                        <div class="dirs" role="group" aria-label="Directories">
                            <button type="button" on:click=up title="One level up">".."</button>
                            <For each=move || matching.get() key=|n| n.clone() let:n>
                                {let name = n.clone(); view! { <button type="button" on:click=move |_| enter(&name)>{n}</button> }}
                            </For>
                        </div>
                    </div>
                    <DropArea files class="field">
                        <label for="prompt">"First message"</label>
                        <textarea id="prompt" rows="4" placeholder="What should the agent do? You can also send it later." bind:value=prompt on:paste=move |e| files.on_paste(e)></textarea>
                        <Chips files />
                        <div class="actions"><AttachButton files /></div>
                    </DropArea>
                    <div class="pair">
                        <div class="field">
                            <label for="model">"Model"</label>
                            <select id="model" bind:value=model>
                                <option value="">{move || leave(|p| p.model.clone(), if backend.get() == "grok" { pok_proto::DEFAULT_GROK_MODEL } else { DEFAULT_MODEL })}</option>
                                {move || {
                                    let grok = backend.get() == "grok";
                                    info.with(|i| {
                                        let models = if grok { &i.grok_models } else { &i.models };
                                        models.iter().map(|m| view! { <option value=m.value.clone() title=m.description.clone()>{m.name.clone()}</option> }).collect_view()
                                    })
                                }}
                            </select>
                        </div>
                        <div class="field">
                            <label for="effort">"Effort"</label>
                            <select id="effort" bind:value=effort>
                                <option value="">{move || leave(|p| p.effort.clone(), DEFAULT_EFFORT)}</option>
                                {EFFORTS.iter().map(|e| view! { <option value=*e>{*e}</option> }).collect_view()}
                            </select>
                        </div>
                        <div class="field">
                            <label for="mode">"Permissions"</label>
                            <select id="mode" bind:value=mode>
                                <option value="">{move || leave(|p| p.permission_mode.as_deref().map(|m| mode_name(m).to_string()), mode_name(DEFAULT_PERMISSION_MODE))}</option>
                                {PERMISSION_MODES.iter().map(|m| view! { <option value=*m>{mode_name(m)}</option> }).collect_view()}
                            </select>
                        </div>
                        <div class="field">
                            <label for="profile">"Profile"</label>
                            <select id="profile" bind:value=profile>
                                <option value="">"None"</option>
                                {move || info.with(|i| i.profiles.iter().filter(|p| p.error.is_none()).map(|p| view! { <option value=p.name.clone()>{p.name.clone()}</option> }).collect_view())}
                            </select>
                        </div>
                    </div>
                    {move || chosen.get().map(|p| view! { <p class="hint">{p.description}</p> })}
                    <details>
                        <summary>"More options"</summary>
                        <div class="field">
                            <label for="name">"Name"</label>
                            <input id="name" type="text" placeholder="The directory's name" bind:value=name />
                        </div>
                        <div class="field">
                            <label for="system">"Extra instructions (added to the system prompt)"</label>
                            <textarea id="system" rows="3" bind:value=system_prompt></textarea>
                        </div>
                        <label class="check"><input type="checkbox" bind:checked=skills />"Allow skills and slash commands such as /compact"</label>
                        <label class="check"><input type="checkbox" bind:checked=autopilot />"Autopilot: send Claude on to the next round by itself"</label>
                        <Show when=move || autopilot.get()>
                            <div class="pair">
                                <div class="field"><label for="rounds">"Rounds at most"</label><input id="rounds" type="text" inputmode="numeric" bind:value=rounds /></div>
                                <div class="field"><label for="hours">"Hours at most"</label><input id="hours" type="text" inputmode="decimal" bind:value=hours /></div>
                            </div>
                            <div class="field">
                                <label for="next-round">"Message for every round after the first"</label>
                                <textarea id="next-round" rows="3" required bind:value=next_round></textarea>
                                <p class="hint">"The run ends early when Claude finishes a reply with "{DONE}"."</p>
                            </div>
                        </Show>
                    </details>
                    {move || error.get().map(|e| view! { <p class="error" role="alert">{e}</p> })}
                    <div class="actions"><button class="primary" disabled=move || busy.get() || files.reading()>{move || if busy.get() { "Starting…" } else { "Start session" }}</button></div>
                </form>
            </Show>
        </article>
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths() {
        assert_eq!(split("/a/b/cd"), ("/a/b/", "cd"));
        assert_eq!(split("/a/"), ("/a/", ""));
        assert_eq!(split("x"), ("", "x"));
        assert_eq!(expand("~/x", "/home/me"), "/home/me/x");
        assert_eq!(expand(" ~ ", "/home/me"), "/home/me");
        assert_eq!(expand("~me/x", "/home/me"), "~me/x");
    }
}
