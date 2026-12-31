//! The start page and the page of one box.

use leptos::prelude::*;
use leptos::task::spawn_local;
use pok_proto::Status;

use super::tasks::Everywhere;
use super::{Problem, StatusLabel};
use crate::app::{app, Route};
use crate::util::{base_path, confirm, dollars, setting, short_path, when};

#[component]
pub fn Home() -> impl IntoView {
    let app = app();
    let address = window().location().host().unwrap_or_default();
    let secure = window().location().protocol().as_deref() == Ok("https:");
    let base = base_path();
    let command = format!("po-k --server {}://{address}{}", if secure { "wss" } else { "ws" }, base.trim_end_matches('/'));
    // A program that embeds po-k connects its boxes its own way.
    let hint = setting("pok-client-hint");
    let state = Memo::new(move |_| (app.hosts.with(|h| h.is_empty()), app.sessions.with(|s| s.values().any(|s| s.status != Status::Ended))));
    view! {
        <article class="page">
            {move || match state.get() {
                (true, _) if hint.is_some() => view! {
                    <h1>"No box is connected yet"</h1>
                    <p>{hint.clone()}</p>
                }.into_any(),
                (true, _) => view! {
                    <h1>"No box is connected yet"</h1>
                    <p>"Run this on every machine where an agent should work. It needs the same access token, as "
                        <code>"POK_TOKEN"</code>" or in "<code>"~/.config/po-k/auth.token"</code>"."</p>
                    <pre>{command.clone()}</pre>
                }.into_any(),
                (_, false) => view! {
                    <h1>"Nothing is running"</h1>
                    <p>"Start a session, and Claude Code or Grok Build gets to work in a directory on one of your boxes."</p>
                    <p><a class="button primary" href=Route::New { host: None, cwd: None }.href()>"New session"</a></p>
                }.into_any(),
                _ => view! {
                    <h1>"Pick a session"</h1>
                    <p>"Sessions that wait for you are at the top of their box."</p>
                }.into_any(),
            }}
            <Everywhere />
        </article>
    }
}

#[component]
pub fn Host(name: String) -> impl IntoView {
    let app = app();
    let Problem(problem) = expect_context();
    let id = StoredValue::new(name.clone());
    let host = Memo::new(move |_| app.hosts.with(|h| h.get(&id.get_value()).cloned()));
    let sessions = Memo::new(move |_| {
        let mut v: Vec<_> = app.sessions.with(|s| s.values().filter(|s| s.host == id.get_value()).cloned().collect());
        v.sort_by(|a, b| b.info.started_at.cmp(&a.info.started_at));
        v
    });
    let forget = move |_| {
        if confirm(&format!("Forget {}? Its sessions count as ended; their transcripts stay.", id.get_value())) {
            spawn_local(async move {
                match app.forget_host(id.get_value()).await {
                    Ok(_) => app.go(Route::Home),
                    Err(e) => problem.set(Some(e)),
                }
            });
        }
    };
    view! {
        <article class="page">
            <h1>{name}</h1>
            {move || host.get().map(|h| {
                let auth = match h.info.auth.as_deref() {
                    Some("api_key") => "API key (ANTHROPIC_API_KEY is set, so usage is billed to it)".to_string(),
                    Some(a) => a.to_string(),
                    None => "unknown".into(),
                };
                view! {
                    {h.info.claude_error.clone().map(|e| view! { <p class="error" role="alert">"Claude Code cannot be used here: "{e}</p> })}
                    {h.info.grok_error.clone().map(|e| view! { <p class="error" role="alert">"Grok Build cannot be used here: "{e}</p> })}
                    <dl class="facts">
                        <dt>"Connection"</dt>
                        <dd>{if h.connected { "connected".to_string() } else { format!("offline, last seen {}", h.last_seen_at.as_deref().map(when).unwrap_or_default()) }}</dd>
                        <dt>"Claude Code"</dt><dd>{h.info.claude_version.clone().unwrap_or("unknown".into())}</dd>
                        <dt>"Grok Build"</dt><dd>{h.info.grok_version.clone().unwrap_or("unknown".into())}</dd>
                        <dt>"Usage goes to"</dt><dd>{auth}</dd>
                        <dt>"System"</dt><dd>{h.info.os.clone()}</dd>
                    </dl>
                    {if h.connected {
                        view! { <p><a class="button" href=Route::New { host: Some(h.info.host.clone()), cwd: None }.href()>"New session here"</a></p> }.into_any()
                    } else {
                        view! { <p><button class="danger" on:click=forget>"Forget this box"</button></p> }.into_any()
                    }}
                }
            })}
            <h2>"Sessions"</h2>
            {move || {
                let home = host.with(|h| h.as_ref().map(|h| h.info.home.clone())).unwrap_or_default();
                sessions.with(|all| if all.is_empty() {
                    view! { <p class="quiet">"None yet."</p> }.into_any()
                } else {
                    view! {
                        <div class="table"><table>
                            <thead><tr><th>"Name"</th><th>"Directory"</th><th>"State"</th><th>"Started"</th><th class="num">"Cost"</th></tr></thead>
                            <tbody>{all.iter().map(|s| view! {
                                <tr>
                                    <td><a href=Route::Session(s.info.session_id.clone()).href()>{s.info.name.clone()}</a></td>
                                    <td class="path">{short_path(&s.info.cwd, &home)}</td>
                                    <td><StatusLabel status=s.status since=s.since.clone() /></td>
                                    <td>{when(&s.info.started_at)}</td>
                                    <td class="num">{dollars(s.cost_usd)}</td>
                                </tr>
                            }).collect_view()}</tbody>
                        </table></div>
                    }.into_any()
                })
            }}
        </article>
    }
}
