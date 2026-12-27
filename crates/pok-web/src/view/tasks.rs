//! Background tasks of a session: the list, and a look into one of them.

use gloo_timers::future::TimeoutFuture;
use leptos::html::Div;
use leptos::prelude::*;
use leptos::task::spawn_local;
use pok_proto::{Command, Peek, SessionView, Task, TaskState};
use std::sync::Arc;

use super::transcript::{provide_items, show};
use super::Elapsed;
use crate::app::app;
use crate::term::{keep_end, plain};
use crate::transcript::{build, Events};
use crate::util::{duration, epoch_ms, when};

/// Output to keep on the page; more makes it slow and nobody reads it here.
const KEEP_TEXT: usize = 400 * 1024;
const KEEP_EVENTS: usize = 2000;

fn kind(t: &Task) -> String {
    match (&t.agent, t.kind.as_str()) {
        (Some(a), _) => format!("{a} agent"),
        (_, k) if t.is_agent() => if k == "local_agent" { "agent".into() } else { k.replace('_', " ") },
        (_, "local_bash") => "command".into(),
        (_, k) => k.replace('_', " "),
    }
}

fn state_word(s: TaskState) -> &'static str {
    match s {
        TaskState::Running => "running",
        TaskState::Completed => "done",
        TaskState::Failed => "failed",
        TaskState::Stopped => "stopped",
    }
}

/// `running 0:42`, or `done · took 12 s`
#[component]
pub fn State(task: Task) -> impl IntoView {
    let took = task.ended_at.as_deref().and_then(epoch_ms).zip(epoch_ms(&task.started_at)).map(|(end, start)| duration((end - start).max(0.0)));
    view! {
        <span class=format!("task-state {}", state_word(task.state))>
            {state_word(task.state)}
            {if task.running() {
                view! { " "<Elapsed since=Some(task.started_at) /> }.into_any()
            } else {
                took.map(|t| format!(" · took {t}")).into_any()
            }}
        </span>
    }
}

/// The panel next to the conversation.
#[component]
pub fn Tasks(session: Memo<Option<SessionView>>) -> impl IntoView {
    let app = app();
    let tasks = Memo::new(move |_| {
        let mut t = session.with(|s| s.as_ref().map(|s| s.info.tasks.clone())).unwrap_or_default();
        // Running ones first, then the latest.
        t.reverse();
        t.sort_by_key(|t| !t.running());
        t
    });
    // Open one only when it exists: the address of an old one may be left.
    let open = Memo::new(move |_| app.task.get().filter(|id| tasks.with(|t| t.iter().any(|t| t.id == *id))));
    view! {
        <aside class="tasks" aria-label="Background tasks">
            <header>
                {move || if open.get().is_some() {
                    view! { <button on:click=move |_| app.task.set(None)>"All tasks"</button> }.into_any()
                } else {
                    view! { <h2>"Background tasks"</h2> }.into_any()
                }}
                <button on:click=move |_| app.panel.set(false)>"Close"</button>
            </header>
            {move || match open.get() {
                Some(id) => view! { <Look session id tasks /> }.into_any(),
                None => view! {
                    <ul class="task-list">
                        {move || tasks.get().into_iter().map(|t| {
                            let id = t.id.clone();
                            view! {
                                <li><button on:click=move |_| app.task.set(Some(id.clone()))>
                                    <span class="task-name">{t.description.clone()}</span>
                                    <span class="quiet">{kind(&t)}</span>
                                    <State task=t />
                                </button></li>
                            }
                        }).collect_view()}
                        {move || tasks.with(Vec::is_empty).then(|| view! { <li class="quiet">"Nothing has run in the background yet."</li> })}
                    </ul>
                }.into_any(),
            }}
        </aside>
    }
}

/// Follow one task's output while it is on screen.
#[component]
fn Look(session: Memo<Option<SessionView>>, id: String, tasks: Memo<Vec<Task>>) -> impl IntoView {
    let app = app();
    let cwd = Memo::new(move |_| session.with(|s| s.as_ref().map(|s| s.info.cwd.clone())).unwrap_or_default());
    let (host, sid) = session.with_untracked(|s| s.as_ref().map(|s| (s.host.clone(), s.info.session_id.clone()))).unwrap_or_default();
    provide_items(sid.clone(), cwd);
    let key = StoredValue::new(id.clone());
    let task = Memo::new(move |_| tasks.with(|t| t.iter().find(|t| t.id == key.get_value()).cloned()).unwrap_or_default());
    let agent = task.with_untracked(Task::is_agent);

    let (text, events) = (RwSignal::new(String::new()), RwSignal::new(Events::new()));
    // Is the beginning missing? Has anything come at all?
    let (cut, loaded) = (RwSignal::new(false), RwSignal::new(false));
    let trouble = RwSignal::new(None::<String>);
    let node = NodeRef::<Div>::new();
    let add = move |p: Peek, first: bool| {
        let follow = first || node.get_untracked().is_none_or(|n| n.scroll_height() - n.scroll_top() - n.client_height() < 40);
        if first && p.from > 0 {
            cut.set(true);
        }
        if !p.text.is_empty() {
            text.update(|t| {
                t.push_str(&p.text);
                if keep_end(t, KEEP_TEXT) {
                    cut.set(true);
                }
            });
        }
        if !p.events.is_empty() {
            events.update(|all| {
                all.extend(p.events.into_iter().map(|e| (e.seq, Arc::new(e))));
                while all.len() > KEEP_EVENTS {
                    all.pop_first();
                    cut.set(true);
                }
            });
        }
        if follow {
            request_animation_frame(move || {
                if let Some(n) = node.try_get_untracked().flatten() {
                    n.set_scroll_top(n.scroll_height());
                }
            });
        }
    };
    spawn_local(async move {
        let mut from = None;
        let mut over = false;
        // Until this view is gone.
        while loaded.try_get_untracked().is_some() {
            let command = Command::PeekTask { sid: sid.clone(), task_id: id.clone(), from };
            let hidden = document().visibility_state() == web_sys::VisibilityState::Hidden;
            let answer = if hidden { None } else { Some(app.command(&host, command).await) };
            if loaded.try_get_untracked().is_none() {
                return;
            }
            match answer.map(|a| a.and_then(|v| serde_json::from_value::<Peek>(v).map_err(|e| e.to_string()))) {
                None => {}
                Some(Ok(p)) => {
                    let (more, running) = (p.more, p.task.running());
                    trouble.set(None);
                    let first = from.replace(p.to).is_none();
                    add(p, first);
                    loaded.set(true);
                    if more {
                        continue;
                    }
                    // Once it is over, look one last time.
                    if over {
                        return;
                    }
                    over = !running;
                }
                Some(Err(e)) => trouble.set(Some(e)),
            }
            TimeoutFuture::new(1000).await;
        }
    });

    let items = Memo::new(move |_| events.with(build));
    view! {
        <div class="task-head">
            <h2>{move || task.with(|t| t.description.clone())}</h2>
            <p class="meta">{move || task.with(|t| format!("{} · started {}", kind(t), when(&t.started_at)))}</p>
            <p>{move || view! { <State task=task.get() /> }}</p>
            {move || task.with(|t| t.summary.clone().filter(|_| agent)).map(|s| view! { <p class="quiet">{s}</p> })}
        </div>
        <div class="output-area" node_ref=node tabindex="0" role="region" aria-label="Output">
            {move || trouble.get().map(|t| view! { <p class="error" role="alert">{t}</p> })}
            {move || cut.get().then(|| view! { <p class="quiet">"Only the latest part is shown."</p> })}
            {if agent {
                view! { <div class="thread inner"><For each=move || items.get() key=|i| (i.seq, i.rev) children=|item| show(item) /></div> }.into_any()
            } else {
                view! { <pre class="terminal">{move || text.with(|t| plain(t))}</pre> }.into_any()
            }}
            {move || {
                let nothing = if agent { events.with(Events::is_empty) } else { text.with(String::is_empty) };
                (nothing && trouble.with(Option::is_none)).then(|| view! {
                    <p class="quiet">{if !loaded.get() { "Loading…" } else if task.with(Task::running) { "No output yet" } else { "No output" }}</p>
                })
            }}
        </div>
    }
}

/// What runs in the background anywhere, for the start page.
#[component]
pub fn Everywhere() -> impl IntoView {
    let app = app();
    let running = Memo::new(move |_| {
        app.sessions.with(|all| {
            let mut v: Vec<(String, String, String, Task)> = all
                .values()
                .flat_map(|s| s.info.tasks.iter().filter(|t| t.running()).map(|t| (s.info.session_id.clone(), s.info.name.clone(), s.host.clone(), t.clone())))
                .collect();
            v.sort_by(|a, b| b.3.started_at.cmp(&a.3.started_at));
            v
        })
    });
    move || {
        running.with(|r| !r.is_empty()).then(|| view! {
            <h2>"Running in the background"</h2>
            <div class="table"><table>
                <thead><tr><th>"Task"</th><th>"Session"</th><th>"Box"</th><th>"State"</th></tr></thead>
                <tbody>{running.get().into_iter().map(|(sid, name, host, t)| {
                    let id = t.id.clone();
                    view! {
                        <tr>
                            <td><button class="link" on:click=move |_| app.open_task(sid.clone(), id.clone())>{t.description.clone()}</button></td>
                            <td>{name}</td>
                            <td>{host}</td>
                            <td><State task=t /></td>
                        </tr>
                    }
                }).collect_view()}</tbody>
            </table></div>
        })
    }
}
