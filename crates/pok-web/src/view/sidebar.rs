use leptos::prelude::*;
use leptos::task::spawn_local;
use pok_proto::{SessionView, Status};

use super::status_word;
use crate::app::{app, Route};
use crate::util::short_path;

#[component]
pub fn WaitingCount() -> impl IntoView {
    let app = app();
    let n = Memo::new(move |_| app.sessions.with(|s| s.values().filter(|s| s.status == Status::AwaitingInput).count()));
    move || (n.get() > 0).then(|| view! { <span class="count">{n}" waiting"</span> })
}

/// Waiting for somebody first, then busy ones, then the newest.
fn rank(s: &SessionView) -> (u8, std::cmp::Reverse<String>) {
    let r = match s.status {
        Status::AwaitingInput => 0,
        Status::Working => 1,
        Status::Idle => 2,
        Status::Ended => 3,
    };
    (r, std::cmp::Reverse(s.info.started_at.clone()))
}

#[component]
pub fn Sidebar() -> impl IntoView {
    let app = app();
    let show_ended = RwSignal::new(false);
    let hosts = Memo::new(move |_| {
        let mut names: Vec<String> = app.hosts.with(|h| h.keys().cloned().collect());
        // A forgotten box may still have transcripts.
        app.sessions.with(|s| names.extend(s.values().map(|s| s.host.clone()).filter(|_| show_ended.get())));
        names.sort();
        names.dedup();
        names
    });
    let any_ended = Memo::new(move |_| app.sessions.with(|s| s.values().any(|s| s.status == Status::Ended)));
    view! {
        <nav class="sidebar" aria-label="Sessions">
            <header>
                <a class="mark" href=Route::Home.href()>"po-k"</a>
                <a class="button primary" href=Route::New { host: None, cwd: None }.href()>"New session"</a>
            </header>
            <div class="scroll">
                <For each=move || hosts.get() key=|h| h.clone() let:host>
                    <HostGroup host show_ended />
                </For>
            </div>
            <footer>
                <Show when=move || any_ended.get()>
                    <label class="check"><input type="checkbox" bind:checked=show_ended />"Show ended sessions"</label>
                </Show>
                <div>
                    <span class="quiet">"v"{app.version}</span>
                    <button class="link" on:click=move |_| spawn_local(app.logout())>"Log out"</button>
                </div>
            </footer>
        </nav>
    }
}

#[component]
fn HostGroup(host: String, show_ended: RwSignal<bool>) -> impl IntoView {
    let app = app();
    let name = StoredValue::new(host.clone());
    let connected = Memo::new(move |_| app.hosts.with(|h| h.get(&name.get_value()).is_some_and(|h| h.connected)));
    let sids = Memo::new(move |_| {
        let mut mine: Vec<_> = app.sessions.with(|s| {
            let host = name.get_value();
            s.values().filter(|s| s.host == host && (show_ended.get() || s.status != Status::Ended)).map(|s| (rank(s), s.info.session_id.clone())).collect()
        });
        mine.sort();
        mine.into_iter().map(|(_, sid)| sid).collect::<Vec<_>>()
    });
    view! {
        <section>
            <h2>
                <a href=Route::Host(host.clone()).href()>{host.clone()}</a>
                {move || if connected.get() {
                    view! {
                        <a class="add" href=Route::New { host: Some(name.get_value()), cwd: None }.href()
                            aria-label=format!("New session on {}", name.get_value()) title="New session on this box">"+"</a>
                    }.into_any()
                } else {
                    view! { <span class="quiet">"offline"</span> }.into_any()
                }}
            </h2>
            <ul>
                <For each=move || sids.get() key=|s| s.clone() let:sid>
                    <Row sid />
                </For>
            </ul>
            {move || sids.with(Vec::is_empty).then(|| view! { <p class="quiet none">"No sessions"</p> })}
        </section>
    }
}

#[component]
fn Row(sid: String) -> impl IntoView {
    let app = app();
    let id = StoredValue::new(sid.clone());
    let s = Memo::new(move |_| app.sessions.with(|s| s.get(&id.get_value()).cloned()));
    let current = move || app.route.with(|r| matches!(r, Route::Session(x) if *x == id.get_value()));
    let home = move || app.hosts.with(|h| s.with(|s| s.as_ref().and_then(|s| h.get(&s.host)).map(|h| h.info.home.clone()))).unwrap_or_default();
    view! {
        <li>
            <a class="row" href=Route::Session(sid).href() aria-current=move || current().then_some("page")>
                {move || s.get().map(|s| view! {
                    <span class="name">{s.info.name.clone()}</span>
                    <span class=format!("status {}", s.status.as_str())>{status_word(s.status)}</span>
                    <span class="path"><bdi>{short_path(&s.info.cwd, &home())}</bdi></span>
                })}
            </a>
        </li>
    }
}
