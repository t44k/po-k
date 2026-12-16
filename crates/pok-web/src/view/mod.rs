//! The page.

mod cards;
pub mod files;
mod host;
mod login;
mod new;
mod session;
mod sidebar;
mod tasks;
mod transcript;

use leptos::prelude::*;
use leptos::task::spawn_local;
use pok_proto::{Command, Status};

use crate::app::{app, App, Link, Route};
use crate::util::{clock, epoch_ms, when};

/// Something went wrong; shown until dismissed.
#[derive(Clone, Copy)]
pub struct Problem(pub RwSignal<Option<String>>);

/// Run a command whose only interesting outcome is failure.
pub fn run(host: String, command: Command) {
    let (app, Problem(problem)) = (app(), expect_context());
    spawn_local(async move {
        if let Err(e) = app.command(&host, command).await {
            problem.set(Some(e));
        }
    });
}

pub fn status_word(s: Status) -> &'static str {
    match s {
        Status::Working => "working",
        Status::AwaitingInput => "needs you",
        Status::Idle => "ready",
        Status::Ended => "ended",
    }
}

/// How long something has been going on, ticking.
#[component]
pub fn Elapsed(#[prop(into)] since: Signal<Option<String>>) -> impl IntoView {
    let app = app();
    let start = Memo::new(move |_| since.with(|s| s.as_deref().and_then(epoch_ms)));
    view! {
        <time class="elapsed" title=move || since.with(|s| s.as_deref().map(|s| format!("since {}", when(s))))>
            {move || start.get().map(|t| clock(app.tick.get() - t))}
        </time>
    }
}

/// `working 0:42`. Only what is going on, or waits for you, has a clock.
#[component]
pub fn StatusLabel(status: Status, since: Option<String>) -> impl IntoView {
    view! {
        <span class=format!("status {}", status.as_str())>
            {status_word(status)}
            {matches!(status, Status::Working | Status::AwaitingInput).then(|| view! { " "<Elapsed since /> })}
        </span>
    }
}

#[component]
pub fn Root() -> impl IntoView {
    let app = App::start();
    let problem = RwSignal::new(None::<String>);
    provide_context(app);
    provide_context(Problem(problem));
    // On a phone the list and the session take turns.
    let menu = RwSignal::new(false);
    Effect::new(move |_| {
        app.route.track();
        menu.set(false);
    });

    let page = Memo::new(move |_| app.route.get());
    view! {
        {move || match (app.link.get(), app.ready.get()) {
            (Link::LoggedOut, _) => view! { <login::Login /> }.into_any(),
            (_, false) => view! { <main class="alone"><p class="quiet">"Connecting to po-k…"</p></main> }.into_any(),
            _ => ().into_any(),
        }}
        <Show when=move || app.ready.get() && app.link.get() != Link::LoggedOut>
            <div class="shell" class:menu=move || menu.get()>
                <sidebar::Sidebar />
                <button class="veil" aria-label="Close the list" on:click=move |_| menu.set(false)></button>
                <main>
                    <button class="open-menu" on:click=move |_| menu.set(true)>
                        "Sessions"
                        <sidebar::WaitingCount />
                    </button>
                    {move || (app.link.get() != Link::Live)
                        .then(|| view! { <p class="banner" role="status">"No connection to the server. Trying again…"</p> })}
                    {move || problem.get().map(|p| view! {
                        <p class="banner bad" role="alert">
                            <span>{p}</span>
                            <button on:click=move |_| problem.set(None)>"Dismiss"</button>
                        </p>
                    })}
                    {move || match page.get() {
                        Route::Home => view! { <host::Home /> }.into_any(),
                        Route::New { host, cwd } => view! { <new::New host cwd /> }.into_any(),
                        Route::Host(name) => view! { <host::Host name /> }.into_any(),
                        Route::Session(sid) => view! { <session::Session sid /> }.into_any(),
                    }}
                </main>
            </div>
        </Show>
    }
}
