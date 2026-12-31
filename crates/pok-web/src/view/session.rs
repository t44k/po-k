//! One session: header, conversation, open questions, message field.

use leptos::html::Textarea;
use leptos::prelude::*;
use leptos::task::spawn_local;
use pok_proto::{Command, SessionView, Status, PERMISSION_MODES};
use wasm_bindgen::JsCast;

use super::cards::Card;
use super::files::{AttachButton, Chips, DropArea, Files};
use super::tasks::Tasks;
use super::transcript::Transcript;
use super::{run, Problem, StatusLabel};
use crate::app::{app, Draft, Link, Route};
use crate::transcript::{autopilot_rounds, build, mode_name, open_requests};
use crate::util::{confirm, copy, dollars, shell_quote, short_path};

#[component]
pub fn Session(sid: String) -> impl IntoView {
    let app = app();
    let id = StoredValue::new(sid);
    let session = Memo::new(move |_| app.sessions.with(|s| s.get(&id.get_value()).cloned()));
    let exists = Memo::new(move |_| session.with(Option::is_some));
    move || {
        if exists.get() {
            view! { <Open session=session /> }.into_any()
        } else {
            view! {
                <article class="page">
                    <h1>"This session does not exist"</h1>
                    <p>"Its transcript may have been deleted."</p>
                </article>
            }
            .into_any()
        }
    }
}

#[component]
fn Open(session: Memo<Option<SessionView>>) -> impl IntoView {
    let app = app();
    let sid = StoredValue::new(session.with_untracked(|s| s.as_ref().map(|s| s.info.session_id.clone())).unwrap_or_default());
    let host = Memo::new(move |_| session.with(|s| s.as_ref().map(|s| s.host.clone())).unwrap_or_default());
    let status = Memo::new(move |_| session.with(|s| s.as_ref().map(|s| s.status)));
    let since = Memo::new(move |_| session.with(|s| s.as_ref().and_then(|s| s.since.clone())));
    let cwd = Memo::new(move |_| session.with(|s| s.as_ref().map(|s| s.info.cwd.clone())).unwrap_or_default());
    let files = Files::new(app.drafts.with_value(|d| d.get(&sid.get_value()).map(|d| d.files.clone())).unwrap_or_default());
    let online = Memo::new(move |_| app.link.get() == Link::Live && app.hosts.with(|h| h.get(&host.get()).is_some_and(|h| h.connected)));
    let items = Memo::new(move |_| app.log.with(|l| build(&l.events)));
    let open = Memo::new(move |_| items.with(|i| open_requests(i)));
    // Only a change of kind replaces the message field; it must survive every
    // "working" and "ready" while somebody types.
    let ended = Memo::new(move |_| status.get() == Some(Status::Ended));
    let asking = Memo::new(move |_| open.with(|o| o.iter().any(|i| i.ev.kind == pok_proto::kinds::USER_QUESTION)));
    view! {
        <div class="session">
            <Header session online />
            <div class="beside">
                <DropArea files class="talk">
                    <Transcript sid=sid.get_value() items status since cwd />
                    <div class="dock">
                        <Show when=move || online.get()>
                            <For each=move || open.get() key=|i| i.seq let:item>
                                <Card host=host.get_untracked() sid=sid.get_value() item />
                            </For>
                        </Show>
                        {move || match (ended.get(), online.get()) {
                            (true, _) => view! { <Ended session /> }.into_any(),
                            (_, false) => view! {
                                <p class="offline">{host.get()}" is not connected. You can read along; the session goes on when the box is back."</p>
                            }.into_any(),
                            _ => view! { <Composer sid=sid.get_value() host status files asking /> }.into_any(),
                        }}
                    </div>
                </DropArea>
                <Show when=move || app.panel.get()><Tasks session /></Show>
            </div>
        </div>
    }
}

#[component]
fn Header(session: Memo<Option<SessionView>>, online: Memo<bool>) -> impl IntoView {
    let app = app();
    // One memo per part, so that news about one does not redraw the others
    // (and close a select somebody has just opened).
    fn part<T: PartialEq + Default + Send + Sync + 'static>(session: Memo<Option<SessionView>>, f: fn(&SessionView) -> T) -> Memo<T> {
        Memo::new(move |_| session.with(|s| s.as_ref().map(f)).unwrap_or_default())
    }
    let sid = part(session, |s| s.info.session_id.clone());
    let host = part(session, |s| s.host.clone());
    let name = part(session, |s| s.info.name.clone());
    let status = part(session, |s| Some((s.status, s.since.clone())));
    let tasks = part(session, |s| (s.info.running_tasks(), s.info.tasks.len()));
    let live = part(session, |s| s.status != Status::Ended);
    let model = part(session, |s| s.info.model.clone());
    let mode = part(session, |s| s.info.permission_mode.clone());
    let cost = part(session, |s| dollars(s.cost_usd));
    let cwd = part(session, |s| s.info.cwd.clone());
    let place = Memo::new(move |_| {
        let home = app.hosts.with(|h| h.get(&host.get()).map(|h| h.info.home.clone())).unwrap_or_default();
        short_path(&cwd.get(), &home)
    });
    let rounds = Memo::new(move |_| app.log.with(|l| autopilot_rounds(&l.events)));
    let clear = move |_| {
        if confirm("Clear the context? Claude forgets this conversation; you can still read it here.") {
            run(host.get_untracked(), Command::Clear { sid: sid.get_untracked() });
        }
    };
    let end = move |_| {
        if confirm("End this session? Claude stops. The transcript stays.") {
            run(host.get_untracked(), Command::Delete { sid: sid.get_untracked() });
        }
    };
    view! {
        <header class="session-head">
            <div class="title">
                <h1>{name}</h1>
                {move || status.get().map(|(status, since)| view! { <StatusLabel status since /> })}
                <p class="where">
                    <a href=move || Route::Host(host.get()).href()>{host}</a><span class="path" title=cwd><bdi>{place}</bdi></span>
                </p>
            </div>
            <div class="controls">
                {move || rounds.get().filter(|_| live.get()).map(|(done, of)| view! {
                    <span class="rounds" title="Autopilot"><progress max=of value=done></progress>{format!("round {} of {of}", (done + 1).min(of))}</span>
                })}
                {move || if live.get() {
                    view! {
                        {move || view! { <ModelSelect sid=sid.get() host=host.get() current=model.get() online /> }}
                        {move || view! { <ModeSelect sid=sid.get() host=host.get() current=mode.get() online /> }}
                    }.into_any()
                } else {
                    view! { <span class="quiet">{model}</span> }.into_any()
                }}
                <Show when=move || tasks.with(|(_, all)| *all > 0)>
                    <button title="What runs in the background" aria-pressed=move || if app.panel.get() { "true" } else { "false" } on:click=move |_| app.panel.update(|p| *p = !*p)>
                        "Tasks"
                        {move || tasks.with(|(n, _)| (*n > 0).then(|| view! { <span class="count running">{*n}" running"</span> }))}
                    </button>
                </Show>
                <span class="cost" title="Claude Code's own estimate. With a subscription this is not a bill.">{cost}</span>
                {move || live.get().then(|| view! {
                    <button disabled=move || !online.get() on:click=clear>"Clear"</button>
                    <button disabled=move || !online.get() on:click=end>"End"</button>
                })}
            </div>
        </header>
    }
}

/// A select that jumps back when the change is refused.
fn change(host: String, current: String, e: leptos::ev::Event, command: impl FnOnce(String) -> Command) {
    let (app, Problem(problem)) = (app(), expect_context());
    let Some(select) = e.target().and_then(|t| t.dyn_into::<web_sys::HtmlSelectElement>().ok()) else { return };
    let cmd = command(select.value());
    spawn_local(async move {
        if let Err(e) = app.command(&host, cmd).await {
            select.set_value(&current);
            problem.set(Some(e));
        }
    });
}

#[component]
fn ModelSelect(sid: String, host: String, current: String, online: Memo<bool>) -> impl IntoView {
    let app = app();
    let grok = app.sessions.with_untracked(|s| s.get(&sid).is_some_and(|s| s.info.backend == "grok"));
    let mut models: Vec<(String, String)> = app.hosts.with_untracked(|h| {
        h.get(&host)
            .map(|h| {
                let list = if grok { &h.info.grok_models } else { &h.info.models };
                list.iter().map(|m| (m.value.clone(), m.name.clone())).collect()
            })
            .unwrap_or_default()
    });
    if !models.iter().any(|(v, _)| *v == current) {
        models.insert(0, (current.clone(), current.clone()));
    }
    let now = current.clone();
    view! {
        <select aria-label="Model" title="Model, from the next turn on" disabled=move || !online.get()
            on:change=move |e| { let sid = sid.clone(); change(host.clone(), now.clone(), e, |model| Command::SetModel { sid, model }) }>
            {models.into_iter().map(|(v, name)| view! { <option value=v.clone() selected=v == current>{name}</option> }).collect_view()}
        </select>
    }
}

#[component]
fn ModeSelect(sid: String, host: String, current: String, online: Memo<bool>) -> impl IntoView {
    let now = current.clone();
    view! {
        <select aria-label="Permission mode" title="What Claude may do without asking" disabled=move || !online.get()
            on:change=move |e| { let sid = sid.clone(); change(host.clone(), now.clone(), e, |mode| Command::SetPermissionMode { sid, mode }) }>
            {PERMISSION_MODES.iter().map(|m| view! { <option value=*m selected=*m == current>{mode_name(m)}</option> }).collect_view()}
        </select>
    }
}

#[component]
fn Composer(sid: String, host: Memo<String>, status: Memo<Option<Status>>, files: Files, asking: Memo<bool>) -> impl IntoView {
    let app = app();
    let Problem(problem) = expect_context();
    let id = StoredValue::new(sid);
    let text = RwSignal::new(app.drafts.with_value(|d| d.get(&id.get_value()).map(|d| d.text.clone())).unwrap_or_default());
    let sending = RwSignal::new(false);
    let field = NodeRef::<Textarea>::new();

    Effect::new(move |_| {
        let draft = Draft { text: text.get(), files: files.list.get() };
        app.drafts.update_value(|d| {
            d.insert(id.get_value(), draft);
        });
    });
    Effect::new(move |_| {
        text.track();
        // Be as tall as the text, once the field has it.
        if field.get().is_some() {
            request_animation_frame(move || {
                let Some(f) = field.try_get_untracked().flatten() else { return };
                let style = web_sys::HtmlElement::style(&f);
                let _ = style.set_property("height", "auto");
                let _ = style.set_property("height", &format!("{}px", f.scroll_height() + 2));
            });
        }
    });
    let ready = Memo::new(move |_| !sending.get() && !files.reading() && (text.with(|t| !t.trim().is_empty()) || !files.is_empty()));
    let send = move || {
        if !ready.get_untracked() {
            return;
        }
        sending.set(true);
        let t = text.get_untracked();
        let attached = files.list.get_untracked();
        text.set(String::new());
        files.list.set(Vec::new());
        let sid = id.get_value();
        spawn_local(async move {
            let command = Command::Send { sid: sid.clone(), text: t.clone(), files: Files::attachments(&attached) };
            if let Err(e) = app.command(&host.get_untracked(), command).await {
                problem.set(Some(e));
                // Give it back, in front of what has been added meanwhile
                // (whose ids are higher).
                let shown = files.list.try_update(|l| drop(l.splice(0..0, attached.iter().cloned()))).is_some();
                if shown {
                    text.update(|now| if now.is_empty() { *now = t });
                } else {
                    // Another session is on screen by now.
                    app.drafts.update_value(|d| {
                        let d = d.entry(sid).or_default();
                        d.files.splice(0..0, attached);
                        if d.text.is_empty() {
                            d.text = t;
                        }
                    });
                }
            }
            let _ = sending.try_set(false);
        });
    };
    let on_key = move |e: leptos::ev::KeyboardEvent| {
        let touch = window().match_media("(pointer: coarse)").ok().flatten().is_some_and(|m| m.matches());
        if e.key() == "Enter" && !e.shift_key() && !e.is_composing() && !touch {
            e.prevent_default();
            send();
        }
    };
    let busy = move || status.get() == Some(Status::Working) || status.get() == Some(Status::AwaitingInput);
    let hint = move || match (asking.get(), status.get()) {
        (true, _) => "Answer in your own words",
        (_, Some(Status::Working)) => "Add something for the next step",
        _ => "Message Claude",
    };
    view! {
        <form class="composer" on:submit=move |e| { e.prevent_default(); send(); }>
            <Chips files />
            <textarea node_ref=field rows="1" aria-label="Message" placeholder=hint bind:value=text on:keydown=on_key on:paste=move |e| files.on_paste(e)></textarea>
            <div class="actions">
                <AttachButton files />
                {move || busy().then(|| view! {
                    <button type="button" on:click=move |_| run(host.get_untracked(), Command::Interrupt { sid: id.get_value() })>"Interrupt"</button>
                })}
                <button class="primary" disabled=move || !ready.get()>{move || if sending.get() { "Sending…" } else { "Send" }}</button>
            </div>
        </form>
    }
}

#[component]
fn Ended(session: Memo<Option<SessionView>>) -> impl IntoView {
    let app = app();
    let Problem(problem) = expect_context();
    let copied = RwSignal::new(false);
    move || {
        let s = session.get()?;
        let sid = s.info.session_id.clone();
        let resume = if s.info.backend == "grok" { "grok --resume" } else { "claude --resume" };
        let command = format!("cd {} && {resume} {}", shell_quote(&s.info.cwd), shell_quote(&s.info.cc_session_id));
        let shown = command.clone();
        Some(view! {
            <div class="ended">
                <p>"This session has ended. To continue it in a terminal on "{s.host.clone()}":"</p>
                <p class="copy">
                    <code>{shown}</code>
                    <button on:click=move |_| {
                        let c = command.clone();
                        spawn_local(async move { copied.set(copy(c).await); });
                    }>{move || if copied.get() { "Copied" } else { "Copy" }}</button>
                </p>
                <div class="actions">
                    <a class="button" href=Route::New { host: Some(s.host.clone()), cwd: Some(s.info.cwd.clone()) }.href()>"New session in this directory"</a>
                    <button class="danger" on:click=move |_| {
                        let sid = sid.clone();
                        if confirm("Delete this transcript? This cannot be undone.") {
                            spawn_local(async move {
                                if let Err(e) = app.purge(sid).await { problem.set(Some(e)); }
                            });
                        }
                    }>"Delete transcript"</button>
                </div>
            </div>
        })
    }
}
