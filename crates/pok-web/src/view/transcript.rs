//! The conversation.

use leptos::html::Div;
use leptos::prelude::*;
use pok_proto::{kinds, Status};
use serde_json::Value;
use std::collections::HashSet;
use wasm_bindgen::{closure::Closure, JsCast};

use crate::app::{app, now};
use crate::markdown;
use crate::transcript::{pictures, result_text, str_of, tool_body, tool_summary, Answered, Body, Item, Kind, Prompt, Tone};
use crate::util::{duration, size, when};
use super::Elapsed;

/// Which tool calls are unfolded. Kept outside the items, because an item is
/// drawn again when its result arrives.
#[derive(Clone, Copy)]
struct Unfolded(StoredValue<HashSet<i64>>);

#[derive(Clone, Copy)]
struct Cwd(Memo<String>);

/// The session the items belong to.
#[derive(Clone)]
struct Sid(String);

/// What [`show`] needs around it.
pub fn provide_items(sid: String, cwd: Memo<String>) {
    provide_context(Unfolded(StoredValue::default()));
    provide_context(Cwd(cwd));
    provide_context(Sid(sid));
}

/// Distance from the end that still counts as being there.
const NEAR: i32 = 60;

#[component]
pub fn Transcript(sid: String, items: Memo<Vec<Item>>, status: Memo<Option<Status>>, since: Memo<Option<String>>, cwd: Memo<String>) -> impl IntoView {
    let app = app();
    provide_items(sid, cwd);
    let node = NodeRef::<Div>::new();
    let at_end = RwSignal::new(true);
    let last_top = StoredValue::new(0);
    // When somebody last touched the scrolling, and when the layout last
    // changed. The browser also moves the view when content gets shorter, so
    // the position alone does not tell whether a person scrolled up.
    let (touched, changed) = (StoredValue::new(0.0), StoredValue::new(0.0));
    let touch = move || touched.set_value(now());
    // While older messages load: how far the view is from the end.
    let keep = StoredValue::new(None::<i32>);

    let scroll_to = move |n: &web_sys::HtmlDivElement, top: i32| {
        n.set_scroll_top(top);
        last_top.set_value(n.scroll_top());
    };
    let to_end = move || {
        if let Some(n) = node.get_untracked() {
            scroll_to(&n, n.scroll_height());
        }
    };
    Effect::new(move |_| {
        let loading = app.log.with(|l| l.loading_older);
        items.track();
        app.live.track();
        status.track();
        changed.set_value(now());
        request_animation_frame(move || {
            let Some(n) = node.try_get_untracked().flatten() else { return };
            match keep.get_value() {
                Some(_) if loading => {}
                Some(from_end) => {
                    scroll_to(&n, n.scroll_height() - from_end);
                    keep.set_value(None);
                }
                None if at_end.get_untracked() => to_end(),
                None => {}
            }
        });
    });
    Effect::new(move |_| {
        let Some(n) = node.get() else { return };
        let resized = Closure::<dyn Fn()>::new(move || {
            let _ = changed.try_set_value(now());
            if at_end.try_get_untracked() == Some(true) {
                to_end();
            }
        });
        if let Ok(observer) = web_sys::ResizeObserver::new(resized.as_ref().unchecked_ref()) {
            observer.observe(&n);
            // The content grows by itself too, when a picture has loaded.
            if let Some(thread) = n.first_element_child() {
                observer.observe(&thread);
            }
            let kept = StoredValue::new_local((observer, resized));
            on_cleanup(move || {
                let _ = kept.try_with_value(|(observer, _)| observer.disconnect());
            });
        }
    });
    let older = move || {
        if app.log.with_untracked(|l| l.more && !l.loading_older) {
            if let Some(n) = node.get_untracked() {
                keep.set_value(Some(n.scroll_height() - n.scroll_top()));
            }
            app.load_older();
        }
    };
    let on_scroll = move |_| {
        if let Some(n) = node.get_untracked() {
            let (top, before, t) = (n.scroll_top(), last_top.get_value(), now());
            last_top.set_value(top);
            let person = t - touched.get_value() < 1000.0;
            if person {
                touch(); // a flick goes on after the finger has left
            }
            if n.scroll_height() - top - n.client_height() < NEAR {
                at_end.set(true);
            } else if top < before && (person || t - changed.get_value() > 300.0) {
                at_end.set(false);
            }
            if n.scroll_top() < 200 {
                older();
            }
        }
    };
    let text = Memo::new(move |_| app.live.with(|l| l.text.clone()));
    let thinking = Memo::new(move |_| app.live.with(|l| l.thinking.clone()));
    let doing = Memo::new(move |_| {
        app.live.with(|l| match (&l.note, &l.tool) {
            (Some(n), _) => n.clone(),
            (_, Some(t)) => format!("Preparing {t}"),
            _ => "Working".into(),
        })
    });
    let working = move || status.get() == Some(Status::Working);
    view! {
        <div class="transcript-area">
            <div class="transcript" node_ref=node on:scroll=on_scroll on:wheel=move |_| touch() on:touchmove=move |_| touch()
                on:keydown=move |_| touch() on:pointerdown=move |_| touch() tabindex="0" role="log" aria-label="Conversation">
                <div class="thread">
                    {move || app.log.with(|l| (l.loading_older, l.more, l.loaded)).pipe(|(loading, more, loaded)| match (loading, more, loaded) {
                        (_, _, false) | (true, _, _) => view! { <p class="quiet older">"Loading…"</p> }.into_any(),
                        (_, true, _) => view! { <p class="older"><button on:click=move |_| older()>"Show earlier messages"</button></p> }.into_any(),
                        _ => ().into_any(),
                    })}
                    <For each=move || items.get() key=|i| (i.seq, i.rev) children=|item| show(item) />
                    {move || (!thinking.with(String::is_empty)).then(|| view! { <div class="item thinking live"><p>{thinking}</p></div> })}
                    {move || (!text.with(String::is_empty)).then(|| view! {
                        <div class="item text live"><div class="md" inner_html=move || markdown::render(&text.get())></div></div>
                    })}
                    {move || working().then(|| view! {
                        // Screen readers would read out every second of it.
                        <p class="item working"><span role="status">{doing}</span>" "<span aria-hidden="true"><Elapsed since /></span></p>
                    })}
                </div>
            </div>
            {move || (!at_end.get()).then(|| view! {
                <button class="to-end" on:click=move |_| { at_end.set(true); to_end(); }>"Jump to the latest"</button>
            })}
        </div>
    }
}

trait Pipe: Sized {
    fn pipe<R>(self, f: impl FnOnce(Self) -> R) -> R {
        f(self)
    }
}
impl<T> Pipe for T {}

pub fn show(item: Item) -> AnyView {
    let time = when(&item.ev.ts);
    match &item.kind {
        Kind::Prompt(state) => {
            let note = match (state, item.str("source")) {
                (Prompt::Queued, _) => "waiting for Claude to look at it",
                (Prompt::Lost, _) => "not delivered",
                (_, "autopilot") => "autopilot",
                _ => "",
            };
            let class = match state {
                Prompt::Seen => "item prompt",
                Prompt::Queued => "item prompt queued",
                Prompt::Lost => "item prompt lost",
            };
            let text = item.str("text").to_string();
            let (images, files): (Vec<Value>, Vec<Value>) =
                item.ev.payload["files"].as_array().cloned().unwrap_or_default().into_iter().partition(|f| f["image_id"].as_str().is_some_and(pok_proto::is_image_id));
            let images: Vec<(String, String)> = images.iter().map(|f| (str_of(f, "image_id").to_string(), str_of(f, "name").to_string())).collect();
            view! {
                <div class=class>
                    {(!text.trim().is_empty()).then(|| view! { <p class="said">{text}</p> })}
                    {(!images.is_empty()).then(|| view! { <Pictures images /> })}
                    {(!files.is_empty()).then(|| view! {
                        <ul class="chips">{files.iter().map(|f| view! {
                            <li class="chip" title=str_of(f, "path").to_string()>
                                <span class="file-name">{str_of(f, "name").to_string()}</span>
                                <span class="quiet">{size(f["bytes"].as_u64().unwrap_or_default() as usize)}</span>
                            </li>
                        }).collect_view()}</ul>
                    })}
                    <p class="meta">{time}{(!note.is_empty()).then(|| format!(" · {note}"))}</p>
                </div>
            }
            .into_any()
        }
        Kind::Text => view! { <div class="item text"><div class="md" inner_html=markdown::render(item.str("text"))></div></div> }.into_any(),
        Kind::Thinking => {
            let text = item.str("text").to_string();
            view! { <div class="item thinking"><Fold seq=item.seq head=view! { "Thought about it" }.into_any() body=move || view! { <p>{text.clone()}</p> }.into_any() /></div> }.into_any()
        }
        Kind::Tool { .. } => tool(item).into_any(),
        Kind::Request(state) => request(&item, state),
        Kind::Notice(tone, text) => {
            let class = match tone {
                Tone::Quiet => "item notice",
                Tone::Warn => "item notice warn",
                Tone::Bad => "item notice bad",
            };
            view! { <p class=class>{text.clone()}</p> }.into_any()
        }
        Kind::TurnEnd => {
            let ms = item.ev.payload.get("duration_ms").and_then(Value::as_f64);
            view! { <p class="item turn-end">{time}{ms.map(|ms| format!(" · took {}", duration(ms)))}</p> }.into_any()
        }
    }
}

/// Pictures of the conversation, `(image id, name)`, small. Each opens in full.
#[component]
fn Pictures(images: Vec<(String, String)>) -> impl IntoView {
    let Sid(sid) = expect_context();
    let sid: String = js_sys::encode_uri_component(&sid).into();
    view! {
        <div class="pictures">
            {images.into_iter().map(|(id, name)| {
                let src = format!("ui/images/{sid}/{id}");
                let href = src.clone();
                let label = if name.is_empty() { "Open the picture".to_string() } else { format!("Open {name}") };
                view! {
                    <a href=href target="_blank" rel="noopener" title=label>
                        <img src=src alt=name loading="lazy" />
                    </a>
                }
            }).collect_view()}
        </div>
    }
}

/// A line that opens. The body is only built while it is open: a transcript
/// can hold hundreds of long tool results.
#[component]
fn Fold(seq: i64, head: AnyView, body: impl Fn() -> AnyView + Send + Sync + 'static) -> impl IntoView {
    let Unfolded(unfolded) = expect_context();
    let open = RwSignal::new(unfolded.with_value(|u| u.contains(&seq)));
    let flip = move |_| {
        open.update(|o| *o = !*o);
        unfolded.update_value(|u| {
            if !u.remove(&seq) {
                u.insert(seq);
            }
        });
    };
    view! {
        <button class="fold" aria-expanded=move || if open.get() { "true" } else { "false" } on:click=flip>{head}</button>
        {move || open.get().then(&body)}
    }
}

#[component]
pub fn BodyView(body: Body) -> impl IntoView {
    match body {
        Body::Code(t) => view! { <pre>{t}</pre> }.into_any(),
        Body::Markdown(t) => view! { <div class="md boxed" inner_html=markdown::render(&t)></div> }.into_any(),
        Body::Diff { path, old, new } => {
            let lines = |class: &'static str, sign: &'static str, t: &str| {
                t.lines().map(|l| view! { <span class=class>{sign}{l.to_string()}"\n"</span> }).collect_view()
            };
            view! { <p class="path">{path}</p><pre class="diff">{lines("del", "− ", &old)}{lines("ins", "+ ", &new)}</pre> }.into_any()
        }
    }
}

fn tool(item: Item) -> impl IntoView {
    let Cwd(cwd) = expect_context();
    let Kind::Tool { result, children } = item.kind.clone() else { unreachable!() };
    let name = item.str("name").to_string();
    let input = item.ev.payload["input"].clone();
    let failed = result.as_ref().is_some_and(|r| r.payload["is_error"] == true);
    let summary = tool_summary(&name, &input, &cwd.get_untracked());
    let state = match (&result, failed) {
        (None, _) => Some("running"),
        (_, true) => Some("failed"),
        _ => None,
    };
    let steps = children.len();
    let shown = result.as_ref().map(|r| pictures(&r.payload["content"])).unwrap_or_default();
    let has_pictures = !shown.is_empty();
    let head = view! {
        <span class="tool-name">{name.clone()}</span>
        <span class="summary">{summary}</span>
        {(steps > 0).then(|| view! { <span class="quiet">{steps}" steps"</span> })}
        {state.map(|s| view! { <span class=format!("tool-state {s}")>{s}</span> })}
    }
    .into_any();
    let body = move || {
        let output = result.as_ref().map(|r| result_text(&r.payload["content"]));
        view! {
            <div class="unfolded">
                <BodyView body=tool_body(&name, &input) />
                {(!children.is_empty()).then(|| view! { <div class="thread inner">{children.iter().cloned().map(show).collect_view()}</div> })}
                {output.map(|o| if o.trim().is_empty() {
                    (!has_pictures).then(|| view! { <p class="quiet">"No output"</p> }).into_any()
                } else {
                    view! { <pre class="output">{o}</pre> }.into_any()
                })}
            </div>
        }
        .into_any()
    };
    let images: Vec<(String, String)> = shown.into_iter().map(|id| (id, String::new())).collect();
    view! {
        <div class="item tool" class:failed=failed>
            <Fold seq=item.seq head body />
            {has_pictures.then(|| view! { <Pictures images /> })}
        </div>
    }
}

/// A request in the conversation. Open ones are answered in the dock below.
fn request(item: &Item, state: &Answered) -> AnyView {
    let question = item.ev.kind == kinds::USER_QUESTION;
    if question {
        let answers = match state {
            Answered::Decided(d) => d.payload.get("answers").cloned().unwrap_or_default(),
            _ => Value::Null,
        };
        let outcome = match state {
            Answered::Open => "waiting for your answer".to_string(),
            Answered::Void => "never answered".into(),
            Answered::Decided(d) if str_of(&d.payload, "behavior") == "deny" => match str_of(&d.payload, "message") {
                "" => "declined".into(),
                m => m.to_string(),
            },
            Answered::Decided(_) => String::new(),
        };
        let asked = item.ev.payload["questions"].as_array().cloned().unwrap_or_default();
        return view! {
            <div class="item asked">
                {asked.into_iter().map(|q| {
                    let question = str_of(&q, "question").to_string();
                    let answer = match answers.get(&question) {
                        Some(Value::Array(a)) => a.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", "),
                        Some(v) => v.as_str().unwrap_or_default().to_string(),
                        None => String::new(),
                    };
                    view! { <p>{question}" "<strong>{answer}</strong></p> }
                }).collect_view()}
                {(!outcome.is_empty()).then(|| view! { <p class="meta">{outcome}</p> })}
            </div>
        }
        .into_any();
    }
    let Cwd(cwd) = expect_context();
    let tool = item.str("tool").to_string();
    let input = item.ev.payload["input"].clone();
    let summary = tool_summary(&tool, &input, &cwd.get_untracked());
    let (verb, class, extra) = match state {
        Answered::Open => ("Asks to use", "item asked", String::new()),
        Answered::Void => ("Asked to use", "item asked", "never answered".into()),
        Answered::Decided(d) if str_of(&d.payload, "behavior") == "allow" => ("You allowed", "item asked allowed", String::new()),
        Answered::Decided(d) => ("You denied", "item asked denied", str_of(&d.payload, "message").to_string()),
    };
    view! {
        <div class=class>
            <p>{verb}" "<strong>{tool}</strong>" "<span class="summary">{summary}</span></p>
            {(!extra.is_empty()).then(|| view! { <p class="meta">{extra}</p> })}
        </div>
    }
    .into_any()
}

