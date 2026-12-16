//! Open permission requests and questions, above the message field.

use leptos::prelude::*;
use leptos::task::spawn_local;
use pok_proto::{kinds, Answer, Command};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

use super::transcript::BodyView;
use super::Problem;
use crate::app::app;
use crate::transcript::{describe_suggestions, str_of, tool_body, Body, Item};

/// Sends an answer once; the card disappears when the decision comes back as
/// an event.
#[derive(Clone, Copy)]
struct Sender {
    host: StoredValue<String>,
    sid: StoredValue<String>,
    request_id: StoredValue<String>,
    busy: RwSignal<bool>,
}

impl Sender {
    fn send(self, answer: Answer) {
        let (app, Problem(problem)) = (app(), expect_context());
        self.busy.set(true);
        spawn_local(async move {
            let cmd = Command::Answer { sid: self.sid.get_value(), request_id: self.request_id.get_value(), answer };
            if let Err(e) = app.command(&self.host.get_value(), cmd).await {
                problem.set(Some(e));
                let _ = self.busy.try_set(false);
            }
        });
    }
}

#[component]
pub fn Card(host: String, sid: String, item: Item) -> impl IntoView {
    let sender = Sender {
        host: StoredValue::new(host),
        sid: StoredValue::new(sid),
        request_id: StoredValue::new(item.str("request_id").into()),
        busy: RwSignal::new(false),
    };
    if item.ev.kind == kinds::USER_QUESTION {
        view! { <Question item sender /> }.into_any()
    } else {
        view! { <Permission item sender /> }.into_any()
    }
}

#[component]
fn Permission(item: Item, sender: Sender) -> impl IntoView {
    let tool = item.str("tool").to_string();
    let body = tool_body(&tool, &item.ev.payload["input"]);
    let is_plan = matches!(body, Body::Markdown(_)) && tool == "ExitPlanMode";
    let title = if is_plan { "Claude wants to start on this plan".to_string() } else { format!("Claude wants to use {tool}") };
    let remember = describe_suggestions(&item.ev.payload["suggestions"]);
    let can_remember = remember.is_some();
    let reason = RwSignal::new(String::new());
    let busy = sender.busy;
    let allow = move |remember| sender.send(Answer { behavior: "allow".into(), remember, ..Default::default() });
    let deny = move || {
        let message = reason.with_untracked(|r| Some(r.trim().to_string()).filter(|r| !r.is_empty()));
        sender.send(Answer { behavior: "deny".into(), message, ..Default::default() });
    };
    view! {
        <section class="card" aria-label="Permission request">
            <h3>{title}</h3>
            <div class="what"><BodyView body /></div>
            <div class="actions">
                <button class="primary" disabled=busy on:click=move |_| allow(false)>{if is_plan { "Approve" } else { "Allow once" }}</button>
                {can_remember.then(|| view! { <button disabled=busy on:click=move |_| allow(true)>"Allow and remember"</button> })}
            </div>
            {remember.map(|r| view! { <p class="hint">"Remembering means: "{r}"."</p> })}
            <form class="deny" on:submit=move |e| { e.prevent_default(); deny(); }>
                <input type="text" aria-label="What Claude should do instead" placeholder="What should Claude do instead? (optional)" bind:value=reason />
                <button disabled=busy>"Deny"</button>
            </form>
        </section>
    }
}

/// What is picked for one question.
#[derive(Clone, Copy)]
struct Pick {
    labels: RwSignal<BTreeSet<String>>,
    /// Own words.
    other: RwSignal<String>,
}

impl Pick {
    fn answer(&self, multi: bool) -> Option<Value> {
        let other = self.other.with(|o| o.trim().to_string());
        let mut all: Vec<String> = self.labels.with(|l| l.iter().cloned().collect());
        if multi {
            all.extend(Some(other).filter(|o| !o.is_empty()));
            return (!all.is_empty()).then(|| json!(all));
        }
        if !other.is_empty() {
            return Some(json!(other));
        }
        all.pop().map(|l| json!(l))
    }
}

#[component]
fn Question(item: Item, sender: Sender) -> impl IntoView {
    let questions: Vec<Value> = item.ev.payload["questions"].as_array().cloned().unwrap_or_default();
    let picks: Vec<(String, bool, Pick)> = questions
        .iter()
        .map(|q| {
            let pick = Pick { labels: RwSignal::default(), other: RwSignal::default() };
            (str_of(q, "question").to_string(), q["multiSelect"] == true, pick)
        })
        .collect();
    let for_answers = picks.clone();
    let answers = Memo::new(move |_| {
        for_answers.iter().map(|(q, multi, p)| Some((q.clone(), p.answer(*multi)?))).collect::<Option<Map<String, Value>>>()
    });
    let busy = sender.busy;
    let submit = move |e: leptos::ev::SubmitEvent| {
        e.prevent_default();
        if let Some(answers) = answers.get_untracked() {
            sender.send(Answer { behavior: "allow".into(), answers: Some(answers), ..Default::default() });
        }
    };
    let seq = item.seq;
    view! {
        <form class="card" on:submit=submit aria-label="Claude asks">
            {questions.into_iter().zip(picks).enumerate().map(|(i, (q, (text, multi, pick)))| {
                let options = q["options"].as_array().cloned().unwrap_or_default();
                let group = format!("q{seq}-{i}");
                view! {
                    <fieldset>
                        <legend>{text}</legend>
                        {options.into_iter().map(|o| {
                            let label = str_of(&o, "label").to_string();
                            let (a, b) = (label.clone(), label.clone());
                            let choose = move |e: leptos::ev::Event| {
                                let on = event_target_checked(&e);
                                pick.labels.update(|l| {
                                    if !multi { l.clear(); }
                                    if on { l.insert(b.clone()); } else { l.remove(&b); }
                                });
                                if !multi { pick.other.set(String::new()); }
                            };
                            view! {
                                <label class="option">
                                    <input type=if multi { "checkbox" } else { "radio" } name=group.clone()
                                        prop:checked=move || pick.labels.with(|l| l.contains(&a)) on:change=choose />
                                    <span>{label}</span>
                                    <span class="quiet">{str_of(&o, "description").to_string()}</span>
                                </label>
                            }
                        }).collect_view()}
                        <input type="text" aria-label="Your own answer" placeholder="Or in your own words"
                            prop:value=pick.other
                            on:input=move |e| {
                                let v = event_target_value(&e);
                                if !multi && !v.trim().is_empty() { pick.labels.update(BTreeSet::clear); }
                                pick.other.set(v);
                            } />
                    </fieldset>
                }
            }).collect_view()}
            <div class="actions">
                <button class="primary" disabled=move || busy.get() || answers.with(Option::is_none)>"Send answer"</button>
                <button type="button" disabled=busy on:click=move |_| sender.send(Answer { behavior: "deny".into(), ..Default::default() })>"Don't answer"</button>
            </div>
        </form>
    }
}
