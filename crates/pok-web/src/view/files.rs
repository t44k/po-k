//! Files that go with a message: choose, paste or drop them.

use leptos::prelude::*;
use leptos::task::spawn_local;
use pok_proto::{Attachment, MAX_FILES_BYTES};
use std::sync::Arc;
use wasm_bindgen::JsCast;

use super::Problem;
use crate::util::size;

#[derive(Debug, PartialEq)]
pub struct Picked {
    /// Grows in the order they were chosen.
    id: u64,
    name: String,
    bytes: usize,
    /// The content, as the browser hands it out: `data:<type>;base64,<content>`.
    url: String,
}

impl Picked {
    /// Claude gets to see these directly, so show them too.
    fn is_image(&self) -> bool {
        ["png", "jpeg", "gif", "webp"].iter().any(|t| self.url.strip_prefix("data:image/").is_some_and(|u| u.starts_with(t)))
    }
}

#[derive(Clone, Copy)]
pub struct Files {
    pub list: RwSignal<Vec<Arc<Picked>>>,
    /// Bytes still being read.
    reading: RwSignal<usize>,
    next_id: StoredValue<u64>,
    problem: RwSignal<Option<String>>,
}

impl Files {
    pub fn new(list: Vec<Arc<Picked>>) -> Files {
        let Problem(problem) = expect_context();
        let next_id = StoredValue::new(list.iter().map(|p| p.id + 1).max().unwrap_or(0));
        Files { list: RwSignal::new(list), reading: RwSignal::new(0), next_id, problem }
    }

    pub fn is_empty(&self) -> bool {
        self.list.with(Vec::is_empty)
    }

    pub fn reading(&self) -> bool {
        self.reading.get() > 0
    }

    pub fn attachments(list: &[Arc<Picked>]) -> Vec<Attachment> {
        let content = |p: &Picked| p.url.split_once(',').map(|(_, c)| c.to_string()).unwrap_or_default();
        list.iter().map(|p| Attachment { filename: p.name.clone(), content_base64: content(p) }).collect()
    }

    fn add(self, files: Vec<web_sys::File>) {
        for file in files {
            let (name, bytes) = (file.name(), file.size() as usize);
            let used: usize = self.list.with_untracked(|l| l.iter().map(|p| p.bytes).sum::<usize>()) + self.reading.get_untracked();
            if used + bytes > MAX_FILES_BYTES {
                self.problem.set(Some(format!("{name} is too much: the files of one message may have {} together", size(MAX_FILES_BYTES))));
                continue;
            }
            self.reading.update(|r| *r += bytes.max(1));
            let id = self.next_id.get_value();
            self.next_id.set_value(id + 1);
            spawn_local(async move {
                let url = read(&file).await;
                let _ = self.reading.try_update(|r| *r -= bytes.max(1));
                match url {
                    // A small one is read sooner than a large one before it.
                    Some(url) => {
                        let _ = self.list.try_update(|l| {
                            let at = l.iter().position(|p| p.id > id).unwrap_or(l.len());
                            l.insert(at, Arc::new(Picked { id, name, bytes, url }));
                        });
                    }
                    // A directory, for example.
                    None => self.problem.set(Some(format!("{name} cannot be read"))),
                }
            });
        }
    }

    pub fn on_paste(self, e: leptos::ev::ClipboardEvent) {
        let Some(data) = e.clipboard_data() else { return };
        let has = |t: &str| data.get_data(t).is_ok_and(|d| !d.is_empty());
        let files = collect(data.files());
        // Office programs add a picture of the text one copies.
        if !files.is_empty() && !(has("text/plain") && has("text/html")) {
            e.prevent_default();
            self.add(files);
        }
    }
}

fn collect(list: Option<web_sys::FileList>) -> Vec<web_sys::File> {
    list.map(|l| (0..l.length()).filter_map(|i| l.get(i)).collect()).unwrap_or_default()
}

async fn read(file: &web_sys::File) -> Option<String> {
    let reader = web_sys::FileReader::new().ok()?;
    let done = js_sys::Promise::new(&mut |ok, fail| {
        reader.set_onload(Some(&ok));
        reader.set_onerror(Some(&fail));
    });
    reader.read_as_data_url(file).ok()?;
    wasm_bindgen_futures::JsFuture::from(done).await.ok()?;
    reader.result().ok()?.as_string()
}

fn carries_files(e: &web_sys::DragEvent) -> bool {
    e.data_transfer().is_some_and(|d| d.types().iter().any(|t| t == "Files"))
}

/// A file dropped next to the target would make the browser leave the page.
pub fn ignore_stray_drops() {
    let ignore = |e: web_sys::DragEvent| {
        if carries_files(&e) && !e.default_prevented() {
            e.prevent_default();
            if let Some(d) = e.data_transfer() {
                d.set_drop_effect("none");
            }
        }
    };
    window_event_listener(leptos::ev::dragover, ignore);
    window_event_listener(leptos::ev::drop, ignore);
}

/// An area that takes files.
#[component]
pub fn DropArea(files: Files, class: &'static str, children: Children) -> impl IntoView {
    let over = RwSignal::new(false);
    let node = NodeRef::<leptos::html::Div>::new();
    view! {
        <div class=class class:dropping=move || over.get() node_ref=node
            on:dragover=move |e| if carries_files(&e) { e.prevent_default(); over.set(true); }
            on:dragleave=move |e| {
                let to = e.related_target().and_then(|t| t.dyn_into::<web_sys::Node>().ok());
                if !node.get_untracked().is_some_and(|n| n.contains(to.as_ref())) { over.set(false); }
            }
            on:drop=move |e| if carries_files(&e) {
                e.prevent_default();
                over.set(false);
                files.add(collect(e.data_transfer().and_then(|d| d.files())));
            }>
            {children()}
        </div>
    }
}

#[component]
pub fn AttachButton(files: Files) -> impl IntoView {
    let chosen = move |e: leptos::ev::Event| {
        let Some(input) = e.target().and_then(|t| t.dyn_into::<web_sys::HtmlInputElement>().ok()) else { return };
        files.add(collect(input.files()));
        input.set_value(""); // so that the same file can be chosen again
    };
    view! {
        <label class="button attach" title="Images and other files; you can also paste or drop them">
            <input type="file" multiple on:change=chosen />"Attach"
        </label>
    }
}

/// The chosen files, each with a way to take it out again.
#[component]
pub fn Chips(files: Files) -> impl IntoView {
    view! {
        <Show when=move || !files.is_empty() || files.reading()>
            <ul class="chips" aria-label="Files that go with the message">
                <For each=move || files.list.get() key=|p| p.id let:p>
                    {
                        let (id, label) = (p.id, format!("Remove {}", p.name));
                        view! {
                            <li class="chip">
                                {p.is_image().then(|| view! { <img src=p.url.clone() alt="" /> })}
                                <span class="file-name">{p.name.clone()}</span>
                                <span class="quiet">{size(p.bytes)}</span>
                                <button type="button" aria-label=label title="Remove" on:click=move |_| files.list.update(|l| l.retain(|p| p.id != id))>"×"</button>
                            </li>
                        }
                    }
                </For>
                {move || files.reading().then(|| view! { <li class="quiet" role="status">"Reading…"</li> })}
            </ul>
        </Show>
    }
}
