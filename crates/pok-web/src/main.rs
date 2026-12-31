//! The po-k dashboard. Talks to `po-k serve` over one WebSocket (`/ui/ws`);
//! the frames are `pok_proto::UiRequest` and `UiFrame`.

mod app;
mod markdown;
mod notify;
mod term;
mod transcript;
mod util;
mod view;

fn main() {
    use wasm_bindgen::JsCast;
    console_error_panic_hook::set_once();
    // `#pok`: below whatever a program that embeds po-k puts above it.
    let root = leptos::prelude::document().get_element_by_id("pok").and_then(|e| e.dyn_into::<web_sys::HtmlElement>().ok());
    match root {
        Some(root) => leptos::mount::mount_to(root, view::Root).forget(),
        None => leptos::mount::mount_to_body(view::Root),
    }
}
