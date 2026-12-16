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
    console_error_panic_hook::set_once();
    leptos::mount::mount_to_body(view::Root);
}
