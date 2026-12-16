use leptos::prelude::*;
use leptos::task::spawn_local;

use crate::app::app;

#[component]
pub fn Login() -> impl IntoView {
    let app = app();
    let token = RwSignal::new(String::new());
    let error = RwSignal::new(None::<String>);
    let busy = RwSignal::new(false);
    let submit = move |e: leptos::ev::SubmitEvent| {
        e.prevent_default();
        busy.set(true);
        spawn_local(async move {
            error.set(app.login(token.get_untracked().trim().to_string()).await.err());
            busy.set(false);
        });
    };
    view! {
        <main class="alone">
            <form class="login" on:submit=submit>
                <h1>"po-k"</h1>
                <label for="token">"Access token"</label>
                <input id="token" type="password" autocomplete="current-password" autofocus required bind:value=token />
                <p class="hint">"On the server it is in " <code>"~/.config/po-k/auth.token"</code></p>
                {move || error.get().map(|e| view! { <p class="error" role="alert">{e}</p> })}
                <button class="primary" disabled=move || busy.get()>"Log in"</button>
            </form>
        </main>
    }
}
