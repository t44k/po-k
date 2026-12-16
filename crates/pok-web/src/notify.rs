//! Browser notifications: a session has stopped, and you are looking
//! elsewhere.

use leptos::prelude::*;
use pok_proto::{Reason, SessionView, Stopped};
use std::collections::HashMap;
use wasm_bindgen::{closure::Closure, JsCast};
use web_sys::{Notification, NotificationOptions, NotificationPermission};

use crate::app::Route;

const KEY: &str = "po-k notify";

#[derive(Clone, Copy)]
pub struct Notifier {
    /// Switched on in this browser, and allowed by it.
    pub on: RwSignal<bool>,
    shown: StoredValue<HashMap<String, Notification>, LocalStorage>,
}

/// Calling anything on `Notification` where it does not exist would throw.
fn supported() -> bool {
    js_sys::Reflect::get(&window(), &"Notification".into()).is_ok_and(|n| !n.is_undefined())
}

fn storage() -> Option<web_sys::Storage> {
    window().local_storage().ok().flatten()
}

impl Notifier {
    pub fn new() -> Notifier {
        let wanted = storage().and_then(|s| s.get_item(KEY).ok().flatten()).is_some();
        let on = wanted && supported() && Notification::permission() == NotificationPermission::Granted;
        Notifier { on: RwSignal::new(on), shown: StoredValue::new_local(HashMap::new()) }
    }

    /// Ask the browser, and show a first one: some accept the question and
    /// still cannot show any.
    pub async fn switch_on(self) -> Result<(), String> {
        const ELSE: &str = "The server can send them to your phone instead: see server.notify_url in its po-k.yaml.";
        if !window().is_secure_context() {
            return Err(format!("Browsers allow notifications only on https and localhost. {ELSE}"));
        }
        if !supported() {
            return Err(format!("This browser does not let pages show notifications. {ELSE}"));
        }
        let answer = match Notification::request_permission() {
            Ok(p) => wasm_bindgen_futures::JsFuture::from(p).await.ok().and_then(|v| v.as_string()).unwrap_or_default(),
            Err(_) => String::new(),
        };
        if answer != "granted" {
            return Err("The browser blocks notifications from this page. You can allow them in its settings for this site.".into());
        }
        if self.show("po-k", "Notifications are on", "You will hear about sessions that stop.", None).is_none() {
            return Err(format!("This browser does not let pages show notifications. {ELSE}"));
        }
        if let Some(s) = storage() {
            let _ = s.set_item(KEY, "on");
        }
        self.on.set(true);
        Ok(())
    }

    pub fn switch_off(&self) {
        if let Some(s) = storage() {
            let _ = s.remove_item(KEY);
        }
        self.on.set(false);
    }

    /// `key` says what it is about: a newer one takes the place of an older
    /// one, and other tabs that say the same are merged by `tag`.
    fn show(&self, key: &str, title: &str, body: &str, open: Option<Route>) -> Option<()> {
        self.close(key);
        let options = NotificationOptions::new();
        options.set_body(body);
        options.set_tag(&format!("{key}:{title}:{body}"));
        let n = Notification::new_with_options(title, &options).ok()?;
        let (me, k) = (*self, key.to_string());
        let click = Closure::once_into_js(move || {
            let _ = window().focus();
            if let Some(r) = open {
                let _ = window().location().set_hash(&r.href());
            }
            me.close(&k);
        });
        n.set_onclick(Some(click.unchecked_ref()));
        self.shown.update_value(|s| {
            s.insert(key.into(), n);
        });
        Some(())
    }

    /// It is no longer news.
    pub fn close(&self, key: &str) {
        if let Some(n) = self.shown.try_update_value(|s| s.remove(key)).flatten() {
            n.close();
        }
    }

    pub fn stopped(&self, s: &SessionView, why: &Stopped) {
        if self.on.get_untracked() {
            self.show(&s.info.session_id, &why.headline(&s.info.name), &body(s, why), Some(Route::Session(s.info.session_id.clone())));
        }
    }

    pub fn host_gone(&self, host: &str, working: &[String]) {
        if self.on.get_untracked() {
            self.show(&format!("box {host}"), &format!("{host} is not connected"), &format!("It was working on: {}", working.join(", ")), Some(Route::Host(host.into())));
        }
    }
}

fn body(s: &SessionView, why: &Stopped) -> String {
    let mut lines = vec![match why.reason {
        Reason::Permission => format!("Claude wants to use {}", why.text),
        _ => why.text.clone(),
    }];
    match s.info.running_tasks() {
        0 => {}
        1 => lines.push("A background task is still running".into()),
        n => lines.push(format!("{n} background tasks are still running")),
    }
    lines.push(format!("on {}", s.host));
    lines.retain(|l| !l.is_empty());
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use pok_proto::{SessionInfo, Status, Task};

    #[test]
    fn says_what_is_left_to_know() {
        let mut s = SessionView {
            host: "dev".into(),
            status: Status::Idle,
            since: None,
            stopped: None,
            boundary_cursor: 1,
            cursor: 1,
            cost_usd: 0.0,
            info: SessionInfo::default(),
        };
        let why = |reason, text: &str| Stopped { reason, text: text.into() };
        assert_eq!(body(&s, &why(Reason::Finished, "All green.")), "All green.\non dev");
        assert_eq!(body(&s, &why(Reason::Interrupted, "")), "on dev");
        assert_eq!(body(&s, &why(Reason::Permission, "Bash")), "Claude wants to use Bash\non dev");
        s.info.tasks = vec![Task::default(), Task::default()];
        assert_eq!(body(&s, &why(Reason::Finished, "")), "2 background tasks are still running\non dev");
    }
}
