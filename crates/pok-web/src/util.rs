//! Small browser helpers.

use leptos::prelude::*;
use wasm_bindgen::JsCast;

/// A setting the server put into the page as `<meta name=… content=…>`.
pub fn setting(name: &str) -> Option<String> {
    let el = window().document()?.query_selector(&format!("meta[name=\"{name}\"]")).ok()??;
    el.get_attribute("content").filter(|v| !v.is_empty())
}

/// The directory the page is served from, with its slash: `/`, or `/pok/`
/// when another program mounts po-k there. Requests are relative to it.
pub fn base_path() -> String {
    let path = window().location().pathname().unwrap_or_default();
    match path.rfind('/') {
        Some(i) => path[..=i].to_string(),
        None => "/".into(),
    }
}

/// `14:05`, or `12 Mar, 14:05` when it was not today. Local time.
pub fn when(ts: &str) -> String {
    let d = js_sys::Date::new(&ts.into());
    if d.get_time().is_nan() {
        return String::new();
    }
    let now = js_sys::Date::new_0();
    let time = format!("{:02}:{:02}", d.get_hours(), d.get_minutes());
    if d.to_date_string() == now.to_date_string() {
        return time;
    }
    const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    format!("{} {}, {time}", d.get_date(), MONTHS[d.get_month() as usize % 12])
}

pub fn duration(ms: f64) -> String {
    let s = (ms / 1000.0).round() as u64;
    match s {
        0..=59 => format!("{s} s"),
        60..=3599 => format!("{} min {} s", s / 60, s % 60),
        _ => format!("{} h {} min", s / 3600, s / 60 % 60),
    }
}

/// Milliseconds since 1970 of a server timestamp.
pub fn epoch_ms(ts: &str) -> Option<f64> {
    Some(js_sys::Date::parse(ts)).filter(|t| !t.is_nan())
}

/// A running clock: `0:42`, `12:05`, `1:02:33`, `2 d 3 h`.
pub fn clock(ms: f64) -> String {
    // The clocks of two machines differ a little; nothing started tomorrow.
    let s = (ms / 1000.0).max(0.0) as u64;
    match s {
        0..=3599 => format!("{}:{:02}", s / 60, s % 60),
        3600..=86_399 => format!("{}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60),
        _ => format!("{} d {} h", s / 86_400, s / 3600 % 24),
    }
}

pub fn size(bytes: usize) -> String {
    match bytes {
        0..=1023 => format!("{bytes} B"),
        1024..=1_048_575 => format!("{} KB", bytes / 1024),
        _ => format!("{:.1} MB", bytes as f64 / 1_048_576.0).replace(".0 ", " "),
    }
}

pub fn dollars(usd: f64) -> String {
    if usd > 0.0 && usd < 0.01 {
        "< $0.01".into()
    } else {
        format!("${usd:.2}")
    }
}

/// `/home/me/code` → `~/code`
pub fn short_path(path: &str, home: &str) -> String {
    match path.strip_prefix(home) {
        Some(rest) if !home.is_empty() && (rest.is_empty() || rest.starts_with('/')) => format!("~{rest}"),
        _ => path.to_string(),
    }
}

/// Quote for a POSIX shell.
pub fn shell_quote(s: &str) -> String {
    if !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || "/._-+,:@%".contains(c)) {
        s.to_string()
    } else {
        format!("'{}'", s.replace('\'', r"'\''"))
    }
}

pub fn confirm(question: &str) -> bool {
    window().confirm_with_message(question).unwrap_or(false)
}

/// Copy text. The clipboard API exists only on https and localhost, so fall
/// back to the old way: select it in a text field and copy that.
pub async fn copy(text: String) -> bool {
    let clipboard = js_sys::Reflect::get(&window().navigator(), &"clipboard".into()).ok().filter(|c| !c.is_undefined());
    if clipboard.is_some() {
        let p = window().navigator().clipboard().write_text(&text);
        if wasm_bindgen_futures::JsFuture::from(p).await.is_ok() {
            return true;
        }
    }
    let Some(body) = document().body() else { return false };
    let Ok(area) = document().create_element("textarea") else { return false };
    let area: web_sys::HtmlTextAreaElement = area.unchecked_into();
    area.set_value(&text);
    let _ = body.append_child(&area);
    area.select();
    let exec = js_sys::Reflect::get(&document(), &"execCommand".into()).ok().and_then(|f| f.dyn_into::<js_sys::Function>().ok());
    let ok = exec.and_then(|f| f.call1(&document(), &"copy".into()).ok()).is_some_and(|v| v.is_truthy());
    area.remove();
    ok
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        assert_eq!(duration(4200.0), "4 s");
        assert_eq!(duration(61_000.0), "1 min 1 s");
        assert_eq!(duration(3_700_000.0), "1 h 1 min");
        assert_eq!([-900.0, 42_900.0, 725_000.0, 3_753_000.0, 183_600_000.0].map(clock), ["0:00", "0:42", "12:05", "1:02:33", "2 d 3 h"]);
        assert_eq!([0, 2048, 20 << 20, 1_600_000].map(size), ["0 B", "2 KB", "20 MB", "1.5 MB"]);
        assert_eq!((dollars(0.0).as_str(), dollars(0.004).as_str(), dollars(1.005).as_str()), ("$0.00", "< $0.01", "$1.00"));
        assert_eq!(short_path("/home/me/x", "/home/me"), "~/x");
        assert_eq!(short_path("/home/meme", "/home/me"), "/home/meme");
        assert_eq!(shell_quote("/a/b-c"), "/a/b-c");
        assert_eq!(shell_quote("/a b/it's"), r"'/a b/it'\''s'");
    }
}
