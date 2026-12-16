//! Claude's Markdown → HTML that is safe to put into the page.
//!
//! A transcript can contain anything Claude read on the web, so it must not be
//! able to run script, load something from elsewhere or fake parts of the
//! dashboard: raw HTML is shown as text, links are limited to a few schemes,
//! images become links.

use pulldown_cmark::{html, CowStr, Event, Options, Parser, Tag, TagEnd};

pub fn render(markdown: &str) -> String {
    let options = Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS;
    // For every open link or image: did we emit an <a>?
    let mut open: Vec<bool> = Vec::new();
    let events = Parser::new_ext(markdown, options).map(|e| match e {
        Event::Html(t) | Event::InlineHtml(t) => Event::Text(t),
        // Claude ends a line where it wants one to end.
        Event::SoftBreak => Event::HardBreak,
        Event::Start(Tag::HtmlBlock) => Event::Start(Tag::Paragraph),
        Event::End(TagEnd::HtmlBlock) => Event::End(TagEnd::Paragraph),
        Event::Start(Tag::Link { dest_url, .. } | Tag::Image { dest_url, .. }) => {
            // No links inside links: HTML does not have them.
            let ok = safe_url(&dest_url) && !open.contains(&true);
            open.push(ok);
            html_event(if ok { format!("<a href=\"{}\" target=\"_blank\" rel=\"noopener noreferrer\">", escape(&dest_url)) } else { String::new() })
        }
        Event::End(TagEnd::Link | TagEnd::Image) => html_event(if open.pop() == Some(true) { "</a>".into() } else { String::new() }),
        e => e,
    });
    let mut out = String::with_capacity(markdown.len() * 3 / 2);
    html::push_html(&mut out, events);
    out
}

fn html_event<'a>(s: String) -> Event<'a> {
    Event::InlineHtml(CowStr::from(s))
}

fn safe_url(url: &str) -> bool {
    let scheme = url.split_once(':').map(|(s, _)| s.to_ascii_lowercase());
    matches!(scheme.as_deref(), Some("http" | "https" | "mailto"))
}

fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinary_markdown() {
        let h = render("# Hi\n\n**bold** `code`\n\n| a | b |\n|---|---|\n| 1 | 2 |\n\n```rust\nfn x() {}\n```\n");
        for part in ["<h1>Hi</h1>", "<strong>bold</strong>", "<code>code</code>", "<table>", "fn x() {}"] {
            assert!(h.contains(part), "{part}: {h}");
        }
        assert_eq!(render("1\n2"), "<p>1<br />\n2</p>\n");
        assert!(render("[docs](https://example.com/a?b=1&c=2)").contains("<a href=\"https://example.com/a?b=1&amp;c=2\" target=\"_blank\" rel=\"noopener noreferrer\">docs</a>"));
    }

    #[test]
    fn nothing_in_a_transcript_becomes_active() {
        for evil in [
            "<script>alert(1)</script>",
            "text <img src=x onerror=alert(1)> text",
            "<div onclick=\"x()\">\n\nhello\n\n</div>",
            "<style>body{display:none}</style>",
            "[a](javascript:alert(1))",
            "[a](JaVaScRiPt:alert(1))",
            "[a](<java\tscript:alert(1)>)",
            "[a](data:text/html;base64,PHNjcmlwdD4=)",
            "<javascript:alert(1)>",
            "![a](http://evil.example/pixel.png)",
            "[a](https://x/\"onmouseover=\"alert(1))",
            "```\"><script>alert(1)</script>\n```",
            "[![a](https://x/y.png)](https://x/)",
        ] {
            let h = render(evil);
            let lower = h.to_lowercase();
            for bad in ["<script", "<img", "<style", "<div", "href=\"javascript", "href=\"java", "href=\"data", "\"onmouseover=\""] {
                assert!(!lower.contains(bad), "{evil:?} gave {h}");
            }
        }
        assert_eq!(render("![a](http://x/p.png)"), "<p><a href=\"http://x/p.png\" target=\"_blank\" rel=\"noopener noreferrer\">a</a></p>\n");
        assert_eq!(render("[a](javascript:x)"), "<p>a</p>\n");
    }

    #[test]
    fn half_finished_text_renders_while_it_streams() {
        for t in ["**bo", "```ru", "| a |", "[x](http", "<scr", "- "] {
            render(t);
        }
    }
}
