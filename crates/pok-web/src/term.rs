//! What a program printed, as text: no colours, and progress bars show their
//! last state.

/// Drop escape sequences and control characters; `\r` and backspace go back in
/// the line, and what follows overwrites it.
pub fn plain(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut line: Vec<char> = Vec::new();
    let mut at = 0usize;
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\n' => {
                out.extend(line.drain(..));
                out.push('\n');
                at = 0;
            }
            '\r' => at = 0,
            '\u{8}' => at = at.saturating_sub(1),
            '\u{1b}' => match chars.next() {
                // CSI … final byte. Only "erase to the end of the line" matters.
                Some('[') => {
                    let mut params = String::new();
                    let end = loop {
                        match chars.next() {
                            Some(c @ '\u{40}'..='\u{7e}') => break Some(c),
                            Some(c) => params.push(c),
                            None => break None,
                        }
                    };
                    match (end, params.as_str()) {
                        (Some('K'), "" | "0") => line.truncate(at),
                        (Some('K'), "2") => line.iter_mut().for_each(|c| *c = ' '),
                        _ => {}
                    }
                }
                // OSC and friends: text up to BEL or ESC \.
                Some(']' | 'P' | '_' | '^') => {
                    while let Some(c) = chars.next() {
                        if c == '\u{7}' || c == '\u{1b}' && chars.next_if_eq(&'\\').is_some() {
                            break;
                        }
                    }
                }
                // A character set, e.g. ESC ( B.
                Some('(' | ')' | '#') => {
                    chars.next();
                }
                _ => {}
            },
            c if c.is_control() && c != '\t' => {}
            c => {
                if at < line.len() {
                    line[at] = c;
                } else {
                    line.push(c);
                }
                at += 1;
            }
        }
    }
    out.extend(line);
    out
}

/// Keep at most `max` bytes of the end, from the start of a line. Returns
/// whether something was cut.
pub fn keep_end(text: &mut String, max: usize) -> bool {
    if text.len() <= max {
        return false;
    }
    let mut cut = text.len() - max;
    while !text.is_char_boundary(cut) {
        cut += 1;
    }
    if let Some(i) = text[cut..].find('\n').filter(|i| cut + i + 1 < text.len()) {
        cut += i + 1;
    }
    text.drain(..cut);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn programs_print_more_than_text() {
        assert_eq!(plain("\u{1b}[1;32mok\u{1b}[0m done\n"), "ok done\n");
        assert_eq!(plain("10%\r55%\r100%\nnext"), "100%\nnext");
        assert_eq!(plain("a\r\nb\r\n"), "a\nb\n", "Windows line ends");
        assert_eq!(plain("long line\r\u{1b}[Kshort"), "short");
        assert_eq!(plain("long line\r\u{1b}[2Kab"), "ab       ");
        assert_eq!(plain("abc\u{8}\u{8}X"), "aXc");
        assert_eq!(plain("\u{1b}]0;title\u{7}x\u{1b}]8;;http://a\u{1b}\\link\u{1b}(B!"), "xlink!");
        assert_eq!(plain("cut \u{1b}[3"), "cut ");
        assert_eq!(plain("tab\tbell\u{7}é"), "tab\tbellé");
    }

    #[test]
    fn the_end_is_kept_by_whole_lines() {
        let mut t = "one\ntwo\nthree".to_string();
        assert!(!keep_end(&mut t, 13));
        assert!(keep_end(&mut t, 9));
        assert_eq!(t, "three");
        let mut t = "ééé".to_string();
        assert!(keep_end(&mut t, 3));
        assert_eq!(t, "é");
    }
}
