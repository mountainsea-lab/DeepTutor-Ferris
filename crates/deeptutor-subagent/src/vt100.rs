//! Pure-Rust VT100 / ANSI escape-sequence & terminal line-overwrite emulator
//! (replaces Python `pyte` for headless CLI TUI output capture).

/// Strip ANSI CSI (`\x1b[...`), OSC (`\x1b]...\x07` / `\x1b\\`), 2-byte ESC sequences,
/// apply carriage-return (`\r`) overwrites and backspace (`\x08`) edits, and return clean text.
pub fn render_vt100_plain_text(raw: &str) -> String {
    let stripped = strip_ansi_sequences(raw);
    let mut lines: Vec<String> = Vec::new();
    let mut cur_line: Vec<char> = Vec::new();
    let mut cursor: usize = 0;

    for ch in stripped.chars() {
        match ch {
            '\n' => {
                lines.push(cur_line.iter().collect::<String>().trim_end().to_string());
                cur_line.clear();
                cursor = 0;
            }
            '\r' => {
                cursor = 0;
            }
            '\x08' => {
                cursor = cursor.saturating_sub(1);
            }
            c if c.is_control() && c != '\t' => {}
            c => {
                if cursor < cur_line.len() {
                    cur_line[cursor] = c;
                } else {
                    cur_line.push(c);
                }
                cursor += 1;
            }
        }
    }
    if !cur_line.is_empty() {
        lines.push(cur_line.iter().collect::<String>().trim_end().to_string());
    }
    lines.join("\n")
}

/// Strip CSI, OSC, DCS, and 2-byte ESC control sequences from terminal output.
pub fn strip_ansi_sequences(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == 0x1B && i + 1 < bytes.len() {
            match bytes[i + 1] {
                // CSI: ESC [ params final_byte (0x40..=0x7E)
                b'[' => {
                    i += 2;
                    while i < bytes.len() {
                        let b = bytes[i];
                        i += 1;
                        if (0x40..=0x7E).contains(&b) {
                            break;
                        }
                    }
                    continue;
                }
                // OSC: ESC ] ... (BEL or ST = ESC \)
                b']' => {
                    i += 2;
                    while i < bytes.len() {
                        if bytes[i] == 0x07 {
                            i += 1;
                            break;
                        }
                        if bytes[i] == 0x1B && i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                            i += 2;
                            break;
                        }
                        i += 1;
                    }
                    continue;
                }
                // Charset / 2-byte ESC sequence
                b'(' | b')' => {
                    i = (i + 3).min(bytes.len());
                    continue;
                }
                _ => {
                    i += 2;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_vt100_ansi_spinner_and_color_codes_cleanly() {
        let raw = "\x1b]0;Claude Code\x07\x1b[32mLoading...\x1b[0m\r\x1b[1mReady: claude-sonnet-4\x1b[0m\nLine2\x083";
        let clean = render_vt100_plain_text(raw);
        assert_eq!(clean, "Ready: claude-sonnet-4\nLine3");
    }
}
