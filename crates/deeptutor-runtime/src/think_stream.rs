//! Incremental `<think>` / `<thinking>` tag splitter matching
//! `deeptutor/runtime/agentic/think_stream.py`.

use std::sync::LazyLock;

use regex::Regex;

static THINK_OPEN_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)<\s*think(?:ing)?\b[^>]*>").expect("valid regex"));
static THINK_CLOSE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)<\s*/\s*think(?:ing)?\s*>").expect("valid regex"));

/// Longest partial tag worth waiting a chunk for (e.g. `"</thinking"` + slack).
const TAG_HOLDBACK_BYTES: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThinkSegmentKind {
    Content,
    Thinking,
}

#[derive(Debug, Default)]
pub struct InlineThinkFilter {
    buffer: String,
    in_think: bool,
}

impl InlineThinkFilter {
    pub fn new() -> Self {
        Self::default()
    }

    fn kind(&self) -> ThinkSegmentKind {
        if self.in_think {
            ThinkSegmentKind::Thinking
        } else {
            ThinkSegmentKind::Content
        }
    }

    /// Consume `chunk` and emit `(kind, text)` segments, holding back a possible
    /// partial trailing tag until the next chunk or `flush()`.
    pub fn feed(&mut self, chunk: &str) -> Vec<(ThinkSegmentKind, String)> {
        self.buffer.push_str(chunk);
        let mut segments = Vec::new();
        loop {
            let re = if self.in_think {
                &*THINK_CLOSE_RE
            } else {
                &*THINK_OPEN_RE
            };
            let Some(m) = re.find(&self.buffer) else {
                break;
            };
            if m.start() > 0 {
                segments.push((self.kind(), self.buffer[..m.start()].to_string()));
            }
            self.buffer.drain(..m.end());
            self.in_think = !self.in_think;
        }

        let mut emit_upto = self.buffer.len();
        if let Some(tag_start) = self.buffer.rfind('<')
            && self.buffer.len() - tag_start <= TAG_HOLDBACK_BYTES
            && !self.buffer[tag_start..].contains('>')
        {
            emit_upto = tag_start;
        }
        if emit_upto > 0 {
            segments.push((self.kind(), self.buffer[..emit_upto].to_string()));
            self.buffer.drain(..emit_upto);
        }
        segments
    }

    /// Release any buffered tail at end of stream.
    pub fn flush(&mut self) -> Vec<(ThinkSegmentKind, String)> {
        if self.buffer.is_empty() {
            return Vec::new();
        }
        let tail = std::mem::take(&mut self.buffer);
        vec![(self.kind(), tail)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_chunk_boundary_think_tags_cleanly() {
        let mut f = InlineThinkFilter::new();
        let mut out = Vec::new();
        for chunk in [
            "Intro <thi",
            "nk>step 1 ",
            "step 2</thin",
            "k> Final answer",
        ] {
            out.extend(f.feed(chunk));
        }
        out.extend(f.flush());

        let content: String = out
            .iter()
            .filter(|(k, _)| *k == ThinkSegmentKind::Content)
            .map(|(_, t)| t.as_str())
            .collect();
        let thinking: String = out
            .iter()
            .filter(|(k, _)| *k == ThinkSegmentKind::Thinking)
            .map(|(_, t)| t.as_str())
            .collect();
        assert_eq!(content, "Intro  Final answer");
        assert_eq!(thinking, "step 1 step 2");
    }

    #[test]
    fn handles_uppercase_attributes_and_unclosed_trailing_bracket() {
        let mut f = InlineThinkFilter::new();
        let mut out = f.feed("<THINKING mode=\"deep\">reason</Thinking> 2 < 3");
        out.extend(f.flush());
        let content: String = out
            .iter()
            .filter(|(k, _)| *k == ThinkSegmentKind::Content)
            .map(|(_, t)| t.as_str())
            .collect();
        let thinking: String = out
            .iter()
            .filter(|(k, _)| *k == ThinkSegmentKind::Thinking)
            .map(|(_, t)| t.as_str())
            .collect();
        assert_eq!(thinking, "reason");
        assert_eq!(content, " 2 < 3");
    }
}
