//! Sentence- and paragraph-aware semantic text chunking migrated and hardened
//! from `deeptutor-rs` (`src/chunk.rs`), enhanced with full UTF-8/CJK boundary safety
//! for both English and Chinese learning materials.

use serde::{Deserialize, Serialize};

use crate::RagError;

/// A semantic or fixed-size chunk of text extracted from a document or reading material.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TextChunk {
    pub id: String,
    pub content: String,
    pub index: usize,
    pub document_id: String,
    pub document_title: String,
    /// Byte offset in original UTF-8 text (guaranteed char boundary).
    pub start_offset: usize,
    /// Byte offset in original UTF-8 text (guaranteed char boundary).
    pub end_offset: usize,
    pub word_count: usize,
    pub estimated_tokens: usize,
}

impl TextChunk {
    pub fn new(
        content: String,
        index: usize,
        document_id: &str,
        document_title: &str,
        start_offset: usize,
        end_offset: usize,
    ) -> Self {
        let word_count = content.split_whitespace().count();
        let estimated_tokens = estimate_tokens(&content);
        Self {
            id: format!("{document_id}-chunk-{index}"),
            content,
            index,
            document_id: document_id.to_string(),
            document_title: document_title.to_string(),
            start_offset,
            end_offset,
            word_count,
            estimated_tokens,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.content.trim().is_empty()
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChunkStrategy {
    Fixed,
    Semantic,
    FormulaAware,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkConfig {
    pub chunk_size: usize,
    pub chunk_overlap: usize,
    pub strategy: ChunkStrategy,
}

impl Default for ChunkConfig {
    fn default() -> Self {
        Self {
            chunk_size: 1200,
            chunk_overlap: 200,
            strategy: ChunkStrategy::Semantic,
        }
    }
}

pub trait Chunker: Send + Sync {
    fn chunk(
        &self,
        document_id: &str,
        document_title: &str,
        text: &str,
    ) -> Result<Vec<TextChunk>, RagError>;
}

/// Fixed character-window chunker with configurable overlap.
pub struct FixedChunker {
    chunk_size: usize,
    chunk_overlap: usize,
}

impl FixedChunker {
    pub fn new(chunk_size: usize, chunk_overlap: usize) -> Result<Self, RagError> {
        if chunk_size == 0 || chunk_overlap >= chunk_size {
            return Err(RagError::InvalidInput(
                "chunk_size must be > 0 and chunk_overlap must be < chunk_size".to_string(),
            ));
        }
        Ok(Self {
            chunk_size,
            chunk_overlap,
        })
    }
}

impl Chunker for FixedChunker {
    fn chunk(
        &self,
        document_id: &str,
        document_title: &str,
        text: &str,
    ) -> Result<Vec<TextChunk>, RagError> {
        if text.trim().is_empty() {
            return Ok(Vec::new());
        }
        let char_offsets: Vec<usize> = text.char_indices().map(|(i, _)| i).collect();
        let total_chars = char_offsets.len();
        let step = self.chunk_size - self.chunk_overlap;
        let mut chunks = Vec::new();
        let mut pos = 0usize;
        let mut index = 0usize;

        while pos < total_chars {
            let end_char = (pos + self.chunk_size).min(total_chars);
            let start_byte = char_offsets[pos];
            let end_byte = if end_char < total_chars {
                char_offsets[end_char]
            } else {
                text.len()
            };
            let trimmed = text[start_byte..end_byte].trim();
            if !trimmed.is_empty() {
                chunks.push(TextChunk::new(
                    trimmed.to_string(),
                    index,
                    document_id,
                    document_title,
                    start_byte,
                    end_byte,
                ));
                index += 1;
            }
            if end_char >= total_chars {
                break;
            }
            pos += step;
        }
        Ok(chunks)
    }
}

/// Hierarchical paragraph/sentence-aware chunker supporting English & CJK punctuation.
pub struct SemanticChunker {
    chunk_size: usize,
    chunk_overlap: usize,
    separators: Vec<&'static str>,
}

impl SemanticChunker {
    pub fn new(chunk_size: usize, chunk_overlap: usize) -> Result<Self, RagError> {
        if chunk_size == 0 || chunk_overlap >= chunk_size {
            return Err(RagError::InvalidInput(
                "chunk_size must be > 0 and chunk_overlap must be < chunk_size".to_string(),
            ));
        }
        Ok(Self {
            chunk_size,
            chunk_overlap,
            separators: vec![
                "\n\n", "\n", "。", "？", "！", ". ", "? ", "! ", "；", "; ", "，", ", ", " ",
            ],
        })
    }

    fn find_break_point(&self, text: &str, min_pos: usize, target: usize) -> usize {
        if target >= text.len() {
            return text.len();
        }
        let safe_target = floor_boundary(text, target);
        let search_start = floor_boundary(
            text,
            safe_target
                .saturating_sub(self.chunk_overlap.max(self.chunk_size / 3))
                .max(min_pos),
        );
        if search_start < safe_target {
            let region = &text[search_start..safe_target];
            for sep in &self.separators {
                if let Some(rel) = region.rfind(sep) {
                    let break_at = search_start + rel + sep.len();
                    if break_at > min_pos {
                        return break_at;
                    }
                }
            }
        }
        let fallback = ceil_boundary(text, target);
        if fallback <= min_pos {
            ceil_boundary(text, (min_pos + 1).min(text.len()))
        } else {
            fallback
        }
    }
}

impl Chunker for SemanticChunker {
    fn chunk(
        &self,
        document_id: &str,
        document_title: &str,
        text: &str,
    ) -> Result<Vec<TextChunk>, RagError> {
        if text.trim().is_empty() {
            return Ok(Vec::new());
        }
        let total_bytes = text.len();
        let mut chunks = Vec::new();
        let mut pos = 0usize;
        let mut index = 0usize;

        while pos < total_bytes {
            let safe_start = ceil_boundary(text, pos);
            if safe_start >= total_bytes {
                break;
            }
            let raw_end = (safe_start + self.chunk_size).min(total_bytes);
            let safe_end = if raw_end >= total_bytes {
                total_bytes
            } else {
                self.find_break_point(text, safe_start, raw_end)
            };
            if safe_end <= safe_start {
                break;
            }

            let content = text[safe_start..safe_end].trim();
            if !content.is_empty() {
                chunks.push(TextChunk::new(
                    content.to_string(),
                    index,
                    document_id,
                    document_title,
                    safe_start,
                    safe_end,
                ));
                index += 1;
            }
            if safe_end >= total_bytes {
                break;
            }

            let raw_next = safe_end.saturating_sub(self.chunk_overlap);
            let next_pos = ceil_boundary(text, raw_next);
            pos = if next_pos <= safe_start {
                safe_end
            } else {
                next_pos
            };

            if self.chunk_overlap > 0 && total_bytes.saturating_sub(pos) < self.chunk_overlap / 2 {
                let tail_start = ceil_boundary(text, pos);
                if tail_start < total_bytes {
                    let remaining = text[tail_start..].trim();
                    if !remaining.is_empty() && remaining.chars().count() > 20 {
                        chunks.push(TextChunk::new(
                            remaining.to_string(),
                            index,
                            document_id,
                            document_title,
                            tail_start,
                            total_bytes,
                        ));
                    }
                }
                break;
            }
        }
        Ok(chunks)
    }
}

fn floor_boundary(text: &str, idx: usize) -> usize {
    let mut i = idx.min(text.len());
    while i > 0 && !text.is_char_boundary(i) {
        i -= 1;
    }
    i
}

fn ceil_boundary(text: &str, idx: usize) -> usize {
    let mut i = idx.min(text.len());
    while i < text.len() && !text.is_char_boundary(i) {
        i += 1;
    }
    i
}

pub fn create_chunker(config: &ChunkConfig) -> Result<Box<dyn Chunker>, RagError> {
    match config.strategy {
        ChunkStrategy::Fixed => Ok(Box::new(FixedChunker::new(
            config.chunk_size,
            config.chunk_overlap,
        )?)),
        ChunkStrategy::Semantic => Ok(Box::new(SemanticChunker::new(
            config.chunk_size,
            config.chunk_overlap,
        )?)),
        ChunkStrategy::FormulaAware => Ok(Box::new(FormulaAwareChunker::new(
            config.chunk_size,
            config.chunk_overlap,
        )?)),
    }
}

/// Convenience helper: semantically split text into non-overlapping or overlapping units.
pub fn chunk_text_semantic(
    document_id: &str,
    document_title: &str,
    text: &str,
    chunk_size: usize,
    chunk_overlap: usize,
) -> Result<Vec<TextChunk>, RagError> {
    let chunker = SemanticChunker::new(chunk_size, chunk_overlap)?;
    chunker.chunk(document_id, document_title, text)
}

/// Formula-, table-, code-fence-, and heading-aware chunker designed for Chinese & multilingual
/// textbooks and academic documents containing LaTeX equations (`$...$`, `$$...$$`, `\[...\]`,
/// `\begin{align}...\end{align}`, etc.) and Markdown/HTML tables.
pub struct FormulaAwareChunker {
    chunk_size: usize,
    chunk_overlap: usize,
}

impl FormulaAwareChunker {
    pub fn new(chunk_size: usize, chunk_overlap: usize) -> Result<Self, RagError> {
        if chunk_size == 0 || chunk_overlap >= chunk_size {
            return Err(RagError::InvalidInput(
                "chunk_size must be > 0 and chunk_overlap must be < chunk_size".to_string(),
            ));
        }
        Ok(Self {
            chunk_size,
            chunk_overlap,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum UnitKind {
    Heading(usize),
    AtomicBlock,
    Prose,
}

#[derive(Debug, Clone)]
struct StructuralUnit {
    kind: UnitKind,
    text: String,
    start_byte: usize,
    end_byte: usize,
}

const MATH_ENVS: &[&str] = &[
    "equation",
    "equation*",
    "align",
    "align*",
    "aligned",
    "gather",
    "gather*",
    "multline",
    "multline*",
    "cases",
    "eqnarray",
    "eqnarray*",
    "matrix",
    "pmatrix",
    "bmatrix",
    "vmatrix",
    "Bmatrix",
    "split",
];

fn detect_math_env_start(line: &str) -> Option<&'static str> {
    for env in MATH_ENVS {
        let needle = format!("\\begin{{{env}}}");
        if line.contains(&needle) {
            return Some(env);
        }
    }
    None
}

fn is_gfm_table_separator(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() || !trimmed.contains('-') || !trimmed.contains('|') {
        return false;
    }
    trimmed
        .chars()
        .all(|c| matches!(c, '|' | '-' | ':' | ' ' | '\t'))
}

fn parse_markdown_heading(line: &str) -> Option<usize> {
    let trimmed = line.trim_start();
    let hashes = trimmed.bytes().take_while(|&b| b == b'#').count();
    if (1..=6).contains(&hashes)
        && trimmed.as_bytes().get(hashes) == Some(&b' ')
        && !trimmed[hashes..].trim().is_empty()
    {
        Some(hashes)
    } else {
        None
    }
}

fn line_slices_with_offsets(text: &str) -> Vec<(usize, usize, &str)> {
    let mut lines = Vec::new();
    let mut pos = 0usize;
    for raw_line in text.split_inclusive('\n') {
        let end = pos + raw_line.len();
        let clean = raw_line.trim_end_matches(['\r', '\n']);
        lines.push((pos, end, clean));
        pos = end;
    }
    if pos < text.len() {
        lines.push((pos, text.len(), &text[pos..]));
    }
    lines
}

fn extract_structural_units(text: &str) -> Vec<StructuralUnit> {
    let lines = line_slices_with_offsets(text);
    let mut units: Vec<StructuralUnit> = Vec::new();
    let mut i = 0usize;

    while i < lines.len() {
        let (start_b, end_b, line) = lines[i];
        let trimmed = line.trim();

        if trimmed.is_empty() {
            i += 1;
            continue;
        }

        // 1. Fenced code blocks (``` or ~~~)
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            let marker_char = trimmed.as_bytes()[0] as char;
            let marker_len = trimmed.chars().take_while(|&c| c == marker_char).count();
            let block_start = start_b;
            let mut block_end = end_b;
            i += 1;
            while i < lines.len() {
                let (_, l_end, l_text) = lines[i];
                let lt = l_text.trim();
                block_end = l_end;
                i += 1;
                if lt.starts_with(marker_char)
                    && lt.chars().take_while(|&c| c == marker_char).count() >= marker_len
                    && lt.trim_matches(marker_char).trim().is_empty()
                {
                    break;
                }
            }
            let content = text[block_start..block_end].trim().to_string();
            if !content.is_empty() {
                units.push(StructuralUnit {
                    kind: UnitKind::AtomicBlock,
                    text: content,
                    start_byte: block_start,
                    end_byte: block_end,
                });
            }
            continue;
        }

        // 2. Display LaTeX math block (`$$ ... $$`)
        if let Some(after_open) = trimmed.strip_prefix("$$") {
            let block_start = start_b;
            let mut block_end = end_b;
            // Single-line `$$...$$` has a closing `$$` on the same line.
            if !after_open.contains("$$") {
                i += 1;
                while i < lines.len() {
                    let (_, l_end, l_text) = lines[i];
                    block_end = l_end;
                    i += 1;
                    if l_text.contains("$$") {
                        break;
                    }
                }
            } else {
                i += 1;
            }
            let content = text[block_start..block_end].trim().to_string();
            if !content.is_empty() {
                units.push(StructuralUnit {
                    kind: UnitKind::AtomicBlock,
                    text: content,
                    start_byte: block_start,
                    end_byte: block_end,
                });
            }
            continue;
        }

        // 3. Display LaTeX bracket block (`\[ ... \]`)
        if trimmed.starts_with("\\[") {
            let block_start = start_b;
            let mut block_end = end_b;
            if !trimmed.contains("\\]") {
                i += 1;
                while i < lines.len() {
                    let (_, l_end, l_text) = lines[i];
                    block_end = l_end;
                    i += 1;
                    if l_text.contains("\\]") {
                        break;
                    }
                }
            } else {
                i += 1;
            }
            let content = text[block_start..block_end].trim().to_string();
            if !content.is_empty() {
                units.push(StructuralUnit {
                    kind: UnitKind::AtomicBlock,
                    text: content,
                    start_byte: block_start,
                    end_byte: block_end,
                });
            }
            continue;
        }

        // 4. LaTeX math environment (`\begin{equation}` .. `\end{equation}`, align, cases, etc.)
        if let Some(env) = detect_math_env_start(trimmed) {
            let end_marker = format!("\\end{{{env}}}");
            let block_start = start_b;
            let mut block_end = end_b;
            if !trimmed.contains(&end_marker) {
                i += 1;
                while i < lines.len() {
                    let (_, l_end, l_text) = lines[i];
                    block_end = l_end;
                    i += 1;
                    if l_text.contains(&end_marker) {
                        break;
                    }
                }
            } else {
                i += 1;
            }
            let content = text[block_start..block_end].trim().to_string();
            if !content.is_empty() {
                units.push(StructuralUnit {
                    kind: UnitKind::AtomicBlock,
                    text: content,
                    start_byte: block_start,
                    end_byte: block_end,
                });
            }
            continue;
        }

        // 5. HTML `<table> ... </table>`
        if trimmed.to_ascii_lowercase().starts_with("<table") {
            let block_start = start_b;
            let mut block_end = end_b;
            if !trimmed.to_ascii_lowercase().contains("</table>") {
                i += 1;
                while i < lines.len() {
                    let (_, l_end, l_text) = lines[i];
                    block_end = l_end;
                    i += 1;
                    if l_text.to_ascii_lowercase().contains("</table>") {
                        break;
                    }
                }
            } else {
                i += 1;
            }
            let content = text[block_start..block_end].trim().to_string();
            if !content.is_empty() {
                units.push(StructuralUnit {
                    kind: UnitKind::AtomicBlock,
                    text: content,
                    start_byte: block_start,
                    end_byte: block_end,
                });
            }
            continue;
        }

        // 6. GitHub-Flavored Markdown table (contiguous `| ... |` rows or header + separator)
        let is_table_start = trimmed.starts_with('|')
            || (trimmed.contains('|')
                && i + 1 < lines.len()
                && is_gfm_table_separator(lines[i + 1].2));
        if is_table_start {
            let block_start = start_b;
            let mut block_end = end_b;
            i += 1;
            while i < lines.len() {
                let (_, l_end, l_text) = lines[i];
                let lt = l_text.trim();
                if lt.is_empty() || !lt.contains('|') {
                    break;
                }
                block_end = l_end;
                i += 1;
            }
            let content = text[block_start..block_end].trim().to_string();
            if !content.is_empty() {
                units.push(StructuralUnit {
                    kind: UnitKind::AtomicBlock,
                    text: content,
                    start_byte: block_start,
                    end_byte: block_end,
                });
            }
            continue;
        }

        // 7. Markdown heading (`#` .. `######`)
        if let Some(level) = parse_markdown_heading(line) {
            units.push(StructuralUnit {
                kind: UnitKind::Heading(level),
                text: trimmed.to_string(),
                start_byte: start_b,
                end_byte: end_b,
            });
            i += 1;
            continue;
        }

        // 8. Regular prose paragraph (stops at blank line or next structural block)
        let para_start = start_b;
        let mut para_end = end_b;
        i += 1;
        while i < lines.len() {
            let (_, l_end, l_text) = lines[i];
            let lt = l_text.trim();
            if lt.is_empty()
                || lt.starts_with("```")
                || lt.starts_with("~~~")
                || lt.starts_with("$$")
                || lt.starts_with("\\[")
                || detect_math_env_start(lt).is_some()
                || lt.to_ascii_lowercase().starts_with("<table")
                || lt.starts_with('|')
                || parse_markdown_heading(l_text).is_some()
                || (lt.contains('|')
                    && i + 1 < lines.len()
                    && is_gfm_table_separator(lines[i + 1].2))
            {
                break;
            }
            para_end = l_end;
            i += 1;
        }
        let content = text[para_start..para_end].trim().to_string();
        if !content.is_empty() {
            units.push(StructuralUnit {
                kind: UnitKind::Prose,
                text: content,
                start_byte: para_start,
                end_byte: para_end,
            });
        }
    }

    units
}

/// Find protected inline math byte spans (`$...$` and `$$...$$`) within a prose paragraph so
/// sentence splitting never slices an inline formula in half.
fn find_protected_math_spans(text: &str) -> Vec<(usize, usize)> {
    let bytes = text.as_bytes();
    let mut spans = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            i += 2;
            continue;
        }
        if bytes[i] == b'$' {
            let double = i + 1 < bytes.len() && bytes[i + 1] == b'$';
            let delim_len = if double { 2 } else { 1 };
            let start = i;
            i += delim_len;
            let mut found_end = None;
            while i < bytes.len() {
                if bytes[i] == b'\\' {
                    i += 2;
                    continue;
                }
                if double && i + 1 < bytes.len() && bytes[i] == b'$' && bytes[i + 1] == b'$' {
                    found_end = Some(i + 2);
                    i += 2;
                    break;
                } else if !double && bytes[i] == b'$' {
                    found_end = Some(i + 1);
                    i += 1;
                    break;
                }
                i += 1;
            }
            if let Some(end) = found_end {
                spans.push((start, end));
            }
        } else {
            i += 1;
        }
    }
    spans
}

fn containing_span(spans: &[(usize, usize)], byte_pos: usize) -> Option<(usize, usize)> {
    spans
        .iter()
        .copied()
        .find(|&(s, e)| byte_pos > s && byte_pos < e)
}

/// Split a long prose paragraph while respecting CJK/multilingual sentence boundaries and never
/// slicing inside `$...$` / `$$...$$` inline formulas.
fn split_prose_respecting_math(
    prose: &str,
    base_offset: usize,
    max_chars: usize,
    overlap_chars: usize,
) -> Vec<StructuralUnit> {
    if prose.chars().count() <= max_chars {
        return vec![StructuralUnit {
            kind: UnitKind::Prose,
            text: prose.to_string(),
            start_byte: base_offset,
            end_byte: base_offset + prose.len(),
        }];
    }

    let protected = find_protected_math_spans(prose);
    let char_bytes: Vec<usize> = prose.char_indices().map(|(b, _)| b).collect();
    let total_chars = char_bytes.len();
    let mut out = Vec::new();
    let mut start_char = 0usize;

    let sentence_seps = [
        "。", "！", "？", "；", ". ", "! ", "? ", "; ", "\n", "，", ", ", " ",
    ];

    while start_char < total_chars {
        let start_b = char_bytes[start_char];
        let target_char = (start_char + max_chars).min(total_chars);
        let mut end_b = if target_char >= total_chars {
            prose.len()
        } else {
            let target_b = char_bytes[target_char];
            let min_search_char = start_char + (max_chars / 2).min(max_chars.saturating_sub(1));
            let min_search_b = char_bytes.get(min_search_char).copied().unwrap_or(start_b);

            let mut chosen = None;
            if min_search_b < target_b {
                let window = &prose[min_search_b..target_b];
                for sep in sentence_seps {
                    let mut search_end = window.len();
                    while let Some(rel) = window[..search_end].rfind(sep) {
                        let cand = min_search_b + rel + sep.len();
                        if cand > start_b && containing_span(&protected, cand).is_none() {
                            chosen = Some(cand);
                            break;
                        }
                        if rel == 0 {
                            break;
                        }
                        search_end = rel;
                    }
                    if chosen.is_some() {
                        break;
                    }
                }
            }
            chosen.unwrap_or(target_b)
        };

        // Never split inside an inline `$...$` span.
        if let Some((span_s, span_e)) = containing_span(&protected, end_b) {
            if span_s > start_b {
                end_b = span_s;
            } else {
                end_b = span_e;
            }
        }
        end_b = ceil_boundary(prose, end_b);
        if end_b <= start_b {
            let next_c = (start_char + 1).min(total_chars);
            end_b = if next_c < total_chars {
                char_bytes[next_c]
            } else {
                prose.len()
            };
        }

        let piece = prose[start_b..end_b].trim();
        if !piece.is_empty() {
            out.push(StructuralUnit {
                kind: UnitKind::Prose,
                text: piece.to_string(),
                start_byte: base_offset + start_b,
                end_byte: base_offset + end_b,
            });
        }

        if end_b >= prose.len() {
            break;
        }

        let end_char = char_bytes
            .binary_search(&end_b)
            .unwrap_or_else(|pos| pos.min(total_chars));
        let mut next_char = end_char.saturating_sub(overlap_chars);
        if next_char <= start_char {
            next_char = end_char;
        }
        // Keep overlap start outside inline math spans.
        if next_char < total_chars
            && let Some((_, span_e)) = containing_span(&protected, char_bytes[next_char])
        {
            next_char = char_bytes
                .binary_search(&span_e)
                .unwrap_or_else(|pos| pos.min(total_chars));
            if next_char <= start_char {
                next_char = end_char;
            }
        }
        start_char = next_char;
    }

    out
}

fn trailing_safe_overlap(text: &str, overlap_chars: usize) -> String {
    if overlap_chars == 0 {
        return String::new();
    }
    let char_bytes: Vec<usize> = text.char_indices().map(|(b, _)| b).collect();
    if char_bytes.len() <= overlap_chars {
        return String::new();
    }
    let protected = find_protected_math_spans(text);
    let mut start_b = char_bytes[char_bytes.len() - overlap_chars];
    if let Some((_, span_e)) = containing_span(&protected, start_b) {
        start_b = span_e;
    }
    start_b = ceil_boundary(text, start_b);
    if start_b >= text.len() {
        return String::new();
    }
    let tail = &text[start_b..];
    // Prefer starting overlap right after a sentence boundary or newline when available.
    for sep in ["\n", "。", "！", "？", ". ", "! ", "? "] {
        if let Some(pos) = tail.find(sep) {
            let after = start_b + pos + sep.len();
            if after < text.len() && containing_span(&protected, after).is_none() {
                let candidate = text[after..].trim();
                if candidate.chars().count() >= 12 {
                    return candidate.to_string();
                }
            }
        }
    }
    tail.trim().to_string()
}

impl Chunker for FormulaAwareChunker {
    fn chunk(
        &self,
        document_id: &str,
        document_title: &str,
        text: &str,
    ) -> Result<Vec<TextChunk>, RagError> {
        if text.trim().is_empty() {
            return Ok(Vec::new());
        }

        // Expand any oversized prose paragraphs while keeping atomic blocks (equations, tables,
        // code fences) and headings completely intact.
        let raw_units = extract_structural_units(text);
        let mut units = Vec::with_capacity(raw_units.len());
        for u in raw_units {
            if u.kind == UnitKind::Prose && u.text.chars().count() > self.chunk_size {
                units.extend(split_prose_respecting_math(
                    &u.text,
                    u.start_byte,
                    self.chunk_size,
                    self.chunk_overlap,
                ));
            } else {
                units.push(u);
            }
        }

        let mut chunks: Vec<TextChunk> = Vec::new();
        let mut active_headings: Vec<(usize, String)> = Vec::new();
        let mut buf_parts: Vec<String> = Vec::new();
        let mut buf_chars = 0usize;
        let mut buf_start = 0usize;
        let mut buf_end = 0usize;
        let mut last_prose: Option<String> = None;
        let mut pending_heading_only = false;

        let flush = |chunks: &mut Vec<TextChunk>,
                     buf_parts: &mut Vec<String>,
                     buf_chars: &mut usize,
                     buf_start: usize,
                     buf_end: usize| {
            if buf_parts.is_empty() {
                return;
            }
            let combined = buf_parts.join("\n\n");
            let trimmed = combined.trim();
            if !trimmed.is_empty() {
                let idx = chunks.len();
                chunks.push(TextChunk::new(
                    trimmed.to_string(),
                    idx,
                    document_id,
                    document_title,
                    buf_start.min(text.len()),
                    buf_end.min(text.len()),
                ));
            }
            buf_parts.clear();
            *buf_chars = 0;
        };

        for u in units {
            let u_chars = u.text.chars().count();
            if let UnitKind::Heading(level) = u.kind {
                // Flush before starting a new section heading if the current buffer already has content.
                if !buf_parts.is_empty()
                    && !pending_heading_only
                    && buf_chars >= self.chunk_size / 3
                {
                    flush(
                        &mut chunks,
                        &mut buf_parts,
                        &mut buf_chars,
                        buf_start,
                        buf_end,
                    );
                    last_prose = None;
                }
                while active_headings.last().is_some_and(|(lvl, _)| *lvl >= level) {
                    active_headings.pop();
                }
                active_headings.push((level, u.text.clone()));
                if buf_parts.is_empty() {
                    buf_start = u.start_byte;
                }
                buf_end = u.end_byte;
                buf_parts.push(u.text);
                buf_chars += u_chars + 2;
                pending_heading_only = true;
                continue;
            }

            let would_exceed = !buf_parts.is_empty()
                && !pending_heading_only
                && buf_chars + u_chars + 2 > self.chunk_size;

            if would_exceed {
                flush(
                    &mut chunks,
                    &mut buf_parts,
                    &mut buf_chars,
                    buf_start,
                    buf_end,
                );

                // Seed the next chunk with active heading context + safe trailing prose overlap.
                buf_start = u.start_byte;
                if let Some((_, heading_line)) = active_headings.last()
                    && heading_line.chars().count() <= self.chunk_size / 4
                {
                    buf_chars += heading_line.chars().count() + 2;
                    buf_parts.push(heading_line.clone());
                }
                if self.chunk_overlap > 0
                    && u.kind == UnitKind::Prose
                    && let Some(prev) = last_prose.as_deref()
                {
                    let ov = trailing_safe_overlap(prev, self.chunk_overlap);
                    if !ov.is_empty() && buf_chars + ov.chars().count() + u_chars <= self.chunk_size
                    {
                        buf_chars += ov.chars().count() + 2;
                        buf_parts.push(ov);
                    }
                }
            }

            if buf_parts.is_empty() {
                buf_start = u.start_byte;
            }
            buf_end = u.end_byte;
            if u.kind == UnitKind::Prose {
                last_prose = Some(u.text.clone());
            } else {
                last_prose = None;
            }
            buf_parts.push(u.text);
            buf_chars += u_chars + 2;
            pending_heading_only = false;

            // If an atomic block itself exceeded `chunk_size`, flush it cleanly as its own chunk.
            if u.kind == UnitKind::AtomicBlock && buf_chars >= self.chunk_size {
                flush(
                    &mut chunks,
                    &mut buf_parts,
                    &mut buf_chars,
                    buf_start,
                    buf_end,
                );
            }
        }

        flush(
            &mut chunks,
            &mut buf_parts,
            &mut buf_chars,
            buf_start,
            buf_end,
        );
        Ok(chunks)
    }
}

/// Convenience helper: split Chinese/multilingual academic Markdown while keeping LaTeX math
/// blocks (`$$...$$`, `\[...\]`, `\begin{align}...\end{align}`), inline `$...$`, Markdown/HTML
/// tables, and fenced code blocks completely intact.
pub fn chunk_text_formula_aware(
    document_id: &str,
    document_title: &str,
    text: &str,
    chunk_size: usize,
    chunk_overlap: usize,
) -> Result<Vec<TextChunk>, RagError> {
    let chunker = FormulaAwareChunker::new(chunk_size, chunk_overlap)?;
    chunker.chunk(document_id, document_title, text)
}

/// Rough token count estimation (handles ASCII & CJK proportionally).
pub fn estimate_tokens(text: &str) -> usize {
    let mut ascii_chars = 0usize;
    let mut non_ascii_chars = 0usize;
    for ch in text.chars() {
        if ch.is_ascii() {
            ascii_chars += 1;
        } else {
            non_ascii_chars += 1;
        }
    }
    ascii_chars.div_ceil(4) + non_ascii_chars
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semantic_chunker_respects_paragraphs_and_cjk_boundaries() {
        let text = "第一段：线性代数研究向量空间与线性映射。特征值与特征向量是核心概念。\n\n\
                    第二段：奇异值分解将任意矩阵分解为三个矩阵的乘积。在降维和推荐系统中应用广泛。\n\n\
                    Third paragraph: Spectral theorem applies to symmetric real matrices. Every real symmetric matrix is orthogonally diagonalizable.";
        let chunks = chunk_text_semantic("doc1", "LinAlg", text, 140, 20).unwrap();
        assert!(chunks.len() >= 2);
        for c in &chunks {
            assert!(!c.is_empty());
            assert!(c.end_offset <= text.len());
            assert!(c.estimated_tokens > 0);
        }
    }

    #[test]
    fn fixed_chunker_produces_overlapping_chunks() {
        let chunker = FixedChunker::new(10, 3).unwrap();
        let chunks = chunker
            .chunk("d", "t", "ABCDEFGHIJKLMNOPQRSTUVWXYZ")
            .unwrap();
        assert!(chunks.len() >= 3);
        assert_eq!(chunks[0].content, "ABCDEFGHIJ");
        assert!(chunks[1].content.starts_with("HIJ"));
    }

    #[test]
    fn formula_aware_chunker_never_splits_latex_equations_or_markdown_tables() {
        let textbook = "\
# 第三章 傅里叶分析与拉格朗日力学

## 3.1 傅里叶变换定义

在信号处理与数学物理方程中，连续时间函数 $f(t) \\in L^1(\\mathbb{R})$ 的傅里叶变换定义为如下积分形式，它在频域分析中具有极其重要的作用。

$$
\\hat{f}(\\omega) = \\int_{-\\infty}^{+\\infty} f(t) e^{-i\\omega t}\\,dt
$$

此外，帕塞瓦尔恒等式给出了时域能量与频域能量之间的精确守恒关系：

\\begin{align}
\\int_{-\\infty}^{\\infty} |f(t)|^2\\,dt &= \\frac{1}{2\\pi} \\int_{-\\infty}^{\\infty} |\\hat{f}(\\omega)|^2\\,d\\omega \\\\
E_{\\text{time}} &= E_{\\text{freq}}
\\end{align}

常见变换对汇总如下表所示：

| 时域函数 | 频域表达 | 收敛条件 |
| --- | --- | --- |
| $e^{-a|t|}$ | $\\frac{2a}{a^2+\\omega^2}$ | $a > 0$ |
| $\\delta(t)$ | $1$ | 广义函数 |

最后，拉格朗日方程描述保守力学系统的动力学演化，写作 $\\frac{d}{dt}\\frac{\\partial L}{\\partial \\dot{q}} - \\frac{\\partial L}{\\partial q} = 0$。";

        let chunks = chunk_text_formula_aware("tb1", "数学物理方法", textbook, 160, 25).unwrap();
        assert!(chunks.len() >= 3);

        // Verify the display `$$...$$` block appears completely intact in a single chunk.
        assert!(chunks.iter().any(|c| {
            c.content.contains("$$\n\\hat{f}(\\omega)")
                && c.content.contains("e^{-i\\omega t}\\,dt\n$$")
        }));
        // Verify `\begin{align}...\end{align}` is never sliced.
        assert!(chunks.iter().any(|c| {
            c.content.contains("\\begin{align}") && c.content.contains("\\end{align}")
        }));
        // Verify the entire GFM table stays together in one chunk.
        assert!(chunks.iter().any(|c| {
            c.content.contains("| 时域函数 | 频域表达 | 收敛条件 |")
                && c.content.contains("| $\\delta(t)$ | $1$ | 广义函数 |")
        }));
        // Verify no chunk has an unclosed `$$` delimiter.
        for c in &chunks {
            let dd_count = c.content.matches("$$").count();
            assert_eq!(dd_count % 2, 0, "Unbalanced $$ in chunk: {}", c.content);
        }
    }
}
