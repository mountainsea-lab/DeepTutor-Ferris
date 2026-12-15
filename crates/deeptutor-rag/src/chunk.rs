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
}
