//! Zero-API-key 3-way Hybrid Retrieval engine migrated from `deeptutor-rs`
//! (`src/retrieval.rs`): BM25 (`TermIndex`) + Offline TF-IDF Cosine (`VectorIndex`)
//! + Multi-Hop `petgraph` Graph Retrieval (`graph_search`), fused via weighted `hybrid_search`.
//!
//! Enhanced with CJK bigram tokenization so Chinese & English queries both achieve
//! accurate local semantic + graph ranking without external embedding APIs.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::chunk::TextChunk;
use crate::graph::KnowledgeGraph;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetrievalConfig {
    pub top_k: usize,
    pub keyword_weight: f64,
    pub semantic_weight: f64,
    pub graph_weight: f64,
}

impl Default for RetrievalConfig {
    fn default() -> Self {
        Self {
            top_k: 5,
            keyword_weight: 0.35,
            semantic_weight: 0.35,
            graph_weight: 0.30,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetrievalResult {
    pub chunk: TextChunk,
    pub score: f64,
    pub strategy: String,
}

impl RetrievalResult {
    pub fn new(chunk: TextChunk, score: f64, strategy: &str) -> Self {
        Self {
            chunk,
            score,
            strategy: strategy.to_string(),
        }
    }
}

/// Okapi BM25 inverted index over `TextChunk` slices.
#[derive(Debug, Default)]
pub struct TermIndex {
    term_postings: HashMap<String, Vec<(usize, f64)>>,
    doc_lengths: Vec<usize>,
    avg_doc_length: f64,
    doc_count: usize,
}

impl TermIndex {
    pub fn build(chunks: &[TextChunk]) -> Self {
        let mut index = Self {
            doc_count: chunks.len(),
            ..Self::default()
        };
        for (i, chunk) in chunks.iter().enumerate() {
            let terms = tokenize(&chunk.content);
            let doc_len = terms.len();
            index.doc_lengths.push(doc_len);
            let mut tf_map: HashMap<String, usize> = HashMap::new();
            for t in &terms {
                *tf_map.entry(t.clone()).or_insert(0) += 1;
            }
            for (term, count) in tf_map {
                let tf = count as f64 / doc_len.max(1) as f64;
                index.term_postings.entry(term).or_default().push((i, tf));
            }
        }
        if !index.doc_lengths.is_empty() {
            index.avg_doc_length =
                index.doc_lengths.iter().sum::<usize>() as f64 / index.doc_lengths.len() as f64;
        }
        index
    }

    fn bm25_score(&self, query_terms: &[String], doc_idx: usize) -> f64 {
        let k1 = 1.5;
        let b = 0.75;
        let doc_len = self.doc_lengths.get(doc_idx).copied().unwrap_or(0) as f64;
        let mut score = 0.0;
        for term in query_terms {
            if let Some(postings) = self.term_postings.get(term) {
                let df = postings.len() as f64;
                let idf = ((self.doc_count as f64 - df + 0.5) / (df + 0.5) + 1.0).ln();
                if let Some(&(_, tf)) = postings.iter().find(|(idx, _)| *idx == doc_idx) {
                    let tf_norm = (tf * (k1 + 1.0))
                        / (tf + k1 * (1.0 - b + b * doc_len / self.avg_doc_length.max(1.0)));
                    score += idf * tf_norm;
                }
            }
        }
        score
    }

    pub fn search(&self, query: &str, chunks: &[TextChunk], top_k: usize) -> Vec<RetrievalResult> {
        let query_terms = tokenize(query);
        if query_terms.is_empty() {
            return Vec::new();
        }
        let mut scores: Vec<(usize, f64)> = (0..chunks.len())
            .map(|i| (i, self.bm25_score(&query_terms, i)))
            .filter(|(_, s)| *s > 0.0)
            .collect();
        scores.sort_by(|a, b| b.1.total_cmp(&a.1));
        scores.truncate(top_k);
        let max_score = scores
            .first()
            .map(|(_, s)| *s)
            .unwrap_or(1.0)
            .max(f64::EPSILON);
        scores
            .into_iter()
            .map(|(idx, s)| RetrievalResult::new(chunks[idx].clone(), s / max_score, "keyword"))
            .collect()
    }
}

/// Offline sparse TF-IDF vector index for local cosine similarity search.
#[derive(Debug, Default)]
pub struct VectorIndex {
    vectors: Vec<HashMap<String, f64>>,
    idf: HashMap<String, f64>,
    doc_count: usize,
}

impl VectorIndex {
    pub fn build(chunks: &[TextChunk]) -> Self {
        let mut index = Self {
            doc_count: chunks.len(),
            ..Self::default()
        };
        let mut df: HashMap<String, usize> = HashMap::new();
        let mut tf_maps: Vec<HashMap<String, f64>> = Vec::new();
        for chunk in chunks {
            let terms = tokenize(&chunk.content);
            let doc_len = terms.len().max(1) as f64;
            let mut tf_map: HashMap<String, usize> = HashMap::new();
            for t in &terms {
                *tf_map.entry(t.clone()).or_insert(0) += 1;
            }
            for term in tf_map.keys() {
                *df.entry(term.clone()).or_insert(0) += 1;
            }
            tf_maps.push(
                tf_map
                    .into_iter()
                    .map(|(t, c)| (t, c as f64 / doc_len))
                    .collect(),
            );
        }
        let n = index.doc_count.max(1) as f64;
        for (term, freq) in &df {
            index
                .idf
                .insert(term.clone(), (n / (*freq as f64 + 1.0)).ln() + 1.0);
        }
        for tf_map in tf_maps {
            let mut tfidf = HashMap::new();
            for (term, tf) in tf_map {
                let idf = index.idf.get(&term).copied().unwrap_or(1.0);
                tfidf.insert(term, tf * idf);
            }
            index.vectors.push(tfidf);
        }
        index
    }

    fn query_vector(&self, query: &str) -> HashMap<String, f64> {
        let terms = tokenize(query);
        let doc_len = terms.len().max(1) as f64;
        let mut tf_map: HashMap<String, usize> = HashMap::new();
        for t in &terms {
            *tf_map.entry(t.clone()).or_insert(0) += 1;
        }
        tf_map
            .into_iter()
            .map(|(t, c)| {
                let idf = self.idf.get(&t).copied().unwrap_or(0.0);
                (t, (c as f64 / doc_len) * idf)
            })
            .collect()
    }

    fn cosine_similarity(a: &HashMap<String, f64>, b: &HashMap<String, f64>) -> f64 {
        let dot: f64 = a.iter().map(|(k, v)| v * b.get(k).unwrap_or(&0.0)).sum();
        let norm_a = a.values().map(|v| v * v).sum::<f64>().sqrt();
        let norm_b = b.values().map(|v| v * v).sum::<f64>().sqrt();
        if norm_a < f64::EPSILON || norm_b < f64::EPSILON {
            0.0
        } else {
            (dot / (norm_a * norm_b)).clamp(0.0, 1.0)
        }
    }

    pub fn search(&self, query: &str, chunks: &[TextChunk], top_k: usize) -> Vec<RetrievalResult> {
        let qv = self.query_vector(query);
        if qv.is_empty() {
            return Vec::new();
        }
        let mut scores: Vec<(usize, f64)> = self
            .vectors
            .iter()
            .enumerate()
            .map(|(i, v)| (i, Self::cosine_similarity(&qv, v)))
            .filter(|(_, s)| *s > 0.0)
            .collect();
        scores.sort_by(|a, b| b.1.total_cmp(&a.1));
        scores.truncate(top_k);
        scores
            .into_iter()
            .filter_map(|(idx, s)| {
                chunks
                    .get(idx)
                    .map(|c| RetrievalResult::new(c.clone(), s, "semantic"))
            })
            .collect()
    }
}

pub fn graph_search(
    query: &str,
    chunks: &[TextChunk],
    graph: &KnowledgeGraph,
    top_k: usize,
) -> Vec<RetrievalResult> {
    let query_terms = tokenize(query);
    let mut relevant: HashMap<String, f64> = HashMap::new();
    for term in &query_terms {
        for ent in graph.search_entities(term) {
            for cid in graph.get_related_chunks(&ent.name, 2) {
                *relevant.entry(cid).or_insert(0.0) += ent.confidence;
            }
        }
    }
    let chunk_map: HashMap<&str, &TextChunk> = chunks.iter().map(|c| (c.id.as_str(), c)).collect();
    let mut results: Vec<RetrievalResult> = relevant
        .into_iter()
        .filter_map(|(id, score)| {
            chunk_map
                .get(id.as_str())
                .map(|&c| RetrievalResult::new(c.clone(), score, "graph"))
        })
        .collect();
    let max_score = results.iter().map(|r| r.score).fold(f64::EPSILON, f64::max);
    for r in &mut results {
        r.score /= max_score;
    }
    results.sort_by(|a, b| b.score.total_cmp(&a.score));
    results.truncate(top_k);
    results
}

/// Three-way weighted hybrid search: BM25 + Offline TF-IDF + `petgraph` multi-hop graph traversal.
pub fn hybrid_search(
    query: &str,
    chunks: &[TextChunk],
    term_index: &TermIndex,
    vector_index: &VectorIndex,
    graph: &KnowledgeGraph,
    config: &RetrievalConfig,
) -> Vec<RetrievalResult> {
    let expanded_k = config.top_k * 3;
    let mut chunk_scores: HashMap<String, (f64, TextChunk)> = HashMap::new();

    for r in term_index.search(query, chunks, expanded_k) {
        let entry = chunk_scores
            .entry(r.chunk.id.clone())
            .or_insert((0.0, r.chunk));
        entry.0 += r.score * config.keyword_weight;
    }
    for r in vector_index.search(query, chunks, expanded_k) {
        let entry = chunk_scores
            .entry(r.chunk.id.clone())
            .or_insert((0.0, r.chunk));
        entry.0 += r.score * config.semantic_weight;
    }
    for r in graph_search(query, chunks, graph, expanded_k) {
        let entry = chunk_scores
            .entry(r.chunk.id.clone())
            .or_insert((0.0, r.chunk));
        entry.0 += r.score * config.graph_weight;
    }

    let mut results: Vec<RetrievalResult> = chunk_scores
        .into_values()
        .map(|(score, chunk)| RetrievalResult::new(chunk, score, "hybrid"))
        .collect();
    results.sort_by(|a, b| b.score.total_cmp(&a.score));
    results.truncate(config.top_k);
    let max_score = results.iter().map(|r| r.score).fold(f64::EPSILON, f64::max);
    for r in &mut results {
        r.score /= max_score;
    }
    results
}

fn is_cjk(c: char) -> bool {
    matches!(c as u32, 0x4E00..=0x9FFF | 0x3400..=0x4DBF | 0xF900..=0xFAFF)
}

/// Bilingual ASCII word + CJK unigram/bigram tokenizer.
pub fn tokenize(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut ascii_buf = String::new();
    let mut cjk_run: Vec<char> = Vec::new();

    let flush_ascii = |buf: &mut String, dest: &mut Vec<String>| {
        if buf.len() >= 2 && !is_stop_word(buf) {
            dest.push(std::mem::take(buf));
        } else {
            buf.clear();
        }
    };
    let flush_cjk = |run: &mut Vec<char>, dest: &mut Vec<String>| {
        if run.len() == 1 {
            dest.push(run[0].to_string());
        } else if run.len() >= 2 {
            for win in run.windows(2) {
                let mut s = String::with_capacity(6);
                s.push(win[0]);
                s.push(win[1]);
                dest.push(s);
            }
        }
        run.clear();
    };

    for ch in text.chars() {
        if is_cjk(ch) {
            flush_ascii(&mut ascii_buf, &mut out);
            cjk_run.push(ch);
        } else if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            flush_cjk(&mut cjk_run, &mut out);
            ascii_buf.push(ch.to_ascii_lowercase());
        } else {
            flush_ascii(&mut ascii_buf, &mut out);
            flush_cjk(&mut cjk_run, &mut out);
        }
    }
    flush_ascii(&mut ascii_buf, &mut out);
    flush_cjk(&mut cjk_run, &mut out);
    out
}

fn is_stop_word(word: &str) -> bool {
    const STOP_WORDS: &[&str] = &[
        "the", "is", "at", "which", "on", "an", "and", "or", "but", "in", "with", "to", "for",
        "of", "not", "no", "can", "had", "has", "have", "it", "its", "as", "by", "be", "was",
        "were", "been", "from", "are", "do", "does", "did", "will", "would", "could", "should",
        "may", "might", "shall", "this", "that", "these", "those", "then", "than", "so", "if",
        "he", "she", "we", "they", "you", "me", "him", "her", "us", "them", "my", "your", "his",
        "our", "their", "what", "when", "where", "who", "how", "all", "each", "every", "both",
        "few", "more", "most", "other", "some", "such", "only", "own", "same", "also", "just",
        "about", "into", "over", "after", "before", "between", "under", "again", "very", "too",
        "here", "there", "up", "down", "out",
    ];
    STOP_WORDS.contains(&word)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{GraphConfig, build_graph};

    #[test]
    fn hybrid_search_combines_bm25_tfidf_and_petgraph() {
        let chunks = vec![
            TextChunk::new(
                "Deep Learning uses Neural Networks with Backpropagation.".to_string(),
                0,
                "d1",
                "ML",
                0,
                55,
            ),
            TextChunk::new(
                "Backpropagation updates weights via Gradient Descent.".to_string(),
                1,
                "d1",
                "ML",
                55,
                108,
            ),
            TextChunk::new(
                "线性代数中的特征值与奇异值分解用于矩阵降维。".to_string(),
                2,
                "d2",
                "Math",
                0,
                66,
            ),
        ];
        let term = TermIndex::build(&chunks);
        let vec_idx = VectorIndex::build(&chunks);
        let graph = build_graph(&chunks, &GraphConfig::default());

        let hits = hybrid_search(
            "Neural Networks Gradient Descent",
            &chunks,
            &term,
            &vec_idx,
            &graph,
            &RetrievalConfig::default(),
        );
        assert!(!hits.is_empty());
        assert_eq!(hits[0].strategy, "hybrid");

        let zh_hits = vec_idx.search("特征值 奇异值分解", &chunks, 2);
        assert!(!zh_hits.is_empty());
        assert_eq!(zh_hits[0].chunk.document_id, "d2");
    }
}
