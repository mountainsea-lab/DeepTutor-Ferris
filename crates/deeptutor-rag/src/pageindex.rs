//! Pure-Rust `M-04` PageIndex hierarchical document tree builder & retriever.
//!
//! Builds a navigable section tree (`rust_pageindex.json`) over a KB's raw documents
//! (splitting Markdown headings `#`..`######` or structured document paragraphs) and
//! retrieves highest-scoring sections with full ancestor heading breadcrumbs.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;

use deeptutor_docs::{DEFAULT_MAX_EXTRACTED_CHARS, extract_document_bytes};
use serde::{Deserialize, Serialize};

use crate::RagError;
use crate::index::{RagHit, tokenize_bilingual};

pub const RUST_PAGEINDEX_FILENAME: &str = "rust_pageindex.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PageTreeNode {
    pub node_id: String,
    pub title: String,
    pub level: usize,
    pub path_breadcrumb: String,
    pub summary: String,
    pub body: String,
    pub children: Vec<PageTreeNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PageDocumentTree {
    pub filename: String,
    pub root_nodes: Vec<PageTreeNode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PageIndexSearchResult {
    pub query: String,
    pub kb_name: String,
    pub provider: String,
    pub tree_documents: usize,
    pub hits: Vec<RagHit>,
}

/// Parse a document's text into a hierarchical section tree based on Markdown headings.
/// Plain text / PDF documents without `#` headings are segmented into paragraph sections.
pub fn build_document_tree(filename: &str, text: &str) -> PageDocumentTree {
    #[derive(Debug)]
    struct FlatSec {
        title: String,
        level: usize,
        lines: Vec<String>,
    }

    let mut sections: Vec<FlatSec> = Vec::new();
    let mut cur_title = filename.to_string();
    let mut cur_level = 1usize;
    let mut cur_lines: Vec<String> = Vec::new();
    let mut saw_heading = false;

    for raw in text.lines() {
        let trimmed = raw.trim();
        if let Some((lvl, heading)) = parse_md_heading(trimmed) {
            if !cur_lines.is_empty() || saw_heading {
                sections.push(FlatSec {
                    title: cur_title.clone(),
                    level: cur_level,
                    lines: std::mem::take(&mut cur_lines),
                });
            }
            cur_title = heading.to_string();
            cur_level = lvl;
            saw_heading = true;
        } else {
            cur_lines.push(raw.to_string());
        }
    }
    if !cur_lines.is_empty() || !saw_heading {
        sections.push(FlatSec {
            title: cur_title,
            level: cur_level,
            lines: cur_lines,
        });
    }

    // If no headings existed and the single block is long, split into ~1200-char sections
    if !saw_heading && sections.len() == 1 {
        let joined = sections[0].lines.join("\n");
        let paras: Vec<&str> = joined
            .split("\n\n")
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .collect();
        if paras.len() > 2 {
            sections.clear();
            let mut buf = String::new();
            let mut idx = 1usize;
            for p in paras {
                if !buf.is_empty() && buf.len() + p.len() > 1200 {
                    sections.push(FlatSec {
                        title: format!("Section {idx}"),
                        level: 2,
                        lines: vec![std::mem::take(&mut buf)],
                    });
                    idx += 1;
                }
                if !buf.is_empty() {
                    buf.push_str("\n\n");
                }
                buf.push_str(p);
            }
            if !buf.is_empty() {
                sections.push(FlatSec {
                    title: format!("Section {idx}"),
                    level: 2,
                    lines: vec![buf],
                });
            }
        }
    }

    let mut nodes: Vec<PageTreeNode> = Vec::new();
    let mut stack: Vec<(usize, String)> = Vec::new();
    for (idx, sec) in sections.into_iter().enumerate() {
        while let Some((lvl, _)) = stack.last() {
            if *lvl >= sec.level {
                stack.pop();
            } else {
                break;
            }
        }
        stack.push((sec.level, sec.title.clone()));
        let breadcrumb = stack
            .iter()
            .map(|(_, t)| t.as_str())
            .collect::<Vec<_>>()
            .join(" > ");
        let body = sec.lines.join("\n").trim().to_string();
        let summary: String = body.chars().take(200).collect();
        nodes.push(PageTreeNode {
            node_id: format!("{filename}::n{idx}"),
            title: sec.title,
            level: sec.level,
            path_breadcrumb: breadcrumb,
            summary,
            body,
            children: Vec::new(),
        });
    }

    PageDocumentTree {
        filename: filename.to_string(),
        root_nodes: nodes,
    }
}

fn parse_md_heading(line: &str) -> Option<(usize, &str)> {
    let hashes = line.bytes().take_while(|&b| b == b'#').count();
    if (1..=6).contains(&hashes) {
        let rest = line[hashes..].trim();
        if !rest.is_empty() {
            return Some((hashes, rest));
        }
    }
    None
}

/// Build (or refresh) the persistent `rust_pageindex.json` tree for `<kb_dir>/raw/`
/// and execute hierarchical path-weighted section retrieval.
pub fn search_pageindex(
    kb_dir: &Path,
    kb_name: &str,
    query: &str,
    top_k: usize,
) -> Result<PageIndexSearchResult, RagError> {
    let q = query.trim();
    if q.is_empty() {
        return Err(RagError::InvalidInput(
            "query must not be empty".to_string(),
        ));
    }
    let k = top_k.clamp(1, 50);

    let mut trees: Vec<PageDocumentTree> = Vec::new();
    let raw_dir = kb_dir.join("raw");
    if raw_dir.is_dir() {
        let mut files = Vec::new();
        collect_files(&raw_dir, &raw_dir, &mut files);
        files.sort_by(|a, b| a.0.cmp(&b.0));
        for (rel, path) in files {
            if let Ok(bytes) = fs::read(&path)
                && let Ok(doc) = extract_document_bytes(&rel, &bytes, DEFAULT_MAX_EXTRACTED_CHARS)
                && !doc.text.trim().is_empty()
            {
                trees.push(build_document_tree(&rel, &doc.text));
            }
        }
    }

    if !trees.is_empty() {
        let cache_path = kb_dir.join(RUST_PAGEINDEX_FILENAME);
        if let Ok(serialized) = serde_json::to_string_pretty(&trees) {
            let _ = fs::write(cache_path, serialized);
        }
    }

    let q_terms = tokenize_bilingual(q);
    let q_set: HashSet<&str> = q_terms.iter().map(String::as_str).collect();
    let q_lower = q.to_lowercase();

    let mut flat_nodes: Vec<(&str, &PageTreeNode, usize)> = Vec::new();
    for tree in &trees {
        for (idx, n) in tree.root_nodes.iter().enumerate() {
            flat_nodes.push((&tree.filename, n, idx));
        }
    }

    // Compute document frequency across tree nodes for IDF weighting
    let total_nodes = flat_nodes.len().max(1) as f64;
    let mut df: HashMap<&str, usize> = HashMap::new();
    for &t in &q_set {
        let count = flat_nodes
            .iter()
            .filter(|(_, n, _)| {
                let hay = format!("{} {}", n.path_breadcrumb, n.body).to_lowercase();
                hay.contains(t)
            })
            .count();
        df.insert(t, count);
    }

    let mut scored: Vec<(usize, f64)> = Vec::new();
    for (i, (_, node, _)) in flat_nodes.iter().enumerate() {
        let path_tokens = tokenize_bilingual(&node.path_breadcrumb);
        let body_tokens = tokenize_bilingual(&node.body);
        let mut score = 0.0f64;

        // Strong boost when heading breadcrumb matches query terms directly
        for t in &q_set {
            let doc_freq = *df.get(t).unwrap_or(&0) as f64;
            let idf = ((total_nodes - doc_freq + 0.5) / (doc_freq + 0.5) + 1.0).ln();
            let path_hits = path_tokens.iter().filter(|pt| pt.as_str() == *t).count() as f64;
            let body_hits = body_tokens.iter().filter(|bt| bt.as_str() == *t).count() as f64;
            score += idf * (path_hits * 2.5 + (1.0 + body_hits).ln());
        }

        if node.path_breadcrumb.to_lowercase().contains(&q_lower) {
            score += 4.0;
        } else if node.body.to_lowercase().contains(&q_lower) {
            score += 2.0;
        }

        if score > 0.0 {
            scored.push((i, score));
        }
    }

    scored.sort_by(|a, b| b.1.total_cmp(&a.1));
    scored.truncate(k);

    let hits = scored
        .into_iter()
        .enumerate()
        .map(|(rank, (i, score))| {
            let (filename, node, idx) = flat_nodes[i];
            let preview = if node.body.is_empty() {
                node.path_breadcrumb.clone()
            } else {
                format!("[{}]\n{}", node.path_breadcrumb, node.body)
            };
            RagHit {
                chunk_id: node.node_id.clone(),
                doc_id: format!("pageindex/{filename}"),
                filename: filename.to_string(),
                chunk_index: idx as i64,
                score: (score * 10_000.0).round() / 10_000.0,
                bm25_rank: Some(rank + 1),
                vector_rank: None,
                snippet: preview.chars().take(700).collect(),
            }
        })
        .collect();

    Ok(PageIndexSearchResult {
        query: q.to_string(),
        kb_name: kb_name.to_string(),
        provider: "pageindex".to_string(),
        tree_documents: trees.len(),
        hits,
    })
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, std::path::PathBuf)>) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.is_dir() {
            collect_files(root, &p, out);
        } else if p.is_file()
            && let Ok(rel) = p.strip_prefix(root)
        {
            out.push((rel.to_string_lossy().replace('\\', "/"), p));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_hierarchical_tree_and_retrieves_matching_section_breadcrumb() {
        let dir = tempfile::tempdir().unwrap();
        let raw_dir = dir.path().join("raw");
        fs::create_dir_all(&raw_dir).unwrap();
        fs::write(
            raw_dir.join("signals.md"),
            "# Signal Processing\n\nIntro to continuous signals.\n\n## Frequency Analysis\n\n### Parseval Identity\n\nTotal signal energy is conserved across the Fourier transform.\n\n### Sampling\n\nNyquist rate must be at least twice the bandwidth.\n",
        )
        .unwrap();

        let res = search_pageindex(dir.path(), "dsp", "Parseval energy", 3).unwrap();
        assert_eq!(res.provider, "pageindex");
        assert_eq!(res.tree_documents, 1);
        assert!(!res.hits.is_empty());
        assert!(
            res.hits[0]
                .snippet
                .contains("Signal Processing > Frequency Analysis > Parseval Identity")
        );
        assert!(dir.path().join(RUST_PAGEINDEX_FILENAME).is_file());
    }
}
