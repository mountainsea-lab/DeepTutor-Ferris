//! Pure-Rust `petgraph`-backed Knowledge Graph engine migrated from `deeptutor-rs`
//! (`src/graph.rs`) and extended with CJK term extraction and KB persistence.
//!
//! Powers built-in `M-02` LightRAG / `M-03` GraphRAG inspection, shortest-path concept
//! traversal, neighbor lookup, top entities, and multi-hop graph-assisted RAG retrieval.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

use petgraph::graph::{DiGraph, NodeIndex};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::RagError;
use crate::chunk::TextChunk;

pub const RUST_KNOWLEDGE_GRAPH_FILENAME: &str = "rust_knowledge_graph.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphConfig {
    pub min_entity_length: usize,
    pub max_entities_per_chunk: usize,
    pub min_confidence: f64,
}

impl Default for GraphConfig {
    fn default() -> Self {
        Self {
            min_entity_length: 2,
            max_entities_per_chunk: 24,
            min_confidence: 0.3,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Entity {
    pub name: String,
    pub original: String,
    pub entity_type: EntityType,
    pub confidence: f64,
    pub frequency: usize,
    pub source_chunks: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum EntityType {
    Concept,
    Person,
    Organization,
    Technology,
    Acronym,
    Term,
    Location,
}

impl std::fmt::Display for EntityType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Concept => write!(f, "concept"),
            Self::Person => write!(f, "person"),
            Self::Organization => write!(f, "organization"),
            Self::Technology => write!(f, "technology"),
            Self::Acronym => write!(f, "acronym"),
            Self::Term => write!(f, "term"),
            Self::Location => write!(f, "location"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Relationship {
    pub source: String,
    pub target: String,
    pub relation_type: RelationType,
    pub weight: f64,
    pub source_chunks: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RelationType {
    RelatedTo,
    IsA,
    PartOf,
    Uses,
    Defines,
    Contains,
    DependsOn,
    CoOccurs,
}

impl std::fmt::Display for RelationType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RelatedTo => write!(f, "related_to"),
            Self::IsA => write!(f, "is_a"),
            Self::PartOf => write!(f, "part_of"),
            Self::Uses => write!(f, "uses"),
            Self::Defines => write!(f, "defines"),
            Self::Contains => write!(f, "contains"),
            Self::DependsOn => write!(f, "depends_on"),
            Self::CoOccurs => write!(f, "co_occurs"),
        }
    }
}

#[derive(Debug)]
pub struct KnowledgeGraph {
    graph: DiGraph<Entity, Relationship>,
    entity_index: HashMap<String, NodeIndex>,
    _config: GraphConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnowledgeGraphData {
    pub entities: Vec<Entity>,
    pub relationships: Vec<Relationship>,
    pub entity_count: usize,
    pub relationship_count: usize,
}

impl KnowledgeGraph {
    pub fn new(config: GraphConfig) -> Self {
        Self {
            graph: DiGraph::new(),
            entity_index: HashMap::new(),
            _config: config,
        }
    }

    pub fn with_defaults() -> Self {
        Self::new(GraphConfig::default())
    }

    pub fn add_entity(&mut self, entity: Entity) -> NodeIndex {
        let name = entity.name.clone();
        if let Some(&idx) = self.entity_index.get(&name) {
            if let Some(existing) = self.graph.node_weight_mut(idx) {
                existing.frequency += entity.frequency;
                for cid in &entity.source_chunks {
                    if !existing.source_chunks.contains(cid) {
                        existing.source_chunks.push(cid.clone());
                    }
                }
                if entity.confidence > existing.confidence {
                    existing.confidence = entity.confidence;
                }
            }
            idx
        } else {
            let idx = self.graph.add_node(entity);
            self.entity_index.insert(name, idx);
            idx
        }
    }

    pub fn add_relationship(&mut self, relationship: Relationship) -> Result<(), RagError> {
        let source_idx = *self.entity_index.get(&relationship.source).ok_or_else(|| {
            RagError::InvalidInput(format!("Source entity not found: {}", relationship.source))
        })?;
        let target_idx = *self.entity_index.get(&relationship.target).ok_or_else(|| {
            RagError::InvalidInput(format!("Target entity not found: {}", relationship.target))
        })?;
        let exists = self
            .graph
            .edges_connecting(source_idx, target_idx)
            .any(|e| e.weight().relation_type == relationship.relation_type);
        if !exists {
            self.graph.add_edge(source_idx, target_idx, relationship);
        }
        Ok(())
    }

    pub fn get_entity(&self, name: &str) -> Option<&Entity> {
        let key = name.trim().to_lowercase();
        self.entity_index
            .get(&key)
            .and_then(|&idx| self.graph.node_weight(idx))
    }

    pub fn entities(&self) -> Vec<&Entity> {
        self.graph.node_weights().collect()
    }

    pub fn relationships(&self) -> Vec<&Relationship> {
        self.graph.edge_weights().collect()
    }

    pub fn entity_count(&self) -> usize {
        self.graph.node_count()
    }

    pub fn relationship_count(&self) -> usize {
        self.graph.edge_count()
    }

    /// Outgoing and incoming neighbor entities in the graph.
    pub fn neighbors(&self, entity_name: &str) -> Vec<&Entity> {
        let key = entity_name.trim().to_lowercase();
        let Some(&idx) = self.entity_index.get(&key) else {
            return Vec::new();
        };
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for dir in [petgraph::Direction::Outgoing, petgraph::Direction::Incoming] {
            for n in self.graph.neighbors_directed(idx, dir) {
                if seen.insert(n)
                    && let Some(e) = self.graph.node_weight(n)
                {
                    out.push(e);
                }
            }
        }
        out
    }

    /// BFS shortest path (undirected traversal across entity edges).
    pub fn shortest_path(&self, from: &str, to: &str) -> Option<Vec<&Entity>> {
        let from_idx = *self.entity_index.get(&from.trim().to_lowercase())?;
        let to_idx = *self.entity_index.get(&to.trim().to_lowercase())?;
        let mut visited: HashMap<NodeIndex, NodeIndex> = HashMap::new();
        let mut queue = VecDeque::new();
        queue.push_back(from_idx);
        visited.insert(from_idx, from_idx);

        while let Some(cur) = queue.pop_front() {
            if cur == to_idx {
                let mut path = Vec::new();
                let mut node = cur;
                loop {
                    if let Some(e) = self.graph.node_weight(node) {
                        path.push(e);
                    }
                    let parent = visited[&node];
                    if parent == node {
                        break;
                    }
                    node = parent;
                }
                path.reverse();
                return Some(path);
            }
            for dir in [petgraph::Direction::Outgoing, petgraph::Direction::Incoming] {
                for next in self.graph.neighbors_directed(cur, dir) {
                    if let std::collections::hash_map::Entry::Vacant(e) = visited.entry(next) {
                        e.insert(cur);
                        queue.push_back(next);
                    }
                }
            }
        }
        None
    }

    /// Collect chunk IDs associated with `entity_name` and its multi-hop neighborhood.
    pub fn get_related_chunks(&self, entity_name: &str, max_depth: usize) -> Vec<String> {
        let mut chunk_ids = Vec::new();
        let mut visited = HashSet::new();
        self.collect_chunks_recursive(
            &entity_name.trim().to_lowercase(),
            max_depth,
            &mut chunk_ids,
            &mut visited,
        );
        let mut seen = HashSet::new();
        chunk_ids.retain(|id| seen.insert(id.clone()));
        chunk_ids
    }

    fn collect_chunks_recursive(
        &self,
        entity_name: &str,
        depth: usize,
        chunk_ids: &mut Vec<String>,
        visited: &mut HashSet<String>,
    ) {
        if depth == 0 || !visited.insert(entity_name.to_string()) {
            return;
        }
        if let Some(entity) = self.get_entity(entity_name) {
            chunk_ids.extend(entity.source_chunks.iter().cloned());
            if depth > 1 {
                let neighbor_names: Vec<String> = self
                    .neighbors(entity_name)
                    .into_iter()
                    .map(|e| e.name.clone())
                    .collect();
                for name in neighbor_names {
                    self.collect_chunks_recursive(&name, depth - 1, chunk_ids, visited);
                }
            }
        }
    }

    pub fn export(&self) -> KnowledgeGraphData {
        KnowledgeGraphData {
            entities: self.entities().into_iter().cloned().collect(),
            relationships: self.relationships().into_iter().cloned().collect(),
            entity_count: self.entity_count(),
            relationship_count: self.relationship_count(),
        }
    }

    pub fn import(data: KnowledgeGraphData, config: GraphConfig) -> Self {
        let mut g = Self::new(config);
        for e in data.entities {
            g.add_entity(e);
        }
        for r in data.relationships {
            let _ = g.add_relationship(r);
        }
        g
    }

    pub fn search_entities(&self, query: &str) -> Vec<&Entity> {
        let q = query.trim().to_lowercase();
        if q.is_empty() {
            return Vec::new();
        }
        self.graph
            .node_weights()
            .filter(|e| e.name.contains(&q) || e.original.to_lowercase().contains(&q))
            .collect()
    }

    pub fn top_entities(&self, n: usize) -> Vec<&Entity> {
        let mut all = self.entities();
        all.sort_by(|a, b| {
            b.frequency
                .cmp(&a.frequency)
                .then_with(|| a.name.cmp(&b.name))
        });
        all.truncate(n);
        all
    }

    pub fn save_to_kb(&self, kb_dir: &Path) -> Result<(), RagError> {
        let data = self.export();
        let text = serde_json::to_string_pretty(&data)
            .map_err(|e| RagError::InvalidInput(e.to_string()))?;
        fs::write(kb_dir.join(RUST_KNOWLEDGE_GRAPH_FILENAME), text)?;
        Ok(())
    }

    pub fn load_from_kb(kb_dir: &Path) -> Option<Self> {
        let path = kb_dir.join(RUST_KNOWLEDGE_GRAPH_FILENAME);
        let raw = fs::read_to_string(path).ok()?;
        let data: KnowledgeGraphData = serde_json::from_str(&raw).ok()?;
        Some(Self::import(data, GraphConfig::default()))
    }
}

static RE_CAPITALIZED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\b([A-Z][a-z]+(?:[ \t]+[A-Z][a-z]+)+)\b").expect("valid capitalized regex")
});
static RE_ACRONYM: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b([A-Z]{2,6})\b").expect("valid acronym regex"));
static RE_TECHNICAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\b([a-zA-Z][a-zA-Z0-9]*(?:[-_.][a-zA-Z0-9]+)+)\b").expect("valid tech regex")
});
static RE_QUOTED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"["“「《]([^"”」》]{2,40})["”」》]"#).expect("valid quote regex")
});
static RE_HEADING: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?m)^#{1,4}\s+([^\r\n]{2,60})$").expect("valid heading regex"));

fn is_common_phrase(lower: &str) -> bool {
    matches!(
        lower,
        "in this" | "for example" | "on the" | "at the" | "by the" | "of the" | "new york"
    )
}

fn is_common_abbreviation(lower: &str) -> bool {
    matches!(
        lower,
        "am" | "pm" | "us" | "uk" | "ok" | "id" | "no" | "vs" | "eg" | "ie"
    )
}

pub fn extract_entities(chunk: &TextChunk, config: &GraphConfig) -> Vec<Entity> {
    let text = &chunk.content;
    let mut entities = Vec::new();
    let mut seen = HashSet::new();

    for cap in RE_HEADING.captures_iter(text) {
        let orig = cap[1].trim().to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length && seen.insert(name.clone()) {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Concept,
                confidence: 0.85,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
            });
        }
    }
    for cap in RE_CAPITALIZED.captures_iter(text) {
        let orig = cap[1].to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length
            && !is_common_phrase(&name)
            && seen.insert(name.clone())
        {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Concept,
                confidence: 0.7,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
            });
        }
    }
    for cap in RE_ACRONYM.captures_iter(text) {
        let orig = cap[1].to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length
            && !is_common_abbreviation(&name)
            && seen.insert(name.clone())
        {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Acronym,
                confidence: 0.65,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
            });
        }
    }
    for cap in RE_TECHNICAL.captures_iter(text) {
        let orig = cap[1].to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length && seen.insert(name.clone()) {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Technology,
                confidence: 0.55,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
            });
        }
    }
    for cap in RE_QUOTED.captures_iter(text) {
        let orig = cap[1].trim().to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length && seen.insert(name.clone()) {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Term,
                confidence: 0.6,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
            });
        }
    }

    entities.truncate(config.max_entities_per_chunk);
    entities
}

fn detect_relationship_type(text: &str, e1: &str, e2: &str) -> RelationType {
    let patterns = [
        (format!("{e1} is a {e2}"), RelationType::IsA),
        (format!("{e1} is an {e2}"), RelationType::IsA),
        (format!("{e2} is a {e1}"), RelationType::IsA),
        (format!("{e1} uses {e2}"), RelationType::Uses),
        (format!("{e2} uses {e1}"), RelationType::Uses),
        (format!("{e1} part of {e2}"), RelationType::PartOf),
        (format!("{e1} contains {e2}"), RelationType::Contains),
        (format!("{e1} depends on {e2}"), RelationType::DependsOn),
        (format!("{e1} defines {e2}"), RelationType::Defines),
    ];
    for (pat, rel) in &patterns {
        if text.contains(pat.as_str()) {
            return rel.clone();
        }
    }
    RelationType::CoOccurs
}

fn proximity_weight(text: &str, e1: &str, e2: &str) -> f64 {
    match (text.find(e1), text.find(e2)) {
        (Some(p1), Some(p2)) if !text.is_empty() => {
            let dist = p1.abs_diff(p2);
            1.0 - (dist as f64 / text.len() as f64).min(1.0)
        }
        _ => 0.3,
    }
}

pub fn extract_relationships(chunk: &TextChunk, entities: &[Entity]) -> Vec<Relationship> {
    let mut rels = Vec::new();
    let lower = chunk.content.to_lowercase();
    for (i, e1) in entities.iter().enumerate() {
        for e2 in entities.iter().skip(i + 1) {
            rels.push(Relationship {
                source: e1.name.clone(),
                target: e2.name.clone(),
                relation_type: detect_relationship_type(&lower, &e1.name, &e2.name),
                weight: proximity_weight(&lower, &e1.name, &e2.name),
                source_chunks: vec![chunk.id.clone()],
            });
        }
    }
    rels
}

pub fn build_graph(chunks: &[TextChunk], config: &GraphConfig) -> KnowledgeGraph {
    let mut graph = KnowledgeGraph::new(config.clone());
    for chunk in chunks {
        let entities = extract_entities(chunk, config);
        let rels = extract_relationships(chunk, &entities);
        for ent in &entities {
            if ent.confidence >= config.min_confidence {
                graph.add_entity(ent.clone());
            }
        }
        for rel in rels {
            let _ = graph.add_relationship(rel);
        }
    }
    graph
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_petgraph_entities_neighbors_and_shortest_path() {
        let c1 = TextChunk::new(
            "# Neural Networks\nDeep Learning uses Neural Networks and \"Backpropagation\"."
                .to_string(),
            0,
            "d1",
            "ML",
            0,
            75,
        );
        let c2 = TextChunk::new(
            "\"Backpropagation\" depends on Gradient Descent for optimization.".to_string(),
            1,
            "d1",
            "ML",
            75,
            140,
        );
        let graph = build_graph(&[c1, c2], &GraphConfig::default());
        assert!(graph.entity_count() >= 3);
        assert!(graph.relationship_count() >= 2);
        assert!(!graph.neighbors("neural networks").is_empty());
        let path = graph
            .shortest_path("deep learning", "gradient descent")
            .expect("path should connect via backpropagation");
        assert!(path.len() >= 2);
        assert!(!graph.get_related_chunks("deep learning", 2).is_empty());
    }
}
