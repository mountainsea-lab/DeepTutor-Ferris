//! Pure-Rust `petgraph`-backed Knowledge Graph engine migrated from `deeptutor-rs`
//! (`src/graph.rs`) and extended with CJK term extraction and KB persistence.
//!
//! Powers built-in `M-02` LightRAG / `M-03` GraphRAG inspection, shortest-path concept
//! traversal, neighbor lookup, top entities, and multi-hop graph-assisted RAG retrieval.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

use petgraph::graph::{DiGraph, NodeIndex};
use petgraph::visit::EdgeRef;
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
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum EntityType {
    Concept,
    Theorem,
    Formula,
    Method,
    Person,
    Organization,
    Technology,
    Acronym,
    Term,
    Location,
}

impl EntityType {
    pub fn from_str_lossy(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "theorem" | "law" | "lemma" | "corollary" | "axiom" | "定理" | "引理" | "定律" => {
                Self::Theorem
            }
            "formula" | "equation" | "identity" | "公式" | "方程" | "恒等式" => {
                Self::Formula
            }
            "method" | "algorithm" | "technique" | "方法" | "算法" => Self::Method,
            "person" | "author" | "mathematician" | "scientist" | "人物" => Self::Person,
            "organization" | "org" | "institution" | "机构" => Self::Organization,
            "technology" | "tool" | "software" | "framework" | "技术" => Self::Technology,
            "acronym" | "abbreviation" | "缩写" => Self::Acronym,
            "term" | "definition" | "术语" => Self::Term,
            "location" | "place" | "地点" => Self::Location,
            _ => Self::Concept,
        }
    }
}

impl std::fmt::Display for EntityType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Concept => write!(f, "concept"),
            Self::Theorem => write!(f, "theorem"),
            Self::Formula => write!(f, "formula"),
            Self::Method => write!(f, "method"),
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
    #[serde(default)]
    pub description: String,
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

impl RelationType {
    pub fn from_str_lossy(raw: &str) -> Self {
        match raw
            .trim()
            .to_ascii_lowercase()
            .replace(['-', ' '], "_")
            .as_str()
        {
            "is_a" | "isa" | "subclass_of" | "type_of" | "属于" => Self::IsA,
            "part_of" | "belongs_to" | "组成" => Self::PartOf,
            "uses" | "applies" | "utilizes" | "基于" | "使用" => Self::Uses,
            "defines" | "defined_by" | "定义" => Self::Defines,
            "contains" | "includes" | "包含" => Self::Contains,
            "depends_on" | "requires" | "implies" | "derives" | "依赖" | "推导" => {
                Self::DependsOn
            }
            "co_occurs" | "cooccurs" => Self::CoOccurs,
            _ => Self::RelatedTo,
        }
    }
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

/// A detected cluster of tightly connected entities with a synthesized summary for GraphRAG
/// global retrieval.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CommunitySummary {
    pub id: usize,
    pub title: String,
    pub summary: String,
    pub entities: Vec<String>,
    pub rank: f64,
}

#[derive(Debug)]
pub struct KnowledgeGraph {
    graph: DiGraph<Entity, Relationship>,
    entity_index: HashMap<String, NodeIndex>,
    alias_index: HashMap<String, NodeIndex>,
    communities: Vec<CommunitySummary>,
    build_engine: String,
    _config: GraphConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnowledgeGraphData {
    pub entities: Vec<Entity>,
    pub relationships: Vec<Relationship>,
    pub entity_count: usize,
    pub relationship_count: usize,
    #[serde(default)]
    pub communities: Vec<CommunitySummary>,
    #[serde(default)]
    pub build_engine: String,
}

impl KnowledgeGraph {
    pub fn new(config: GraphConfig) -> Self {
        Self {
            graph: DiGraph::new(),
            entity_index: HashMap::new(),
            alias_index: HashMap::new(),
            communities: Vec::new(),
            build_engine: "heuristic_petgraph".to_string(),
            _config: config,
        }
    }

    pub fn with_defaults() -> Self {
        Self::new(GraphConfig::default())
    }

    pub fn communities(&self) -> &[CommunitySummary] {
        &self.communities
    }

    pub fn set_communities(&mut self, communities: Vec<CommunitySummary>) {
        self.communities = communities;
    }

    pub fn build_engine(&self) -> &str {
        &self.build_engine
    }

    pub fn set_build_engine(&mut self, engine: impl Into<String>) {
        self.build_engine = engine.into();
    }

    fn resolve_node_index(&self, name: &str) -> Option<NodeIndex> {
        let key = name.trim().to_lowercase();
        if key.is_empty() {
            return None;
        }
        self.entity_index
            .get(&key)
            .or_else(|| self.alias_index.get(&key))
            .copied()
    }

    pub fn add_entity(&mut self, mut entity: Entity) -> NodeIndex {
        let name = entity.name.trim().to_lowercase();
        entity.name = name.clone();
        if entity.original.trim().is_empty() {
            entity.original = name.clone();
        }
        entity.aliases.retain(|a| !a.trim().is_empty());

        // Check existing node by canonical name OR any known alias (enables cross-lingual merging,
        // e.g. "傅里叶变换" <-> "Fourier Transform").
        let matched_idx = self.resolve_node_index(&name).or_else(|| {
            entity
                .aliases
                .iter()
                .find_map(|a| self.resolve_node_index(a))
        });

        if let Some(idx) = matched_idx {
            let mut new_alias_keys = Vec::new();
            if let Some(existing) = self.graph.node_weight_mut(idx) {
                existing.frequency += entity.frequency.max(1);
                for cid in &entity.source_chunks {
                    if !existing.source_chunks.contains(cid) {
                        existing.source_chunks.push(cid.clone());
                    }
                }
                if entity.confidence > existing.confidence {
                    existing.confidence = entity.confidence;
                }
                if existing.entity_type == EntityType::Concept
                    && entity.entity_type != EntityType::Concept
                {
                    existing.entity_type = entity.entity_type.clone();
                }
                if !entity.description.trim().is_empty() {
                    if existing.description.trim().is_empty() {
                        existing.description = entity.description.trim().to_string();
                    } else if !existing.description.contains(entity.description.trim())
                        && existing.description.chars().count() < 500
                    {
                        existing.description.push('；');
                        existing.description.push_str(entity.description.trim());
                    }
                }
                if entity.name != existing.name {
                    let display = entity.original.trim().to_string();
                    if !display.is_empty()
                        && !existing
                            .aliases
                            .iter()
                            .any(|a| a.eq_ignore_ascii_case(&display))
                    {
                        existing.aliases.push(display);
                    }
                    new_alias_keys.push(entity.name.clone());
                }
                for alias in &entity.aliases {
                    let trimmed = alias.trim();
                    let lower = trimmed.to_lowercase();
                    if !trimmed.is_empty()
                        && lower != existing.name
                        && !existing.aliases.iter().any(|a| a.to_lowercase() == lower)
                    {
                        existing.aliases.push(trimmed.to_string());
                    }
                    if !lower.is_empty() {
                        new_alias_keys.push(lower);
                    }
                }
            }
            for k in new_alias_keys {
                self.alias_index.entry(k).or_insert(idx);
            }
            idx
        } else {
            let alias_keys: Vec<String> = entity
                .aliases
                .iter()
                .map(|a| a.trim().to_lowercase())
                .filter(|a| !a.is_empty())
                .collect();
            let orig_key = entity.original.trim().to_lowercase();
            let idx = self.graph.add_node(entity);
            self.entity_index.insert(name.clone(), idx);
            self.alias_index.insert(name, idx);
            if !orig_key.is_empty() {
                self.alias_index.entry(orig_key).or_insert(idx);
            }
            for ak in alias_keys {
                self.alias_index.entry(ak).or_insert(idx);
            }
            idx
        }
    }

    pub fn add_relationship(&mut self, mut relationship: Relationship) -> Result<(), RagError> {
        let source_idx = self
            .resolve_node_index(&relationship.source)
            .ok_or_else(|| {
                RagError::InvalidInput(format!("Source entity not found: {}", relationship.source))
            })?;
        let target_idx = self
            .resolve_node_index(&relationship.target)
            .ok_or_else(|| {
                RagError::InvalidInput(format!("Target entity not found: {}", relationship.target))
            })?;
        if source_idx == target_idx {
            return Ok(());
        }
        // Canonicalize edge endpoint names to the resolved node's canonical name.
        if let Some(src_node) = self.graph.node_weight(source_idx) {
            relationship.source = src_node.name.clone();
        }
        if let Some(tgt_node) = self.graph.node_weight(target_idx) {
            relationship.target = tgt_node.name.clone();
        }

        let existing_edge_id = self
            .graph
            .edges_connecting(source_idx, target_idx)
            .find(|e| e.weight().relation_type == relationship.relation_type)
            .map(|e| e.id());
        if let Some(edge_id) = existing_edge_id {
            if let Some(existing) = self.graph.edge_weight_mut(edge_id) {
                existing.weight = (existing.weight + relationship.weight).min(10.0);
                for cid in &relationship.source_chunks {
                    if !existing.source_chunks.contains(cid) {
                        existing.source_chunks.push(cid.clone());
                    }
                }
                if existing.description.trim().is_empty()
                    && !relationship.description.trim().is_empty()
                {
                    existing.description = relationship.description.trim().to_string();
                }
            }
        } else {
            self.graph.add_edge(source_idx, target_idx, relationship);
        }
        Ok(())
    }

    pub fn get_entity(&self, name: &str) -> Option<&Entity> {
        self.resolve_node_index(name)
            .and_then(|idx| self.graph.node_weight(idx))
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
        let Some(idx) = self.resolve_node_index(entity_name) else {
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
        let from_idx = self.resolve_node_index(from)?;
        let to_idx = self.resolve_node_index(to)?;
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

    /// Pure-Rust weighted Label Propagation community detection over the entity graph.
    ///
    /// Groups tightly connected entities into ranked communities and synthesizes deterministic
    /// offline summaries (which can later be enriched by an LLM in `llm_graph.rs`).
    pub fn detect_communities(&mut self, max_iterations: usize) -> Vec<CommunitySummary> {
        let node_indices: Vec<NodeIndex> = self.graph.node_indices().collect();
        if node_indices.is_empty() {
            self.communities.clear();
            return Vec::new();
        }

        // Build undirected weighted adjacency list.
        let mut adj: HashMap<NodeIndex, Vec<(NodeIndex, f64)>> = HashMap::new();
        for edge in self.graph.edge_references() {
            let u = edge.source();
            let v = edge.target();
            if u == v {
                continue;
            }
            let w = edge.weight().weight.max(0.1);
            adj.entry(u).or_default().push((v, w));
            adj.entry(v).or_default().push((u, w));
        }

        // Deterministic initial labels and iteration order (sorted by degree desc, name asc).
        let mut labels: HashMap<NodeIndex, usize> = HashMap::new();
        let mut ordered = node_indices.clone();
        ordered.sort_by(|a, b| {
            let da = adj.get(a).map_or(0, Vec::len);
            let db = adj.get(b).map_or(0, Vec::len);
            let na = self.graph.node_weight(*a).map_or("", |e| e.name.as_str());
            let nb = self.graph.node_weight(*b).map_or("", |e| e.name.as_str());
            db.cmp(&da).then_with(|| na.cmp(nb))
        });
        for (i, &n) in ordered.iter().enumerate() {
            labels.insert(n, i);
        }

        for _ in 0..max_iterations.clamp(1, 30) {
            let mut changed = false;
            for &node in &ordered {
                let Some(neighbors) = adj.get(&node) else {
                    continue;
                };
                if neighbors.is_empty() {
                    continue;
                }
                let mut scores: BTreeMap<usize, f64> = BTreeMap::new();
                for &(nb, w) in neighbors {
                    if let Some(&lbl) = labels.get(&nb) {
                        *scores.entry(lbl).or_insert(0.0) += w;
                    }
                }
                if let Some((&best_lbl, _)) = scores
                    .iter()
                    .max_by(|a, b| a.1.total_cmp(b.1).then_with(|| b.0.cmp(a.0)))
                    && labels.get(&node).copied() != Some(best_lbl)
                {
                    labels.insert(node, best_lbl);
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }

        let mut groups: BTreeMap<usize, Vec<NodeIndex>> = BTreeMap::new();
        for &node in &ordered {
            if let Some(&lbl) = labels.get(&node) {
                groups.entry(lbl).or_default().push(node);
            }
        }

        let has_multi = groups.values().any(|g| g.len() >= 2);
        let mut raw_comms: Vec<CommunitySummary> = Vec::new();
        for members in groups.into_values() {
            if has_multi && members.len() < 2 {
                continue;
            }
            let member_set: HashSet<NodeIndex> = members.iter().copied().collect();
            let mut member_entities: Vec<&Entity> = members
                .iter()
                .filter_map(|&idx| self.graph.node_weight(idx))
                .collect();
            member_entities.sort_by(|a, b| {
                b.frequency
                    .cmp(&a.frequency)
                    .then_with(|| a.name.cmp(&b.name))
            });

            let freq_sum: f64 = member_entities.iter().map(|e| e.frequency as f64).sum();
            let mut internal_weight = 0.0f64;
            let mut rel_snippets: Vec<String> = Vec::new();
            for edge in self.graph.edge_references() {
                if member_set.contains(&edge.source()) && member_set.contains(&edge.target()) {
                    internal_weight += edge.weight().weight;
                    if rel_snippets.len() < 5
                        && let (Some(src), Some(tgt)) = (
                            self.graph.node_weight(edge.source()),
                            self.graph.node_weight(edge.target()),
                        )
                    {
                        let desc = edge.weight().description.trim();
                        if !desc.is_empty() {
                            rel_snippets.push(format!(
                                "{} -> {} ({}): {}",
                                src.original,
                                tgt.original,
                                edge.weight().relation_type,
                                desc
                            ));
                        } else {
                            rel_snippets.push(format!(
                                "{} -[{}]-> {}",
                                src.original,
                                edge.weight().relation_type,
                                tgt.original
                            ));
                        }
                    }
                }
            }

            let title_names: Vec<&str> = member_entities
                .iter()
                .take(3)
                .map(|e| e.original.as_str())
                .collect();
            let title = title_names.join(" / ");

            let mut summary_parts = Vec::new();
            for e in member_entities.iter().take(4) {
                if !e.description.trim().is_empty() {
                    summary_parts.push(format!("{}：{}", e.original, e.description.trim()));
                }
            }
            if !rel_snippets.is_empty() {
                summary_parts.push(format!("核心关系：{}", rel_snippets.join("；")));
            }
            if summary_parts.is_empty() {
                let all_names: Vec<&str> = member_entities
                    .iter()
                    .take(8)
                    .map(|e| e.original.as_str())
                    .collect();
                summary_parts.push(format!("相关概念聚类：{}", all_names.join("、")));
            }

            raw_comms.push(CommunitySummary {
                id: 0,
                title,
                summary: summary_parts.join(" "),
                entities: member_entities.iter().map(|e| e.original.clone()).collect(),
                rank: ((freq_sum + internal_weight) * 100.0).round() / 100.0,
            });
        }

        raw_comms.sort_by(|a, b| {
            b.rank
                .total_cmp(&a.rank)
                .then_with(|| a.title.cmp(&b.title))
        });
        for (i, c) in raw_comms.iter_mut().enumerate() {
            c.id = i;
        }
        self.communities = raw_comms.clone();
        raw_comms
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
            communities: self.communities.clone(),
            build_engine: self.build_engine.clone(),
        }
    }

    pub fn import(data: KnowledgeGraphData, config: GraphConfig) -> Self {
        let mut g = Self::new(config);
        if !data.build_engine.trim().is_empty() {
            g.build_engine = data.build_engine;
        }
        for e in data.entities {
            g.add_entity(e);
        }
        for r in data.relationships {
            let _ = g.add_relationship(r);
        }
        g.communities = data.communities;
        g
    }

    pub fn search_entities(&self, query: &str) -> Vec<&Entity> {
        let q = query.trim().to_lowercase();
        if q.is_empty() {
            return Vec::new();
        }
        self.graph
            .node_weights()
            .filter(|e| {
                e.name.contains(&q)
                    || e.original.to_lowercase().contains(&q)
                    || e.aliases.iter().any(|a| a.to_lowercase().contains(&q))
                    || e.description.to_lowercase().contains(&q)
            })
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
static RE_ZH_THEOREM: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"([\p{Han}]{2,10}(?:定理|引理|推论|公理|定律|公式|方程|恒等式|不等式|变换|积分|级数|矩阵|空间|原理|准则|方法|算法))",
    )
    .expect("valid zh theorem regex")
});
static RE_ZH_DEF: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:称为|叫做|定义为)[「“《\s]*([\p{Han}A-Za-z0-9\-]{2,20})[」”》]?")
        .expect("valid zh def regex")
});

fn is_latex_noise(lower: &str) -> bool {
    matches!(
        lower,
        "begin"
            | "end"
            | "frac"
            | "left"
            | "right"
            | "text"
            | "mathrm"
            | "mathbb"
            | "mathbf"
            | "mathcal"
            | "sqrt"
            | "sum"
            | "int"
            | "infty"
            | "partial"
            | "cdot"
            | "times"
            | "quad"
            | "align"
            | "equation"
    )
}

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

    for cap in RE_ZH_THEOREM.captures_iter(text) {
        let orig = cap[1].trim().to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length && seen.insert(name.clone()) {
            let entity_type = if orig.ends_with("定理")
                || orig.ends_with("引理")
                || orig.ends_with("推论")
                || orig.ends_with("公理")
                || orig.ends_with("定律")
            {
                EntityType::Theorem
            } else if orig.ends_with("公式")
                || orig.ends_with("方程")
                || orig.ends_with("恒等式")
                || orig.ends_with("不等式")
            {
                EntityType::Formula
            } else if orig.ends_with("方法") || orig.ends_with("算法") {
                EntityType::Method
            } else {
                EntityType::Concept
            };
            entities.push(Entity {
                name,
                original: orig,
                entity_type,
                confidence: 0.88,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
                description: String::new(),
                aliases: Vec::new(),
            });
        }
    }
    for cap in RE_ZH_DEF.captures_iter(text) {
        let orig = cap[1].trim().to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length
            && !is_latex_noise(&name)
            && seen.insert(name.clone())
        {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Concept,
                confidence: 0.82,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
                description: String::new(),
                aliases: Vec::new(),
            });
        }
    }
    for cap in RE_HEADING.captures_iter(text) {
        let orig = cap[1].trim().to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length
            && !is_latex_noise(&name)
            && seen.insert(name.clone())
        {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Concept,
                confidence: 0.85,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
                description: String::new(),
                aliases: Vec::new(),
            });
        }
    }
    for cap in RE_CAPITALIZED.captures_iter(text) {
        let orig = cap[1].to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length
            && !is_common_phrase(&name)
            && !is_latex_noise(&name)
            && seen.insert(name.clone())
        {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Concept,
                confidence: 0.7,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
                description: String::new(),
                aliases: Vec::new(),
            });
        }
    }
    for cap in RE_ACRONYM.captures_iter(text) {
        let orig = cap[1].to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length
            && !is_common_abbreviation(&name)
            && !is_latex_noise(&name)
            && seen.insert(name.clone())
        {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Acronym,
                confidence: 0.65,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
                description: String::new(),
                aliases: Vec::new(),
            });
        }
    }
    for cap in RE_TECHNICAL.captures_iter(text) {
        let orig = cap[1].to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length
            && !is_latex_noise(&name)
            && seen.insert(name.clone())
        {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Technology,
                confidence: 0.55,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
                description: String::new(),
                aliases: Vec::new(),
            });
        }
    }
    for cap in RE_QUOTED.captures_iter(text) {
        let orig = cap[1].trim().to_string();
        let name = orig.to_lowercase();
        if name.chars().count() >= config.min_entity_length
            && !is_latex_noise(&name)
            && seen.insert(name.clone())
        {
            entities.push(Entity {
                name,
                original: orig,
                entity_type: EntityType::Term,
                confidence: 0.6,
                frequency: 1,
                source_chunks: vec![chunk.id.clone()],
                description: String::new(),
                aliases: Vec::new(),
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
        (format!("{e1}属于{e2}"), RelationType::IsA),
        (format!("{e1}是一种{e2}"), RelationType::IsA),
        (format!("{e1} uses {e2}"), RelationType::Uses),
        (format!("{e2} uses {e1}"), RelationType::Uses),
        (format!("{e1}利用{e2}"), RelationType::Uses),
        (format!("{e1}基于{e2}"), RelationType::Uses),
        (format!("{e1} part of {e2}"), RelationType::PartOf),
        (format!("{e1} contains {e2}"), RelationType::Contains),
        (format!("{e1}包含{e2}"), RelationType::Contains),
        (format!("{e1} depends on {e2}"), RelationType::DependsOn),
        (format!("{e1}依赖于{e2}"), RelationType::DependsOn),
        (format!("{e1}推广了{e2}"), RelationType::DependsOn),
        (format!("{e1} defines {e2}"), RelationType::Defines),
        (format!("{e1}定义了{e2}"), RelationType::Defines),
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
                description: String::new(),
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
    graph.detect_communities(15);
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
