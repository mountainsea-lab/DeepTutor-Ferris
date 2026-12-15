//! SQLite Question Notebook (错题本 / Question Bank) queries and mutations
//! matching `deeptutor/services/session/sqlite_store.py` (`notebook_entries`,
//! `notebook_categories`, `notebook_entry_categories`).

use std::collections::HashMap;

use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, Row, params, params_from_iter};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::sqlite::{SqliteSessionStore, StoreError, now_unix_secs};

const GRADED_RESULT_SQL: &str =
    "COALESCE(NULLIF(n.result,''),'graded') NOT IN ('ungraded','voided','')";
const GRADED_RESULT_SQL_UNALIASED: &str =
    "COALESCE(NULLIF(result,''),'graded') NOT IN ('ungraded','voided','')";
const NOT_RECYCLED_N: &str =
    "NOT EXISTS (SELECT 1 FROM sessions s WHERE s.id = n.session_id AND s.deleted_at IS NOT NULL)";
const NOT_RECYCLED_UNALIASED: &str = "NOT EXISTS (SELECT 1 FROM sessions s WHERE s.id = notebook_entries.session_id AND s.deleted_at IS NOT NULL)";
const NOT_RECYCLED_E: &str =
    "NOT EXISTS (SELECT 1 FROM sessions s WHERE s.id = e.session_id AND s.deleted_at IS NOT NULL)";

const ASSESSMENT_RESULTS: &[&str] = &["correct", "incorrect", "partial", "ungraded", "voided"];
const ASSESSMENT_SOURCES: &[&str] = &[
    "deep_question",
    "guided_learning",
    "reading_quiz",
    "focus_check",
    "imported",
    "practice",
    "chat",
    "partner",
    "book",
    "manual",
];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QuestionBankCategory {
    pub id: i64,
    pub name: String,
    #[serde(default)]
    pub created_at: f64,
    #[serde(default)]
    pub entry_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QuestionBankEntry {
    pub id: i64,
    pub session_id: String,
    pub session_title: String,
    pub origin_type: String,
    pub origin_ref: String,
    pub turn_id: String,
    pub question_id: String,
    pub question: String,
    pub question_type: String,
    pub options: HashMap<String, String>,
    pub correct_answer: String,
    pub explanation: String,
    pub difficulty: String,
    pub user_answer: String,
    pub user_answer_images: Vec<Value>,
    pub source: String,
    pub material_id: String,
    pub material_title: String,
    pub section_id: String,
    pub section_title: String,
    pub score_trend: String,
    pub assessment_type: String,
    pub result: String,
    pub mastery_path_id: String,
    pub knowledge_point_id: String,
    pub attempt_count: i64,
    pub hints_used: i64,
    pub confidence: Option<f64>,
    pub response_time: Option<f64>,
    pub quality: Option<f64>,
    pub is_correct: bool,
    pub resolved: bool,
    pub bookmarked: bool,
    pub followup_session_id: String,
    pub ai_judgment: String,
    pub ai_verdict: Option<Value>,
    pub created_at: f64,
    pub updated_at: f64,
    pub categories: Option<Vec<QuestionBankCategory>>,
    pub practice: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuestionBankEntryList {
    pub items: Vec<QuestionBankEntry>,
    pub total: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct QuestionBankStats {
    pub total: i64,
    pub wrong: i64,
    pub unresolved: i64,
    pub bookmarked: i64,
    pub uncategorized: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct QuestionBankMaterial {
    pub source: String,
    pub material_id: String,
    pub material_title: String,
    pub entry_count: i64,
    pub unresolved_count: i64,
}

#[derive(Debug, Clone, Default)]
pub struct QuestionBankFilter {
    pub category_id: Option<i64>,
    pub mistakes_only: bool,
    pub uncategorized: bool,
    pub bookmarked: Option<bool>,
    pub is_correct: Option<bool>,
    pub source: String,
    pub material_id: String,
    pub section_id: String,
    pub assessment_type: String,
    pub result: String,
    pub mastery_path_id: String,
    pub knowledge_point_id: String,
    pub resolved: Option<bool>,
    pub score_trend: String,
    pub search: String,
    pub sort: String,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, Default)]
pub struct QuestionBankUpsertInput {
    pub session_id: String,
    pub origin_type: String,
    pub origin_ref: String,
    pub turn_id: String,
    pub question_id: String,
    pub question: String,
    pub question_type: String,
    pub options: HashMap<String, String>,
    pub correct_answer: String,
    pub explanation: String,
    pub difficulty: String,
    pub user_answer: String,
    pub user_answer_images: Option<Vec<Value>>,
    pub source: String,
    pub material_id: String,
    pub material_title: String,
    pub section_id: String,
    pub section_title: String,
    pub is_correct: bool,
    pub assessment_type: String,
    pub result: String,
    pub mastery_path_id: String,
    pub knowledge_point_id: String,
    pub attempt_count: i64,
    pub hints_used: i64,
    pub confidence: Option<f64>,
    pub response_time: Option<f64>,
    pub quality: Option<f64>,
}

#[derive(Debug, Clone, Default)]
pub struct QuestionBankEntryPatch {
    pub bookmarked: Option<bool>,
    pub followup_session_id: Option<String>,
    pub ai_judgment: Option<String>,
    pub ai_verdict: Option<Value>,
    pub is_correct: Option<bool>,
    pub result: Option<String>,
    pub resolved: Option<bool>,
}

fn escape_like(raw: &str) -> String {
    raw.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn table_exists(conn: &Connection, name: &str) -> bool {
    conn.query_row(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
        [name],
        |_| Ok(()),
    )
    .optional()
    .ok()
    .flatten()
    .is_some()
}

fn parse_options(raw: Option<String>) -> HashMap<String, String> {
    let Some(text) = raw else {
        return HashMap::new();
    };
    let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&text) else {
        return HashMap::new();
    };
    map.into_iter()
        .map(|(k, v)| {
            let s = match v {
                Value::String(st) => st,
                other => other.to_string(),
            };
            (k, s)
        })
        .collect()
}

fn parse_images(raw: Option<String>) -> Vec<Value> {
    let Some(text) = raw else {
        return Vec::new();
    };
    match serde_json::from_str::<Value>(&text) {
        Ok(Value::Array(arr)) => arr.into_iter().filter(Value::is_object).collect(),
        _ => Vec::new(),
    }
}

fn parse_verdict(raw: Option<String>) -> Option<Value> {
    let text = raw?;
    if text.trim().is_empty() {
        return None;
    }
    match serde_json::from_str::<Value>(&text) {
        Ok(v) if v.is_object() => Some(v),
        _ => None,
    }
}

fn row_to_entry(row: &Row<'_>) -> rusqlite::Result<QuestionBankEntry> {
    let is_correct = row.get::<_, i64>("is_correct").unwrap_or(0) != 0;
    let stored_result: String = row.get::<_, Option<String>>("result")?.unwrap_or_default();
    let result = if ASSESSMENT_RESULTS.contains(&stored_result.as_str()) {
        stored_result
    } else if is_correct {
        "correct".to_string()
    } else {
        "incorrect".to_string()
    };
    let session_id = row
        .get::<_, Option<String>>("session_id")?
        .unwrap_or_default();
    let origin_type = row
        .get::<_, Option<String>>("origin_type")?
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "conversation".to_string());
    let origin_ref = row
        .get::<_, Option<String>>("origin_ref")?
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| session_id.clone());

    Ok(QuestionBankEntry {
        id: row.get("id")?,
        session_id,
        session_title: row
            .get::<_, Option<String>>("session_title")?
            .unwrap_or_default(),
        origin_type,
        origin_ref,
        turn_id: row.get::<_, Option<String>>("turn_id")?.unwrap_or_default(),
        question_id: row
            .get::<_, Option<String>>("question_id")?
            .unwrap_or_default(),
        question: row.get("question")?,
        question_type: row
            .get::<_, Option<String>>("question_type")?
            .unwrap_or_default(),
        options: parse_options(row.get("options_json")?),
        correct_answer: row
            .get::<_, Option<String>>("correct_answer")?
            .unwrap_or_default(),
        explanation: row
            .get::<_, Option<String>>("explanation")?
            .unwrap_or_default(),
        difficulty: row
            .get::<_, Option<String>>("difficulty")?
            .unwrap_or_default(),
        user_answer: row
            .get::<_, Option<String>>("user_answer")?
            .unwrap_or_default(),
        user_answer_images: parse_images(row.get("user_answer_images_json")?),
        source: row
            .get::<_, Option<String>>("source")?
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "deep_question".to_string()),
        material_id: row
            .get::<_, Option<String>>("material_id")?
            .unwrap_or_default(),
        material_title: row
            .get::<_, Option<String>>("material_title")?
            .unwrap_or_default(),
        section_id: row
            .get::<_, Option<String>>("section_id")?
            .unwrap_or_default(),
        section_title: row
            .get::<_, Option<String>>("section_title")?
            .unwrap_or_default(),
        score_trend: row
            .get::<_, Option<String>>("score_trend")?
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "new".to_string()),
        assessment_type: row
            .get::<_, Option<String>>("assessment_type")?
            .unwrap_or_default(),
        result,
        mastery_path_id: row
            .get::<_, Option<String>>("mastery_path_id")?
            .unwrap_or_default(),
        knowledge_point_id: row
            .get::<_, Option<String>>("knowledge_point_id")?
            .unwrap_or_default(),
        attempt_count: row.get::<_, Option<i64>>("attempt_count")?.unwrap_or(1),
        hints_used: row.get::<_, Option<i64>>("hints_used")?.unwrap_or(0),
        confidence: row.get("confidence")?,
        response_time: row.get("response_time")?,
        quality: row.get("quality")?,
        is_correct,
        resolved: row.get::<_, i64>("resolved").unwrap_or(0) != 0,
        bookmarked: row.get::<_, i64>("bookmarked").unwrap_or(0) != 0,
        followup_session_id: row
            .get::<_, Option<String>>("followup_session_id")?
            .unwrap_or_default(),
        ai_judgment: row
            .get::<_, Option<String>>("ai_judgment")?
            .unwrap_or_default(),
        ai_verdict: parse_verdict(row.get("ai_verdict_json")?),
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        categories: None,
        practice: None,
    })
}

fn load_categories_for(
    conn: &Connection,
    entry_ids: &[i64],
) -> Result<HashMap<i64, Vec<QuestionBankCategory>>, StoreError> {
    if entry_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let placeholders = vec!["?"; entry_ids.len()].join(",");
    let sql = format!(
        "SELECT ec.entry_id, c.id, c.name
         FROM notebook_entry_categories ec
         INNER JOIN notebook_categories c ON c.id = ec.category_id
         WHERE ec.entry_id IN ({placeholders})
         ORDER BY c.name"
    );
    let mut stmt = conn.prepare(&sql)?;
    let params: Vec<SqlValue> = entry_ids.iter().map(|id| SqlValue::Integer(*id)).collect();
    let rows = stmt.query_map(params_from_iter(params), |row| {
        Ok((
            row.get::<_, i64>(0)?,
            QuestionBankCategory {
                id: row.get(1)?,
                name: row.get(2)?,
                created_at: 0.0,
                entry_count: 0,
            },
        ))
    })?;
    let mut grouped: HashMap<i64, Vec<QuestionBankCategory>> = HashMap::new();
    for item in rows {
        let (eid, cat) = item?;
        grouped.entry(eid).or_default().push(cat);
    }
    Ok(grouped)
}

fn load_practice_for(
    conn: &Connection,
    entry_ids: &[i64],
) -> Result<HashMap<i64, Value>, StoreError> {
    if entry_ids.is_empty()
        || !table_exists(conn, "practice_review_state")
        || !table_exists(conn, "practice_review_events")
    {
        return Ok(HashMap::new());
    }
    let placeholders = vec!["?"; entry_ids.len()].join(",");
    let sql = format!(
        "SELECT r.*,
            (SELECT e.answer FROM practice_review_events e WHERE e.entry_id = r.entry_id
             ORDER BY e.reviewed_at DESC, e.rowid DESC LIMIT 1) AS last_answer,
            (SELECT e.rating FROM practice_review_events e WHERE e.entry_id = r.entry_id
             ORDER BY e.reviewed_at DESC, e.rowid DESC LIMIT 1) AS last_rating
         FROM practice_review_state r
         WHERE r.entry_id IN ({placeholders})"
    );
    let mut stmt = conn.prepare(&sql)?;
    let col_names: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();
    let params: Vec<SqlValue> = entry_ids.iter().map(|id| SqlValue::Integer(*id)).collect();
    let mut rows = stmt.query(params_from_iter(params))?;
    let mut out = HashMap::new();
    while let Some(row) = rows.next()? {
        let mut obj = Map::new();
        let mut eid: Option<i64> = None;
        for (i, name) in col_names.iter().enumerate() {
            let val = match row.get_ref(i)? {
                rusqlite::types::ValueRef::Null => Value::Null,
                rusqlite::types::ValueRef::Integer(n) => {
                    if name == "entry_id" {
                        eid = Some(n);
                    }
                    Value::from(n)
                }
                rusqlite::types::ValueRef::Real(f) => Value::from(f),
                rusqlite::types::ValueRef::Text(t) => {
                    Value::String(String::from_utf8_lossy(t).into_owned())
                }
                rusqlite::types::ValueRef::Blob(_) => Value::Null,
            };
            obj.insert(name.clone(), val);
        }
        if let Some(id) = eid {
            out.insert(id, Value::Object(obj));
        }
    }
    Ok(out)
}

fn category_name_taken(
    conn: &Connection,
    name: &str,
    excluding: Option<i64>,
) -> Result<bool, StoreError> {
    let existing: Option<i64> = conn
        .query_row(
            "SELECT id FROM notebook_categories WHERE name = ?1 COLLATE NOCASE",
            [name.trim()],
            |r| r.get(0),
        )
        .optional()?;
    Ok(existing.is_some_and(|id| excluding.is_none_or(|ex| id != ex)))
}

const ENTRY_SELECT_COLS: &str = r#"
    n.id, n.session_id, COALESCE(s.title, '') AS session_title,
    n.origin_type, n.origin_ref, n.turn_id, n.question_id,
    n.question, n.question_type, n.options_json,
    n.correct_answer, n.explanation, n.difficulty,
    n.user_answer, n.user_answer_images_json, n.source, n.material_id,
    n.material_title, n.section_id, n.section_title, n.score_trend,
    n.assessment_type, n.result, n.mastery_path_id, n.knowledge_point_id,
    n.attempt_count, n.hints_used, n.confidence, n.response_time, n.quality,
    n.is_correct, n.resolved, n.bookmarked,
    n.followup_session_id, n.ai_judgment, n.ai_verdict_json,
    n.created_at, n.updated_at
"#;

impl SqliteSessionStore {
    pub fn question_bank_stats(&self) -> Result<QuestionBankStats, StoreError> {
        let conn = self.connect()?;
        let sql = format!(
            "SELECT
                COUNT(*) AS total,
                COALESCE(SUM(CASE WHEN is_correct = 0 AND {GRADED_RESULT_SQL_UNALIASED} THEN 1 ELSE 0 END), 0) AS wrong,
                COALESCE(SUM(CASE WHEN is_correct = 0 AND resolved = 0 AND {GRADED_RESULT_SQL_UNALIASED} THEN 1 ELSE 0 END), 0) AS unresolved,
                COALESCE(SUM(CASE WHEN bookmarked = 1 THEN 1 ELSE 0 END), 0) AS bookmarked,
                COALESCE(SUM(
                    CASE WHEN NOT EXISTS (
                        SELECT 1 FROM notebook_entry_categories ec
                        WHERE ec.entry_id = notebook_entries.id
                    ) THEN 1 ELSE 0 END
                ), 0) AS uncategorized
             FROM notebook_entries
             WHERE {NOT_RECYCLED_UNALIASED}"
        );
        let stats = conn.query_row(&sql, [], |r| {
            Ok(QuestionBankStats {
                total: r.get(0)?,
                wrong: r.get(1)?,
                unresolved: r.get(2)?,
                bookmarked: r.get(3)?,
                uncategorized: r.get(4)?,
            })
        })?;
        Ok(stats)
    }

    pub fn list_question_bank_materials(&self) -> Result<Vec<QuestionBankMaterial>, StoreError> {
        let conn = self.connect()?;
        let sql = format!(
            "SELECT
                source,
                material_id,
                COALESCE(NULLIF(MAX(material_title), ''), material_id, 'Unnamed material') AS material_title,
                COUNT(*) AS entry_count,
                COALESCE(SUM(CASE WHEN is_correct = 0 AND resolved = 0 AND {GRADED_RESULT_SQL_UNALIASED} THEN 1 ELSE 0 END), 0) AS unresolved_count
             FROM notebook_entries
             WHERE material_id != '' AND {NOT_RECYCLED_UNALIASED}
             GROUP BY source, material_id
             ORDER BY material_title COLLATE NOCASE"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], |r| {
            Ok(QuestionBankMaterial {
                source: r.get(0)?,
                material_id: r.get(1)?,
                material_title: r.get(2)?,
                entry_count: r.get(3)?,
                unresolved_count: r.get(4)?,
            })
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }

    pub fn list_question_categories(&self) -> Result<Vec<QuestionBankCategory>, StoreError> {
        let conn = self.connect()?;
        let sql = format!(
            "SELECT c.id, c.name, c.created_at, COUNT(e.id) AS entry_count
             FROM notebook_categories c
             LEFT JOIN notebook_entry_categories ec ON ec.category_id = c.id
             LEFT JOIN notebook_entries e ON e.id = ec.entry_id AND {NOT_RECYCLED_E}
             GROUP BY c.id
             ORDER BY c.name"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], |r| {
            Ok(QuestionBankCategory {
                id: r.get(0)?,
                name: r.get(1)?,
                created_at: r.get(2)?,
                entry_count: r.get(3)?,
            })
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }

    pub fn create_question_category(&self, name: &str) -> Result<QuestionBankCategory, StoreError> {
        let cleaned = name.trim();
        if cleaned.is_empty() || cleaned.chars().count() > 100 {
            return Err(StoreError::InvalidInput(
                "Category name must be 1..=100 characters.".to_string(),
            ));
        }
        let now = now_unix_secs();
        let conn = self.connect()?;
        if category_name_taken(&conn, cleaned, None)? {
            return Err(StoreError::Conflict(format!(
                "A category named '{cleaned}' already exists."
            )));
        }
        conn.execute(
            "INSERT INTO notebook_categories (name, created_at) VALUES (?1, ?2)",
            params![cleaned, now],
        )?;
        let id = conn.last_insert_rowid();
        Ok(QuestionBankCategory {
            id,
            name: cleaned.to_string(),
            created_at: now,
            entry_count: 0,
        })
    }

    pub fn rename_question_category(
        &self,
        category_id: i64,
        name: &str,
    ) -> Result<bool, StoreError> {
        let cleaned = name.trim();
        if cleaned.is_empty() || cleaned.chars().count() > 100 {
            return Err(StoreError::InvalidInput(
                "Category name must be 1..=100 characters.".to_string(),
            ));
        }
        let conn = self.connect()?;
        if category_name_taken(&conn, cleaned, Some(category_id))? {
            return Err(StoreError::Conflict(format!(
                "A category named '{cleaned}' already exists."
            )));
        }
        let affected = conn.execute(
            "UPDATE notebook_categories SET name = ?1 WHERE id = ?2",
            params![cleaned, category_id],
        )?;
        Ok(affected > 0)
    }

    pub fn delete_question_category(&self, category_id: i64) -> Result<bool, StoreError> {
        let conn = self.connect()?;
        let affected = conn.execute(
            "DELETE FROM notebook_categories WHERE id = ?1",
            [category_id],
        )?;
        Ok(affected > 0)
    }

    pub fn list_notebook_entries(
        &self,
        filter: &QuestionBankFilter,
    ) -> Result<QuestionBankEntryList, StoreError> {
        let conn = self.connect()?;
        let mut joins = String::new();
        let mut conds: Vec<String> = vec![NOT_RECYCLED_N.to_string()];
        let mut params: Vec<SqlValue> = Vec::new();

        if filter.mistakes_only {
            if !table_exists(&conn, "practice_review_state") {
                return Ok(QuestionBankEntryList {
                    items: Vec::new(),
                    total: 0,
                });
            }
            conds.push(
                "EXISTS (SELECT 1 FROM practice_review_state r WHERE r.entry_id = n.id AND r.is_mistake = 1)"
                    .to_string(),
            );
        }
        if let Some(cid) = filter.category_id {
            joins.push_str(" INNER JOIN notebook_entry_categories ec ON ec.entry_id = n.id");
            conds.push("ec.category_id = ?".to_string());
            params.push(SqlValue::Integer(cid));
        } else if filter.uncategorized {
            conds.push(
                "NOT EXISTS (SELECT 1 FROM notebook_entry_categories ec WHERE ec.entry_id = n.id)"
                    .to_string(),
            );
        }
        if let Some(bm) = filter.bookmarked {
            conds.push("n.bookmarked = ?".to_string());
            params.push(SqlValue::Integer(i64::from(bm)));
        }
        if let Some(ic) = filter.is_correct {
            conds.push("n.is_correct = ?".to_string());
            params.push(SqlValue::Integer(i64::from(ic)));
            if !ic {
                conds.push(GRADED_RESULT_SQL.to_string());
            }
        }
        if !filter.assessment_type.is_empty() {
            conds.push("n.assessment_type = ?".to_string());
            params.push(SqlValue::Text(filter.assessment_type.clone()));
        }
        if !filter.result.is_empty() {
            if filter.result == "correct" || filter.result == "incorrect" {
                conds.push(
                    "(n.result = ? OR (COALESCE(n.result, '') = '' AND n.is_correct = ?))"
                        .to_string(),
                );
                params.push(SqlValue::Text(filter.result.clone()));
                params.push(SqlValue::Integer(i64::from(filter.result == "correct")));
            } else {
                conds.push("n.result = ?".to_string());
                params.push(SqlValue::Text(filter.result.clone()));
            }
        }
        if !filter.mastery_path_id.is_empty() {
            conds.push("n.mastery_path_id = ?".to_string());
            params.push(SqlValue::Text(filter.mastery_path_id.clone()));
        }
        if !filter.knowledge_point_id.is_empty() {
            conds.push("n.knowledge_point_id = ?".to_string());
            params.push(SqlValue::Text(filter.knowledge_point_id.clone()));
        }
        if !filter.source.is_empty() {
            conds.push("n.source = ?".to_string());
            params.push(SqlValue::Text(filter.source.clone()));
        }
        if !filter.material_id.is_empty() {
            conds.push("n.material_id = ?".to_string());
            params.push(SqlValue::Text(filter.material_id.clone()));
        }
        if !filter.section_id.is_empty() {
            conds.push("n.section_id = ?".to_string());
            params.push(SqlValue::Text(filter.section_id.clone()));
        }
        if let Some(res) = filter.resolved {
            conds.push("n.resolved = ?".to_string());
            params.push(SqlValue::Integer(i64::from(res)));
        }
        if !filter.score_trend.is_empty() {
            conds.push("n.score_trend = ?".to_string());
            params.push(SqlValue::Text(filter.score_trend.clone()));
        }
        if !filter.search.is_empty() {
            let needle = format!("%{}%", escape_like(&filter.search));
            conds.push(
                "(n.question LIKE ? ESCAPE '\\' OR n.user_answer LIKE ? ESCAPE '\\' \
                  OR n.correct_answer LIKE ? ESCAPE '\\' OR n.explanation LIKE ? ESCAPE '\\')"
                    .to_string(),
            );
            for _ in 0..4 {
                params.push(SqlValue::Text(needle.clone()));
            }
        }

        let where_sql = format!(" WHERE {}", conds.join(" AND "));
        let count_sql = format!("SELECT COUNT(*) FROM notebook_entries n{joins}{where_sql}");
        let total: i64 =
            conn.query_row(&count_sql, params_from_iter(params.iter().cloned()), |r| {
                r.get(0)
            })?;

        let order = if filter.sort == "oldest" {
            "ASC"
        } else {
            "DESC"
        };
        let limit = filter.limit.clamp(1, 200) as i64;
        let offset = filter.offset as i64;
        let mut row_params = params;
        row_params.push(SqlValue::Integer(limit));
        row_params.push(SqlValue::Integer(offset));

        let select_sql = format!(
            "SELECT {ENTRY_SELECT_COLS}
             FROM notebook_entries n
             LEFT JOIN sessions s ON s.id = n.session_id{joins}{where_sql}
             ORDER BY n.created_at {order}, n.id {order}
             LIMIT ? OFFSET ?"
        );
        let mut stmt = conn.prepare(&select_sql)?;
        let rows = stmt.query_map(params_from_iter(row_params), row_to_entry)?;
        let mut items = Vec::new();
        for row in rows {
            items.push(row?);
        }

        let ids: Vec<i64> = items.iter().map(|i| i.id).collect();
        let mut grouped = load_categories_for(&conn, &ids)?;
        let mut practice = load_practice_for(&conn, &ids)?;
        for item in &mut items {
            item.categories = Some(grouped.remove(&item.id).unwrap_or_default());
            item.practice = practice.remove(&item.id);
        }

        Ok(QuestionBankEntryList { items, total })
    }

    pub fn get_notebook_entry(
        &self,
        entry_id: i64,
    ) -> Result<Option<QuestionBankEntry>, StoreError> {
        let conn = self.connect()?;
        let sql = format!(
            "SELECT {ENTRY_SELECT_COLS}
             FROM notebook_entries n
             LEFT JOIN sessions s ON s.id = n.session_id
             WHERE n.id = ?1"
        );
        let mut entry = match conn.query_row(&sql, [entry_id], row_to_entry).optional()? {
            Some(e) => e,
            None => return Ok(None),
        };
        let mut cats = load_categories_for(&conn, &[entry_id])?;
        let mut prac = load_practice_for(&conn, &[entry_id])?;
        entry.categories = Some(cats.remove(&entry_id).unwrap_or_default());
        entry.practice = prac.remove(&entry_id);
        Ok(Some(entry))
    }

    pub fn find_notebook_entry_by_origin(
        &self,
        origin_type: &str,
        origin_ref: &str,
        question_id: &str,
        turn_id: Option<&str>,
    ) -> Result<Option<QuestionBankEntry>, StoreError> {
        let conn = self.connect()?;
        let sql = format!(
            "SELECT {ENTRY_SELECT_COLS}
             FROM notebook_entries n
             LEFT JOIN sessions s ON s.id = n.session_id
             WHERE n.origin_type = ?1
               AND n.origin_ref = ?2
               AND n.turn_id = ?3
               AND n.question_id = ?4"
        );
        let tid = turn_id.unwrap_or("");
        let entry = conn
            .query_row(
                &sql,
                params![origin_type, origin_ref, tid, question_id],
                row_to_entry,
            )
            .optional()?;
        Ok(entry)
    }

    pub fn upsert_notebook_entry(
        &self,
        input: &QuestionBankUpsertInput,
    ) -> Result<QuestionBankEntry, StoreError> {
        let question = input.question.trim();
        let question_id = input.question_id.trim();
        if question.is_empty() || question_id.is_empty() {
            return Err(StoreError::InvalidInput(
                "question and question_id are required".to_string(),
            ));
        }

        let origin_type = if input.origin_type.trim().is_empty() {
            "conversation"
        } else {
            input.origin_type.trim()
        };
        let nav_session: Option<&str> = {
            let s = input.session_id.trim();
            if s.is_empty() { None } else { Some(s) }
        };
        let origin_ref = if origin_type == "conversation" {
            nav_session.ok_or_else(|| {
                StoreError::InvalidInput("conversation entries require session_id".to_string())
            })?
        } else {
            let r = input.origin_ref.trim();
            if r.is_empty() {
                return Err(StoreError::InvalidInput(format!(
                    "{origin_type} entries require origin_ref"
                )));
            }
            r
        };

        let conn = self.connect()?;
        if let Some(sid) = nav_session {
            let exists: Option<String> = conn
                .query_row("SELECT id FROM sessions WHERE id = ?1", [sid], |r| r.get(0))
                .optional()?;
            if exists.is_none() {
                return Err(StoreError::SessionNotFound(sid.to_string()));
            }
        }

        let turn_id = input.turn_id.trim();
        let source = if ASSESSMENT_SOURCES.contains(&input.source.as_str()) {
            input.source.as_str()
        } else {
            "deep_question"
        };
        let images_json = input
            .user_answer_images
            .as_ref()
            .map(|imgs| serde_json::to_string(imgs).unwrap_or_else(|_| "[]".to_string()));
        let keep_images = images_json.is_none();

        let existing: Option<(i64, String, String, String)> = conn
            .query_row(
                "SELECT is_correct, result, user_answer, ai_verdict_json
                 FROM notebook_entries
                 WHERE origin_type = ?1 AND origin_ref = ?2 AND turn_id = ?3 AND question_id = ?4",
                params![origin_type, origin_ref, turn_id, question_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;

        let mut is_correct = i64::from(input.is_correct);
        let mut result = input.result.trim().to_string();

        let keep_verdict = keep_images
            && existing
                .as_ref()
                .is_some_and(|(_, _, prev_ans, _)| prev_ans == &input.user_answer);
        if keep_verdict
            && let Some((prev_correct, prev_res, _, prev_verdict)) = existing.as_ref()
            && !prev_verdict.is_empty()
        {
            is_correct = *prev_correct;
            result = prev_res.clone();
        }
        if !ASSESSMENT_RESULTS.contains(&result.as_str()) {
            result = if is_correct != 0 {
                "correct".to_string()
            } else {
                "incorrect".to_string()
            };
        }

        let score_trend = match existing.as_ref().map(|(pc, _, _, _)| *pc != 0) {
            None => "new",
            Some(prev) if prev == (is_correct != 0) => "unchanged",
            Some(_) => {
                if is_correct != 0 {
                    "improved"
                } else {
                    "declined"
                }
            }
        };

        let resolved_on_insert = if result == "ungraded" {
            0i64
        } else if result == "voided" || is_correct != 0 {
            1i64
        } else {
            0i64
        };
        let options_json =
            serde_json::to_string(&input.options).unwrap_or_else(|_| "{}".to_string());
        let now = now_unix_secs();

        conn.execute(
            "INSERT INTO notebook_entries (
                session_id, origin_type, origin_ref, turn_id, question_id,
                question, question_type, options_json, correct_answer,
                explanation, difficulty, user_answer,
                user_answer_images_json, source, material_id,
                material_title, section_id, section_title, score_trend,
                assessment_type, result, mastery_path_id, knowledge_point_id,
                attempt_count, hints_used, confidence, response_time, quality,
                is_correct, resolved, bookmarked, followup_session_id,
                created_at, updated_at
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5,
                ?6, ?7, ?8, ?9,
                ?10, ?11, ?12,
                ?13, ?14, ?15,
                ?16, ?17, ?18, ?19,
                ?20, ?21, ?22, ?23,
                ?24, ?25, ?26, ?27, ?28,
                ?29, ?30, 0, '',
                ?31, ?32
             )
             ON CONFLICT(origin_type, origin_ref, turn_id, question_id) DO UPDATE SET
                session_id = excluded.session_id,
                question = excluded.question,
                question_type = excluded.question_type,
                options_json = excluded.options_json,
                correct_answer = excluded.correct_answer,
                explanation = excluded.explanation,
                difficulty = excluded.difficulty,
                user_answer = excluded.user_answer,
                user_answer_images_json = CASE
                    WHEN ?33 THEN notebook_entries.user_answer_images_json
                    ELSE excluded.user_answer_images_json
                END,
                ai_verdict_json = CASE
                    WHEN ?34 THEN notebook_entries.ai_verdict_json ELSE ''
                END,
                source = excluded.source,
                material_id = excluded.material_id,
                material_title = excluded.material_title,
                section_id = excluded.section_id,
                section_title = excluded.section_title,
                score_trend = excluded.score_trend,
                assessment_type = excluded.assessment_type,
                result = excluded.result,
                mastery_path_id = excluded.mastery_path_id,
                knowledge_point_id = excluded.knowledge_point_id,
                attempt_count = excluded.attempt_count,
                hints_used = excluded.hints_used,
                confidence = excluded.confidence,
                response_time = excluded.response_time,
                quality = excluded.quality,
                is_correct = excluded.is_correct,
                resolved = CASE
                    WHEN excluded.result = 'ungraded' THEN notebook_entries.resolved
                    WHEN excluded.result = 'voided' THEN 1
                    WHEN excluded.is_correct = 1 THEN 1
                    WHEN excluded.is_correct = 0 AND notebook_entries.is_correct = 1 THEN 0
                    ELSE notebook_entries.resolved
                END,
                updated_at = excluded.updated_at",
            params![
                nav_session,
                origin_type,
                origin_ref,
                turn_id,
                question_id,
                question,
                input.question_type,
                options_json,
                input.correct_answer,
                input.explanation,
                input.difficulty,
                input.user_answer,
                images_json.as_deref().unwrap_or("[]"),
                source,
                input.material_id,
                input.material_title,
                input.section_id,
                input.section_title,
                score_trend,
                input.assessment_type,
                result,
                input.mastery_path_id,
                input.knowledge_point_id,
                input.attempt_count.max(1),
                input.hints_used.max(0),
                input.confidence,
                input.response_time,
                input.quality,
                is_correct,
                resolved_on_insert,
                now,
                now,
                i64::from(keep_images),
                i64::from(keep_verdict),
            ],
        )?;

        self.find_notebook_entry_by_origin(origin_type, origin_ref, question_id, Some(turn_id))?
            .ok_or_else(|| StoreError::InvalidInput("Upsert failed".to_string()))
    }

    pub fn update_notebook_entry(
        &self,
        entry_id: i64,
        patch: &QuestionBankEntryPatch,
    ) -> Result<bool, StoreError> {
        let mut clauses: Vec<String> = Vec::new();
        let mut values: Vec<SqlValue> = Vec::new();

        let effective_result = patch.result.clone().or_else(|| {
            patch
                .is_correct
                .map(|c| if c { "correct" } else { "incorrect" }.to_string())
        });
        if let Some(ref res) = effective_result
            && !ASSESSMENT_RESULTS.contains(&res.as_str())
        {
            return Err(StoreError::InvalidInput(format!(
                "Unsupported assessment result: {res}"
            )));
        }

        if let Some(bm) = patch.bookmarked {
            clauses.push("bookmarked = ?".to_string());
            values.push(SqlValue::Integer(i64::from(bm)));
        }
        if let Some(ref fsid) = patch.followup_session_id {
            clauses.push("followup_session_id = ?".to_string());
            values.push(SqlValue::Text(fsid.clone()));
        }
        if let Some(ref judgment) = patch.ai_judgment {
            clauses.push("ai_judgment = ?".to_string());
            values.push(SqlValue::Text(judgment.clone()));
        }
        if let Some(ref verdict) = patch.ai_verdict {
            clauses.push("ai_verdict_json = ?".to_string());
            values.push(SqlValue::Text(
                serde_json::to_string(verdict).unwrap_or_else(|_| "{}".to_string()),
            ));
        }
        if let Some(ic) = patch.is_correct {
            clauses.push("is_correct = ?".to_string());
            values.push(SqlValue::Integer(i64::from(ic)));
        }
        if let Some(ref res) = effective_result {
            clauses.push("result = ?".to_string());
            values.push(SqlValue::Text(res.clone()));
        }
        if let Some(resolved) = patch.resolved {
            clauses.push("resolved = ?".to_string());
            values.push(SqlValue::Integer(i64::from(resolved)));
        } else if let Some(ic) = patch.is_correct {
            let res =
                effective_result
                    .as_deref()
                    .unwrap_or(if ic { "correct" } else { "incorrect" });
            clauses.push(
                "resolved = CASE WHEN ? = 'ungraded' THEN resolved WHEN ? = 1 THEN 1 \
                 WHEN is_correct = 1 THEN 0 ELSE resolved END"
                    .to_string(),
            );
            values.push(SqlValue::Text(res.to_string()));
            values.push(SqlValue::Integer(i64::from(ic)));
        }

        if clauses.is_empty() {
            return Ok(false);
        }
        clauses.push("updated_at = ?".to_string());
        values.push(SqlValue::Real(now_unix_secs()));
        values.push(SqlValue::Integer(entry_id));

        let sql = format!(
            "UPDATE notebook_entries SET {} WHERE id = ?",
            clauses.join(", ")
        );
        let conn = self.connect()?;
        let affected = conn.execute(&sql, params_from_iter(values))?;
        Ok(affected > 0)
    }

    pub fn delete_notebook_entry(&self, entry_id: i64) -> Result<bool, StoreError> {
        let conn = self.connect()?;
        let affected = conn.execute("DELETE FROM notebook_entries WHERE id = ?1", [entry_id])?;
        Ok(affected > 0)
    }

    pub fn add_entry_to_category(
        &self,
        entry_id: i64,
        category_id: i64,
    ) -> Result<bool, StoreError> {
        let conn = self.connect()?;
        match conn.execute(
            "INSERT OR IGNORE INTO notebook_entry_categories (entry_id, category_id) VALUES (?1, ?2)",
            params![entry_id, category_id],
        ) {
            Ok(_) => Ok(true),
            Err(rusqlite::Error::SqliteFailure(_, _)) => Ok(false),
            Err(e) => Err(StoreError::Sqlite(e)),
        }
    }

    pub fn remove_entry_from_category(
        &self,
        entry_id: i64,
        category_id: i64,
    ) -> Result<bool, StoreError> {
        let conn = self.connect()?;
        let affected = conn.execute(
            "DELETE FROM notebook_entry_categories WHERE entry_id = ?1 AND category_id = ?2",
            params![entry_id, category_id],
        )?;
        Ok(affected > 0)
    }

    pub fn link_entries_to_category(
        &self,
        entry_ids: &[i64],
        category_id: i64,
        link: bool,
    ) -> Result<usize, StoreError> {
        if entry_ids.is_empty() {
            return Ok(0);
        }
        let mut conn = self.connect()?;
        let cat_exists: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM notebook_categories WHERE id = ?1",
                [category_id],
                |r| r.get(0),
            )
            .optional()?;
        if cat_exists.is_none() {
            return Ok(0);
        }

        let placeholders = vec!["?"; entry_ids.len()].join(",");
        let known_sql = format!("SELECT id FROM notebook_entries WHERE id IN ({placeholders})");
        let known: Vec<i64> = {
            let mut stmt = conn.prepare(&known_sql)?;
            let params: Vec<SqlValue> = entry_ids.iter().map(|id| SqlValue::Integer(*id)).collect();
            let rows = stmt.query_map(params_from_iter(params), |r| r.get(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        if known.is_empty() {
            return Ok(0);
        }

        let tx = conn.transaction()?;
        let mut changed = 0usize;
        for eid in known {
            let n = if link {
                tx.execute(
                    "INSERT OR IGNORE INTO notebook_entry_categories (entry_id, category_id) VALUES (?1, ?2)",
                    params![eid, category_id],
                )?
            } else {
                tx.execute(
                    "DELETE FROM notebook_entry_categories WHERE entry_id = ?1 AND category_id = ?2",
                    params![eid, category_id],
                )?
            };
            changed += n;
        }
        tx.commit()?;
        Ok(changed)
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn roundtrips_question_bank_entries_categories_filters_and_stats() {
        let dir = tempdir().unwrap();
        let store = SqliteSessionStore::open(dir.path().join("chat_history.db")).unwrap();
        let sess = store
            .create_session(Some("sess_q1"), Some("Algebra Quiz"), None)
            .unwrap();

        let cat = store.create_question_category("Linear Algebra").unwrap();
        assert!(store.create_question_category("linear algebra").is_err());

        let e1 = store
            .upsert_notebook_entry(&QuestionBankUpsertInput {
                session_id: sess.id.clone(),
                origin_type: "conversation".to_string(),
                origin_ref: sess.id.clone(),
                turn_id: "t1".to_string(),
                question_id: "q_1".to_string(),
                question: "What is det(I)?".to_string(),
                correct_answer: "1".to_string(),
                user_answer: "0".to_string(),
                is_correct: false,
                material_id: "mat_1".to_string(),
                material_title: "Gilbert Strang Ch.1".to_string(),
                source: "deep_question".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(e1.score_trend, "new");
        assert!(!e1.is_correct);
        assert!(!e1.resolved);

        // Second upsert improving answer -> score_trend="improved", resolved=true
        let e1_up = store
            .upsert_notebook_entry(&QuestionBankUpsertInput {
                session_id: sess.id.clone(),
                origin_type: "conversation".to_string(),
                origin_ref: sess.id.clone(),
                turn_id: "t1".to_string(),
                question_id: "q_1".to_string(),
                question: "What is det(I)?".to_string(),
                correct_answer: "1".to_string(),
                user_answer: "1".to_string(),
                is_correct: true,
                material_id: "mat_1".to_string(),
                material_title: "Gilbert Strang Ch.1".to_string(),
                source: "deep_question".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(e1_up.id, e1.id);
        assert_eq!(e1_up.score_trend, "improved");
        assert!(e1_up.resolved);

        let changed = store
            .link_entries_to_category(&[e1.id], cat.id, true)
            .unwrap();
        assert_eq!(changed, 1);

        let listed = store
            .list_notebook_entries(&QuestionBankFilter {
                category_id: Some(cat.id),
                search: "det(I)".to_string(),
                limit: 20,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(listed.total, 1);
        assert_eq!(listed.items[0].categories.as_ref().unwrap().len(), 1);

        let stats = store.question_bank_stats().unwrap();
        assert_eq!(stats.total, 1);
        assert_eq!(stats.uncategorized, 0);

        let mats = store.list_question_bank_materials().unwrap();
        assert_eq!(mats.len(), 1);
        assert_eq!(mats[0].material_title, "Gilbert Strang Ch.1");
    }
}
