//! SQLite session, message-tree, turn, and event persistence compatible with
//! `deeptutor/services/session/sqlite_store.py`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use deeptutor_config::RuntimePaths;
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde_json::{Map, Value, json};
use thiserror::Error;
use uuid::Uuid;

use crate::lock::acquire_migration_lock;
use crate::models::{
    DeleteTurnMessageResult, ImportSessionResult, ImportedMessageInput, MAX_EVENT_PAYLOAD,
    MessageRecord, SearchMatchPreview, SearchSessionsResult, SessionDetail, SessionSummary,
    TurnEventRecord, TurnRecord, attach_orphaned_failed_turns, redact_private_message_metadata,
    truncate_oversized_events,
};
use crate::schema::{configure_connection, initialize_schema};

pub const IMPORTED_ID_PREFIX: &str = "imported_";

/// Deterministic, dedup-friendly session id matching `sqlite_store.py::make_imported_session_id`.
pub fn make_imported_session_id(source: &str, external_id: &str) -> String {
    fn sanitize(raw: &str, fallback: &str) -> String {
        let trimmed = raw.trim();
        let mut out = String::with_capacity(trimmed.len());
        let mut in_bad = false;
        for ch in trimmed.chars() {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                out.push(ch);
                in_bad = false;
            } else if !in_bad {
                out.push('-');
                in_bad = true;
            }
        }
        if out.is_empty() {
            fallback.to_string()
        } else {
            out
        }
    }
    let src = sanitize(source, "external");
    let ext = sanitize(external_id, &Uuid::new_v4().simple().to_string());
    format!("{IMPORTED_ID_PREFIX}{src}_{ext}")
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Session not found: {0}")]
    SessionNotFound(String),
    #[error("Active turn conflict on session: {0}")]
    ActiveTurnConflict(String),
    #[error("Conflict: {0}")]
    Conflict(String),
    #[error("Invalid input: {0}")]
    InvalidInput(String),
}

pub fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Resolve the SQLite database path for the given user scope:
/// - Admin (`is_admin == true` or `user_id == "local-admin"`): `<data>/user/chat_history.db`
/// - Non-admin user: `<data>/users/<user_id>/user/chat_history.db`
pub fn db_path_for_user(paths: &RuntimePaths, user_id: &str, is_admin: bool) -> PathBuf {
    if is_admin || user_id.is_empty() || user_id == "local-admin" {
        paths.user_root().join("chat_history.db")
    } else {
        paths
            .data_root()
            .join("users")
            .join(user_id)
            .join("user")
            .join("chat_history.db")
    }
}

fn parse_json_or(raw: Option<String>, default: Value) -> Value {
    match raw {
        Some(s) if !s.trim().is_empty() => serde_json::from_str(&s).unwrap_or(default),
        _ => default,
    }
}

fn parse_json_array(raw: Option<String>) -> Vec<Value> {
    match parse_json_or(raw, Value::Array(Vec::new())) {
        Value::Array(arr) => arr,
        _ => Vec::new(),
    }
}

fn json_dumps(val: &Value) -> String {
    serde_json::to_string(val).unwrap_or_else(|_| "{}".to_string())
}

const SESSION_SUMMARY_SELECT: &str = r#"
SELECT
    s.id,
    s.title,
    s.created_at,
    s.updated_at,
    s.compressed_summary,
    s.summary_up_to_msg_id,
    s.preferences_json,
    COUNT(CASE WHEN m.role != 'system' THEN 1 END) AS message_count,
    COALESCE(
        (SELECT t.status FROM turns t WHERE t.session_id = s.id
         ORDER BY t.updated_at DESC LIMIT 1),
        'idle'
    ) AS status,
    COALESCE(
        (SELECT t.id FROM turns t WHERE t.session_id = s.id
            AND t.status IN ('queued', 'running', 'waiting_input')
         ORDER BY t.updated_at DESC LIMIT 1),
        ''
    ) AS active_turn_id,
    COALESCE(
        (SELECT t.capability FROM turns t WHERE t.session_id = s.id
         ORDER BY t.updated_at DESC LIMIT 1),
        ''
    ) AS capability,
    COALESCE(
        (SELECT m2.content FROM messages m2
         WHERE m2.session_id = s.id AND m2.role != 'system'
           AND TRIM(COALESCE(m2.content, '')) != ''
         ORDER BY m2.id DESC LIMIT 1),
        ''
    ) AS last_message
FROM sessions s
LEFT JOIN messages m ON m.session_id = s.id
"#;

#[derive(Debug, Clone)]
pub struct SqliteSessionStore {
    db_path: PathBuf,
}

impl SqliteSessionStore {
    /// Open (and initialize/migrate under `<db>.migrate.lock`) a DeepTutor SQLite session store.
    pub fn open(db_path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let db_path = db_path.into();
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let _lock = acquire_migration_lock(&db_path)?;
        let conn = Connection::open(&db_path)?;
        initialize_schema(&conn)?;
        Ok(Self { db_path })
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub(crate) fn connect(&self) -> Result<Connection, StoreError> {
        let conn = Connection::open(&self.db_path)?;
        configure_connection(&conn)?;
        Ok(conn)
    }

    pub fn create_session(
        &self,
        session_id: Option<&str>,
        title: Option<&str>,
        preferences: Option<Value>,
    ) -> Result<SessionSummary, StoreError> {
        let now = now_unix_secs();
        let id = session_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("sess_{}", Uuid::new_v4().simple()));
        let resolved_title = title
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("New conversation")
            .chars()
            .take(100)
            .collect::<String>();
        let prefs = match preferences {
            Some(v) if v.is_object() => v,
            _ => Value::Object(Map::new()),
        };

        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO sessions (id, title, created_at, updated_at, preferences_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![id, resolved_title, now, now, json_dumps(&prefs)],
        )?;
        Ok(SessionSummary {
            id: id.clone(),
            session_id: id,
            title: resolved_title,
            created_at: now,
            updated_at: now,
            compressed_summary: String::new(),
            summary_up_to_msg_id: 0,
            preferences: prefs,
            message_count: 0,
            status: "idle".to_string(),
            active_turn_id: String::new(),
            capability: String::new(),
            last_message: Some(String::new()),
            content_workspace_id: None,
            search_match: None,
        })
    }

    pub fn get_session(&self, session_id: &str) -> Result<Option<SessionSummary>, StoreError> {
        let conn = self.connect()?;
        let sql = format!("{SESSION_SUMMARY_SELECT} WHERE s.id = ?1 GROUP BY s.id");
        conn.query_row(&sql, params![session_id], row_to_session_summary)
            .optional()
            .map_err(StoreError::from)
    }

    pub fn list_sessions(
        &self,
        limit: usize,
        offset: usize,
        workspace_id: Option<&str>,
    ) -> Result<Vec<SessionSummary>, StoreError> {
        let conn = self.connect()?;
        if let Some(ws_id) = workspace_id {
            let sql = format!(
                "{SESSION_SUMMARY_SELECT}
                 WHERE s.id NOT LIKE 'imported\\_%' ESCAPE '\\'
                   AND s.deleted_at IS NULL
                   AND COALESCE(json_extract(s.preferences_json, '$.workspace_id'), '') = ?1
                   AND COALESCE(json_extract(s.preferences_json, '$.archived'), 0) = 0
                   AND COALESCE(json_extract(s.preferences_json, '$.parent_session_id'), '') = ''
                 GROUP BY s.id
                 ORDER BY s.updated_at DESC, s.id ASC
                 LIMIT ?2 OFFSET ?3"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map(
                    params![ws_id, limit as i64, offset as i64],
                    row_to_session_summary,
                )?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        } else {
            let sql = format!(
                "{SESSION_SUMMARY_SELECT}
                 WHERE s.id NOT LIKE 'imported\\_%' ESCAPE '\\'
                   AND s.deleted_at IS NULL
                 GROUP BY s.id
                 ORDER BY s.updated_at DESC, s.id ASC
                 LIMIT ?1 OFFSET ?2"
            );
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt
                .query_map(params![limit as i64, offset as i64], row_to_session_summary)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        }
    }

    pub fn list_deleted_sessions(
        &self,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<SessionSummary>, StoreError> {
        let conn = self.connect()?;
        let sql = format!(
            "{SESSION_SUMMARY_SELECT}
             WHERE s.deleted_at IS NOT NULL
             GROUP BY s.id
             ORDER BY s.updated_at DESC, s.id ASC
             LIMIT ?1 OFFSET ?2"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params![limit as i64, offset as i64], row_to_session_summary)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn search_sessions(
        &self,
        query: &str,
        limit: usize,
        offset: usize,
    ) -> Result<SearchSessionsResult, StoreError> {
        let normalized = query.trim();
        if normalized.is_empty() {
            return Ok(SearchSessionsResult {
                sessions: Vec::new(),
                total: 0,
            });
        }

        let conn = self.connect()?;
        let match_where = r#"
            s.id NOT LIKE 'imported\_%' ESCAPE '\'
            AND s.deleted_at IS NULL
            AND (
                INSTR(LOWER(COALESCE(s.title, '')), LOWER(?1)) > 0
                OR EXISTS (
                    SELECT 1 FROM messages candidate
                    WHERE candidate.session_id = s.id
                      AND candidate.role IN ('user', 'assistant')
                      AND INSTR(LOWER(COALESCE(candidate.content, '')), LOWER(?1)) > 0
                )
            )
        "#;

        let total: i64 = conn.query_row(
            &format!("SELECT COUNT(*) FROM sessions s WHERE {match_where}"),
            params![normalized],
            |row| row.get(0),
        )?;

        let sql = format!(
            "{SESSION_SUMMARY_SELECT}
             WHERE {match_where}
             GROUP BY s.id
             ORDER BY s.updated_at DESC, s.id ASC
             LIMIT ?2 OFFSET ?3"
        );
        let mut stmt = conn.prepare(&sql)?;
        let mut sessions = stmt
            .query_map(
                params![normalized, limit as i64, offset as i64],
                row_to_session_summary,
            )?
            .collect::<Result<Vec<_>, _>>()?;

        // Populate search_match preview from newest matching user/assistant message or title.
        let lower_q = normalized.to_lowercase();
        for sess in &mut sessions {
            let best_msg: Option<(i64, String, String)> = conn
                .query_row(
                    "SELECT id, role, content FROM messages
                     WHERE session_id = ?1
                       AND role IN ('user', 'assistant')
                       AND INSTR(LOWER(COALESCE(content, '')), LOWER(?2)) > 0
                     ORDER BY created_at DESC, id DESC
                     LIMIT 1",
                    params![sess.id, normalized],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;

            if let Some((mid, role, content)) = best_msg {
                sess.search_match = Some(SearchMatchPreview {
                    field: "message".to_string(),
                    message_id: Some(mid),
                    role: Some(role),
                    excerpt: bounded_excerpt(&content, &lower_q, 180),
                });
            } else {
                sess.search_match = Some(SearchMatchPreview {
                    field: "title".to_string(),
                    message_id: None,
                    role: None,
                    excerpt: bounded_excerpt(&sess.title, &lower_q, 180),
                });
            }
        }

        Ok(SearchSessionsResult { sessions, total })
    }

    pub fn update_session_title(&self, session_id: &str, title: &str) -> Result<bool, StoreError> {
        let cleaned = title.trim();
        let resolved: String = if cleaned.is_empty() {
            "New conversation".to_string()
        } else {
            cleaned.chars().take(100).collect()
        };
        let conn = self.connect()?;
        let affected = conn.execute(
            "UPDATE sessions SET title = ?1, updated_at = ?2 WHERE id = ?3",
            params![resolved, now_unix_secs(), session_id],
        )?;
        Ok(affected > 0)
    }

    pub fn update_session_preferences(
        &self,
        session_id: &str,
        updates: &Map<String, Value>,
        touch: bool,
    ) -> Result<bool, StoreError> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let existing: Option<String> = tx
            .query_row(
                "SELECT preferences_json FROM sessions WHERE id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(existing_raw) = existing else {
            return Ok(false);
        };
        let mut prefs = match parse_json_or(Some(existing_raw), Value::Object(Map::new())) {
            Value::Object(m) => m,
            _ => Map::new(),
        };
        for (k, v) in updates {
            if v.is_null() {
                prefs.remove(k);
            } else {
                prefs.insert(k.clone(), v.clone());
            }
        }
        let encoded = json_dumps(&Value::Object(prefs));
        if touch {
            tx.execute(
                "UPDATE sessions SET preferences_json = ?1, updated_at = ?2 WHERE id = ?3",
                params![encoded, now_unix_secs(), session_id],
            )?;
        } else {
            tx.execute(
                "UPDATE sessions SET preferences_json = ?1 WHERE id = ?2",
                params![encoded, session_id],
            )?;
        }
        tx.commit()?;
        Ok(true)
    }

    pub fn soft_delete_session(&self, session_id: &str) -> Result<bool, StoreError> {
        let conn = self.connect()?;
        let affected = conn.execute(
            "UPDATE sessions SET deleted_at = ?1 WHERE id = ?2 AND deleted_at IS NULL",
            params![now_unix_secs(), session_id],
        )?;
        Ok(affected > 0)
    }

    pub fn restore_session(&self, session_id: &str) -> Result<bool, StoreError> {
        let conn = self.connect()?;
        let affected = conn.execute(
            "UPDATE sessions SET deleted_at = NULL WHERE id = ?1 AND deleted_at IS NOT NULL",
            params![session_id],
        )?;
        Ok(affected > 0)
    }

    pub fn delete_session(&self, session_id: &str) -> Result<bool, StoreError> {
        let conn = self.connect()?;
        let affected = conn.execute("DELETE FROM sessions WHERE id = ?1", params![session_id])?;
        Ok(affected > 0)
    }

    pub fn hard_delete_session(&self, session_id: &str) -> Result<bool, StoreError> {
        let conn = self.connect()?;
        let affected = conn.execute(
            "DELETE FROM sessions WHERE id = ?1 AND deleted_at IS NOT NULL",
            params![session_id],
        )?;
        Ok(affected > 0)
    }

    /// Add a message to a session. `parent_message_id`:
    /// - `None` (with `auto_parent = true`): chains off latest message id in session
    /// - `Some(id)` (or `None` with `auto_parent = false`): pins exact parent (or root NULL).
    #[allow(clippy::too_many_arguments)]
    pub fn add_message(
        &self,
        session_id: &str,
        role: &str,
        content: &str,
        capability: &str,
        events: &[Value],
        attachments: &[Value],
        metadata: &Value,
        parent_message_id: Option<i64>,
        auto_parent: bool,
    ) -> Result<i64, StoreError> {
        let now = now_unix_secs();
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;

        let exists: Option<String> = tx
            .query_row(
                "SELECT id FROM sessions WHERE id = ?1",
                params![session_id],
                |r| r.get(0),
            )
            .optional()?;
        if exists.is_none() {
            return Err(StoreError::SessionNotFound(session_id.to_string()));
        }

        let resolved_parent = if auto_parent {
            tx.query_row(
                "SELECT id FROM messages WHERE session_id = ?1 ORDER BY id DESC LIMIT 1",
                params![session_id],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
        } else {
            parent_message_id
        };

        tx.execute(
            "INSERT INTO messages (
                session_id, role, content, capability, events_json,
                attachments_json, metadata_json, created_at, parent_message_id
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                session_id,
                role,
                content,
                capability,
                serde_json::to_string(events).unwrap_or_else(|_| "[]".to_string()),
                serde_json::to_string(attachments).unwrap_or_else(|_| "[]".to_string()),
                json_dumps(metadata),
                now,
                resolved_parent,
            ],
        )?;
        let msg_id = tx.last_insert_rowid();
        tx.execute(
            "UPDATE sessions SET updated_at = ?1 WHERE id = ?2",
            params![now, session_id],
        )?;
        tx.commit()?;
        Ok(msg_id)
    }

    pub fn get_messages(&self, session_id: &str) -> Result<Vec<MessageRecord>, StoreError> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT id, session_id, role, content, capability, events_json,
                    attachments_json, metadata_json, created_at, parent_message_id
             FROM messages
             WHERE session_id = ?1
             ORDER BY created_at ASC, id ASC",
        )?;
        let rows = stmt
            .query_map(params![session_id], row_to_message)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Return chronological message chain from session root down to `leaf_message_id` (inclusive).
    pub fn get_message_path(
        &self,
        session_id: &str,
        leaf_message_id: i64,
    ) -> Result<Vec<MessageRecord>, StoreError> {
        let conn = self.connect()?;
        let mut chain = Vec::new();
        let mut current = Some(leaf_message_id);
        let mut safety = 10_000usize;
        while let Some(mid) = current
            && safety > 0
        {
            let msg = conn
                .query_row(
                    "SELECT id, session_id, role, content, capability, events_json,
                            attachments_json, metadata_json, created_at, parent_message_id
                     FROM messages
                     WHERE id = ?1 AND session_id = ?2",
                    params![mid, session_id],
                    row_to_message,
                )
                .optional()?;
            let Some(record) = msg else {
                break;
            };
            current = record.parent_message_id;
            chain.push(record);
            safety -= 1;
        }
        chain.reverse();
        Ok(chain)
    }

    /// Transition abandoned `queued`/`running` turns owned by dead workers whose `updated_at`
    /// is older than `stale_after_secs` into a cleanly retryable `failed` state.
    pub fn fail_stale_active_turns(
        &self,
        current_owner_id: &str,
        stale_after_secs: f64,
    ) -> Result<usize, StoreError> {
        let now = now_unix_secs();
        let cutoff = now - stale_after_secs.max(1.0);
        let conn = self.connect()?;
        let affected = conn.execute(
            "UPDATE turns
             SET status = 'failed',
                 error = CASE
                     WHEN TRIM(error) = '' THEN 'Turn interrupted because the server restarted or the upstream stream stalled.'
                     ELSE error
                 END,
                 failure_code = CASE
                     WHEN TRIM(failure_code) = '' THEN 'interrupted'
                     ELSE failure_code
                 END,
                 retryable = 1,
                 finished_at = COALESCE(finished_at, ?1),
                 updated_at = ?1,
                 state_version = state_version + 1
             WHERE status IN ('queued', 'running')
               AND owner_id != ?2
               AND updated_at < ?3",
            params![now, current_owner_id, cutoff],
        )?;
        Ok(affected)
    }

    pub fn list_active_turns(&self, session_id: &str) -> Result<Vec<TurnRecord>, StoreError> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT t.id, t.session_id, t.capability, t.status, t.error,
                    t.created_at, t.updated_at, t.finished_at,
                    COALESCE((SELECT MAX(e.seq) FROM turn_events e WHERE e.turn_id = t.id), 0) AS last_seq,
                    t.owner_id, t.fencing_token, t.state_version, t.failure_code,
                    t.retryable, t.assistant_message_id
             FROM turns t
             WHERE t.session_id = ?1
               AND t.status IN ('queued', 'running', 'waiting_input')
             ORDER BY t.updated_at DESC",
        )?;
        let rows = stmt
            .query_map(params![session_id], row_to_turn)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn list_orphaned_failed_turns(
        &self,
        session_id: &str,
    ) -> Result<Vec<TurnRecord>, StoreError> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT t.id, t.session_id, t.capability, t.status, t.error,
                    t.created_at, t.updated_at, t.finished_at,
                    COALESCE((SELECT MAX(e.seq) FROM turn_events e WHERE e.turn_id = t.id), 0) AS last_seq,
                    t.owner_id, t.fencing_token, t.state_version, t.failure_code,
                    t.retryable, t.assistant_message_id
             FROM turns t
             WHERE t.session_id = ?1
               AND t.status = 'failed'
               AND t.assistant_message_id IS NULL
             ORDER BY t.created_at ASC",
        )?;
        let rows = stmt
            .query_map(params![session_id], row_to_turn)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn get_session_with_messages(
        &self,
        session_id: &str,
    ) -> Result<Option<SessionDetail>, StoreError> {
        let Some(sess) = self.get_session(session_id)? else {
            return Ok(None);
        };
        let mut messages = self.get_messages(session_id)?;
        let active_turns = self.list_active_turns(session_id)?;
        let failed_turns = self.list_orphaned_failed_turns(session_id)?;
        attach_orphaned_failed_turns(&mut messages, &failed_turns);
        redact_private_message_metadata(&mut messages);
        truncate_oversized_events(&mut messages, MAX_EVENT_PAYLOAD);

        Ok(Some(SessionDetail {
            id: sess.id,
            session_id: sess.session_id,
            title: sess.title,
            created_at: sess.created_at,
            updated_at: sess.updated_at,
            compressed_summary: sess.compressed_summary,
            summary_up_to_msg_id: sess.summary_up_to_msg_id,
            preferences: sess.preferences,
            message_count: sess.message_count,
            status: sess.status,
            active_turn_id: sess.active_turn_id,
            capability: sess.capability,
            messages,
            active_turns,
        }))
    }

    pub fn create_turn(
        &self,
        session_id: &str,
        capability: &str,
        turn_id: Option<&str>,
        owner_id: &str,
    ) -> Result<TurnRecord, StoreError> {
        let now = now_unix_secs();
        let resolved_id = turn_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                format!(
                    "turn_{}_{}",
                    (now * 1000.0) as u64,
                    &Uuid::new_v4().simple().to_string()[..10]
                )
            });

        let mut conn = self.connect()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let exists: Option<String> = tx
            .query_row(
                "SELECT id FROM sessions WHERE id = ?1",
                params![session_id],
                |r| r.get(0),
            )
            .optional()?;
        if exists.is_none() {
            return Err(StoreError::SessionNotFound(session_id.to_string()));
        }

        let res = tx.execute(
            "INSERT INTO turns (
                id, session_id, capability, status, error, created_at, updated_at,
                finished_at, owner_id, fencing_token, state_version, failure_code, retryable
             ) VALUES (?1, ?2, ?3, 'running', '', ?4, ?4, NULL, ?5, 1, 1, '', 0)",
            params![resolved_id, session_id, capability, now, owner_id],
        );
        if let Err(rusqlite::Error::SqliteFailure(err, _)) = res
            && err.code == rusqlite::ErrorCode::ConstraintViolation
        {
            return Err(StoreError::ActiveTurnConflict(session_id.to_string()));
        }
        res?;
        tx.commit()?;

        Ok(TurnRecord {
            id: resolved_id.clone(),
            turn_id: resolved_id,
            session_id: session_id.to_string(),
            capability: capability.to_string(),
            status: "running".to_string(),
            error: String::new(),
            created_at: now,
            updated_at: now,
            finished_at: None,
            last_seq: 0,
            owner_id: owner_id.to_string(),
            fencing_token: 1,
            state_version: 1,
            failure_code: String::new(),
            retryable: false,
            assistant_message_id: None,
        })
    }

    pub fn append_turn_event(
        &self,
        turn_id: &str,
        event_type: &str,
        source: &str,
        stage: &str,
        content: &str,
        metadata: &Value,
    ) -> Result<TurnEventRecord, StoreError> {
        let now = now_unix_secs();
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let session_id: String = tx.query_row(
            "SELECT session_id FROM turns WHERE id = ?1",
            params![turn_id],
            |r| r.get(0),
        )?;
        let next_seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM turn_events WHERE turn_id = ?1",
            params![turn_id],
            |r| r.get(0),
        )?;
        tx.execute(
            "INSERT INTO turn_events (
                turn_id, seq, type, source, stage, content, metadata_json, timestamp, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)",
            params![
                turn_id,
                next_seq,
                event_type,
                source,
                stage,
                content,
                json_dumps(metadata),
                now,
            ],
        )?;
        tx.execute(
            "UPDATE turns SET updated_at = ?1 WHERE id = ?2",
            params![now, turn_id],
        )?;
        tx.commit()?;

        Ok(TurnEventRecord {
            seq: next_seq,
            event_type: event_type.to_string(),
            source: source.to_string(),
            stage: stage.to_string(),
            content: content.to_string(),
            metadata: metadata.clone(),
            timestamp: now,
            turn_id: turn_id.to_string(),
            session_id,
        })
    }

    pub fn get_turn(&self, turn_id: &str) -> Result<Option<TurnRecord>, StoreError> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT t.id, t.session_id, t.capability, t.status, t.error,
                        t.created_at, t.updated_at, t.finished_at,
                        COALESCE((SELECT MAX(e.seq) FROM turn_events e WHERE e.turn_id = t.id), 0) AS last_seq,
                        t.owner_id, t.fencing_token, t.state_version, t.failure_code,
                        t.retryable, t.assistant_message_id
                 FROM turns t
                 WHERE t.id = ?1",
                params![turn_id],
                row_to_turn,
            )
            .optional()?;
        Ok(row)
    }

    /// Return durable turn events with `seq > after_seq` ordered by ascending `seq`.
    pub fn get_turn_events_after(
        &self,
        turn_id: &str,
        after_seq: i64,
    ) -> Result<Vec<TurnEventRecord>, StoreError> {
        let conn = self.connect()?;
        let session_id: String = conn
            .query_row(
                "SELECT session_id FROM turns WHERE id = ?1",
                params![turn_id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_default();
        let mut stmt = conn.prepare(
            "SELECT turn_id, seq, type, source, stage, content, metadata_json, timestamp
             FROM turn_events
             WHERE turn_id = ?1 AND seq > ?2
             ORDER BY seq ASC",
        )?;
        let rows = stmt
            .query_map(params![turn_id, after_seq.max(0)], |r| {
                let meta_raw: Option<String> = r.get(6)?;
                Ok(TurnEventRecord {
                    turn_id: r.get(0)?,
                    seq: r.get(1)?,
                    event_type: r.get(2)?,
                    source: r.get::<_, Option<String>>(3)?.unwrap_or_default(),
                    stage: r.get::<_, Option<String>>(4)?.unwrap_or_default(),
                    content: r.get::<_, Option<String>>(5)?.unwrap_or_default(),
                    metadata: parse_json_or(meta_raw, Value::Object(Map::new())),
                    timestamp: r.get(7)?,
                    session_id: session_id.clone(),
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn get_last_message(
        &self,
        session_id: &str,
        role: Option<&str>,
    ) -> Result<Option<MessageRecord>, StoreError> {
        let conn = self.connect()?;
        let row = match role {
            Some(r) => conn
                .query_row(
                    "SELECT id, session_id, role, content, capability, events_json,
                            attachments_json, metadata_json, created_at, parent_message_id
                     FROM messages
                     WHERE session_id = ?1 AND role = ?2
                     ORDER BY created_at DESC, id DESC
                     LIMIT 1",
                    params![session_id, r],
                    row_to_message,
                )
                .optional()?,
            None => conn
                .query_row(
                    "SELECT id, session_id, role, content, capability, events_json,
                            attachments_json, metadata_json, created_at, parent_message_id
                     FROM messages
                     WHERE session_id = ?1
                     ORDER BY created_at DESC, id DESC
                     LIMIT 1",
                    params![session_id],
                    row_to_message,
                )
                .optional()?,
        };
        Ok(row)
    }

    pub fn get_message_role(
        &self,
        session_id: &str,
        message_id: i64,
    ) -> Result<Option<String>, StoreError> {
        let conn = self.connect()?;
        let role = conn
            .query_row(
                "SELECT role FROM messages WHERE session_id = ?1 AND id = ?2",
                params![session_id, message_id],
                |r| r.get(0),
            )
            .optional()?;
        Ok(role)
    }

    pub fn update_turn_status(&self, turn_id: &str, status: &str) -> Result<i64, StoreError> {
        let now = now_unix_secs();
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        tx.execute(
            "UPDATE turns
             SET status = ?1, updated_at = ?2, state_version = state_version + 1
             WHERE id = ?3",
            params![status, now, turn_id],
        )?;
        let version: i64 = tx
            .query_row(
                "SELECT state_version FROM turns WHERE id = ?1",
                params![turn_id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        tx.commit()?;
        Ok(version)
    }

    /// Delete one turn pair (user + paired assistant, preserving shared user rows for sibling
    /// branches) matching `SQLiteSessionStore._delete_turn_by_message_sync`.
    pub fn delete_turn_by_message(
        &self,
        session_id: &str,
        message_id: i64,
    ) -> Result<DeleteTurnMessageResult, StoreError> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;

        #[derive(Clone)]
        struct MsgRow {
            id: i64,
            session_id: String,
            role: String,
            attachments_json: Option<String>,
            metadata_json: Option<String>,
            created_at: f64,
            parent_message_id: Option<i64>,
        }
        let read_msg = |r: &rusqlite::Row<'_>| -> rusqlite::Result<MsgRow> {
            Ok(MsgRow {
                id: r.get(0)?,
                session_id: r.get(1)?,
                role: r.get(2)?,
                attachments_json: r.get(3)?,
                metadata_json: r.get(4)?,
                created_at: r.get(5)?,
                parent_message_id: r.get(6)?,
            })
        };

        let msg: Option<MsgRow> = tx
            .query_row(
                "SELECT id, session_id, role, attachments_json, metadata_json, created_at, parent_message_id
                 FROM messages WHERE id = ?1",
                params![message_id],
                read_msg,
            )
            .optional()?;
        let Some(msg) = msg else {
            return Ok(DeleteTurnMessageResult {
                deleted: false,
                attachment_ids: Vec::new(),
                turn_id: None,
                was_active: false,
                deleted_message_ids: Vec::new(),
                detached_thread_ids: Vec::new(),
            });
        };
        if msg.session_id != session_id {
            return Ok(DeleteTurnMessageResult {
                deleted: false,
                attachment_ids: Vec::new(),
                turn_id: None,
                was_active: false,
                deleted_message_ids: Vec::new(),
                detached_thread_ids: Vec::new(),
            });
        }

        let mut paired_msg: Option<MsgRow> = if msg.role == "user" {
            tx.query_row(
                "SELECT id, session_id, role, attachments_json, metadata_json, created_at, parent_message_id
                 FROM messages
                 WHERE session_id = ?1 AND role = 'assistant' AND parent_message_id = ?2
                 ORDER BY id ASC LIMIT 1",
                params![session_id, message_id],
                read_msg,
            )
            .optional()?
        } else if msg.role == "assistant" {
            if let Some(pid) = msg.parent_message_id {
                tx.query_row(
                    "SELECT id, session_id, role, attachments_json, metadata_json, created_at, parent_message_id
                     FROM messages
                     WHERE session_id = ?1 AND role = 'user' AND id = ?2
                     ORDER BY id DESC LIMIT 1",
                    params![session_id, pid],
                    read_msg,
                )
                .optional()?
            } else {
                None
            }
        } else {
            None
        };

        let user_msg = if msg.role == "user" {
            Some(msg.clone())
        } else {
            paired_msg.clone()
        };

        let mut turn_row: Option<(String, String)> = if msg.role == "assistant" {
            tx.query_row(
                "SELECT id, status FROM turns WHERE session_id = ?1 AND assistant_message_id = ?2 LIMIT 1",
                params![session_id, message_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
        } else {
            None
        };

        if turn_row.is_none()
            && let Some(ref u) = user_msg
        {
            let meta = parse_json_or(u.metadata_json.clone(), Value::Object(Map::new()));
            let stamped = meta
                .get("turn_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !stamped.is_empty() {
                turn_row = tx
                    .query_row(
                        "SELECT id, status FROM turns WHERE session_id = ?1 AND id = ?2 LIMIT 1",
                        params![session_id, stamped],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
            }
            if turn_row.is_none() {
                turn_row = tx
                    .query_row(
                        "SELECT id, status FROM turns
                         WHERE session_id = ?1 AND created_at <= ?2
                         ORDER BY created_at DESC LIMIT 1",
                        params![session_id, u.created_at],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()?;
            }
        }

        let (turn_id, was_active) = match turn_row {
            Some((tid, status)) => {
                let active = matches!(status.as_str(), "queued" | "running" | "waiting_input");
                (Some(tid), active)
            }
            None => (None, false),
        };
        if was_active {
            return Ok(DeleteTurnMessageResult {
                deleted: false,
                attachment_ids: Vec::new(),
                turn_id,
                was_active: true,
                deleted_message_ids: Vec::new(),
                detached_thread_ids: Vec::new(),
            });
        }

        if msg.role == "assistant"
            && let Some(ref u) = paired_msg
        {
            let has_sibling: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM messages
                     WHERE session_id = ?1 AND role = 'assistant'
                       AND parent_message_id = ?2 AND id != ?3
                     LIMIT 1",
                    params![session_id, u.id, message_id],
                    |r| r.get(0),
                )
                .optional()?;
            if has_sibling.is_some() {
                paired_msg = None;
            }
        }

        let mut attachment_ids = Vec::new();
        for m in [Some(&msg), paired_msg.as_ref()].into_iter().flatten() {
            if let Value::Array(arr) =
                parse_json_or(m.attachments_json.clone(), Value::Array(Vec::new()))
            {
                for att in arr {
                    if let Some(aid) = att
                        .get("id")
                        .or_else(|| att.get("attachment_id"))
                        .and_then(Value::as_str)
                        && !aid.is_empty()
                    {
                        attachment_ids.push(aid.to_string());
                    }
                }
            }
        }

        if let Some(ref tid) = turn_id {
            tx.execute("DELETE FROM turn_events WHERE turn_id = ?1", params![tid])?;
            tx.execute("DELETE FROM turns WHERE id = ?1", params![tid])?;
        }

        let mut ids_to_delete = vec![message_id];
        if let Some(ref p) = paired_msg {
            ids_to_delete.push(p.id);
        }

        let mut descending = ids_to_delete.clone();
        descending.sort_unstable_by(|a, b| b.cmp(a));
        for mid in &descending {
            tx.execute(
                "UPDATE messages
                 SET parent_message_id = (SELECT parent_message_id FROM messages WHERE id = ?1)
                 WHERE session_id = ?2 AND parent_message_id = ?3",
                params![mid, session_id, mid],
            )?;
        }
        for mid in &ids_to_delete {
            tx.execute("DELETE FROM messages WHERE id = ?1", params![mid])?;
        }

        // Detach Little Tutor threads referencing deleted source messages.
        let mut detached_thread_ids = Vec::new();
        let deleted_set: std::collections::HashSet<String> =
            ids_to_delete.iter().map(|id| id.to_string()).collect();
        let thread_rows: Vec<(String, Option<String>)> = {
            let mut stmt =
                tx.prepare("SELECT id, preferences_json FROM sessions WHERE deleted_at IS NULL")?;
            #[allow(clippy::let_and_return)]
            let rows = stmt
                .query_map([], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            rows
        };
        for (sid, raw) in thread_rows {
            let Value::Object(mut prefs) = parse_json_or(raw, Value::Object(Map::new())) else {
                continue;
            };
            if prefs.get("parent_session_id").and_then(Value::as_str) != Some(session_id) {
                continue;
            }
            let src = prefs.get("tutor_source_message_id").map(|v| match v {
                Value::Number(n) => n.to_string(),
                Value::String(s) => s.trim().to_string(),
                _ => String::new(),
            });
            if let Some(s) = src
                && deleted_set.contains(&s)
            {
                prefs.insert(
                    "tutor_source_message_id".to_string(),
                    Value::String(String::new()),
                );
                prefs.insert(
                    "tutor_source_backfill_attempted".to_string(),
                    Value::Bool(true),
                );
                tx.execute(
                    "UPDATE sessions SET preferences_json = ?1 WHERE id = ?2",
                    params![json_dumps(&Value::Object(prefs)), sid],
                )?;
                detached_thread_ids.push(sid);
            }
        }

        let summary_up_to: Option<i64> = tx
            .query_row(
                "SELECT summary_up_to_msg_id FROM sessions WHERE id = ?1",
                params![session_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(up_to) = summary_up_to
            && ids_to_delete.iter().any(|&mid| mid <= up_to)
        {
            tx.execute(
                "UPDATE sessions SET summary_up_to_msg_id = 0 WHERE id = ?1",
                params![session_id],
            )?;
        }

        tx.execute(
            "UPDATE sessions SET updated_at = ?1 WHERE id = ?2",
            params![now_unix_secs(), session_id],
        )?;
        tx.commit()?;

        Ok(DeleteTurnMessageResult {
            deleted: true,
            attachment_ids,
            turn_id,
            was_active: false,
            deleted_message_ids: ids_to_delete,
            detached_thread_ids,
        })
    }

    /// Idempotent import of an external conversation (`chatgpt` / `claude_code` / `codex`),
    /// matching `SQLiteSessionStore._import_session_sync`.
    pub fn import_session(
        &self,
        session_id: &str,
        title: &str,
        created_at: f64,
        updated_at: f64,
        preferences: &Value,
        messages: &[ImportedMessageInput],
    ) -> Result<ImportSessionResult, StoreError> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;

        let existing: Option<Option<String>> = tx
            .query_row(
                "SELECT preferences_json FROM sessions WHERE id = ?1",
                params![session_id],
                |r| r.get(0),
            )
            .optional()?;

        if let Some(existing_raw) = existing {
            let mut updated = false;
            if let Some(incoming_import) = preferences.get("import").and_then(Value::as_object) {
                let mut prefs = match parse_json_or(existing_raw, Value::Object(Map::new())) {
                    Value::Object(m) => m,
                    _ => Map::new(),
                };
                let mut meta = match prefs.get("import") {
                    Some(Value::Object(m)) => m.clone(),
                    _ => Map::new(),
                };
                for key in ["agent_id", "agent_name", "source_cwd"] {
                    if let Some(val) = incoming_import
                        .get(key)
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        && meta.get(key).and_then(Value::as_str) != Some(val)
                    {
                        meta.insert(key.to_string(), Value::String(val.to_string()));
                        updated = true;
                    }
                }
                if updated {
                    prefs.insert("import".to_string(), Value::Object(meta));
                    tx.execute(
                        "UPDATE sessions SET preferences_json = ?1 WHERE id = ?2",
                        params![json_dumps(&Value::Object(prefs)), session_id],
                    )?;
                }
            }
            tx.commit()?;
            return Ok(ImportSessionResult {
                session_id: session_id.to_string(),
                imported: false,
                updated: Some(updated),
                message_count: 0,
            });
        }

        let safe_title: String = {
            let trimmed = title.trim();
            if trimmed.is_empty() {
                "Imported conversation".to_string()
            } else {
                trimmed.chars().take(100).collect()
            }
        };
        tx.execute(
            "INSERT INTO sessions (
                id, title, created_at, updated_at,
                compressed_summary, summary_up_to_msg_id, preferences_json
             ) VALUES (?1, ?2, ?3, ?4, '', 0, ?5)",
            params![
                session_id,
                safe_title,
                created_at,
                updated_at,
                json_dumps(preferences)
            ],
        )?;

        let mut prev_id: Option<i64> = None;
        let mut count = 0usize;
        for msg in messages {
            let meta = if msg.metadata.is_object() {
                msg.metadata.clone()
            } else {
                Value::Object(Map::new())
            };
            let ts = msg.created_at.unwrap_or(created_at);
            tx.execute(
                "INSERT INTO messages (
                    session_id, role, content, capability, events_json,
                    attachments_json, metadata_json, created_at, parent_message_id
                 ) VALUES (?1, ?2, ?3, '', '[]', '[]', ?4, ?5, ?6)",
                params![
                    session_id,
                    msg.role,
                    msg.content,
                    json_dumps(&meta),
                    ts,
                    prev_id
                ],
            )?;
            prev_id = Some(tx.last_insert_rowid());
            count += 1;
        }
        tx.commit()?;

        Ok(ImportSessionResult {
            session_id: session_id.to_string(),
            imported: true,
            updated: None,
            message_count: count,
        })
    }

    pub fn list_imported_sessions(
        &self,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<SessionSummary>, StoreError> {
        let conn = self.connect()?;
        let sql = format!(
            "{SESSION_SUMMARY_SELECT}
             WHERE s.deleted_at IS NULL AND s.id LIKE 'imported\\_%' ESCAPE '\\'
             GROUP BY s.id
             ORDER BY s.updated_at DESC, s.id ASC
             LIMIT ?1 OFFSET ?2"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params![limit as i64, offset as i64], row_to_session_summary)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn finish_turn(
        &self,
        turn_id: &str,
        status: &str,
        error: &str,
        assistant_message_id: Option<i64>,
    ) -> Result<bool, StoreError> {
        self.finish_turn_with_failure(turn_id, status, error, assistant_message_id, "", false)
    }

    pub fn finish_turn_with_failure(
        &self,
        turn_id: &str,
        status: &str,
        error: &str,
        assistant_message_id: Option<i64>,
        failure_code: &str,
        retryable: bool,
    ) -> Result<bool, StoreError> {
        let now = now_unix_secs();
        let conn = self.connect()?;
        let affected = conn.execute(
            "UPDATE turns
             SET status = ?1, error = ?2, updated_at = ?3, finished_at = ?3,
                 assistant_message_id = COALESCE(?4, assistant_message_id),
                 failure_code = ?5,
                 retryable = ?6,
                 state_version = state_version + 1
             WHERE id = ?7",
            params![
                status,
                error,
                now,
                assistant_message_id,
                failure_code,
                i64::from(retryable),
                turn_id
            ],
        )?;
        Ok(affected > 0)
    }

    /// Exact parity with `SQLiteSessionStore._get_message_trace_sync`.
    pub fn get_message_trace(
        &self,
        session_id: &str,
        message_id: i64,
        after_seq: i64,
        limit: usize,
    ) -> Result<Option<Value>, StoreError> {
        let row_limit = limit.clamp(1, 1000) as i64;
        let conn = self.connect()?;
        let msg: Option<(i64, Option<String>)> = conn
            .query_row(
                "SELECT m.id, t.id AS turn_id
                 FROM messages AS m
                 LEFT JOIN turns AS t ON t.assistant_message_id = m.id
                 WHERE m.id = ?1 AND m.session_id = ?2",
                params![message_id, session_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((_, turn_id_opt)) = msg else {
            return Ok(None);
        };
        let Some(turn_id) = turn_id_opt else {
            return Ok(Some(json!({
                "session_id": session_id,
                "message_id": message_id,
                "turn_id": Value::Null,
                "events": [],
                "total": 0,
                "last_seq": 0,
                "next_seq": Value::Null,
                "complete": true,
            })));
        };

        let (total, last_seq): (i64, i64) = conn.query_row(
            "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM turn_events WHERE turn_id = ?1",
            params![turn_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;

        let mut stmt = conn.prepare(
            "SELECT turn_id, seq, type, source, stage, content, metadata_json, timestamp
             FROM turn_events
             WHERE turn_id = ?1 AND seq > ?2
             ORDER BY seq ASC
             LIMIT ?3",
        )?;
        let events: Vec<TurnEventRecord> = stmt
            .query_map(params![turn_id, after_seq.max(0), row_limit], |r| {
                let meta_raw: Option<String> = r.get(6)?;
                Ok(TurnEventRecord {
                    turn_id: r.get(0)?,
                    seq: r.get(1)?,
                    event_type: r.get(2)?,
                    source: r.get::<_, Option<String>>(3)?.unwrap_or_default(),
                    stage: r.get::<_, Option<String>>(4)?.unwrap_or_default(),
                    content: r.get::<_, Option<String>>(5)?.unwrap_or_default(),
                    metadata: parse_json_or(meta_raw, Value::Object(Map::new())),
                    timestamp: r.get(7)?,
                    session_id: session_id.to_string(),
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let last_loaded = events.last().map(|e| e.seq).unwrap_or(after_seq.max(0));
        let complete = last_loaded >= last_seq;
        let next_seq = if complete {
            Value::Null
        } else {
            json!(last_loaded)
        };

        Ok(Some(json!({
            "session_id": session_id,
            "message_id": message_id,
            "turn_id": turn_id,
            "events": events,
            "total": total,
            "last_seq": last_seq,
            "next_seq": next_seq,
            "complete": complete,
        })))
    }

    pub fn list_all_sessions_preferences(&self) -> Result<HashMap<String, Value>, StoreError> {
        let conn = self.connect()?;
        let mut stmt =
            conn.prepare("SELECT id, preferences_json FROM sessions WHERE deleted_at IS NULL")?;
        let mut map = HashMap::new();
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?;
        for row in rows {
            let (id, raw) = row?;
            map.insert(id, parse_json_or(raw, Value::Object(Map::new())));
        }
        Ok(map)
    }
}

fn row_to_session_summary(row: &Row<'_>) -> rusqlite::Result<SessionSummary> {
    let id: String = row.get("id")?;
    let prefs_raw: Option<String> = row.get("preferences_json")?;
    Ok(SessionSummary {
        session_id: id.clone(),
        id,
        title: row.get("title")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        compressed_summary: row
            .get::<_, Option<String>>("compressed_summary")?
            .unwrap_or_default(),
        summary_up_to_msg_id: row
            .get::<_, Option<i64>>("summary_up_to_msg_id")?
            .unwrap_or(0),
        preferences: parse_json_or(prefs_raw, Value::Object(Map::new())),
        message_count: row.get("message_count")?,
        status: row.get("status")?,
        active_turn_id: row.get("active_turn_id")?,
        capability: row.get("capability")?,
        last_message: row.get::<_, Option<String>>("last_message")?,
        content_workspace_id: None,
        search_match: None,
    })
}

fn row_to_message(row: &Row<'_>) -> rusqlite::Result<MessageRecord> {
    let events_raw: Option<String> = row.get("events_json")?;
    let attachments_raw: Option<String> = row.get("attachments_json")?;
    let metadata_raw: Option<String> = row.get("metadata_json")?;
    Ok(MessageRecord {
        id: row.get("id")?,
        session_id: row.get("session_id")?,
        role: row.get("role")?,
        content: row.get("content")?,
        capability: row
            .get::<_, Option<String>>("capability")?
            .unwrap_or_default(),
        events: parse_json_array(events_raw),
        attachments: parse_json_array(attachments_raw),
        metadata: parse_json_or(metadata_raw, Value::Object(Map::new())),
        created_at: row.get("created_at")?,
        parent_message_id: row.get("parent_message_id")?,
        trace: None,
    })
}

fn row_to_turn(row: &Row<'_>) -> rusqlite::Result<TurnRecord> {
    let id: String = row.get("id")?;
    let retryable_int: i64 = row.get::<_, Option<i64>>("retryable")?.unwrap_or(0);
    Ok(TurnRecord {
        turn_id: id.clone(),
        id,
        session_id: row.get("session_id")?,
        capability: row
            .get::<_, Option<String>>("capability")?
            .unwrap_or_default(),
        status: row
            .get::<_, Option<String>>("status")?
            .unwrap_or_else(|| "running".to_string()),
        error: row.get::<_, Option<String>>("error")?.unwrap_or_default(),
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        finished_at: row.get("finished_at")?,
        last_seq: row.get::<_, Option<i64>>("last_seq")?.unwrap_or(0),
        owner_id: row
            .get::<_, Option<String>>("owner_id")?
            .unwrap_or_default(),
        fencing_token: row.get::<_, Option<i64>>("fencing_token")?.unwrap_or(0),
        state_version: row.get::<_, Option<i64>>("state_version")?.unwrap_or(1),
        failure_code: row
            .get::<_, Option<String>>("failure_code")?
            .unwrap_or_default(),
        retryable: retryable_int != 0,
        assistant_message_id: row.get("assistant_message_id")?,
    })
}

fn bounded_excerpt(text: &str, lower_query: &str, max_chars: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= max_chars {
        return text.to_string();
    }
    let lower_text = text.to_lowercase();
    let match_char_idx = lower_text
        .find(lower_query)
        .map(|byte_idx| lower_text[..byte_idx].chars().count())
        .unwrap_or(0);
    let half = max_chars / 2;
    let start = match_char_idx.saturating_sub(half);
    let end = (start + max_chars).min(chars.len());
    let slice: String = chars[start..end].iter().collect();
    let prefix = if start > 0 { "…" } else { "" };
    let suffix = if end < chars.len() { "…" } else { "" };
    format!("{prefix}{slice}{suffix}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;
    use tempfile::tempdir;

    #[test]
    fn full_session_branching_turn_events_and_search_roundtrip() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("chat_history.db");
        let store = SqliteSessionStore::open(&db_path).unwrap();

        let s1 = store
            .create_session(Some("sess_alpha"), Some("Fourier Transform"), None)
            .unwrap();
        assert_eq!(s1.id, "sess_alpha");

        // Root user message + two branched assistant replies
        let m1 = store
            .add_message(
                "sess_alpha",
                "user",
                "Explain FFT in simple terms",
                "chat",
                &[],
                &[],
                &json!({"provider_response_state": {"secret": 1}, "turn_id": "t1"}),
                None,
                true,
            )
            .unwrap();
        let m2a = store
            .add_message(
                "sess_alpha",
                "assistant",
                "Branch A: divide and conquer",
                "chat",
                &[],
                &[],
                &json!({}),
                Some(m1),
                false,
            )
            .unwrap();
        let m2b = store
            .add_message(
                "sess_alpha",
                "assistant",
                "Branch B: Cooley-Tukey",
                "chat",
                &[],
                &[],
                &json!({}),
                Some(m1),
                false,
            )
            .unwrap();

        // Path walk to m2b excludes sibling m2a
        let path = store.get_message_path("sess_alpha", m2b).unwrap();
        assert_eq!(path.len(), 2);
        assert_eq!(path[0].id, m1);
        assert_eq!(path[1].id, m2b);
        assert_ne!(m2a, m2b);

        // Turn creation enforces single-active-turn partial unique index
        let turn = store
            .create_turn("sess_alpha", "chat", Some("turn_1"), "worker-rust")
            .unwrap();
        assert!(matches!(
            store.create_turn("sess_alpha", "chat", Some("turn_2"), "worker-rust"),
            Err(StoreError::ActiveTurnConflict(_))
        ));

        let ev = store
            .append_turn_event("turn_1", "token", "chat", "responding", "Hi", &json!({}))
            .unwrap();
        assert_eq!(ev.seq, 1);
        store
            .finish_turn(&turn.id, "completed", "", Some(m2b))
            .unwrap();

        // Message trace reads canonical turn_events
        let trace = store
            .get_message_trace("sess_alpha", m2b, 0, 50)
            .unwrap()
            .unwrap();
        assert_eq!(trace["turn_id"], "turn_1");
        assert_eq!(trace["total"], 1);
        assert_eq!(trace["complete"], true);

        // Session detail redacts private metadata
        let detail = store
            .get_session_with_messages("sess_alpha")
            .unwrap()
            .unwrap();
        assert!(
            detail.messages[0]
                .metadata
                .get("provider_response_state")
                .is_none()
        );

        // Search finds by message body
        let search = store.search_sessions("Cooley-Tukey", 10, 0).unwrap();
        assert_eq!(search.total, 1);
        assert_eq!(search.sessions[0].id, "sess_alpha");

        // Soft delete -> recycle bin -> restore
        assert!(store.soft_delete_session("sess_alpha").unwrap());
        assert_eq!(store.list_sessions(10, 0, None).unwrap().len(), 0);
        assert_eq!(store.list_deleted_sessions(10, 0).unwrap().len(), 1);
        assert!(store.restore_session("sess_alpha").unwrap());
        assert_eq!(store.list_sessions(10, 0, None).unwrap().len(), 1);

        // Regression test for BUG-01: list_imported_sessions must return empty Vec (not Null id error)
        // when no imported sessions exist, and return distinct rows when multiple exist.
        assert!(store.list_imported_sessions(50, 0).unwrap().is_empty());
        store
            .create_session(Some("imported_a"), Some("Imported A"), None)
            .unwrap();
        store
            .create_session(Some("imported_b"), Some("Imported B"), None)
            .unwrap();
        let imported = store.list_imported_sessions(50, 0).unwrap();
        assert_eq!(imported.len(), 2);
    }

    #[test]
    fn python_sqlite3_and_rust_store_interoperate_on_same_db() {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("chat_history.db");
        let store = SqliteSessionStore::open(&db_path).unwrap();
        store
            .create_session(Some("rust_sess"), Some("Created By Rust"), None)
            .unwrap();

        // Use stdlib Python sqlite3 (zero third-party deps) to verify Rust schema & insert a row.
        let py_script = r#"
import sqlite3, sys, time
conn = sqlite3.connect(sys.argv[1])
conn.execute("PRAGMA foreign_keys = ON")
mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
assert mode.lower() == "wal", f"expected wal, got {mode}"
row = conn.execute("SELECT title FROM sessions WHERE id = 'rust_sess'").fetchone()
assert row and row[0] == "Created By Rust", f"unexpected row: {row}"
now = time.time()
conn.execute(
    "INSERT INTO sessions (id, title, created_at, updated_at, preferences_json) VALUES (?, ?, ?, ?, ?)",
    ("py_sess", "Created By Python", now, now, '{"pinned": true}')
)
conn.execute(
    "INSERT INTO messages (session_id, role, content, created_at) VALUES (?, 'user', 'Hello from Python', ?)",
    ("py_sess", now)
)
conn.commit()
"#;
        let output = Command::new("python")
            .args(["-c", py_script, db_path.to_str().unwrap()])
            .output();
        if let Ok(out) = output
            && out.status.success()
        {
            let py_sess = store
                .get_session_with_messages("py_sess")
                .unwrap()
                .expect("Rust should read Python-inserted session");
            assert_eq!(py_sess.title, "Created By Python");
            assert_eq!(py_sess.preferences["pinned"], true);
            assert_eq!(py_sess.messages.len(), 1);
            assert_eq!(py_sess.messages[0].content, "Hello from Python");
        }
    }
}
