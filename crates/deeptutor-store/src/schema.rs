//! Canonical SQLite DDL and idempotent schema upgrades matching
//! `deeptutor/services/session/sqlite_store.py::_initialize`.

use std::collections::HashSet;

use rusqlite::Connection;

const BASE_DDL: &str = r#"
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL DEFAULT 'New conversation',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    compressed_summary TEXT DEFAULT '',
    summary_up_to_msg_id INTEGER DEFAULT 0,
    preferences_json TEXT DEFAULT '{}',
    deleted_at REAL DEFAULT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    role TEXT NOT NULL,
    content TEXT NOT NULL DEFAULT '',
    capability TEXT DEFAULT '',
    events_json TEXT DEFAULT '',
    attachments_json TEXT DEFAULT '',
    metadata_json TEXT DEFAULT '{}',
    created_at REAL NOT NULL,
    parent_message_id INTEGER
);

CREATE INDEX IF NOT EXISTS idx_messages_session_created
    ON messages(session_id, created_at, id);

CREATE INDEX IF NOT EXISTS idx_sessions_updated_at
    ON sessions(updated_at DESC);

CREATE TABLE IF NOT EXISTS turns (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    capability TEXT DEFAULT '',
    status TEXT NOT NULL DEFAULT 'running',
    error TEXT DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    finished_at REAL,
    owner_id TEXT DEFAULT '',
    fencing_token INTEGER NOT NULL DEFAULT 0,
    state_version INTEGER NOT NULL DEFAULT 1,
    failure_code TEXT DEFAULT '',
    retryable INTEGER NOT NULL DEFAULT 0,
    assistant_message_id INTEGER
);

CREATE INDEX IF NOT EXISTS idx_turns_session_updated
    ON turns(session_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_turns_session_status
    ON turns(session_id, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS turn_submissions (
    client_submission_id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL DEFAULT '',
    request_digest TEXT NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id TEXT REFERENCES turns(id) ON DELETE SET NULL,
    superseded_by TEXT
);

CREATE TABLE IF NOT EXISTS turn_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    turn_id TEXT NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
    seq INTEGER NOT NULL,
    type TEXT NOT NULL,
    source TEXT DEFAULT '',
    stage TEXT DEFAULT '',
    content TEXT DEFAULT '',
    metadata_json TEXT DEFAULT '',
    timestamp REAL NOT NULL,
    created_at REAL NOT NULL,
    UNIQUE(turn_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_turn_events_turn_seq
    ON turn_events(turn_id, seq);

CREATE TABLE IF NOT EXISTS notebook_entries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT REFERENCES sessions(id) ON DELETE SET NULL,
    origin_type TEXT NOT NULL DEFAULT 'conversation',
    origin_ref TEXT NOT NULL,
    turn_id TEXT NOT NULL DEFAULT '',
    question_id TEXT NOT NULL,
    question TEXT NOT NULL,
    question_type TEXT DEFAULT '',
    options_json TEXT DEFAULT '{}',
    correct_answer TEXT DEFAULT '',
    explanation TEXT DEFAULT '',
    difficulty TEXT DEFAULT '',
    user_answer TEXT DEFAULT '',
    user_answer_images_json TEXT DEFAULT '[]',
    source TEXT NOT NULL DEFAULT 'deep_question',
    material_id TEXT NOT NULL DEFAULT '',
    material_title TEXT NOT NULL DEFAULT '',
    section_id TEXT NOT NULL DEFAULT '',
    section_title TEXT NOT NULL DEFAULT '',
    score_trend TEXT NOT NULL DEFAULT 'new',
    assessment_type TEXT NOT NULL DEFAULT '',
    result TEXT NOT NULL DEFAULT '',
    mastery_path_id TEXT NOT NULL DEFAULT '',
    knowledge_point_id TEXT NOT NULL DEFAULT '',
    attempt_count INTEGER NOT NULL DEFAULT 1,
    hints_used INTEGER NOT NULL DEFAULT 0,
    confidence REAL,
    response_time REAL,
    quality REAL,
    is_correct INTEGER DEFAULT 0,
    resolved INTEGER DEFAULT 0,
    bookmarked INTEGER DEFAULT 0,
    followup_session_id TEXT DEFAULT '',
    ai_judgment TEXT DEFAULT '',
    ai_verdict_json TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE(origin_type, origin_ref, turn_id, question_id)
);

CREATE INDEX IF NOT EXISTS idx_notebook_entries_session
    ON notebook_entries(session_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_notebook_entries_bookmarked
    ON notebook_entries(bookmarked, created_at DESC);

CREATE TABLE IF NOT EXISTS assessment_attempts (
    attempt_id TEXT PRIMARY KEY,
    notebook_entry_id INTEGER,
    session_id TEXT REFERENCES sessions(id) ON DELETE SET NULL,
    origin_type TEXT NOT NULL DEFAULT 'conversation',
    origin_ref TEXT NOT NULL,
    turn_id TEXT NOT NULL DEFAULT '',
    question_id TEXT NOT NULL,
    source TEXT NOT NULL,
    assessment_type TEXT NOT NULL,
    result TEXT NOT NULL,
    mastery_path_id TEXT NOT NULL DEFAULT '',
    knowledge_point_id TEXT NOT NULL DEFAULT '',
    occurred_at REAL NOT NULL,
    assessment_json TEXT NOT NULL,
    linked_applied INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_assessment_attempts_session_time
    ON assessment_attempts(session_id, occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_assessment_attempts_origin_time
    ON assessment_attempts(origin_type, origin_ref, occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_assessment_attempts_linkage
    ON assessment_attempts(mastery_path_id, knowledge_point_id, occurred_at DESC);

CREATE TABLE IF NOT EXISTS reading_quiz_pending (
    material_id TEXT NOT NULL,
    locator INTEGER NOT NULL,
    question_id TEXT NOT NULL,
    question_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (material_id, locator, question_id)
);

CREATE TABLE IF NOT EXISTS reading_quiz_help_events (
    material_id TEXT NOT NULL,
    locator INTEGER NOT NULL,
    question_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    help_kind TEXT NOT NULL,
    question TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (material_id, locator, question_id, request_id)
);

CREATE INDEX IF NOT EXISTS idx_reading_quiz_help_events_recent
    ON reading_quiz_help_events(created_at DESC);

CREATE TABLE IF NOT EXISTS reading_quiz_rewards (
    material_id TEXT NOT NULL,
    locator INTEGER NOT NULL,
    stars INTEGER NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (material_id, locator)
);

CREATE TABLE IF NOT EXISTS notebook_categories (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS notebook_entry_categories (
    entry_id INTEGER NOT NULL REFERENCES notebook_entries(id) ON DELETE CASCADE,
    category_id INTEGER NOT NULL REFERENCES notebook_categories(id) ON DELETE CASCADE,
    PRIMARY KEY (entry_id, category_id)
);
"#;

pub fn configure_connection(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 30000;",
    )
}

/// Initialize schema and apply idempotent column/index migrations matching Python's store.
pub fn initialize_schema(conn: &Connection) -> rusqlite::Result<()> {
    configure_connection(conn)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.execute_batch(BASE_DDL)?;

    // Idempotent legacy column upgrades (for existing pre-v1.7 SQLite DBs)
    ensure_column(conn, "turn_submissions", "superseded_by", "TEXT")?;
    ensure_column(conn, "sessions", "preferences_json", "TEXT DEFAULT '{}'")?;
    ensure_column(conn, "sessions", "deleted_at", "REAL DEFAULT NULL")?;
    ensure_column(conn, "messages", "metadata_json", "TEXT DEFAULT '{}'")?;
    ensure_column(conn, "messages", "parent_message_id", "INTEGER")?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_messages_parent ON messages(session_id, parent_message_id)",
        [],
    )?;

    ensure_column(conn, "turns", "owner_id", "TEXT DEFAULT ''")?;
    ensure_column(conn, "turns", "fencing_token", "INTEGER NOT NULL DEFAULT 0")?;
    ensure_column(conn, "turns", "state_version", "INTEGER NOT NULL DEFAULT 1")?;
    ensure_column(conn, "turns", "failure_code", "TEXT DEFAULT ''")?;
    ensure_column(conn, "turns", "retryable", "INTEGER NOT NULL DEFAULT 0")?;
    ensure_column(conn, "turns", "assistant_message_id", "INTEGER")?;

    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_turns_assistant_message
         ON turns(assistant_message_id)
         WHERE assistant_message_id IS NOT NULL",
        [],
    )?;
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_turns_one_active_session
         ON turns(session_id)
         WHERE status IN ('queued', 'running', 'waiting_input')",
        [],
    )?;

    Ok(())
}

fn table_columns(conn: &Connection, table: &str) -> rusqlite::Result<HashSet<String>> {
    let sql = format!("PRAGMA table_info({table})");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    let mut cols = HashSet::new();
    for col in rows {
        cols.insert(col?);
    }
    Ok(cols)
}

fn ensure_column(
    conn: &Connection,
    table: &str,
    column: &str,
    definition: &str,
) -> rusqlite::Result<()> {
    let cols = table_columns(conn, table)?;
    if !cols.contains(column) {
        let sql = format!("ALTER TABLE {table} ADD COLUMN {column} {definition}");
        conn.execute(&sql, [])?;
    }
    Ok(())
}
