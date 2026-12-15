//! Durable SQLite session, message-tree, turn, and event store matching
//! `deeptutor/services/session/sqlite_store.py`.
//!
//! Designed for zero-downtime Strangler-Fig coexistence with Python:
//! - Same database paths (`data/user/chat_history.db` and `data/users/<uid>/user/chat_history.db`)
//! - Same cross-process migration lock (`<db>.migrate.lock`)
//! - Same PRAGMAs (`journal_mode = WAL`, `foreign_keys = ON`, `busy_timeout = 30000`)
//! - Same table schemas, partial unique indexes, and JSON payload shapes.

pub mod lock;
pub mod models;
pub mod pocketbase;
pub mod question_notebook;
pub mod redis_coord;
pub mod schema;
pub mod sqlite;

pub use models::{
    DeleteTurnMessageResult, ImportSessionResult, ImportedMessageInput, MessageRecord,
    SearchSessionsResult, SessionDetail, SessionSummary, TurnEventRecord, TurnRecord,
    redact_private_message_metadata, truncate_oversized_events,
};
pub use question_notebook::{
    QuestionBankCategory, QuestionBankEntry, QuestionBankEntryList, QuestionBankEntryPatch,
    QuestionBankFilter, QuestionBankMaterial, QuestionBankStats, QuestionBankUpsertInput,
};
pub use sqlite::{
    IMPORTED_ID_PREFIX, SqliteSessionStore, StoreError, db_path_for_user, make_imported_session_id,
};
