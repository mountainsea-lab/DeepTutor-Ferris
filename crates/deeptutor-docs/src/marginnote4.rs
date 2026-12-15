//! Native Rust `M-08` MarginNote 4 SQLite bridge store & `.marginpkg` archive reader.
//!
//! 100% schema- and protocol-compatible with:
//! - `deeptutor/capabilities/marginnote4/store.py` (`mn4_objects`, `mn4_devices`,
//!   `mn4_cursors`, `mn4_tombstones`, WAL mode, SHA-256 token hashing)
//! - `deeptutor/api/routers/marginnote4.py` (`/pair`, `/devices`, `/status`, `/sync`, `/heartbeat`)

use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zip::ZipArchive;

use crate::{DocsError, ExtractedDocument};

pub const ALL_MN4_TYPES: &[&str] = &[
    "note",
    "excerpt",
    "card",
    "mindmap_node",
    "document",
    "comment",
];

const MN4_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS mn4_objects (
    object_id     TEXT NOT NULL,
    device_id     TEXT NOT NULL,
    object_type   TEXT NOT NULL,
    title         TEXT NOT NULL DEFAULT '',
    content       TEXT NOT NULL DEFAULT '',
    excerpt       TEXT,
    document_id   TEXT,
    document_title TEXT,
    page          INTEGER,
    tags          TEXT NOT NULL DEFAULT '[]',
    links         TEXT NOT NULL DEFAULT '[]',
    color         TEXT,
    created_at    TEXT NOT NULL DEFAULT '',
    updated_at    TEXT NOT NULL DEFAULT '',
    synced_at     TEXT NOT NULL DEFAULT '',
    raw           TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (object_id, device_id)
);

CREATE INDEX IF NOT EXISTS idx_mn4_type   ON mn4_objects (object_type);
CREATE INDEX IF NOT EXISTS idx_mn4_doc    ON mn4_objects (document_id);
CREATE INDEX IF NOT EXISTS idx_mn4_search ON mn4_objects (title);

CREATE TABLE IF NOT EXISTS mn4_devices (
    device_id    TEXT PRIMARY KEY,
    device_name  TEXT NOT NULL DEFAULT '',
    device_kind  TEXT NOT NULL DEFAULT 'macos',
    token_hash   TEXT NOT NULL,
    paired_at    TEXT NOT NULL DEFAULT '',
    last_seen    TEXT NOT NULL DEFAULT '',
    active       INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS mn4_cursors (
    device_id  TEXT PRIMARY KEY,
    cursor     TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS mn4_tombstones (
    object_id  TEXT NOT NULL,
    device_id  TEXT NOT NULL,
    deleted_at TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (object_id, device_id)
);
"#;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PairedDevice {
    pub device_id: String,
    pub device_name: String,
    pub device_kind: String,
    pub paired_at: String,
    pub last_seen: String,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarginNoteObject {
    pub object_id: String,
    pub object_type: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub excerpt: Option<String>,
    #[serde(default)]
    pub document_id: Option<String>,
    #[serde(default)]
    pub document_title: Option<String>,
    #[serde(default)]
    pub page: Option<i64>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub links: Vec<String>,
    #[serde(default)]
    pub color: Option<String>,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
    #[serde(default)]
    pub synced_at: String,
    #[serde(default)]
    pub device_id: String,
    #[serde(default)]
    pub raw: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncResult {
    pub stored: usize,
    pub updated: usize,
    pub deleted: usize,
    pub new_cursor: String,
}

fn now_iso() -> String {
    Utc::now().to_rfc3339()
}

fn hash_token(token: &str) -> String {
    let digest = Sha256::digest(token.as_bytes());
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn random_urlsafe(bytes_len: usize) -> String {
    let mut raw = Vec::with_capacity(bytes_len + 16);
    while raw.len() < bytes_len {
        raw.extend_from_slice(Uuid::new_v4().as_bytes());
    }
    raw.truncate(bytes_len);
    URL_SAFE_NO_PAD.encode(raw)
}

/// Sanitize a KB name into a safe `<name>.db` filename matching `store.py::default_db_path`.
pub fn safe_kb_db_filename(kb_name: &str) -> String {
    let safe: String = kb_name
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let final_name = if safe.is_empty() {
        "default".to_string()
    } else {
        safe
    };
    format!("{final_name}.db")
}

#[derive(Debug, Clone)]
pub struct MarginNoteStore {
    db_path: PathBuf,
}

impl MarginNoteStore {
    /// Open or create a MarginNote 4 SQLite store.
    pub fn open(db_path: impl Into<PathBuf>) -> Result<Self, DocsError> {
        let db_path = db_path.into();
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let store = Self { db_path };
        let conn = store.connect()?;
        conn.execute_batch(MN4_SCHEMA)?;
        Ok(store)
    }

    /// Open an already-existing store, or return `Ok(None)` without creating any files.
    pub fn open_existing(db_path: impl AsRef<Path>) -> Result<Option<Self>, DocsError> {
        let path = db_path.as_ref();
        if !path.is_file() {
            return Ok(None);
        }
        Ok(Some(Self::open(path)?))
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    fn connect(&self) -> Result<Connection, DocsError> {
        let conn = Connection::open(&self.db_path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.busy_timeout(std::time::Duration::from_secs(15))?;
        Ok(conn)
    }

    pub fn pair_device(
        &self,
        device_name: &str,
        device_kind: &str,
    ) -> Result<(PairedDevice, String), DocsError> {
        let device_id = random_urlsafe(12);
        let token = random_urlsafe(32);
        let token_hash = hash_token(&token);
        let now = now_iso();
        let kind = if device_kind.trim().is_empty() {
            "macos"
        } else {
            device_kind.trim()
        };

        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO mn4_devices
                (device_id, device_name, device_kind, token_hash, paired_at, last_seen, active)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1)",
            params![device_id, device_name, kind, token_hash, now, now],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO mn4_cursors (device_id, cursor) VALUES (?1, '')",
            params![device_id],
        )?;
        tx.commit()?;

        Ok((
            PairedDevice {
                device_id,
                device_name: device_name.to_string(),
                device_kind: kind.to_string(),
                paired_at: now.clone(),
                last_seen: now,
                active: true,
            },
            token,
        ))
    }

    pub fn revoke_device(&self, device_id: &str) -> Result<bool, DocsError> {
        let conn = self.connect()?;
        let affected = conn.execute(
            "UPDATE mn4_devices SET active = 0 WHERE device_id = ?1 AND active = 1",
            [device_id],
        )?;
        Ok(affected > 0)
    }

    pub fn verify_token(&self, device_id: &str, token: &str) -> Result<bool, DocsError> {
        let conn = self.connect()?;
        let row: Option<(String, i64)> = conn
            .query_row(
                "SELECT token_hash, active FROM mn4_devices WHERE device_id = ?1",
                [device_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((stored_hash, active)) = row else {
            return Ok(false);
        };
        if active == 0 {
            return Ok(false);
        }
        let candidate = hash_token(token);
        Ok(constant_time_eq(
            stored_hash.as_bytes(),
            candidate.as_bytes(),
        ))
    }

    pub fn touch_device(&self, device_id: &str) -> Result<(), DocsError> {
        let conn = self.connect()?;
        conn.execute(
            "UPDATE mn4_devices SET last_seen = ?1 WHERE device_id = ?2",
            params![now_iso(), device_id],
        )?;
        Ok(())
    }

    pub fn list_devices(&self) -> Result<Vec<PairedDevice>, DocsError> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT device_id, device_name, device_kind, paired_at, last_seen, active
             FROM mn4_devices ORDER BY paired_at",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(PairedDevice {
                device_id: r.get(0)?,
                device_name: r.get(1)?,
                device_kind: r.get(2)?,
                paired_at: r.get(3)?,
                last_seen: r.get(4)?,
                active: r.get::<_, i64>(5)? != 0,
            })
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }

    pub fn count(&self, device_id: Option<&str>) -> Result<i64, DocsError> {
        let conn = self.connect()?;
        let n = match device_id {
            Some(did) => conn.query_row(
                "SELECT COUNT(*) FROM mn4_objects WHERE device_id = ?1",
                [did],
                |r| r.get(0),
            )?,
            None => conn.query_row("SELECT COUNT(*) FROM mn4_objects", [], |r| r.get(0))?,
        };
        Ok(n)
    }

    pub fn ingest(
        &self,
        device_id: &str,
        cursor: &str,
        objects: &[MarginNoteObject],
        deleted_ids: &[String],
    ) -> Result<SyncResult, DocsError> {
        let now = now_iso();
        let mut stored = 0usize;
        let mut updated = 0usize;
        let mut deleted = 0usize;

        let mut conn = self.connect()?;
        let tx = conn.transaction()?;

        for obj in objects {
            if !ALL_MN4_TYPES.contains(&obj.object_type.as_str()) {
                continue;
            }
            let prev: Option<String> = tx
                .query_row(
                    "SELECT synced_at FROM mn4_objects WHERE object_id = ?1 AND device_id = ?2",
                    params![obj.object_id, device_id],
                    |r| r.get(0),
                )
                .optional()?;
            let synced_at = if obj.synced_at.is_empty() {
                now.as_str()
            } else {
                obj.synced_at.as_str()
            };
            let tags_json = serde_json::to_string(&obj.tags).unwrap_or_else(|_| "[]".to_string());
            let links_json = serde_json::to_string(&obj.links).unwrap_or_else(|_| "[]".to_string());
            let raw_val = if obj.raw.is_null() {
                json!({})
            } else {
                obj.raw.clone()
            };
            let raw_json = serde_json::to_string(&raw_val).unwrap_or_else(|_| "{}".to_string());

            tx.execute(
                "INSERT INTO mn4_objects (
                    object_id, device_id, object_type, title, content,
                    excerpt, document_id, document_title, page, tags,
                    links, color, created_at, updated_at, synced_at, raw
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)
                 ON CONFLICT(object_id, device_id) DO UPDATE SET
                    object_type=excluded.object_type,
                    title=excluded.title,
                    content=excluded.content,
                    excerpt=excluded.excerpt,
                    document_id=excluded.document_id,
                    document_title=excluded.document_title,
                    page=excluded.page,
                    tags=excluded.tags,
                    links=excluded.links,
                    color=excluded.color,
                    created_at=excluded.created_at,
                    updated_at=excluded.updated_at,
                    synced_at=excluded.synced_at,
                    raw=excluded.raw",
                params![
                    obj.object_id,
                    device_id,
                    obj.object_type,
                    obj.title,
                    obj.content,
                    obj.excerpt,
                    obj.document_id,
                    obj.document_title,
                    obj.page,
                    tags_json,
                    links_json,
                    obj.color,
                    obj.created_at,
                    obj.updated_at,
                    synced_at,
                    raw_json,
                ],
            )?;

            if prev.is_some() {
                updated += 1;
            } else {
                stored += 1;
            }
        }

        for oid in deleted_ids {
            tx.execute(
                "INSERT OR REPLACE INTO mn4_tombstones (object_id, device_id, deleted_at)
                 VALUES (?1, ?2, ?3)",
                params![oid, device_id, now],
            )?;
            let n = tx.execute(
                "DELETE FROM mn4_objects WHERE object_id = ?1 AND device_id = ?2",
                params![oid, device_id],
            )?;
            deleted += n;
        }

        let new_cursor = if cursor.is_empty() {
            now.clone()
        } else {
            cursor.to_string()
        };
        tx.execute(
            "INSERT OR REPLACE INTO mn4_cursors (device_id, cursor) VALUES (?1, ?2)",
            params![device_id, new_cursor],
        )?;
        tx.commit()?;

        Ok(SyncResult {
            stored,
            updated,
            deleted,
            new_cursor,
        })
    }

    /// Case-insensitive Unicode search across synced MN4 objects.
    pub fn search(&self, query: &str, limit: usize) -> Result<Vec<MarginNoteObject>, DocsError> {
        let needle = query.trim().to_lowercase();
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT object_id, device_id, object_type, title, content, excerpt,
                    document_id, document_title, page, tags, links, color,
                    created_at, updated_at, synced_at, raw
             FROM mn4_objects
             ORDER BY updated_at DESC, object_id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            let tags: Vec<String> =
                serde_json::from_str(&r.get::<_, String>(9)?).unwrap_or_default();
            let links: Vec<String> =
                serde_json::from_str(&r.get::<_, String>(10)?).unwrap_or_default();
            let raw: Value =
                serde_json::from_str(&r.get::<_, String>(15)?).unwrap_or_else(|_| json!({}));
            Ok(MarginNoteObject {
                object_id: r.get(0)?,
                device_id: r.get(1)?,
                object_type: r.get(2)?,
                title: r.get(3)?,
                content: r.get(4)?,
                excerpt: r.get(5)?,
                document_id: r.get(6)?,
                document_title: r.get(7)?,
                page: r.get(8)?,
                tags,
                links,
                color: r.get(11)?,
                created_at: r.get(12)?,
                updated_at: r.get(13)?,
                synced_at: r.get(14)?,
                raw,
            })
        })?;
        let mut out = Vec::new();
        for item in rows {
            let obj = item?;
            if needle.is_empty()
                || obj.title.to_lowercase().contains(&needle)
                || obj.content.to_lowercase().contains(&needle)
                || obj
                    .excerpt
                    .as_deref()
                    .is_some_and(|e| e.to_lowercase().contains(&needle))
            {
                out.push(obj);
                if out.len() >= limit.max(1) {
                    break;
                }
            }
        }
        Ok(out)
    }
}

/// Extract readable notes & card hierarchy from a MarginNote `.marginpkg` ZIP archive.
///
/// Inspects embedded SQLite databases (`*.sqlite`, `*.db`, `*.mnnotebook`) for `ZBOOKNOTE`
/// or `mn4_objects` tables, as well as any JSON/Markdown exports bundled inside the package.
pub fn extract_marginpkg_bytes(bytes: &[u8]) -> Result<ExtractedDocument, DocsError> {
    let mut archive = ZipArchive::new(Cursor::new(bytes))
        .map_err(|e| DocsError::Parse(format!("Invalid .marginpkg ZIP archive: {e}")))?;
    let mut sections: Vec<String> = Vec::new();
    let mut title = String::new();

    for i in 0..archive.len() {
        let mut file = archive
            .by_index(i)
            .map_err(|e| DocsError::Parse(e.to_string()))?;
        let name = file.name().to_string();
        let lower = name.to_ascii_lowercase();

        if lower.ends_with(".sqlite") || lower.ends_with(".db") || lower.ends_with(".marginnotes") {
            let mut db_bytes = Vec::new();
            file.read_to_end(&mut db_bytes)?;
            if db_bytes.starts_with(b"SQLite format 3\0") {
                let tmp =
                    std::env::temp_dir().join(format!("dt_mn4_{}.sqlite", Uuid::new_v4().simple()));
                std::fs::write(&tmp, &db_bytes)?;
                let extracted = read_mn_sqlite_notes(&tmp);
                let _ = std::fs::remove_file(&tmp);
                if let Ok((found_title, notes)) = extracted {
                    if title.is_empty() && !found_title.is_empty() {
                        title = found_title;
                    }
                    sections.extend(notes);
                }
            }
        } else if lower.ends_with(".md") || lower.ends_with(".txt") {
            let mut text = String::new();
            if file.read_to_string(&mut text).is_ok() && !text.trim().is_empty() {
                sections.push(text.trim().to_string());
            }
        }
    }

    if sections.is_empty() {
        return Err(DocsError::Parse(
            "No MarginNote notes found inside .marginpkg archive.".to_string(),
        ));
    }

    let joined = sections.join("\n\n");
    Ok(ExtractedDocument {
        format: "marginpkg".to_string(),
        title,
        text: joined,
        pages: sections,
        outline: Vec::new(),
        truncated: false,
        engine: "deeptutor-docs/marginnote4".to_string(),
    })
}

fn read_mn_sqlite_notes(db_path: &Path) -> Result<(String, Vec<String>), DocsError> {
    let conn = Connection::open(db_path)?;
    let mut notes = Vec::new();
    let mut title = String::new();

    // Standard MarginNote CoreData table (`ZBOOKNOTE`)
    let has_zbooknote: bool = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='ZBOOKNOTE'",
            [],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if has_zbooknote {
        let mut stmt = conn.prepare(
            "SELECT COALESCE(ZNOTETITLE, ''), COALESCE(ZEXCERPTTEXT, '') FROM ZBOOKNOTE",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        for row in rows.flatten() {
            let (t, ex) = (row.0.trim().to_string(), row.1.trim().to_string());
            if title.is_empty() && !t.is_empty() {
                title = t.clone();
            }
            match (t.is_empty(), ex.is_empty()) {
                (false, false) => notes.push(format!("### {t}\n> {ex}")),
                (false, true) => notes.push(format!("### {t}")),
                (true, false) => notes.push(format!("> {ex}")),
                (true, true) => {}
            }
        }
    }

    // DeepTutor synced `mn4_objects` table
    let has_mn4: bool = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mn4_objects'",
            [],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if has_mn4 {
        let mut stmt = conn.prepare(
            "SELECT title, content, COALESCE(excerpt, '') FROM mn4_objects ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?;
        for row in rows.flatten() {
            let mut block = String::new();
            if !row.0.trim().is_empty() {
                if title.is_empty() {
                    title = row.0.trim().to_string();
                }
                block.push_str(&format!("### {}\n", row.0.trim()));
            }
            if !row.2.trim().is_empty() {
                block.push_str(&format!("> {}\n", row.2.trim()));
            }
            if !row.1.trim().is_empty() {
                block.push_str(row.1.trim());
            }
            if !block.trim().is_empty() {
                notes.push(block.trim().to_string());
            }
        }
    }

    Ok((title, notes))
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use tempfile::tempdir;
    use zip::write::SimpleFileOptions;
    use zip::{CompressionMethod, ZipWriter};

    use super::*;

    #[test]
    fn roundtrips_mn4_pair_auth_sync_search_and_revoke() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("default.db");
        assert!(MarginNoteStore::open_existing(&db).unwrap().is_none());

        let store = MarginNoteStore::open(&db).unwrap();
        let (dev, token) = store.pair_device("MacBook Pro", "macos").unwrap();
        assert!(store.verify_token(&dev.device_id, &token).unwrap());
        assert!(!store.verify_token(&dev.device_id, "wrong-token").unwrap());

        let batch = vec![
            MarginNoteObject {
                object_id: "n1".to_string(),
                object_type: "note".to_string(),
                title: "Eigenvalue Theorem".to_string(),
                content: "Symmetric matrices have real eigenvalues.".to_string(),
                excerpt: Some("A = A^T implies lambda in R".to_string()),
                document_id: Some("doc1".to_string()),
                document_title: Some("Strang LA".to_string()),
                page: Some(42),
                tags: vec!["linear-algebra".to_string()],
                links: vec!["n2".to_string()],
                color: Some("yellow".to_string()),
                created_at: "2026-06-01T00:00:00Z".to_string(),
                updated_at: "2026-06-01T00:00:00Z".to_string(),
                synced_at: String::new(),
                device_id: dev.device_id.clone(),
                raw: json!({}),
            },
            MarginNoteObject {
                object_id: "ignored".to_string(),
                object_type: "unknown_type".to_string(),
                title: "Skip".to_string(),
                content: String::new(),
                excerpt: None,
                document_id: None,
                document_title: None,
                page: None,
                tags: vec![],
                links: vec![],
                color: None,
                created_at: String::new(),
                updated_at: String::new(),
                synced_at: String::new(),
                device_id: dev.device_id.clone(),
                raw: json!({}),
            },
        ];

        let res1 = store.ingest(&dev.device_id, "c1", &batch, &[]).unwrap();
        assert_eq!(res1.stored, 1);
        assert_eq!(res1.updated, 0);
        assert_eq!(store.count(None).unwrap(), 1);

        let found = store.search("eigenvalue", 10).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].object_id, "n1");

        let res2 = store
            .ingest(&dev.device_id, "c2", &batch, &["n1".to_string()])
            .unwrap();
        assert_eq!(res2.updated, 1);
        assert_eq!(res2.deleted, 1);
        assert_eq!(store.count(None).unwrap(), 0);

        assert!(store.revoke_device(&dev.device_id).unwrap());
        assert!(!store.verify_token(&dev.device_id, &token).unwrap());
    }

    #[test]
    fn extracts_notes_from_marginpkg_zip_sqlite_archive() {
        let dir = tempdir().unwrap();
        let db_file = dir.path().join("notes.sqlite");
        {
            let conn = Connection::open(&db_file).unwrap();
            conn.execute_batch(
                "CREATE TABLE ZBOOKNOTE (ZNOTETITLE TEXT, ZEXCERPTTEXT TEXT);
                 INSERT INTO ZBOOKNOTE VALUES ('Fourier Series', 'Periodic functions decompose into harmonics.');",
            )
            .unwrap();
        }
        let db_bytes = std::fs::read(&db_file).unwrap();
        let mut buf = Cursor::new(Vec::new());
        {
            let mut zip = ZipWriter::new(&mut buf);
            let opts = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
            zip.start_file("notebook.sqlite", opts).unwrap();
            zip.write_all(&db_bytes).unwrap();
            zip.finish().unwrap();
        }
        let doc = extract_marginpkg_bytes(&buf.into_inner()).unwrap();
        assert_eq!(doc.format, "marginpkg");
        assert_eq!(doc.title, "Fourier Series");
        assert!(
            doc.text
                .contains("Periodic functions decompose into harmonics.")
        );
    }
}
