//! Native chat document attachment extraction matching
//! `deeptutor/utils/document_extractor.py::extract_documents_from_records`.
//!
//! Extracts PDF, DOCX, PPTX, XLSX/XLS/ODS, EPUB, `.marginpkg`, Markdown, code,
//! and plain-text attachments via `deeptutor-docs` within the per-file and per-turn
//! byte/char quotas from `SystemSettings`, clearing `base64` on persisted records.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use deeptutor_config::{RuntimePaths, RuntimeSettingsService};
use deeptutor_docs::extract_document_bytes;
use serde_json::{Value, json};

const NATIVE_DOC_EXTENSIONS: &[&str] = &[
    "pdf",
    "docx",
    "pptx",
    "xlsx",
    "xls",
    "ods",
    "xlsb",
    "epub",
    "marginpkg",
    "txt",
    "text",
    "log",
    "md",
    "markdown",
    "mdx",
    "rst",
    "json",
    "jsonc",
    "yaml",
    "yml",
    "toml",
    "csv",
    "tsv",
    "ini",
    "cfg",
    "conf",
    "tex",
    "latex",
    "bib",
    "xml",
    "html",
    "htm",
    "js",
    "mjs",
    "ts",
    "tsx",
    "jsx",
    "py",
    "rs",
    "go",
    "java",
    "kt",
    "c",
    "h",
    "cpp",
    "hpp",
    "cs",
    "sh",
    "sql",
    "rb",
    "php",
];

fn extension_of(filename: &str) -> String {
    filename
        .rsplit('.')
        .next()
        .filter(|_| filename.contains('.'))
        .map(str::to_ascii_lowercase)
        .unwrap_or_default()
}

/// Returns `true` if `record` is a document/text attachment that Rust can extract natively
/// (image attachments remain on Python's multimodal vision pipeline).
pub fn is_native_extractable_attachment(record: &Value) -> bool {
    let Some(obj) = record.as_object() else {
        return false;
    };
    let att_type = obj
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let mime = obj
        .get("mime_type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if att_type == "image" || mime.starts_with("image/") {
        return false;
    }
    let filename = obj
        .get("filename")
        .or_else(|| obj.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let ext = extension_of(filename);
    if !NATIVE_DOC_EXTENSIONS.contains(&ext.as_str()) {
        return false;
    }
    let has_b64 = obj
        .get("base64")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    let has_extracted = obj
        .get("extracted_text")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    has_b64 || has_extracted
}

fn decode_attachment_base64(raw: &str) -> Result<Vec<u8>, String> {
    let trimmed = raw.trim();
    let payload = match trimmed.split_once(";base64,") {
        Some((_, after)) => after,
        None => trimmed,
    };
    let compact: String = payload.chars().filter(|c| !c.is_whitespace()).collect();
    STANDARD.decode(compact).map_err(|e| e.to_string())
}

/// Extract document text blocks (`[File: <name>]\n<text>`) and produce sanitized
/// persistence records (with `base64` cleared and `extracted_chars`/`extracted_text` populated).
pub fn extract_chat_attachments(
    records: &[Value],
    paths: &RuntimePaths,
) -> (Vec<String>, Vec<Value>) {
    if records.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let sys = RuntimeSettingsService::new(paths.settings_dir()).load_system(true);
    let max_file_bytes = (sys.chat_attachment_max_file_mb as usize) * 1024 * 1024;
    let max_total_bytes = (sys.chat_attachment_max_total_mb as usize) * 1024 * 1024;
    let max_chars_per_doc = sys.chat_attachment_max_chars_per_doc as usize;
    let max_chars_total = sys.chat_attachment_max_chars_total as usize;

    let mut doc_texts = Vec::new();
    let mut updated = Vec::with_capacity(records.len());
    let mut total_bytes = 0usize;
    let mut total_chars = 0usize;
    let mut over_quota = false;

    for raw in records {
        let mut rec = raw.clone();
        let Some(obj) = rec.as_object_mut() else {
            updated.push(rec);
            continue;
        };
        let filename = obj
            .get("filename")
            .or_else(|| obj.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("document.txt")
            .to_string();

        // Already-extracted text passed directly (e.g. re-sent record)
        let b64 = obj
            .get("base64")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if b64.trim().is_empty() {
            if let Some(existing) = obj
                .get("extracted_text")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            {
                let remaining = max_chars_total.saturating_sub(total_chars);
                if remaining > 0 {
                    let take: String = existing.chars().take(remaining).collect();
                    total_chars += take.chars().count();
                    doc_texts.push(format!("[File: {filename}]\n{take}"));
                }
            }
            updated.push(rec);
            continue;
        }

        if over_quota {
            doc_texts.push(format!(
                "[File: {filename} — skipped: total attachment quota exceeded]"
            ));
            obj.insert("base64".to_string(), json!(""));
            obj.insert("extracted_chars".to_string(), json!(0));
            updated.push(rec);
            continue;
        }

        let data = match decode_attachment_base64(&b64) {
            Ok(d) => d,
            Err(err) => {
                doc_texts.push(format!(
                    "[File: {filename} — could not be read: invalid base64 ({err})]"
                ));
                obj.insert("base64".to_string(), json!(""));
                obj.insert("extracted_chars".to_string(), json!(0));
                updated.push(rec);
                continue;
            }
        };

        if data.len() > max_file_bytes {
            doc_texts.push(format!(
                "[File: {filename} — skipped: exceeds per-file size limit ({} MB)]",
                sys.chat_attachment_max_file_mb
            ));
            obj.insert("base64".to_string(), json!(""));
            obj.insert("extracted_chars".to_string(), json!(0));
            updated.push(rec);
            continue;
        }
        if total_bytes.saturating_add(data.len()) > max_total_bytes {
            over_quota = true;
            doc_texts.push(format!(
                "[File: {filename} — skipped: total attachment quota exceeded]"
            ));
            obj.insert("base64".to_string(), json!(""));
            obj.insert("extracted_chars".to_string(), json!(0));
            updated.push(rec);
            continue;
        }
        total_bytes += data.len();

        let remaining = max_chars_total.saturating_sub(total_chars);
        if remaining == 0 {
            doc_texts.push(format!(
                "[File: {filename} — skipped: total extracted-text quota exceeded]"
            ));
            obj.insert("base64".to_string(), json!(""));
            obj.insert("extracted_chars".to_string(), json!(0));
            updated.push(rec);
            continue;
        }

        let budget = max_chars_per_doc.min(remaining);
        match extract_document_bytes(&filename, &data, budget) {
            Ok(doc) => {
                let char_count = doc.text.chars().count();
                total_chars += char_count;
                doc_texts.push(format!("[File: {filename}]\n{}", doc.text));
                obj.insert("base64".to_string(), json!(""));
                obj.insert("extracted_chars".to_string(), json!(char_count));
                obj.insert("extracted_text".to_string(), json!(doc.text));
            }
            Err(err) => {
                doc_texts.push(format!("[File: {filename} — could not be read: {err}]"));
                obj.insert("base64".to_string(), json!(""));
                obj.insert("extracted_chars".to_string(), json!(0));
            }
        }
        updated.push(rec);
    }

    (doc_texts, updated)
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn extracts_docx_and_markdown_base64_attachments_and_clears_base64() {
        let dir = tempdir().unwrap();
        let paths = RuntimePaths::with_home(dir.path());
        let docx_bytes =
            deeptutor_docs::office::markdown_to_docx_bytes("# Note\nRust ownership rules.", None)
                .unwrap();
        let docx_b64 = STANDARD.encode(&docx_bytes);
        let md_b64 = STANDARD.encode(b"Quick summary of lifetimes.");

        let records = vec![
            json!({
                "type": "document",
                "filename": "lecture.docx",
                "mime_type": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "base64": docx_b64,
            }),
            json!({
                "type": "document",
                "filename": "notes.md",
                "base64": md_b64,
            }),
        ];
        assert!(records.iter().all(is_native_extractable_attachment));
        assert!(!is_native_extractable_attachment(&json!({
            "type": "image",
            "filename": "diagram.png",
            "mime_type": "image/png",
            "base64": "iVBORw0KGgo="
        })));

        let (texts, updated) = extract_chat_attachments(&records, &paths);
        assert_eq!(texts.len(), 2);
        assert!(texts[0].contains("[File: lecture.docx]"));
        assert!(texts[0].contains("Rust ownership rules."));
        assert!(texts[1].contains("Quick summary of lifetimes."));
        assert_eq!(updated[0]["base64"], "");
        assert!(updated[0]["extracted_chars"].as_u64().unwrap() > 10);
    }
}
