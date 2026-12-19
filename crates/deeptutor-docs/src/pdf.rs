//! Native Rust `M-05` PDF text, Markdown, metadata, and `/Outlines` bookmark extraction.
//!
//! Uses `pdf_oxide` (pure Rust, MIT/Apache-2.0) as the primary extractor for full support of
//! PDF 1.6+ Object Streams (`/ObjStm`), nested Form XObjects (`/Subtype /Form` invoked via `Do`),
//! CJK CID / `Identity-H` / `/ToUnicode` CMaps, and multi-column reading-order Markdown conversion,
//! with `lopdf` for outline/title metadata and resilient fallback extraction.

use std::collections::HashSet;

use lopdf::{Document as LopdfDocument, Object, ObjectId};
use pdf_oxide::PdfDocument;
use pdf_oxide::converters::ConversionOptions;
use serde::{Deserialize, Serialize};

use crate::{DocsError, ExtractedDocument, OutlineItem};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PdfPageKind {
    TextNative,
    ScannedOrImageHeavy,
    Mixed,
    Empty,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PdfInspectionReport {
    pub total_pages: usize,
    pub text_pages: usize,
    pub scanned_pages: usize,
    pub mixed_pages: usize,
    pub empty_pages: usize,
    pub garbled_ratio: f64,
    pub needs_ocr_or_vlm: bool,
    pub page_kinds: Vec<PdfPageKind>,
}

fn clean_page_text(raw: &str) -> String {
    raw.lines()
        .map(str::trim_end)
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_string()
}

fn count_non_ws_and_bad_chars(text: &str) -> (usize, usize) {
    let mut char_count = 0usize;
    let mut bad_count = 0usize;
    for c in text.chars() {
        if c.is_whitespace() {
            continue;
        }
        char_count += 1;
        if c == '\u{FFFD}'
            || (c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
            || ('\u{E000}'..='\u{F8FF}').contains(&c)
        {
            bad_count += 1;
        }
    }
    (char_count, bad_count)
}

fn dict_has_image_xobject(
    doc: &LopdfDocument,
    container_dict: &lopdf::Dictionary,
    visited: &mut HashSet<ObjectId>,
    depth: usize,
) -> bool {
    if depth > 8 {
        return false;
    }
    let resources_dict = match container_dict.get(b"Resources") {
        Ok(Object::Reference(rid)) => doc.get_object(*rid).ok().and_then(|o| o.as_dict().ok()),
        Ok(Object::Dictionary(d)) => Some(d),
        _ => None,
    };
    let Some(res) = resources_dict else {
        return false;
    };
    let xobjects = match res.get(b"XObject") {
        Ok(Object::Reference(xid)) => doc.get_object(*xid).ok().and_then(|o| o.as_dict().ok()),
        Ok(Object::Dictionary(d)) => Some(d),
        _ => None,
    };
    let Some(xobjs) = xobjects else {
        return false;
    };
    for (_, val) in xobjs.iter() {
        let (obj_id, stream_dict) = match val {
            Object::Reference(oid) => (
                Some(*oid),
                doc.get_object(*oid).ok().and_then(|o| match o {
                    Object::Stream(s) => Some(&s.dict),
                    Object::Dictionary(d) => Some(d),
                    _ => None,
                }),
            ),
            Object::Stream(s) => (None, Some(&s.dict)),
            Object::Dictionary(d) => (None, Some(d)),
            _ => (None, None),
        };
        let Some(d) = stream_dict else {
            continue;
        };
        if let Ok(Object::Name(subtype)) = d.get(b"Subtype") {
            if subtype.as_slice() == b"Image" {
                return true;
            }
            if subtype.as_slice() == b"Form" {
                if let Some(oid) = obj_id
                    && !visited.insert(oid)
                {
                    continue;
                }
                if dict_has_image_xobject(doc, d, visited, depth + 1) {
                    return true;
                }
            }
        }
    }
    false
}

fn page_has_image_xobject(doc: &LopdfDocument, page_id: ObjectId) -> bool {
    let Ok(Object::Dictionary(page_dict)) = doc.get_object(page_id) else {
        return false;
    };
    let mut visited = HashSet::new();
    dict_has_image_xobject(doc, page_dict, &mut visited, 0)
}

fn build_inspection_report<F>(pages: &[String], mut has_image_at: F) -> PdfInspectionReport
where
    F: FnMut(usize) -> bool,
{
    let mut page_kinds = Vec::with_capacity(pages.len());
    let mut text_pages = 0usize;
    let mut scanned_pages = 0usize;
    let mut mixed_pages = 0usize;
    let mut empty_pages = 0usize;
    let mut total_chars = 0usize;
    let mut garbled_chars = 0usize;

    for (idx, text) in pages.iter().enumerate() {
        let (char_count, bad_count) = count_non_ws_and_bad_chars(text);
        total_chars += char_count;
        garbled_chars += bad_count;

        let page_garbled = char_count > 0 && (bad_count as f64 / char_count as f64) > 0.20;
        let kind = if char_count >= 200 && !page_garbled {
            text_pages += 1;
            PdfPageKind::TextNative
        } else {
            let has_image = has_image_at(idx);
            if (char_count < 25 || page_garbled) && has_image {
                scanned_pages += 1;
                PdfPageKind::ScannedOrImageHeavy
            } else if char_count == 0 && !has_image {
                empty_pages += 1;
                PdfPageKind::Empty
            } else if has_image && char_count < 200 {
                mixed_pages += 1;
                PdfPageKind::Mixed
            } else {
                text_pages += 1;
                PdfPageKind::TextNative
            }
        };
        page_kinds.push(kind);
    }

    let total_pages = pages.len();
    let garbled_ratio = if total_chars == 0 {
        0.0
    } else {
        garbled_chars as f64 / total_chars as f64
    };
    let needs_ocr_or_vlm = total_pages > 0
        && (garbled_ratio > 0.15
            || (scanned_pages + mixed_pages) * 2 >= total_pages
            || (text_pages == 0 && scanned_pages > 0));

    PdfInspectionReport {
        total_pages,
        text_pages,
        scanned_pages,
        mixed_pages,
        empty_pages,
        garbled_ratio,
        needs_ocr_or_vlm,
        page_kinds,
    }
}

fn decode_pdf_string(obj: &Object) -> String {
    match obj {
        Object::String(bytes, _) => {
            if bytes.len() >= 2 && bytes[0] == 0xFE && bytes[1] == 0xFF {
                let u16s: Vec<u16> = bytes[2..]
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|c| u16::from_be_bytes(*c))
                    .collect();
                String::from_utf16_lossy(&u16s).trim().to_string()
            } else {
                String::from_utf8_lossy(bytes).trim().to_string()
            }
        }
        _ => String::new(),
    }
}

fn extract_title(doc: &LopdfDocument) -> String {
    let Ok(info_ref) = doc.trailer.get(b"Info") else {
        return String::new();
    };
    let info_obj = match info_ref {
        Object::Reference(id) => doc.get_object(*id).ok(),
        other => Some(other),
    };
    let Some(Object::Dictionary(dict)) = info_obj else {
        return String::new();
    };
    dict.get(b"Title")
        .ok()
        .map(decode_pdf_string)
        .unwrap_or_default()
}

fn walk_outline(
    doc: &LopdfDocument,
    first_id: ObjectId,
    level: usize,
    visited: &mut HashSet<ObjectId>,
    out: &mut Vec<OutlineItem>,
) {
    let mut cursor = Some(first_id);
    while let Some(id) = cursor {
        if !visited.insert(id) || out.len() >= 2000 {
            break;
        }
        let Ok(Object::Dictionary(dict)) = doc.get_object(id) else {
            break;
        };
        if let Ok(title_obj) = dict.get(b"Title") {
            let title = decode_pdf_string(title_obj);
            if !title.is_empty() {
                out.push(OutlineItem {
                    title,
                    level,
                    page: None,
                });
            }
        }
        if let Ok(Object::Reference(child_id)) = dict.get(b"First") {
            walk_outline(doc, *child_id, level + 1, visited, out);
        }
        cursor = dict.get(b"Next").ok().and_then(|o| o.as_reference().ok());
    }
}

fn extract_outline(doc: &LopdfDocument) -> Vec<OutlineItem> {
    let mut out = Vec::new();
    let Ok(catalog) = doc.catalog() else {
        return out;
    };
    let Ok(outlines_ref) = catalog.get(b"Outlines") else {
        return out;
    };
    let outlines_dict = match outlines_ref {
        Object::Reference(id) => doc.get_object(*id).ok().and_then(|o| o.as_dict().ok()),
        Object::Dictionary(d) => Some(d),
        _ => None,
    };
    if let Some(dict) = outlines_dict
        && let Ok(Object::Reference(first_id)) = dict.get(b"First")
    {
        let mut visited = HashSet::new();
        walk_outline(doc, *first_id, 1, &mut visited, &mut out);
    }
    out
}

struct OxideExtraction {
    pages: Vec<String>,
    report: PdfInspectionReport,
    total_non_ws_chars: usize,
}

fn extract_with_pdf_oxide(bytes: &[u8]) -> Result<OxideExtraction, DocsError> {
    let doc = PdfDocument::from_bytes(bytes.to_vec())
        .map_err(|e| DocsError::Parse(format!("Failed to parse PDF via pdf_oxide: {e}")))?;

    if doc.is_encrypted() && !doc.authenticate(b"").unwrap_or(false) {
        return Err(DocsError::Parse(
            "PDF is password-protected / encrypted and cannot be extracted without decryption."
                .to_string(),
        ));
    }

    let page_count = doc
        .page_count()
        .map_err(|e| DocsError::Parse(format!("Failed to read PDF page count: {e}")))?;

    let conv_opts = ConversionOptions {
        expand_ligatures: true,
        ..ConversionOptions::default()
    };

    let mut pages = Vec::with_capacity(page_count);
    let mut total_non_ws_chars = 0usize;

    for page_idx in 0..page_count {
        let md_clean = doc
            .to_markdown(page_idx, &conv_opts)
            .ok()
            .map(|s| clean_page_text(&s))
            .unwrap_or_default();
        let page_text = if !md_clean.is_empty() {
            md_clean
        } else {
            doc.extract_text(page_idx)
                .ok()
                .map(|s| clean_page_text(&s))
                .unwrap_or_default()
        };
        total_non_ws_chars += page_text.chars().filter(|c| !c.is_whitespace()).count();
        pages.push(page_text);
    }

    let report = build_inspection_report(&pages, |page_idx| {
        doc.page_image_handles(page_idx)
            .map(|handles| !handles.is_empty())
            .unwrap_or(false)
    });

    Ok(OxideExtraction {
        pages,
        report,
        total_non_ws_chars,
    })
}

fn extract_with_lopdf(
    doc: &LopdfDocument,
) -> Result<(Vec<String>, PdfInspectionReport, usize), DocsError> {
    if doc.is_encrypted() {
        return Err(DocsError::Parse(
            "PDF is password-protected / encrypted and cannot be extracted without decryption."
                .to_string(),
        ));
    }

    let page_map = doc.get_pages();
    let page_ids: Vec<ObjectId> = page_map.values().copied().collect();
    let mut pages = Vec::with_capacity(page_map.len());
    let mut total_non_ws_chars = 0usize;

    for page_num in page_map.keys() {
        let raw = doc.extract_text(&[*page_num]).unwrap_or_default();
        let cleaned = clean_page_text(&raw);
        total_non_ws_chars += cleaned.chars().filter(|c| !c.is_whitespace()).count();
        pages.push(cleaned);
    }

    let report = build_inspection_report(&pages, |idx| {
        page_ids
            .get(idx)
            .is_some_and(|&pid| page_has_image_xobject(doc, pid))
    });

    Ok((pages, report, total_non_ws_chars))
}

/// Extract text/Markdown page-by-page, title metadata, outline tree, and page-level OCR
/// inspection in a single pass.
pub fn extract_and_inspect_pdf_bytes(
    bytes: &[u8],
) -> Result<(ExtractedDocument, PdfInspectionReport), DocsError> {
    let oxide_res = extract_with_pdf_oxide(bytes);

    // Propagate encrypted-PDF errors directly without masking them behind a fallback error.
    if let Err(DocsError::Parse(ref msg)) = oxide_res
        && msg.contains("password-protected")
    {
        return Err(DocsError::Parse(msg.clone()));
    }

    let lopdf_doc = LopdfDocument::load_mem(bytes).ok();
    let title = lopdf_doc.as_ref().map(extract_title).unwrap_or_default();
    let outline = lopdf_doc.as_ref().map(extract_outline).unwrap_or_default();

    let (pages, report, engine) = match oxide_res {
        Ok(oxide) if oxide.total_non_ws_chars > 0 => (
            oxide.pages,
            oxide.report,
            "deeptutor-docs/pdf_oxide".to_string(),
        ),
        Ok(oxide) => {
            if let Some(ref ldoc) = lopdf_doc
                && let Ok((lpages, lreport, lchars)) = extract_with_lopdf(ldoc)
                && lchars > oxide.total_non_ws_chars
            {
                (lpages, lreport, "deeptutor-docs/lopdf".to_string())
            } else {
                (
                    oxide.pages,
                    oxide.report,
                    "deeptutor-docs/pdf_oxide".to_string(),
                )
            }
        }
        Err(oxide_err) => {
            if let Some(ref ldoc) = lopdf_doc {
                let (lpages, lreport, _) = extract_with_lopdf(ldoc)?;
                (lpages, lreport, "deeptutor-docs/lopdf".to_string())
            } else {
                return Err(oxide_err);
            }
        }
    };

    let joined: Vec<&str> = pages
        .iter()
        .map(String::as_str)
        .filter(|p| !p.is_empty())
        .collect();

    let doc = ExtractedDocument {
        format: "pdf".to_string(),
        title,
        text: joined.join("\n\n"),
        pages,
        outline,
        truncated: false,
        engine,
    };
    Ok((doc, report))
}

/// Inspect each PDF page to determine whether the document is text-native, scanned,
/// mixed, or has high CMap/garbled-character ratio (indicating OCR / MinerU / VLM is needed).
pub fn inspect_pdf_bytes(bytes: &[u8]) -> Result<PdfInspectionReport, DocsError> {
    extract_and_inspect_pdf_bytes(bytes).map(|(_, report)| report)
}

/// Extract text page-by-page, title metadata, and outline tree from PDF bytes.
pub fn extract_pdf_bytes(bytes: &[u8]) -> Result<ExtractedDocument, DocsError> {
    extract_and_inspect_pdf_bytes(bytes).map(|(doc, _)| doc)
}

#[cfg(test)]
mod tests {
    use lopdf::content::{Content, Operation};
    use lopdf::{Stream, dictionary};

    use super::*;

    fn build_sample_pdf() -> Vec<u8> {
        let mut doc = LopdfDocument::with_version("1.5");
        let pages_id = doc.new_object_id();
        let font_id = doc.add_object(dictionary! {
            "Type" => "Font",
            "Subtype" => "Type1",
            "BaseFont" => "Helvetica",
        });
        let resources_id = doc.add_object(dictionary! {
            "Font" => dictionary! { "F1" => font_id },
        });
        let content = Content {
            operations: vec![
                Operation::new("BT", vec![]),
                Operation::new("Tf", vec!["F1".into(), 14.into()]),
                Operation::new("Td", vec![72.into(), 720.into()]),
                Operation::new("Tj", vec![Object::string_literal("Hello Native Rust PDF")]),
                Operation::new("ET", vec![]),
            ],
        };
        let content_id = doc.add_object(Stream::new(dictionary! {}, content.encode().unwrap()));
        let page_id = doc.add_object(dictionary! {
            "Type" => "Page",
            "Parent" => pages_id,
            "Contents" => content_id,
            "Resources" => resources_id,
            "MediaBox" => vec![0.into(), 0.into(), 612.into(), 792.into()],
        });
        let pages = dictionary! {
            "Type" => "Pages",
            "Kids" => vec![page_id.into()],
            "Count" => 1,
        };
        doc.objects.insert(pages_id, Object::Dictionary(pages));

        let outline_item_id = doc.add_object(dictionary! {
            "Title" => Object::string_literal("Chapter 1: Intro"),
        });
        let outlines_id = doc.add_object(dictionary! {
            "Type" => "Outlines",
            "First" => outline_item_id,
            "Last" => outline_item_id,
            "Count" => 1,
        });
        let catalog_id = doc.add_object(dictionary! {
            "Type" => "Catalog",
            "Pages" => pages_id,
            "Outlines" => outlines_id,
        });
        let info_id = doc.add_object(dictionary! {
            "Title" => Object::string_literal("DeepTutor Rust Notes"),
        });
        doc.trailer.set("Root", catalog_id);
        doc.trailer.set("Info", info_id);

        let mut buf = Vec::new();
        doc.save_to(&mut buf).unwrap();
        buf
    }

    /// Build a PDF whose entire page text lives inside a nested Form XObject (`/Subtype /Form`)
    /// invoked via `/Fm0 Do` — the exact pattern used by Chinese/English published textbooks
    /// that `lopdf::Document::extract_text` misses.
    fn build_form_xobject_pdf() -> Vec<u8> {
        let mut doc = LopdfDocument::with_version("1.6");
        let pages_id = doc.new_object_id();
        let font_id = doc.add_object(dictionary! {
            "Type" => "Font",
            "Subtype" => "Type1",
            "BaseFont" => "Helvetica",
        });
        let form_resources = dictionary! {
            "Font" => dictionary! { "F1" => font_id },
        };
        let form_content = Content {
            operations: vec![
                Operation::new("BT", vec![]),
                Operation::new("Tf", vec!["F1".into(), 12.into()]),
                Operation::new("Td", vec![50.into(), 700.into()]),
                Operation::new(
                    "Tj",
                    vec![Object::string_literal(
                        "Unit 1 Teenage Life inside nested Form XObject",
                    )],
                ),
                Operation::new("ET", vec![]),
            ],
        };
        let form_id = doc.add_object(Stream::new(
            dictionary! {
                "Type" => "XObject",
                "Subtype" => "Form",
                "BBox" => vec![0.into(), 0.into(), 612.into(), 792.into()],
                "Resources" => form_resources,
            },
            form_content.encode().unwrap(),
        ));
        let page_resources = doc.add_object(dictionary! {
            "XObject" => dictionary! { "Fm0" => form_id },
        });
        let page_content = Content {
            operations: vec![
                Operation::new("q", vec![]),
                Operation::new("Do", vec!["Fm0".into()]),
                Operation::new("Q", vec![]),
            ],
        };
        let content_id =
            doc.add_object(Stream::new(dictionary! {}, page_content.encode().unwrap()));
        let page_id = doc.add_object(dictionary! {
            "Type" => "Page",
            "Parent" => pages_id,
            "Contents" => content_id,
            "Resources" => page_resources,
            "MediaBox" => vec![0.into(), 0.into(), 612.into(), 792.into()],
        });
        let pages = dictionary! {
            "Type" => "Pages",
            "Kids" => vec![page_id.into()],
            "Count" => 1,
        };
        doc.objects.insert(pages_id, Object::Dictionary(pages));
        let catalog_id = doc.add_object(dictionary! {
            "Type" => "Catalog",
            "Pages" => pages_id,
        });
        doc.trailer.set("Root", catalog_id);

        let mut buf = Vec::new();
        doc.save_to(&mut buf).unwrap();
        buf
    }

    #[test]
    fn extracts_text_metadata_and_outline_from_pdf() {
        let bytes = build_sample_pdf();
        let doc = extract_pdf_bytes(&bytes).unwrap();
        assert_eq!(doc.format, "pdf");
        assert_eq!(doc.title, "DeepTutor Rust Notes");
        assert_eq!(doc.pages.len(), 1);
        assert!(doc.text.contains("Hello Native Rust PDF"));
        assert_eq!(doc.outline.len(), 1);
        assert_eq!(doc.outline[0].title, "Chapter 1: Intro");
    }

    #[test]
    fn extracts_text_inside_form_xobject_and_classifies_text_native() {
        let bytes = build_form_xobject_pdf();
        let (doc, report) = extract_and_inspect_pdf_bytes(&bytes).unwrap();
        assert_eq!(doc.engine, "deeptutor-docs/pdf_oxide");
        assert!(
            doc.text.contains("Unit 1 Teenage Life"),
            "expected Form XObject text, got: {:?}",
            doc.text
        );
        assert_eq!(report.total_pages, 1);
        assert_eq!(report.text_pages, 1);
        assert!(!report.needs_ocr_or_vlm);
    }
}
