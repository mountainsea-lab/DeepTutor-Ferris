//! Native Rust `M-05` PDF text, metadata, and `/Outlines` bookmark extraction via `lopdf`.

use std::collections::HashSet;

use lopdf::{Document, Object, ObjectId};

use crate::{DocsError, ExtractedDocument, OutlineItem};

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

fn extract_title(doc: &Document) -> String {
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
    doc: &Document,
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

fn extract_outline(doc: &Document) -> Vec<OutlineItem> {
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

/// Extract text page-by-page, title metadata, and outline tree from PDF bytes.
pub fn extract_pdf_bytes(bytes: &[u8]) -> Result<ExtractedDocument, DocsError> {
    let doc = Document::load_mem(bytes)
        .map_err(|e| DocsError::Parse(format!("Failed to parse PDF: {e}")))?;

    if doc.is_encrypted() {
        return Err(DocsError::Parse(
            "PDF is password-protected / encrypted and cannot be extracted without decryption."
                .to_string(),
        ));
    }

    let title = extract_title(&doc);
    let outline = extract_outline(&doc);
    let page_map = doc.get_pages();

    let mut pages = Vec::with_capacity(page_map.len());
    let mut joined = Vec::with_capacity(page_map.len());
    for page_num in page_map.keys() {
        let raw = doc.extract_text(&[*page_num]).unwrap_or_default();
        let cleaned = raw
            .lines()
            .map(str::trim_end)
            .collect::<Vec<_>>()
            .join("\n")
            .trim()
            .to_string();
        if !cleaned.is_empty() {
            joined.push(cleaned.clone());
        }
        pages.push(cleaned);
    }

    Ok(ExtractedDocument {
        format: "pdf".to_string(),
        title,
        text: joined.join("\n\n"),
        pages,
        outline,
        truncated: false,
        engine: "deeptutor-docs/lopdf".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use lopdf::content::{Content, Operation};
    use lopdf::{Stream, dictionary};

    use super::*;

    fn build_sample_pdf() -> Vec<u8> {
        let mut doc = Document::with_version("1.5");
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
}
