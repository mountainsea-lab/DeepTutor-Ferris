//! Native Rust `M-06` Office & EPUB extraction (DOCX, PPTX, XLSX/XLS/ODS, EPUB, Text)
//! plus pure-Rust Markdown-to-DOCX OOXML generation.

use std::collections::HashMap;
use std::io::{Cursor, Read, Write};

use calamine::{Data, Reader, open_workbook_auto_from_rs};
use quick_xml::Reader as XmlReader;
use quick_xml::events::Event;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

use crate::{DocsError, ExtractedDocument};

// Zip-bomb safety ceilings mirroring `deeptutor/utils/document_extractor.py:117-120`.
const MAX_ARCHIVE_MEMBERS: usize = 4096;
const MAX_MEMBER_BYTES: u64 = 20 * 1024 * 1024;
const MAX_TOTAL_UNCOMPRESSED_BYTES: u64 = 200 * 1024 * 1024;

fn open_safe_zip(bytes: &[u8]) -> Result<ZipArchive<Cursor<&[u8]>>, DocsError> {
    let mut archive = ZipArchive::new(Cursor::new(bytes))
        .map_err(|e| DocsError::Parse(format!("Invalid ZIP/OOXML container: {e}")))?;
    if archive.len() > MAX_ARCHIVE_MEMBERS {
        return Err(DocsError::ArchiveLimit(format!(
            "Archive has {} members (limit {MAX_ARCHIVE_MEMBERS})",
            archive.len()
        )));
    }
    let mut total_uncompressed: u64 = 0;
    for i in 0..archive.len() {
        let f = archive
            .by_index(i)
            .map_err(|e| DocsError::Parse(format!("Corrupt archive member #{i}: {e}")))?;
        let sz = f.size();
        if sz > MAX_MEMBER_BYTES {
            return Err(DocsError::ArchiveLimit(format!(
                "Archive member '{}' exceeds {} bytes",
                f.name(),
                MAX_MEMBER_BYTES
            )));
        }
        total_uncompressed = total_uncompressed.saturating_add(sz);
        if total_uncompressed > MAX_TOTAL_UNCOMPRESSED_BYTES {
            return Err(DocsError::ArchiveLimit(
                "Total uncompressed archive size exceeds safety limit".to_string(),
            ));
        }
    }
    Ok(archive)
}

fn read_zip_member_string(
    archive: &mut ZipArchive<Cursor<&[u8]>>,
    name: &str,
) -> Result<Option<String>, DocsError> {
    match archive.by_name(name) {
        Ok(mut f) => {
            let mut buf = String::new();
            f.read_to_string(&mut buf)
                .map_err(|e| DocsError::Parse(format!("Failed reading '{name}': {e}")))?;
            Ok(Some(buf))
        }
        Err(zip::result::ZipError::FileNotFound) => Ok(None),
        Err(e) => Err(DocsError::Parse(format!("ZIP read error on '{name}': {e}"))),
    }
}

/// Extract text from DOCX `word/document.xml` (paragraphs, headings, and tables).
pub fn extract_docx_bytes(bytes: &[u8]) -> Result<ExtractedDocument, DocsError> {
    let mut archive = open_safe_zip(bytes)?;
    let xml = read_zip_member_string(&mut archive, "word/document.xml")?
        .ok_or_else(|| DocsError::Parse("DOCX missing word/document.xml".to_string()))?;

    let mut reader = XmlReader::from_str(&xml);
    reader.config_mut().trim_text(false);

    let mut paragraphs: Vec<String> = Vec::new();
    let mut current_para = String::new();
    let mut in_text = false;
    let mut in_table_row = false;
    let mut row_cells: Vec<String> = Vec::new();
    let mut current_cell = String::new();
    let mut in_table_cell = false;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let qname = e.name();
                let local = local_name(qname.as_ref());
                match local {
                    b"t" => in_text = true,
                    b"tr" => {
                        in_table_row = true;
                        row_cells.clear();
                    }
                    b"tc" if in_table_row => {
                        in_table_cell = true;
                        current_cell.clear();
                    }
                    b"p" if !in_table_cell => current_para.clear(),
                    b"tab" => {
                        if in_table_cell {
                            current_cell.push(' ');
                        } else {
                            current_para.push('\t');
                        }
                    }
                    b"br" => {
                        if in_table_cell {
                            current_cell.push(' ');
                        } else {
                            current_para.push('\n');
                        }
                    }
                    _ => {}
                }
            }
            Ok(Event::Empty(e)) => {
                let qname = e.name();
                let local = local_name(qname.as_ref());
                if local == b"tab" {
                    if in_table_cell {
                        current_cell.push(' ');
                    } else {
                        current_para.push('\t');
                    }
                } else if local == b"br" {
                    if in_table_cell {
                        current_cell.push(' ');
                    } else {
                        current_para.push('\n');
                    }
                }
            }
            Ok(Event::Text(e)) if in_text => {
                if let Ok(unesc) = e.unescape() {
                    if in_table_cell {
                        current_cell.push_str(&unesc);
                    } else {
                        current_para.push_str(&unesc);
                    }
                }
            }
            Ok(Event::End(e)) => {
                let qname = e.name();
                let local = local_name(qname.as_ref());
                match local {
                    b"t" => in_text = false,
                    b"p" => {
                        if in_table_cell {
                            if !current_cell.is_empty() && !current_cell.ends_with(' ') {
                                current_cell.push(' ');
                            }
                        } else {
                            let trimmed = current_para.trim();
                            if !trimmed.is_empty() {
                                paragraphs.push(trimmed.to_string());
                            }
                            current_para.clear();
                        }
                    }
                    b"tc" if in_table_cell => {
                        row_cells.push(current_cell.trim().to_string());
                        current_cell.clear();
                        in_table_cell = false;
                    }
                    b"tr" if in_table_row => {
                        if row_cells.iter().any(|c| !c.is_empty()) {
                            paragraphs.push(format!("| {} |", row_cells.join(" | ")));
                        }
                        row_cells.clear();
                        in_table_row = false;
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(DocsError::Parse(format!("DOCX XML parse error: {e}"))),
            _ => {}
        }
    }

    let text = paragraphs.join("\n\n");
    Ok(ExtractedDocument {
        format: "docx".to_string(),
        title: String::new(),
        text: text.clone(),
        pages: vec![text],
        outline: Vec::new(),
        truncated: false,
        engine: "deeptutor-docs/ooxml".to_string(),
    })
}

/// Extract ordered slides from PPTX (`ppt/slides/slide1.xml`, ...).
pub fn extract_pptx_bytes(bytes: &[u8]) -> Result<ExtractedDocument, DocsError> {
    let mut archive = open_safe_zip(bytes)?;
    let mut slide_members: Vec<(u32, String)> = Vec::new();
    for i in 0..archive.len() {
        let name = archive
            .by_index(i)
            .map_err(|e| DocsError::Parse(e.to_string()))?
            .name()
            .to_string();
        if let Some(rest) = name
            .strip_prefix("ppt/slides/slide")
            .and_then(|s| s.strip_suffix(".xml"))
            && let Ok(num) = rest.parse::<u32>()
        {
            slide_members.push((num, name));
        }
    }
    slide_members.sort_by_key(|(num, _)| *num);

    let mut pages = Vec::with_capacity(slide_members.len());
    let mut sections = Vec::with_capacity(slide_members.len());
    for (num, member) in slide_members {
        let Some(xml) = read_zip_member_string(&mut archive, &member)? else {
            continue;
        };
        let slide_text = extract_drawingml_text(&xml)?;
        let notes_name = format!("ppt/notesSlides/notesSlide{num}.xml");
        let notes_text = read_zip_member_string(&mut archive, &notes_name)?
            .and_then(|nxml| extract_drawingml_text(&nxml).ok())
            .unwrap_or_default();

        let mut combined = format!("## Slide {num}\n{slide_text}");
        if !notes_text.trim().is_empty() {
            combined.push_str("\n\nNotes:\n");
            combined.push_str(notes_text.trim());
        }
        pages.push(combined.clone());
        sections.push(combined);
    }

    Ok(ExtractedDocument {
        format: "pptx".to_string(),
        title: String::new(),
        text: sections.join("\n\n"),
        pages,
        outline: Vec::new(),
        truncated: false,
        engine: "deeptutor-docs/ooxml".to_string(),
    })
}

fn extract_drawingml_text(xml: &str) -> Result<String, DocsError> {
    let mut reader = XmlReader::from_str(xml);
    let mut lines: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut in_text = false;
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                if local_name(e.name().as_ref()) == b"t" {
                    in_text = true;
                }
            }
            Ok(Event::Text(e)) if in_text => {
                if let Ok(unesc) = e.unescape() {
                    cur.push_str(&unesc);
                }
            }
            Ok(Event::End(e)) => {
                let qname = e.name();
                let local = local_name(qname.as_ref());
                if local == b"t" {
                    in_text = false;
                } else if local == b"p" {
                    let trimmed = cur.trim();
                    if !trimmed.is_empty() {
                        lines.push(trimmed.to_string());
                    }
                    cur.clear();
                }
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(DocsError::Parse(format!("PPTX XML error: {e}"))),
            _ => {}
        }
    }
    Ok(lines.join("\n"))
}

/// Extract XLSX / XLS / ODS workbooks into Markdown tables via `calamine`.
pub fn extract_spreadsheet_bytes(
    filename: &str,
    bytes: &[u8],
) -> Result<ExtractedDocument, DocsError> {
    let cursor = Cursor::new(bytes);
    let mut wb = open_workbook_auto_from_rs(cursor)
        .map_err(|e| DocsError::Parse(format!("Failed reading spreadsheet '{filename}': {e}")))?;

    let sheet_names = wb.sheet_names().to_vec();
    let mut pages = Vec::new();
    for name in sheet_names {
        let Ok(range) = wb.worksheet_range(&name) else {
            continue;
        };
        let mut md = format!("## Sheet: {name}\n");
        let mut row_idx = 0usize;
        for row in range.rows() {
            let cells: Vec<String> = row.iter().map(cell_to_string).collect();
            if cells.iter().all(|c| c.is_empty()) {
                continue;
            }
            md.push_str("| ");
            md.push_str(&cells.join(" | "));
            md.push_str(" |\n");
            if row_idx == 0 {
                let sep = vec!["---"; cells.len()].join(" | ");
                md.push_str(&format!("| {sep} |\n"));
            }
            row_idx += 1;
        }
        pages.push(md.trim_end().to_string());
    }

    let ext = filename
        .rsplit('.')
        .next()
        .unwrap_or("xlsx")
        .to_ascii_lowercase();
    Ok(ExtractedDocument {
        format: ext,
        title: String::new(),
        text: pages.join("\n\n"),
        pages,
        outline: Vec::new(),
        truncated: false,
        engine: "deeptutor-docs/calamine".to_string(),
    })
}

fn cell_to_string(cell: &Data) -> String {
    match cell {
        Data::Empty => String::new(),
        Data::String(s) => s.replace('|', "\\|").trim().to_string(),
        Data::Float(f) => {
            if f.fract() == 0.0 && f.abs() < 1e15 {
                format!("{}", *f as i64)
            } else {
                format!("{f}")
            }
        }
        Data::Int(i) => i.to_string(),
        Data::Bool(b) => b.to_string(),
        Data::DateTime(dt) => dt.to_string(),
        Data::DateTimeIso(s) | Data::DurationIso(s) => s.clone(),
        Data::Error(e) => format!("#{e:?}"),
    }
}

/// Extract EPUB chapters in OPF spine reading order (mirroring `document_extractor.py`).
pub fn extract_epub_bytes(bytes: &[u8]) -> Result<ExtractedDocument, DocsError> {
    let mut archive = open_safe_zip(bytes)?;
    let container_xml = read_zip_member_string(&mut archive, "META-INF/container.xml")?
        .ok_or_else(|| DocsError::Parse("EPUB missing META-INF/container.xml".to_string()))?;
    let opf_path = parse_epub_rootfile(&container_xml)
        .ok_or_else(|| DocsError::Parse("EPUB container.xml missing full-path".to_string()))?;
    let opf_xml = read_zip_member_string(&mut archive, &opf_path)?
        .ok_or_else(|| DocsError::Parse(format!("EPUB missing OPF '{opf_path}'")))?;

    let opf_dir = opf_path
        .rsplit_once('/')
        .map(|(dir, _)| format!("{dir}/"))
        .unwrap_or_default();
    let (title, spine_hrefs) = parse_epub_opf(&opf_xml);

    let mut pages = Vec::new();
    for href in spine_hrefs {
        let member = resolve_posix_path(&opf_dir, &href);
        if let Some(xhtml) = read_zip_member_string(&mut archive, &member)? {
            let text = strip_xhtml_to_text(&xhtml);
            if !text.trim().is_empty() {
                pages.push(text);
            }
        }
    }

    Ok(ExtractedDocument {
        format: "epub".to_string(),
        title,
        text: pages.join("\n\n"),
        pages,
        outline: Vec::new(),
        truncated: false,
        engine: "deeptutor-docs/epub".to_string(),
    })
}

fn parse_epub_rootfile(xml: &str) -> Option<String> {
    let mut reader = XmlReader::from_str(xml);
    loop {
        match reader.read_event() {
            Ok(Event::Empty(e)) | Ok(Event::Start(e)) => {
                if local_name(e.name().as_ref()) == b"rootfile" {
                    for attr in e.attributes().flatten() {
                        if attr.key.as_ref() == b"full-path"
                            && let Ok(val) = attr.unescape_value()
                        {
                            return Some(val.into_owned());
                        }
                    }
                }
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
    }
    None
}

fn parse_epub_opf(xml: &str) -> (String, Vec<String>) {
    let mut reader = XmlReader::from_str(xml);
    let mut title = String::new();
    let mut in_title = false;
    let mut manifest: HashMap<String, String> = HashMap::new();
    let mut spine_ids: Vec<String> = Vec::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let qname = e.name();
                let local = local_name(qname.as_ref());
                if local == b"title" {
                    in_title = true;
                } else if local == b"item" {
                    record_manifest_item(&e, &mut manifest);
                } else if local == b"itemref" {
                    record_spine_item(&e, &mut spine_ids);
                }
            }
            Ok(Event::Empty(e)) => {
                let qname = e.name();
                let local = local_name(qname.as_ref());
                if local == b"item" {
                    record_manifest_item(&e, &mut manifest);
                } else if local == b"itemref" {
                    record_spine_item(&e, &mut spine_ids);
                }
            }
            Ok(Event::Text(e)) if in_title => {
                if let Ok(t) = e.unescape() {
                    title.push_str(&t);
                }
            }
            Ok(Event::End(e)) => {
                if local_name(e.name().as_ref()) == b"title" {
                    in_title = false;
                }
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
    }

    let ordered = spine_ids
        .into_iter()
        .filter_map(|id| manifest.get(&id).cloned())
        .collect();
    (title.trim().to_string(), ordered)
}

fn record_manifest_item(
    e: &quick_xml::events::BytesStart<'_>,
    manifest: &mut HashMap<String, String>,
) {
    let mut id = String::new();
    let mut href = String::new();
    for attr in e.attributes().flatten() {
        match attr.key.as_ref() {
            b"id" => {
                if let Ok(v) = attr.unescape_value() {
                    id = v.into_owned();
                }
            }
            b"href" => {
                if let Ok(v) = attr.unescape_value() {
                    href = v.into_owned();
                }
            }
            _ => {}
        }
    }
    if !id.is_empty() && !href.is_empty() {
        manifest.insert(id, href);
    }
}

fn record_spine_item(e: &quick_xml::events::BytesStart<'_>, spine: &mut Vec<String>) {
    for attr in e.attributes().flatten() {
        if attr.key.as_ref() == b"idref"
            && let Ok(v) = attr.unescape_value()
        {
            spine.push(v.into_owned());
        }
    }
}

fn resolve_posix_path(base_dir: &str, rel: &str) -> String {
    let combined = format!("{base_dir}{}", rel.trim_start_matches('/'));
    let mut stack: Vec<&str> = Vec::new();
    for part in combined.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                stack.pop();
            }
            other => stack.push(other),
        }
    }
    stack.join("/")
}

fn strip_xhtml_to_text(xhtml: &str) -> String {
    let mut reader = XmlReader::from_str(xhtml);
    reader.config_mut().check_end_names = false;
    let mut out = String::new();
    let mut skip_depth = 0usize;

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let local = local_name(e.name().as_ref()).to_ascii_lowercase();
                if matches!(local.as_slice(), b"script" | b"style" | b"head") {
                    skip_depth += 1;
                } else if skip_depth == 0
                    && matches!(
                        local.as_slice(),
                        b"p" | b"div"
                            | b"h1"
                            | b"h2"
                            | b"h3"
                            | b"h4"
                            | b"h5"
                            | b"h6"
                            | b"li"
                            | b"blockquote"
                            | b"tr"
                    )
                    && !out.is_empty()
                    && !out.ends_with('\n')
                {
                    out.push('\n');
                }
            }
            Ok(Event::End(e)) => {
                let local = local_name(e.name().as_ref()).to_ascii_lowercase();
                if matches!(local.as_slice(), b"script" | b"style" | b"head") {
                    skip_depth = skip_depth.saturating_sub(1);
                } else if skip_depth == 0
                    && matches!(
                        local.as_slice(),
                        b"p" | b"div"
                            | b"h1"
                            | b"h2"
                            | b"h3"
                            | b"h4"
                            | b"h5"
                            | b"h6"
                            | b"li"
                            | b"blockquote"
                            | b"tr"
                    )
                    && !out.ends_with("\n\n")
                {
                    out.push('\n');
                }
            }
            Ok(Event::Text(e)) if skip_depth == 0 => {
                if let Ok(t) = e.unescape() {
                    let collapsed = t.split_whitespace().collect::<Vec<_>>().join(" ");
                    if !collapsed.is_empty() {
                        if !out.is_empty() && !out.ends_with(['\n', ' ']) {
                            out.push(' ');
                        }
                        out.push_str(&collapsed);
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => break,
            _ => {}
        }
    }
    out.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// Extract text/Markdown/code files with UTF-8 / UTF-16 BOM decoding.
pub fn extract_text_bytes(ext: &str, bytes: &[u8]) -> Result<ExtractedDocument, DocsError> {
    let text = if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        String::from_utf8_lossy(&bytes[3..]).into_owned()
    } else if bytes.starts_with(&[0xFF, 0xFE]) {
        let u16s: Vec<u16> = bytes[2..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_le_bytes(*c))
            .collect();
        String::from_utf16_lossy(&u16s)
    } else if bytes.starts_with(&[0xFE, 0xFF]) {
        let u16s: Vec<u16> = bytes[2..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_be_bytes(*c))
            .collect();
        String::from_utf16_lossy(&u16s)
    } else {
        String::from_utf8_lossy(bytes).into_owned()
    };

    let format = if ext.is_empty() {
        "txt".to_string()
    } else {
        ext.to_string()
    };
    let trimmed = text.trim().to_string();
    Ok(ExtractedDocument {
        format,
        title: String::new(),
        text: trimmed.clone(),
        pages: vec![trimmed],
        outline: Vec::new(),
        truncated: false,
        engine: "deeptutor-docs/text".to_string(),
    })
}

/// Pure-Rust Markdown-to-DOCX OOXML generator (supports headings, paragraphs, bullets, code blocks).
pub fn markdown_to_docx_bytes(markdown: &str, title: Option<&str>) -> Result<Vec<u8>, DocsError> {
    let mut body_xml = String::new();
    if let Some(t) = title.map(str::trim).filter(|s| !s.is_empty()) {
        body_xml.push_str(&docx_paragraph(t, Some("Heading1"), true));
    }

    let mut in_code = false;
    for line in markdown.lines() {
        let trimmed = line.trim_end();
        if trimmed.trim_start().starts_with("```") {
            in_code = !in_code;
            continue;
        }
        if in_code {
            body_xml.push_str(&docx_paragraph(trimmed, None, false));
            continue;
        }
        if trimmed.trim().is_empty() {
            continue;
        }
        if let Some(h) = trimmed.strip_prefix("### ") {
            body_xml.push_str(&docx_paragraph(h.trim(), Some("Heading3"), true));
        } else if let Some(h) = trimmed.strip_prefix("## ") {
            body_xml.push_str(&docx_paragraph(h.trim(), Some("Heading2"), true));
        } else if let Some(h) = trimmed.strip_prefix("# ") {
            body_xml.push_str(&docx_paragraph(h.trim(), Some("Heading1"), true));
        } else if let Some(item) = trimmed
            .strip_prefix("- ")
            .or_else(|| trimmed.strip_prefix("* "))
        {
            body_xml.push_str(&docx_paragraph(&format!("• {}", item.trim()), None, false));
        } else {
            body_xml.push_str(&docx_paragraph(trimmed, None, false));
        }
    }

    let document_xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
  <w:body>
    {body_xml}
    <w:sectPr/>
  </w:body>
</w:document>"#
    );

    let content_types = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>
</Types>"#;

    let rels = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>
</Relationships>"#;

    let mut buf = Cursor::new(Vec::new());
    {
        let mut zip = ZipWriter::new(&mut buf);
        let opts = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        zip.start_file("[Content_Types].xml", opts)
            .map_err(|e| DocsError::Parse(e.to_string()))?;
        zip.write_all(content_types.as_bytes())?;

        zip.start_file("_rels/.rels", opts)
            .map_err(|e| DocsError::Parse(e.to_string()))?;
        zip.write_all(rels.as_bytes())?;

        zip.start_file("word/document.xml", opts)
            .map_err(|e| DocsError::Parse(e.to_string()))?;
        zip.write_all(document_xml.as_bytes())?;

        zip.finish().map_err(|e| DocsError::Parse(e.to_string()))?;
    }
    Ok(buf.into_inner())
}

fn docx_paragraph(text: &str, style: Option<&str>, bold: bool) -> String {
    let ppr = match style {
        Some(st) => format!(r#"<w:pPr><w:pStyle w:val="{st}"/></w:pPr>"#),
        None => String::new(),
    };
    let rpr = if bold { "<w:rPr><w:b/></w:rPr>" } else { "" };
    let escaped = xml_escape(text);
    format!(r#"<w:p>{ppr}<w:r>{rpr}<w:t xml:space="preserve">{escaped}</w:t></w:r></w:p>"#)
}

fn xml_escape(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn local_name(full: &[u8]) -> &[u8] {
    match full.iter().rposition(|&b| b == b':') {
        Some(idx) => &full[idx + 1..],
        None => full,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut buf = Cursor::new(Vec::new());
        {
            let mut zip = ZipWriter::new(&mut buf);
            let opts = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
            for (name, data) in entries {
                zip.start_file(*name, opts).unwrap();
                zip.write_all(data).unwrap();
            }
            zip.finish().unwrap();
        }
        buf.into_inner()
    }

    #[test]
    fn roundtrips_markdown_to_docx_and_extracts_back() {
        let md = "# DeepTutor Rust\n\nOwnership prevents data races.\n\n- Zero GC\n- Memory safety";
        let docx = markdown_to_docx_bytes(md, Some("Study Guide")).unwrap();
        let extracted = extract_docx_bytes(&docx).unwrap();
        assert_eq!(extracted.format, "docx");
        assert!(extracted.text.contains("Study Guide"));
        assert!(extracted.text.contains("DeepTutor Rust"));
        assert!(extracted.text.contains("Ownership prevents data races."));
        assert!(extracted.text.contains("• Zero GC"));
    }

    #[test]
    fn extracts_pptx_slides_and_notes_in_order() {
        let slide1 = br#"<p:sld xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main"><p:cSld><p:spTree><p:sp><p:txBody><a:p><a:r><a:t>Linear Algebra</a:t></a:r></a:p></p:txBody></p:sp></p:spTree></p:cSld></p:sld>"#;
        let slide2 = br#"<p:sld xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main"><p:cSld><p:spTree><p:sp><p:txBody><a:p><a:r><a:t>Eigenvalues</a:t></a:r></a:p></p:txBody></p:sp></p:spTree></p:cSld></p:sld>"#;
        let notes1 = br#"<p:notes xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main"><a:p><a:r><a:t>Explain Ax=lx</a:t></a:r></a:p></p:notes>"#;
        let pptx = build_zip(&[
            ("ppt/slides/slide2.xml", slide2),
            ("ppt/slides/slide1.xml", slide1),
            ("ppt/notesSlides/notesSlide1.xml", notes1),
        ]);
        let doc = extract_pptx_bytes(&pptx).unwrap();
        assert_eq!(doc.pages.len(), 2);
        assert!(doc.pages[0].contains("Slide 1"));
        assert!(doc.pages[0].contains("Linear Algebra"));
        assert!(doc.pages[0].contains("Explain Ax=lx"));
        assert!(doc.pages[1].contains("Eigenvalues"));
    }

    #[test]
    fn extracts_epub_chapters_in_opf_spine_order() {
        let container = br#"<?xml version="1.0"?><container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="OEBPS/content.opf" media-type="application/oebps-package+xml"/></rootfiles></container>"#;
        let opf = br#"<?xml version="1.0"?><package xmlns="http://www.idpf.org/2007/opf"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Async Rust Book</dc:title></metadata><manifest><item id="c1" href="ch1.xhtml"/><item id="c2" href="ch2.xhtml"/></manifest><spine><itemref idref="c2"/><itemref idref="c1"/></spine></package>"#;
        let ch1 = br#"<html xmlns="http://www.w3.org/1999/xhtml"><body><h1>Chapter One</h1><p>Futures are lazy.</p></body></html>"#;
        let ch2 = br#"<html xmlns="http://www.w3.org/1999/xhtml"><body><h1>Preface</h1><p>Welcome aboard.</p></body></html>"#;

        let epub = build_zip(&[
            ("META-INF/container.xml", container),
            ("OEBPS/content.opf", opf),
            ("OEBPS/ch1.xhtml", ch1),
            ("OEBPS/ch2.xhtml", ch2),
        ]);
        let doc = extract_epub_bytes(&epub).unwrap();
        assert_eq!(doc.title, "Async Rust Book");
        assert_eq!(doc.pages.len(), 2);
        assert!(doc.pages[0].contains("Preface"));
        assert!(doc.pages[1].contains("Futures are lazy."));
    }
}
