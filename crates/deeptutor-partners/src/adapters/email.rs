//! Native Rust `EmailAdapter` (`Phase 3.8`):
//! Pure-Rust async IMAP4rev1 polling + SMTP reply client over `tokio::net::TcpStream` and
//! `tokio-rustls` (`webpki-roots`), with zero external email/OpenSSL C dependencies:
//! - Supports implicit SSL/TLS (993 / 465), STARTTLS (587), and plain TCP (for local relays/tests)
//! - RFC 2822 header parsing (`From`, `Subject`, `Message-ID`) + `In-Reply-To`/`References` reply threading
//! - Respects `consent_granted` safety guard & `mark_seen` flag

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use rustls::RootCertStore;
use rustls_pki_types::ServerName;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

fn build_tls_connector() -> Result<TlsConnector, PartnerError> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    // Use `ring` explicitly to avoid requiring `aws-lc-rs` CMake/NASM toolchains on Windows.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| PartnerError::Channel(format!("Email TLS config error: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(cfg)))
}

#[derive(Debug, Clone)]
struct ParsedEmail {
    uid: String,
    sender: String,
    subject: String,
    message_id: String,
    body: String,
}

pub struct EmailAdapter {
    account_id: String,
    consent_granted: bool,
    imap_host: String,
    imap_port: u16,
    imap_user: String,
    imap_password: String,
    imap_mailbox: String,
    imap_use_ssl: bool,
    smtp_host: String,
    smtp_port: u16,
    smtp_user: String,
    smtp_password: String,
    smtp_use_tls: bool,
    smtp_use_ssl: bool,
    from_address: String,
    mark_seen: bool,
    poll_interval_ms: u64,
    subject_prefix: String,
    seen_uids: Arc<Mutex<HashSet<String>>>,
    last_subject: Arc<Mutex<HashMap<String, String>>>,
    last_message_id: Arc<Mutex<HashMap<String, String>>>,
}

impl EmailAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let imap_user = {
            let u = config.str_field("imap_username");
            if u.is_empty() {
                config.str_field("imap_user")
            } else {
                u
            }
        };
        let smtp_user = {
            let u = config.str_field("smtp_username");
            if u.is_empty() {
                config.str_field("smtp_user")
            } else {
                u
            }
        };
        let from_address = {
            let f = config.str_field("from_address");
            if !f.is_empty() {
                f
            } else if !smtp_user.is_empty() {
                smtp_user.clone()
            } else {
                imap_user.clone()
            }
        };
        let imap_mailbox = {
            let m = config.str_field("imap_mailbox");
            if m.is_empty() { "INBOX".to_string() } else { m }
        };
        let subject_prefix = {
            let p = config.str_field("subject_prefix");
            if p.is_empty() { "Re: ".to_string() } else { p }
        };
        let consent_granted = config
            .raw
            .get("consent_granted")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let imap_port = config
            .raw
            .get("imap_port")
            .and_then(Value::as_u64)
            .unwrap_or(993) as u16;
        let imap_use_ssl = config
            .raw
            .get("imap_use_ssl")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let smtp_port = config
            .raw
            .get("smtp_port")
            .and_then(Value::as_u64)
            .unwrap_or(587) as u16;
        let smtp_use_tls = config
            .raw
            .get("smtp_use_tls")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let smtp_use_ssl = config
            .raw
            .get("smtp_use_ssl")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let mark_seen = config
            .raw
            .get("mark_seen")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let poll_interval_ms = config
            .raw
            .get("poll_interval_ms")
            .and_then(Value::as_u64)
            .unwrap_or_else(|| {
                config
                    .raw
                    .get("poll_interval_seconds")
                    .and_then(Value::as_u64)
                    .unwrap_or(30)
                    .saturating_mul(1000)
            })
            .max(50);

        Ok(Self {
            account_id: config.account_id.clone(),
            consent_granted,
            imap_host: config.str_field("imap_host"),
            imap_port,
            imap_user,
            imap_password: config.str_field("imap_password"),
            imap_mailbox,
            imap_use_ssl,
            smtp_host: config.str_field("smtp_host"),
            smtp_port,
            smtp_user,
            smtp_password: config.str_field("smtp_password"),
            smtp_use_tls,
            smtp_use_ssl,
            from_address,
            mark_seen,
            poll_interval_ms,
            subject_prefix,
            seen_uids: Arc::new(Mutex::new(HashSet::new())),
            last_subject: Arc::new(Mutex::new(HashMap::new())),
            last_message_id: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    async fn poll_imap_once(&self) -> Result<Vec<ParsedEmail>, PartnerError> {
        let addr = format!("{}:{}", self.imap_host, self.imap_port);
        let tcp = TcpStream::connect(&addr)
            .await
            .map_err(|e| PartnerError::Channel(format!("IMAP connect `{addr}` failed: {e}")))?;

        if self.imap_use_ssl {
            let connector = build_tls_connector()?;
            let server_name = ServerName::try_from(self.imap_host.clone())
                .map_err(|e| PartnerError::Channel(format!("Invalid IMAP TLS host: {e}")))?;
            let tls = connector
                .connect(server_name, tcp)
                .await
                .map_err(|e| PartnerError::Channel(format!("IMAP TLS handshake failed: {e}")))?;
            self.run_imap_session(tls).await
        } else {
            self.run_imap_session(tcp).await
        }
    }

    async fn run_imap_session<S>(&self, stream: S) -> Result<Vec<ParsedEmail>, PartnerError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        // Server greeting (* OK ...)
        reader
            .read_line(&mut line)
            .await
            .map_err(|e| PartnerError::Channel(format!("IMAP greeting read failed: {e}")))?;

        // 1. LOGIN
        imap_cmd(
            &mut reader,
            "A001",
            &format!(
                "LOGIN \"{}\" \"{}\"",
                imap_escape(&self.imap_user),
                imap_escape(&self.imap_password)
            ),
        )
        .await?;

        // 2. SELECT mailbox
        imap_cmd(
            &mut reader,
            "A002",
            &format!("SELECT \"{}\"", imap_escape(&self.imap_mailbox)),
        )
        .await?;

        // 3. UID SEARCH UNSEEN
        let search_lines = imap_cmd(&mut reader, "A003", "UID SEARCH UNSEEN").await?;
        let mut uids = Vec::new();
        for l in &search_lines {
            if let Some(rest) = l.strip_prefix("* SEARCH") {
                for tok in rest.split_whitespace() {
                    if !tok.is_empty() {
                        uids.push(tok.to_string());
                    }
                }
            }
        }

        let mut results = Vec::new();
        let mut tag_seq = 10u32;
        for uid in uids {
            if self
                .seen_uids
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&uid)
            {
                continue;
            }
            tag_seq += 1;
            let tag = format!("A{tag_seq:03}");
            let raw_msg = imap_fetch_literal(&mut reader, &tag, &uid).await?;
            if let Some(parsed) = parse_rfc2822_email(&uid, &raw_msg) {
                results.push(parsed);
            }
            if self.mark_seen {
                tag_seq += 1;
                let store_tag = format!("A{tag_seq:03}");
                let _ = imap_cmd(
                    &mut reader,
                    &store_tag,
                    &format!("UID STORE {uid} +FLAGS (\\Seen)"),
                )
                .await;
            }
            let mut seen = self.seen_uids.lock().unwrap_or_else(|e| e.into_inner());
            if seen.len() > 50_000 {
                seen.clear();
            }
            seen.insert(uid);
        }

        let _ = imap_cmd(&mut reader, "A999", "LOGOUT").await;
        Ok(results)
    }

    async fn smtp_send(
        &self,
        to_addr: &str,
        subject: &str,
        body: &str,
        in_reply_to: Option<&str>,
    ) -> Result<(), PartnerError> {
        let addr = format!("{}:{}", self.smtp_host, self.smtp_port);
        let tcp = TcpStream::connect(&addr)
            .await
            .map_err(|e| PartnerError::Channel(format!("SMTP connect `{addr}` failed: {e}")))?;

        if self.smtp_use_ssl {
            let connector = build_tls_connector()?;
            let server_name = ServerName::try_from(self.smtp_host.clone())
                .map_err(|e| PartnerError::Channel(format!("Invalid SMTP TLS host: {e}")))?;
            let tls = connector
                .connect(server_name, tcp)
                .await
                .map_err(|e| PartnerError::Channel(format!("SMTP TLS handshake failed: {e}")))?;
            self.run_smtp_session(tls, to_addr, subject, body, in_reply_to, false)
                .await
        } else if self.smtp_use_tls {
            let mut reader = BufReader::new(tcp);
            smtp_expect(&mut reader, &[220]).await?;
            smtp_write_line(&mut reader, "EHLO deeptutor.local").await?;
            smtp_expect(&mut reader, &[250]).await?;
            smtp_write_line(&mut reader, "STARTTLS").await?;
            smtp_expect(&mut reader, &[220]).await?;

            let tcp_inner = reader.into_inner();
            let connector = build_tls_connector()?;
            let server_name = ServerName::try_from(self.smtp_host.clone())
                .map_err(|e| PartnerError::Channel(format!("Invalid SMTP STARTTLS host: {e}")))?;
            let tls = connector
                .connect(server_name, tcp_inner)
                .await
                .map_err(|e| PartnerError::Channel(format!("SMTP STARTTLS upgrade failed: {e}")))?;
            self.run_smtp_session(tls, to_addr, subject, body, in_reply_to, true)
                .await
        } else {
            self.run_smtp_session(tcp, to_addr, subject, body, in_reply_to, false)
                .await
        }
    }

    async fn run_smtp_session<S>(
        &self,
        stream: S,
        to_addr: &str,
        subject: &str,
        body: &str,
        in_reply_to: Option<&str>,
        already_greeted: bool,
    ) -> Result<(), PartnerError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut reader = BufReader::new(stream);
        if !already_greeted {
            smtp_expect(&mut reader, &[220]).await?;
        }
        smtp_write_line(&mut reader, "EHLO deeptutor.local").await?;
        smtp_expect(&mut reader, &[250]).await?;

        if !self.smtp_user.is_empty() && !self.smtp_password.is_empty() {
            smtp_write_line(&mut reader, "AUTH LOGIN").await?;
            smtp_expect(&mut reader, &[334]).await?;
            let u_b64 = base64::engine::general_purpose::STANDARD.encode(self.smtp_user.as_bytes());
            smtp_write_line(&mut reader, &u_b64).await?;
            smtp_expect(&mut reader, &[334]).await?;
            let p_b64 =
                base64::engine::general_purpose::STANDARD.encode(self.smtp_password.as_bytes());
            smtp_write_line(&mut reader, &p_b64).await?;
            smtp_expect(&mut reader, &[235]).await?;
        }

        smtp_write_line(&mut reader, &format!("MAIL FROM:<{}>", self.from_address)).await?;
        smtp_expect(&mut reader, &[250]).await?;
        smtp_write_line(&mut reader, &format!("RCPT TO:<{to_addr}>")).await?;
        smtp_expect(&mut reader, &[250, 251]).await?;
        smtp_write_line(&mut reader, "DATA").await?;
        smtp_expect(&mut reader, &[354]).await?;

        let mut raw = String::new();
        raw.push_str(&format!("From: {}\r\n", self.from_address));
        raw.push_str(&format!("To: {to_addr}\r\n"));
        raw.push_str(&format!("Subject: {subject}\r\n"));
        if let Some(mid) = in_reply_to.filter(|s| !s.trim().is_empty()) {
            raw.push_str(&format!("In-Reply-To: {mid}\r\n"));
            raw.push_str(&format!("References: {mid}\r\n"));
        }
        raw.push_str("MIME-Version: 1.0\r\n");
        raw.push_str("Content-Type: text/plain; charset=UTF-8\r\n\r\n");
        for line in body.lines() {
            if line.starts_with('.') {
                raw.push('.');
            }
            raw.push_str(line);
            raw.push_str("\r\n");
        }
        raw.push_str(".\r\n");

        reader
            .get_mut()
            .write_all(raw.as_bytes())
            .await
            .map_err(|e| PartnerError::Channel(format!("SMTP DATA write failed: {e}")))?;
        reader
            .get_mut()
            .flush()
            .await
            .map_err(|e| PartnerError::Channel(format!("SMTP DATA flush failed: {e}")))?;
        smtp_expect(&mut reader, &[250]).await?;

        let _ = smtp_write_line(&mut reader, "QUIT").await;
        Ok(())
    }
}

fn imap_escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

async fn imap_cmd<S>(
    reader: &mut BufReader<S>,
    tag: &str,
    command: &str,
) -> Result<Vec<String>, PartnerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let wire = format!("{tag} {command}\r\n");
    reader
        .get_mut()
        .write_all(wire.as_bytes())
        .await
        .map_err(|e| PartnerError::Channel(format!("IMAP write error: {e}")))?;
    reader
        .get_mut()
        .flush()
        .await
        .map_err(|e| PartnerError::Channel(format!("IMAP flush error: {e}")))?;

    let mut lines = Vec::new();
    let ok_prefix = format!("{tag} OK");
    let no_prefix = format!("{tag} NO");
    let bad_prefix = format!("{tag} BAD");
    loop {
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .await
            .map_err(|e| PartnerError::Channel(format!("IMAP read error: {e}")))?;
        if n == 0 {
            return Err(PartnerError::Channel("IMAP unexpected EOF".into()));
        }
        let trimmed = line.trim_end_matches(['\r', '\n']).to_string();
        if trimmed.starts_with(&ok_prefix) {
            return Ok(lines);
        }
        if trimmed.starts_with(&no_prefix) || trimmed.starts_with(&bad_prefix) {
            return Err(PartnerError::Channel(format!(
                "IMAP command `{command}` failed: {trimmed}"
            )));
        }
        lines.push(trimmed);
    }
}

async fn imap_fetch_literal<S>(
    reader: &mut BufReader<S>,
    tag: &str,
    uid: &str,
) -> Result<String, PartnerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let wire = format!("{tag} UID FETCH {uid} (BODY.PEEK[])\r\n");
    reader
        .get_mut()
        .write_all(wire.as_bytes())
        .await
        .map_err(|e| PartnerError::Channel(format!("IMAP FETCH write error: {e}")))?;
    reader
        .get_mut()
        .flush()
        .await
        .map_err(|e| PartnerError::Channel(format!("IMAP FETCH flush error: {e}")))?;

    let ok_prefix = format!("{tag} OK");
    let no_prefix = format!("{tag} NO");
    let bad_prefix = format!("{tag} BAD");
    let mut collected = String::new();

    loop {
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .await
            .map_err(|e| PartnerError::Channel(format!("IMAP FETCH read error: {e}")))?;
        if n == 0 {
            return Err(PartnerError::Channel("IMAP FETCH unexpected EOF".into()));
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.starts_with(&ok_prefix) {
            return Ok(collected);
        }
        if trimmed.starts_with(&no_prefix) || trimmed.starts_with(&bad_prefix) {
            return Err(PartnerError::Channel(format!(
                "IMAP FETCH uid={uid} failed: {trimmed}"
            )));
        }
        if let Some(open) = trimmed.rfind('{')
            && let Some(close) = trimmed[open..].find('}')
            && let Ok(octets) = trimmed[open + 1..open + close].parse::<usize>()
        {
            let mut literal = vec![0u8; octets.min(2 * 1024 * 1024)];
            reader
                .read_exact(&mut literal)
                .await
                .map_err(|e| PartnerError::Channel(format!("IMAP literal read error: {e}")))?;
            collected.push_str(&String::from_utf8_lossy(&literal));
        }
    }
}

async fn smtp_write_line<S>(reader: &mut BufReader<S>, line: &str) -> Result<(), PartnerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let wire = format!("{line}\r\n");
    reader
        .get_mut()
        .write_all(wire.as_bytes())
        .await
        .map_err(|e| PartnerError::Channel(format!("SMTP write error: {e}")))?;
    reader
        .get_mut()
        .flush()
        .await
        .map_err(|e| PartnerError::Channel(format!("SMTP flush error: {e}")))
}

async fn smtp_expect<S>(reader: &mut BufReader<S>, allowed: &[u16]) -> Result<(), PartnerError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let mut line = String::new();
        let n = reader
            .read_line(&mut line)
            .await
            .map_err(|e| PartnerError::Channel(format!("SMTP read error: {e}")))?;
        if n == 0 {
            return Err(PartnerError::Channel("SMTP unexpected EOF".into()));
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.len() >= 3
            && let Ok(code) = trimmed[..3].parse::<u16>()
        {
            let is_continuation = trimmed.as_bytes().get(3) == Some(&b'-');
            if !is_continuation {
                if allowed.contains(&code) {
                    return Ok(());
                }
                return Err(PartnerError::Channel(format!(
                    "SMTP unexpected status {code}: {trimmed}"
                )));
            }
        }
    }
}

fn parse_rfc2822_email(uid: &str, raw: &str) -> Option<ParsedEmail> {
    let normalized = raw.replace("\r\n", "\n");
    let (header_block, body_raw) = normalized
        .split_once("\n\n")
        .unwrap_or((normalized.as_str(), ""));
    let mut from = String::new();
    let mut subject = String::new();
    let mut message_id = String::new();

    for line in header_block.lines() {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            match key.as_str() {
                "from" => from = extract_email_addr(val),
                "subject" => subject = val.to_string(),
                "message-id" => message_id = val.to_string(),
                _ => {}
            }
        }
    }
    let body = body_raw.trim().to_string();
    if from.is_empty() || (subject.is_empty() && body.is_empty()) {
        return None;
    }
    Some(ParsedEmail {
        uid: uid.to_string(),
        sender: from,
        subject,
        message_id,
        body,
    })
}

fn extract_email_addr(header_val: &str) -> String {
    if let Some(start) = header_val.find('<')
        && let Some(end) = header_val[start + 1..].find('>')
    {
        return header_val[start + 1..start + 1 + end].trim().to_string();
    }
    header_val.trim().to_string()
}

impl ChannelAdapter for EmailAdapter {
    fn channel_type(&self) -> &'static str {
        "email"
    }

    fn account_id(&self) -> &str {
        &self.account_id
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            text: true,
            image: false,
            file: false,
            audio: false,
            video: false,
            rich_text: false,
            edit_message: false,
            reply_message: true,
            streaming: false,
            group_chat: false,
            max_text_len: 12_000,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        self.consent_granted && !self.imap_host.is_empty() && !self.imap_user.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if !self.consent_granted {
                ctx.set_setup_state(
                    "action_required",
                    "Explicit consent_granted=true is required before email polling can start.",
                    None,
                );
                return Ok(());
            }
            if self.imap_host.is_empty() || self.imap_user.is_empty() {
                return Ok(());
            }

            loop {
                if ctx.cancel.is_cancelled() {
                    return Ok(());
                }
                let poll = tokio::select! {
                    () = ctx.cancel.cancelled() => return Ok(()),
                    res = self.poll_imap_once() => res,
                };
                match poll {
                    Ok(emails) => {
                        ctx.mark_connected();
                        for em in emails {
                            if !em.subject.is_empty() {
                                self.last_subject
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .insert(em.sender.clone(), em.subject.clone());
                            }
                            if !em.message_id.is_empty() {
                                self.last_message_id
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .insert(em.sender.clone(), em.message_id.clone());
                            }
                            let content = if em.subject.is_empty() {
                                em.body
                            } else if em.body.is_empty() {
                                em.subject.clone()
                            } else {
                                format!("Subject: {}\n\n{}", em.subject, em.body)
                            };
                            let msg_id = if em.message_id.is_empty() {
                                format!("uid:{}", em.uid)
                            } else {
                                em.message_id
                            };
                            let inbound = InboundMessage {
                                channel_id: "email".to_string(),
                                account_id: self.account_id.clone(),
                                partner_id: ctx.partner_id.clone(),
                                sender_id: em.sender.clone(),
                                conversation_id: em.sender,
                                thread_id: None,
                                message_id: msg_id,
                                content: MessageContent::text(content),
                                timestamp: now_unix_secs(),
                                is_group: false,
                                metadata: sanitize_metadata(json!({ "subject": em.subject })),
                            };
                            if ctx.inbound_tx.send(inbound).await.is_err() {
                                return Ok(());
                            }
                        }
                        tokio::select! {
                            () = ctx.cancel.cancelled() => return Ok(()),
                            () = tokio::time::sleep(Duration::from_millis(self.poll_interval_ms)) => {}
                        }
                    }
                    Err(err) => return Err(err),
                }
            }
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            if !self.consent_granted {
                return Err(PartnerError::Channel(
                    "Email send blocked: consent_granted is false".into(),
                ));
            }
            if self.smtp_host.is_empty() {
                return Err(PartnerError::Channel(
                    "Email smtp_host not configured".into(),
                ));
            }
            let base_subj = self
                .last_subject
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&message.conversation_id)
                .cloned()
                .unwrap_or_else(|| "DeepTutor Reply".to_string());
            let subject = if base_subj
                .to_ascii_lowercase()
                .starts_with(&self.subject_prefix.to_ascii_lowercase())
            {
                base_subj
            } else {
                format!("{}{}", self.subject_prefix, base_subj)
            };
            let in_reply_to = self
                .last_message_id
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&message.conversation_id)
                .cloned();
            self.smtp_send(
                &message.conversation_id,
                &subject,
                &message.content.as_text(),
                in_reply_to.as_deref(),
            )
            .await?;
            Ok(MessageReceipt {
                channel_id: "email".to_string(),
                conversation_id: message.conversation_id,
                message_id: String::new(),
                sent_at: now_unix_secs(),
            })
        })
    }
}

pub struct EmailAdapterFactory;

impl AdapterFactory for EmailAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "email"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(EmailAdapter::from_config(config)?))
    }
}
