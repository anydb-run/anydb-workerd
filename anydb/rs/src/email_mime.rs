use core::str::from_utf8;

use anydb_spi_worker::EMAIL_HDR_ENVELOPE_BCC;
use anydb_spi_worker::EMAIL_HDR_RAW_MIME;
use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::OutboundEmailReq;

use crate::json::JVal;

const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const MAX_SMTP_LINE_LEN: usize = 998;

pub(crate) fn reject_ctl_or_nul(field: &str, value: &str) -> Result<(), String> {
    if value.bytes().any(|b| matches!(b, b'\r' | b'\n' | b'\0')) {
        return Err(format!("header injection control byte in {field}"));
    }
    Ok(())
}

pub(crate) fn validate_header_name(name: &str) -> Result<(), String> {
    if name.is_empty() || !name.bytes().all(|b| matches!(b, b'!'..=b'~') && b != b':') {
        return Err(format!("invalid RFC 5322 header field name: {name}"));
    }
    Ok(())
}

fn is_reserved_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "from"
            | "to"
            | "cc"
            | "bcc"
            | "subject"
            | "reply-to"
            | "in-reply-to"
            | "references"
            | "auto-submitted"
            | "mime-version"
            | "content-type"
            | "content-transfer-encoding"
            | "content-disposition"
    ) || lower == EMAIL_HDR_ENVELOPE_BCC
        || lower == EMAIL_HDR_RAW_MIME
}

pub(crate) fn validate_raw_mime(raw: &[u8]) -> Result<(), String> {
    if raw.contains(&0) {
        return Err(String::from("NUL byte in raw MIME email"));
    }
    let mut line_start = 0usize;
    let mut in_header = false;
    let mut saw_header = false;
    let mut idx = 0usize;
    while idx < raw.len() {
        if raw[idx] == b'\r' {
            if raw.get(idx + 1) != Some(&b'\n') {
                return Err(String::from("bare CR in raw MIME email headers"));
            }
            let line = &raw[line_start..idx];
            if line.is_empty() {
                break;
            }
            if !matches!(line.first(), Some(b' ' | b'\t')) {
                let Some(colon) = line.iter().position(|&b| b == b':') else {
                    return Err(String::from("malformed header line in raw MIME email"));
                };
                let name = from_utf8(&line[..colon])
                    .map_err(|_| String::from("non-UTF8 header name in raw MIME"))?;
                validate_header_name(name.trim_end())?;
                in_header = true;
                saw_header = true;
            } else if !in_header {
                return Err(String::from("folded header without preceding field"));
            }
            idx += 2;
            line_start = idx;
            continue;
        }
        if raw[idx] == b'\n' {
            return Err(String::from("bare LF in raw MIME email headers"));
        }
        idx += 1;
    }
    if !saw_header {
        return Err(String::from("raw MIME email requires RFC 5322 headers"));
    }
    Ok(())
}

fn parse_addr_value(val: &JVal, field: &str) -> Result<Option<(String, String)>, String> {
    match val {
        JVal::Str(raw) => {
            reject_ctl_or_nul(field, raw)?;
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            if trimmed.ends_with('>')
                && let Some(lt) = trimmed.rfind('<')
            {
                let mailbox = trimmed[lt + 1..trimmed.len() - 1].trim();
                if mailbox.is_empty() || !mailbox.contains('@') {
                    return Err(format!("invalid mailbox address in {field}"));
                }
                return Ok(Some((mailbox.to_owned(), trimmed.to_owned())));
            }
            if !trimmed.contains('@') {
                return Err(format!("invalid mailbox address in {field}"));
            }
            Ok(Some((trimmed.to_owned(), trimmed.to_owned())))
        }
        JVal::Obj(_) => {
            let email = val.get("email").and_then(JVal::as_str).unwrap_or("").trim();
            reject_ctl_or_nul(field, email)?;
            if email.is_empty() || !email.contains('@') {
                return Err(format!("invalid mailbox address in {field}"));
            }
            let name = val.get("name").and_then(JVal::as_str).unwrap_or("").trim();
            reject_ctl_or_nul(field, name)?;
            let formatted = if name.is_empty() {
                email.to_owned()
            } else {
                let esc = escape_quoted(name);
                format!("\"{esc}\" <{email}>")
            };
            Ok(Some((email.to_owned(), formatted)))
        }
        _ => Ok(None),
    }
}

fn parse_addr_list(root: &JVal, key: &str) -> Result<Vec<(String, String)>, String> {
    let Some(items) = root.get(key).and_then(JVal::as_arr) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if let Some(pair) = parse_addr_value(item, key)? {
            out.push(pair);
        }
    }
    Ok(out)
}

fn escape_quoted(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if matches!(ch, '\\' | '"') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn normalize_crlf(raw: &str) -> Vec<u8> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() + 16);
    let mut idx = 0usize;
    while idx < bytes.len() {
        match bytes[idx] {
            b'\r' => {
                out.extend_from_slice(b"\r\n");
                idx += if bytes.get(idx + 1) == Some(&b'\n') {
                    2
                } else {
                    1
                };
            }
            b'\n' => {
                out.extend_from_slice(b"\r\n");
                idx += 1;
            }
            b => {
                out.push(b);
                idx += 1;
            }
        }
    }
    out
}

fn encode_base64_mime(input: &[u8]) -> Vec<u8> {
    if input.is_empty() {
        return Vec::new();
    }
    let raw_len = input.len().div_ceil(3) * 4;
    let line_cnt = raw_len.div_ceil(76);
    let mut out = Vec::with_capacity(raw_len + line_cnt * 2);
    let mut col = 0usize;
    let mut idx = 0usize;
    while idx < input.len() {
        let b0 = input[idx];
        let b1 = input.get(idx + 1).copied();
        let b2 = input.get(idx + 2).copied();
        let quad = [
            B64_TABLE[usize::from(b0 >> 2)],
            B64_TABLE[usize::from(((b0 & 0x03) << 4) | (b1.unwrap_or(0) >> 4))],
            if b1.is_some() {
                B64_TABLE[usize::from(((b1.unwrap_or(0) & 0x0f) << 2) | (b2.unwrap_or(0) >> 6))]
            } else {
                b'='
            },
            if b2.is_some() {
                B64_TABLE[usize::from(b2.unwrap_or(0) & 0x3f)]
            } else {
                b'='
            },
        ];
        for ch in quad {
            if col == 76 {
                out.extend_from_slice(b"\r\n");
                col = 0;
            }
            out.push(ch);
            col += 1;
        }
        idx += 3;
    }
    out
}

fn parse_bytes_arr(val: Option<&JVal>) -> Vec<u8> {
    match val {
        Some(JVal::Str(text)) => text.as_bytes().to_vec(),
        Some(JVal::Arr(items)) => items
            .iter()
            .filter_map(|item| match item {
                JVal::Num(num) if (0.0..=255.0).contains(num) => Some(*num as u8),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn write_text_part(out: &mut Vec<u8>, media_type: &str, text: &str) {
    let norm = normalize_crlf(text);
    let long = norm.contains(&0)
        || norm
            .split(|&b| b == b'\n')
            .any(|l| l.len() > MAX_SMTP_LINE_LEN);
    out.extend_from_slice(format!("Content-Type: {media_type}; charset=\"utf-8\"\r\n").as_bytes());
    if long {
        out.extend_from_slice(b"Content-Transfer-Encoding: base64\r\n\r\n");
        out.extend_from_slice(&encode_base64_mime(&norm));
    } else {
        out.extend_from_slice(b"Content-Transfer-Encoding: 8bit\r\n\r\n");
        out.extend_from_slice(&norm);
    }
    if !out.ends_with(b"\r\n") {
        out.extend_from_slice(b"\r\n");
    }
}

pub(crate) fn build_from_builder_json(
    root: &JVal,
    header_li: Vec<HeaderItem>,
    seed: u64,
) -> Result<OutboundEmailReq, String> {
    let Some(from_val) = root.get("from") else {
        return Err(String::from("missing email from"));
    };
    let Some((from_mail, _)) = parse_addr_value(from_val, "from")? else {
        return Err(String::from("missing email from"));
    };
    let to_li = parse_addr_list(root, "to_li")?;
    let cc_li = parse_addr_list(root, "cc_li")?;
    let bcc_li = parse_addr_list(root, "bcc_li")?;
    if to_li.is_empty() && cc_li.is_empty() && bcc_li.is_empty() {
        return Err(String::from(
            "email builder requires at least one of to, cc, or bcc",
        ));
    }

    let subject = root.get("subject").and_then(JVal::as_str).unwrap_or("");
    reject_ctl_or_nul("subject", subject)?;

    for hdr in &header_li {
        validate_header_name(&hdr.name)?;
        reject_ctl_or_nul(&hdr.name, &hdr.val)?;
        if is_reserved_header(&hdr.name) {
            return Err(format!("custom header cannot override {}", hdr.name));
        }
    }

    let text = root.get("text").and_then(JVal::as_str);
    let html = root.get("html").and_then(JVal::as_str);
    let attachments = root
        .get("attachment_li")
        .and_then(JVal::as_arr)
        .unwrap_or(&[]);
    if text.is_none() && html.is_none() && attachments.is_empty() {
        return Err(String::from(
            "email builder requires text, html, or attachments",
        ));
    }

    let mut out_headers = Vec::with_capacity(header_li.len() + 6);
    if !cc_li.is_empty() {
        let cc_hdr: Vec<&str> = cc_li.iter().map(|(_, f)| f.as_str()).collect();
        out_headers.push(HeaderItem::new("Cc", cc_hdr.join(", ")));
    }
    if let Some(reply_to_val) = root.get("reply_to")
        && let Some((_, formatted)) = parse_addr_value(reply_to_val, "reply_to")?
    {
        out_headers.push(HeaderItem::new("Reply-To", formatted));
    }
    out_headers.extend(header_li);

    let (content_type, transfer_enc, body) = if attachments.is_empty() {
        match (text, html) {
            (Some(plain), None) => {
                let norm = normalize_crlf(plain);
                if norm.contains(&0)
                    || norm
                        .split(|&b| b == b'\n')
                        .any(|l| l.len() > MAX_SMTP_LINE_LEN)
                {
                    (
                        String::from("text/plain; charset=\"utf-8\""),
                        Some("base64"),
                        encode_base64_mime(&norm),
                    )
                } else {
                    (
                        String::from("text/plain; charset=\"utf-8\""),
                        Some("8bit"),
                        norm,
                    )
                }
            }
            (None, Some(markup)) => {
                let norm = normalize_crlf(markup);
                if norm.contains(&0)
                    || norm
                        .split(|&b| b == b'\n')
                        .any(|l| l.len() > MAX_SMTP_LINE_LEN)
                {
                    (
                        String::from("text/html; charset=\"utf-8\""),
                        Some("base64"),
                        encode_base64_mime(&norm),
                    )
                } else {
                    (
                        String::from("text/html; charset=\"utf-8\""),
                        Some("8bit"),
                        norm,
                    )
                }
            }
            (Some(plain), Some(markup)) => {
                let bnd = format!("anydb-alt-{seed:016x}");
                let mut buf = Vec::with_capacity(plain.len() + markup.len() + 192);
                buf.extend_from_slice(format!("--{bnd}\r\n").as_bytes());
                write_text_part(&mut buf, "text/plain", plain);
                buf.extend_from_slice(format!("--{bnd}\r\n").as_bytes());
                write_text_part(&mut buf, "text/html", markup);
                buf.extend_from_slice(format!("--{bnd}--\r\n").as_bytes());
                (
                    format!("multipart/alternative; boundary=\"{bnd}\""),
                    None,
                    buf,
                )
            }
            (None, None) => return Err(String::from("missing email body")),
        }
    } else {
        let mix = format!("anydb-mix-{seed:016x}");
        let mut buf = Vec::with_capacity(512);
        match (text, html) {
            (Some(plain), Some(markup)) => {
                let alt = format!("anydb-alt-{seed:016x}");
                buf.extend_from_slice(format!("--{mix}\r\n").as_bytes());
                buf.extend_from_slice(
                    format!("Content-Type: multipart/alternative; boundary=\"{alt}\"\r\n\r\n")
                        .as_bytes(),
                );
                buf.extend_from_slice(format!("--{alt}\r\n").as_bytes());
                write_text_part(&mut buf, "text/plain", plain);
                buf.extend_from_slice(format!("--{alt}\r\n").as_bytes());
                write_text_part(&mut buf, "text/html", markup);
                buf.extend_from_slice(format!("--{alt}--\r\n").as_bytes());
            }
            (Some(plain), None) => {
                buf.extend_from_slice(format!("--{mix}\r\n").as_bytes());
                write_text_part(&mut buf, "text/plain", plain);
            }
            (None, Some(markup)) => {
                buf.extend_from_slice(format!("--{mix}\r\n").as_bytes());
                write_text_part(&mut buf, "text/html", markup);
            }
            (None, None) => {}
        }
        for att in attachments {
            let filename = att
                .get("filename")
                .and_then(JVal::as_str)
                .unwrap_or("attachment.bin");
            let ctype = att
                .get("type")
                .or_else(|| att.get("content_type"))
                .and_then(JVal::as_str)
                .unwrap_or("application/octet-stream");
            let disp = att
                .get("disposition")
                .and_then(JVal::as_str)
                .unwrap_or("attachment");
            reject_ctl_or_nul("attachment.filename", filename)?;
            reject_ctl_or_nul("attachment.type", ctype)?;
            if !ctype.contains('/') {
                return Err(String::from("invalid attachment media type"));
            }
            let esc_name = escape_quoted(filename.trim());
            buf.extend_from_slice(format!("--{mix}\r\n").as_bytes());
            buf.extend_from_slice(
                format!("Content-Type: {}; name=\"{esc_name}\"\r\n", ctype.trim()).as_bytes(),
            );
            if disp == "inline" {
                let cid = att
                    .get("contentId")
                    .or_else(|| att.get("content_id"))
                    .and_then(JVal::as_str)
                    .unwrap_or("");
                reject_ctl_or_nul("attachment.contentId", cid)?;
                let clean_cid = cid.trim().trim_start_matches('<').trim_end_matches('>');
                if clean_cid.is_empty() {
                    return Err(String::from("inline attachment requires contentId"));
                }
                buf.extend_from_slice(
                    format!("Content-Disposition: inline; filename=\"{esc_name}\"\r\n").as_bytes(),
                );
                buf.extend_from_slice(format!("Content-ID: <{clean_cid}>\r\n").as_bytes());
            } else {
                buf.extend_from_slice(
                    format!("Content-Disposition: attachment; filename=\"{esc_name}\"\r\n")
                        .as_bytes(),
                );
            }
            buf.extend_from_slice(b"Content-Transfer-Encoding: base64\r\n\r\n");
            buf.extend_from_slice(&encode_base64_mime(&parse_bytes_arr(att.get("content"))));
            buf.extend_from_slice(b"\r\n");
        }
        buf.extend_from_slice(format!("--{mix}--\r\n").as_bytes());
        (format!("multipart/mixed; boundary=\"{mix}\""), None, buf)
    };

    out_headers.push(HeaderItem::new("MIME-Version", "1.0"));
    out_headers.push(HeaderItem::new("Content-Type", content_type));
    if let Some(enc) = transfer_enc {
        out_headers.push(HeaderItem::new("Content-Transfer-Encoding", enc));
    }
    if !bcc_li.is_empty() {
        let bcc_addrs: Vec<&str> = bcc_li.iter().map(|(addr, _)| addr.as_str()).collect();
        out_headers.push(HeaderItem::new(EMAIL_HDR_ENVELOPE_BCC, bcc_addrs.join(",")));
    }

    let to_addrs: Vec<&str> = to_li.iter().map(|(addr, _)| addr.as_str()).collect();
    Ok(OutboundEmailReq {
        from: Box::from(from_mail),
        to: Box::from(to_addrs.join(",")),
        subject: Box::from(subject),
        body,
        header_li: out_headers,
    })
}
