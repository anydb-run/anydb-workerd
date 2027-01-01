use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::EMAIL_HDR_RAW_MIME;
use anydb_spi_worker::EmailBinding;
use anydb_spi_worker::EmailBlobRef;
use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::OutboundEmailReq;
use anydb_spi_worker::WorkerHost;

use crate::email_mime::build_from_builder_json;
use crate::email_mime::reject_ctl_or_nul;
use crate::email_mime::validate_header_name;
use crate::email_mime::validate_raw_mime;
use crate::ffi::AW_OK;
use crate::host::HostOpCtx;
use crate::host::HostSubmitCtx;
use crate::host::ParsedHostOp;
use crate::host::submit_binding_op;
use crate::json::JVal;
use crate::json::parse as json_parse;

const AW_HOST_EMAIL_SEND: i32 = 6;
const AW_HOST_EMAIL_READ: i32 = 7;

static EMAIL_BOUNDARY_SEQ: AtomicU64 = AtomicU64::new(0);

fn random_boundary_seed() -> u64 {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let mut buf = [0u8; 8];
        // SAFETY: `buf` is a valid writable buffer of `buf.len()` bytes.
        let read = unsafe { libc::getrandom(buf.as_mut_ptr().cast(), buf.len(), 0) };
        if read == buf.len() as isize {
            return u64::from_le_bytes(buf);
        }
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|dur| dur.as_nanos() as u64)
        .unwrap_or(0);
    let seq = EMAIL_BOUNDARY_SEQ.fetch_add(1, Ordering::Relaxed);
    nanos ^ seq.rotate_left(32)
}

fn json_u64(value: &JVal, key: &str) -> Option<u64> {
    match value.get(key) {
        Some(JVal::Num(num)) if *num >= 0.0 => Some(*num as u64),
        _ => None,
    }
}

fn parse_headers(root: &JVal) -> Vec<HeaderItem> {
    let Some(items) = root.get("header_li").and_then(JVal::as_arr) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let name = item.get("name").and_then(JVal::as_str)?;
            let val = item
                .get("val")
                .or_else(|| item.get("value"))
                .and_then(JVal::as_str)?;
            Some(HeaderItem::new(name, val))
        })
        .collect()
}

fn parse_body_bytes(root: &JVal) -> Vec<u8> {
    match root.get("body") {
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

fn error_reply(op_ctx: &HostOpCtx, status: i32, message: &str) {
    op_ctx.complete_payload(
        AW_OK,
        status,
        &[("content-type", "text/plain")],
        message.as_bytes(),
    );
}

fn parse_outbound_req(op_id: u64, trace_id: u64, root: &JVal) -> Result<OutboundEmailReq, String> {
    let mode = root.get("mode").and_then(JVal::as_str).unwrap_or("legacy");
    match mode {
        "builder" => {
            let seed = random_boundary_seed() ^ trace_id.rotate_left(17) ^ op_id.rotate_left(41);
            build_from_builder_json(root, parse_headers(root), seed)
        }
        "raw" => {
            let from = root
                .get("from")
                .and_then(JVal::as_str)
                .ok_or_else(|| String::from("missing email from"))?;
            let to = root
                .get("to")
                .and_then(JVal::as_str)
                .ok_or_else(|| String::from("missing email to"))?;
            reject_ctl_or_nul("from", from).and_then(|()| reject_ctl_or_nul("to", to))?;
            let raw = parse_body_bytes(root);
            validate_raw_mime(&raw)?;
            Ok(OutboundEmailReq {
                from: Box::from(from),
                to: Box::from(to),
                subject: Box::from(""),
                body: raw,
                header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
            })
        }
        _ => {
            let from = root
                .get("from")
                .and_then(JVal::as_str)
                .ok_or_else(|| String::from("missing email from"))?;
            let to = root
                .get("to")
                .and_then(JVal::as_str)
                .ok_or_else(|| String::from("missing email to"))?;
            let subject = root.get("subject").and_then(JVal::as_str).unwrap_or("");
            let header_li = parse_headers(root);
            reject_ctl_or_nul("from", from)
                .and_then(|()| reject_ctl_or_nul("to", to))
                .and_then(|()| reject_ctl_or_nul("subject", subject))?;
            for hdr in &header_li {
                validate_header_name(&hdr.name)
                    .and_then(|()| reject_ctl_or_nul(&hdr.name, &hdr.val))?;
            }
            Ok(OutboundEmailReq {
                from: Box::from(from),
                to: Box::from(to),
                subject: Box::from(subject),
                body: parse_body_bytes(root),
                header_li,
            })
        }
    }
}

async fn handle_email_send<H: EmailBinding>(host: &H, op: ParsedHostOp, op_ctx: HostOpCtx) {
    let Ok(root) = json_parse(&op.body) else {
        error_reply(&op_ctx, 400, "invalid email send payload");
        return;
    };
    let trace_id = json_u64(&root, "trace_id").unwrap_or(0);
    let hop_depth = json_u64(&root, "hop_depth").unwrap_or(0).min(255) as u8;
    let req = match parse_outbound_req(op.op_id, trace_id, &root) {
        Ok(req) => req,
        Err(msg) => {
            error_reply(&op_ctx, 400, &msg);
            return;
        }
    };
    let ctx = TriggerCtx {
        trace_id,
        hop_depth,
    };
    if op_ctx.is_cancelled() {
        return;
    }
    match host.send_email(&op.binding, req, ctx).await {
        Ok(res) => {
            let payload = format!(
                "{{\"message_id\":{},\"outbox_id\":{},\"accepted\":{}}}",
                res.message_id, res.outbox_id, res.accepted
            );
            op_ctx.complete_payload_vec(
                AW_OK,
                200,
                &[("content-type", "application/json")],
                payload.into_bytes(),
            );
        }
        Err(err) => error_reply(&op_ctx, 403, &err.to_string()),
    }
}

async fn handle_email_read<H: EmailBinding>(host: &H, op: ParsedHostOp, op_ctx: HostOpCtx) {
    let Ok(root) = json_parse(&op.body) else {
        error_reply(&op_ctx, 400, "invalid email read payload");
        return;
    };
    let Some(object_key) = root.get("object_key").and_then(JVal::as_str) else {
        error_reply(&op_ctx, 400, "missing object_key");
        return;
    };
    let Some(tenant_raw) = json_u64(&root, "tenant_id") else {
        error_reply(&op_ctx, 400, "missing tenant_id");
        return;
    };
    let Some(tenant_id) = TenantId::new(tenant_raw) else {
        error_reply(&op_ctx, 400, "invalid tenant_id");
        return;
    };
    let Some(account_id) = json_u64(&root, "account_id") else {
        error_reply(&op_ctx, 400, "missing account_id");
        return;
    };
    let Some(message_id) = json_u64(&root, "message_id") else {
        error_reply(&op_ctx, 400, "missing message_id");
        return;
    };
    let len = json_u64(&root, "len").unwrap_or(0);
    let offset = json_u64(&root, "offset").unwrap_or(0);
    let read_len = json_u64(&root, "read_len").unwrap_or(0);
    let read_len = usize::try_from(read_len).unwrap_or(usize::MAX);
    let blob = EmailBlobRef {
        tenant_id,
        account_id,
        message_id,
        object_key: Box::from(object_key),
        len,
    };
    if op_ctx.is_cancelled() {
        return;
    }
    match host.read_email_raw(&blob, offset, read_len).await {
        Ok(bytes) => {
            op_ctx.complete_payload_vec(
                AW_OK,
                200,
                &[("content-type", "application/octet-stream")],
                bytes,
            );
        }
        Err(err) => error_reply(&op_ctx, 403, &err.to_string()),
    }
}

pub(crate) fn email_send_submit<H: WorkerHost + EmailBinding + 'static>(
    submit: HostSubmitCtx,
) -> i32 {
    submit_binding_op::<H, _>(submit, AW_HOST_EMAIL_SEND, |host, op, ctx| {
        Box::pin(handle_email_send(host, op, ctx))
    })
}

pub(crate) fn email_read_submit<H: WorkerHost + EmailBinding + 'static>(
    submit: HostSubmitCtx,
) -> i32 {
    submit_binding_op::<H, _>(submit, AW_HOST_EMAIL_READ, |host, op, ctx| {
        Box::pin(handle_email_read(host, op, ctx))
    })
}
