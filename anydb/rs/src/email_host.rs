use std::ffi::c_void;
use std::rc::Rc;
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
use crate::ffi::AwHostCompleteFn;
use crate::ffi::AwHostOp;
use crate::host::AW_ERR_HOST;
use crate::host::AW_ERR_UNSUPPORTED;
use crate::host::HostBridge;
use crate::host::HostOpCtx;
use crate::host::copy_bytes;
use crate::host::cstr_raw;
use crate::json::JVal;
use crate::json::parse as json_parse;

const AW_OK: i32 = 0;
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

pub unsafe extern "C" fn email_send_submit<H: WorkerHost + EmailBinding + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() || op.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
    let bridge = unsafe { &*user_data.cast::<HostBridge<H>>() };
    if !bridge.state.can_accept() {
        return AW_ERR_HOST;
    }
    // SAFETY: op stays valid for this callback and fields are copied immediately.
    let op = unsafe { &*op };
    if op.kind != AW_HOST_EMAIL_SEND || op.request.is_null() {
        return AW_ERR_UNSUPPORTED;
    }
    // SAFETY: request is owned by the C++ host call state during this callback.
    let request = unsafe { &*op.request };
    let binding = cstr_raw(op.binding);
    let body = copy_bytes(request.body, request.body_len);
    let host = bridge.host;
    let wake = bridge.wake_fd;
    let state = Rc::clone(&bridge.state);
    state.spawn_op(op_id, complete, complete_ctx, wake, move |op_ctx| {
        Box::pin(async move {
            let Ok(root) = json_parse(&body) else {
                error_reply(&op_ctx, 400, "invalid email send payload");
                return;
            };
            let trace_id = json_u64(&root, "trace_id").unwrap_or(0);
            let hop_depth = json_u64(&root, "hop_depth").unwrap_or(0).min(255) as u8;
            let mode = root.get("mode").and_then(JVal::as_str).unwrap_or("legacy");
            let req = match mode {
                "builder" => {
                    let seed =
                        random_boundary_seed() ^ trace_id.rotate_left(17) ^ op_id.rotate_left(41);
                    match build_from_builder_json(&root, parse_headers(&root), seed) {
                        Ok(built) => built,
                        Err(msg) => {
                            error_reply(&op_ctx, 400, &msg);
                            return;
                        }
                    }
                }
                "raw" => {
                    let Some(from) = root.get("from").and_then(JVal::as_str) else {
                        error_reply(&op_ctx, 400, "missing email from");
                        return;
                    };
                    let Some(to) = root.get("to").and_then(JVal::as_str) else {
                        error_reply(&op_ctx, 400, "missing email to");
                        return;
                    };
                    if let Err(msg) =
                        reject_ctl_or_nul("from", from).and_then(|()| reject_ctl_or_nul("to", to))
                    {
                        error_reply(&op_ctx, 400, &msg);
                        return;
                    }
                    let raw = parse_body_bytes(&root);
                    if let Err(msg) = validate_raw_mime(&raw) {
                        error_reply(&op_ctx, 400, &msg);
                        return;
                    }
                    OutboundEmailReq {
                        from: Box::from(from),
                        to: Box::from(to),
                        subject: Box::from(""),
                        body: raw,
                        header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
                    }
                }
                _ => {
                    let Some(from) = root.get("from").and_then(JVal::as_str) else {
                        error_reply(&op_ctx, 400, "missing email from");
                        return;
                    };
                    let Some(to) = root.get("to").and_then(JVal::as_str) else {
                        error_reply(&op_ctx, 400, "missing email to");
                        return;
                    };
                    let subject = root.get("subject").and_then(JVal::as_str).unwrap_or("");
                    let header_li = parse_headers(&root);
                    if let Err(msg) = reject_ctl_or_nul("from", from)
                        .and_then(|()| reject_ctl_or_nul("to", to))
                        .and_then(|()| reject_ctl_or_nul("subject", subject))
                    {
                        error_reply(&op_ctx, 400, &msg);
                        return;
                    }
                    for hdr in &header_li {
                        if let Err(msg) = validate_header_name(&hdr.name)
                            .and_then(|()| reject_ctl_or_nul(&hdr.name, &hdr.val))
                        {
                            error_reply(&op_ctx, 400, &msg);
                            return;
                        }
                    }
                    OutboundEmailReq {
                        from: Box::from(from),
                        to: Box::from(to),
                        subject: Box::from(subject),
                        body: parse_body_bytes(&root),
                        header_li,
                    }
                }
            };
            let ctx = TriggerCtx {
                trace_id,
                hop_depth,
            };
            if op_ctx.is_cancelled() {
                return;
            }
            // SAFETY: host outlives the engine and every in-flight call.
            let host_ref = unsafe { &*host };
            match host_ref.send_email(&binding, req, ctx).await {
                Ok(res) => {
                    let payload = format!(
                        "{{\"message_id\":{},\"outbox_id\":{},\"accepted\":{}}}",
                        res.message_id, res.outbox_id, res.accepted
                    );
                    op_ctx.complete_payload(
                        AW_OK,
                        200,
                        &[("content-type", "application/json")],
                        payload.as_bytes(),
                    );
                }
                Err(err) => error_reply(&op_ctx, 403, &err.to_string()),
            }
        })
    });
    AW_OK
}

pub unsafe extern "C" fn email_read_submit<H: WorkerHost + EmailBinding + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() || op.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
    let bridge = unsafe { &*user_data.cast::<HostBridge<H>>() };
    if !bridge.state.can_accept() {
        return AW_ERR_HOST;
    }
    // SAFETY: op stays valid for this callback and fields are copied immediately.
    let op = unsafe { &*op };
    if op.kind != AW_HOST_EMAIL_READ || op.request.is_null() {
        return AW_ERR_UNSUPPORTED;
    }
    // SAFETY: request is owned by the C++ host call state during this callback.
    let request = unsafe { &*op.request };
    let body = copy_bytes(request.body, request.body_len);
    let host = bridge.host;
    let wake = bridge.wake_fd;
    let state = Rc::clone(&bridge.state);
    state.spawn_op(op_id, complete, complete_ctx, wake, move |op_ctx| {
        Box::pin(async move {
            let Ok(root) = json_parse(&body) else {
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
            // SAFETY: host outlives the engine and every in-flight call.
            let host_ref = unsafe { &*host };
            match host_ref.read_email_raw(&blob, offset, read_len).await {
                Ok(bytes) => {
                    op_ctx.complete_payload(
                        AW_OK,
                        200,
                        &[("content-type", "application/octet-stream")],
                        &bytes,
                    );
                }
                Err(err) => error_reply(&op_ctx, 403, &err.to_string()),
            }
        })
    });
    AW_OK
}
