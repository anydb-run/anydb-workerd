use std::cell::RefCell;
use std::mem::take;

use anydb_spi_worker::ValkeyHost;
use anydb_spi_worker::WorkerErr;
use anydb_spi_worker::WorkerHost;

use super::AW_HOST_VALKEY;
use super::HostBody;
use super::HostOpCtx;
use super::HostSubmitCtx;
use super::ParsedHostOp;
use super::is_unknown_commit_msg;
use super::submit_binding_op;
use crate::ffi::AW_OK;

const SCRATCH_INIT_CAP: usize = 4096;
const SCRATCH_MAX_RETAIN: usize = 1024 * 1024;
const MAX_VALKEY_FRAME_BYTES: usize = 16 * 1024 * 1024;

thread_local! {
    static VALKEY_OUT_BUF: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(SCRATCH_INIT_CAP));
}

struct OutBufGuard(Vec<u8>);

fn take_out_buf() -> OutBufGuard {
    let mut buf = VALKEY_OUT_BUF
        .try_with(|cell| {
            cell.try_borrow_mut()
                .map(|mut slot| take(&mut *slot))
                .unwrap_or_default()
        })
        .unwrap_or_default();
    buf.clear();
    if buf.capacity() < SCRATCH_INIT_CAP {
        buf.reserve(SCRATCH_INIT_CAP);
    }
    OutBufGuard(buf)
}

impl Drop for OutBufGuard {
    fn drop(&mut self) {
        let mut buf = take(&mut self.0);
        buf.clear();
        if buf.capacity() > SCRATCH_MAX_RETAIN {
            buf.shrink_to(SCRATCH_INIT_CAP);
        }
        let _ = VALKEY_OUT_BUF.try_with(|cell| {
            if let Ok(mut slot) = cell.try_borrow_mut() {
                *slot = buf;
            }
        });
    }
}

fn complete_ok(op_ctx: &HostOpCtx, body: &mut Vec<u8>) {
    op_ctx.complete_body(
        AW_OK,
        200,
        &[("content-type", "application/octet-stream")],
        HostBody::from_vec_or_slice(body),
    );
}

fn complete_err(op_ctx: &HostOpCtx, http_status: i32, msg: &str) {
    op_ctx.complete_payload(
        AW_OK,
        http_status,
        &[("content-type", "text/plain")],
        msg.as_bytes(),
    );
}

async fn handle_valkey<H: ValkeyHost>(host: &H, op: ParsedHostOp, op_ctx: HostOpCtx) {
    if op_ctx.is_cancelled() {
        return;
    }
    if op.binding.trim().is_empty() {
        complete_err(&op_ctx, 400, "missing valkey binding");
        return;
    }
    if op.body.len() < 4 {
        complete_err(&op_ctx, 400, "truncated valkey request frame");
        return;
    }
    if op.body.len() > MAX_VALKEY_FRAME_BYTES {
        complete_err(&op_ctx, 400, "valkey request frame exceeds maximum size");
        return;
    }
    let mut out = take_out_buf();
    let res = host
        .valkey_exec_raw_into(&op.binding, &op.body, &mut out.0)
        .await;
    if op_ctx.is_cancelled() {
        return;
    }
    match res {
        Ok(()) => {
            if out.0.len() < 4 {
                complete_err(&op_ctx, 500, "truncated valkey reply frame");
                return;
            }
            if out.0.len() > MAX_VALKEY_FRAME_BYTES {
                complete_err(&op_ctx, 500, "valkey reply frame exceeds maximum size");
                return;
            }
            complete_ok(&op_ctx, &mut out.0);
        }
        Err(err) => {
            let msg = err.to_string();
            if is_unknown_commit_msg(&msg) {
                op_ctx.mark_unknown_commit();
            }
            let status = match err {
                WorkerErr::BodyTooLarge { .. } => 413,
                _ => 500,
            };
            complete_err(&op_ctx, status, &msg);
        }
    }
}

pub(crate) fn submit<H: WorkerHost + ValkeyHost + 'static>(submit: HostSubmitCtx) -> i32 {
    submit_binding_op::<H, _>(submit, AW_HOST_VALKEY, |host, op, ctx| {
        Box::pin(handle_valkey(host, op, ctx))
    })
}
