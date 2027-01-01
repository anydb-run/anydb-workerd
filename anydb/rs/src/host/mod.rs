pub(crate) mod codec;
mod obj;
mod sql;
mod stream;
mod valkey;

use std::cell::Cell;
use std::cell::RefCell;
use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_void;
use std::future::Future;
use std::future::poll_fn;
use std::pin::Pin;
use std::ptr;
use std::rc::Rc;
use std::rc::Weak;
use std::slice;
use std::task::Poll;
use std::time::Duration;

use anydb_spi_worker::EmailBinding;
use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::ValkeyHost;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerMethod;
use anydb_spi_worker::WorkerReq;
use anydb_spi_worker::WorkerRes;
use anydb_spi_worker::WorkerResult;
use ihash::HashMap;
use ihash::HashMapExt;
pub use stream::connect_submit;

use crate::email_host::email_read_submit;
use crate::email_host::email_send_submit;
use crate::ffi::AW_OK;
use crate::ffi::AwHeader;
use crate::ffi::AwHostCompleteFn;
use crate::ffi::AwHostOp;
use crate::ffi::AwHostResult;
use crate::ffi::AwHostStream;
use crate::ffi::AwRequest;

const AW_HOST_FETCH: i32 = 1;
const AW_HOST_CONNECT: i32 = 2;
pub(crate) const AW_HOST_SQL: i32 = 3;
const AW_HOST_OBJ: i32 = 5;
const AW_HOST_EMAIL_SEND: i32 = 6;
const AW_HOST_EMAIL_READ: i32 = 7;
pub(crate) const AW_HOST_VALKEY: i32 = 8;
pub(crate) const AW_ERR_HOST: i32 = -5;
pub(crate) const AW_ERR_UNSUPPORTED: i32 = -6;
const HOST_TIMEOUT: Duration = Duration::from_secs(30);
const HOST_MAX_RES_BYTE: usize = 64 * 1024 * 1024;

type HostOpFuture = Pin<Box<dyn Future<Output = ()>>>;
pub(crate) type LocalBoxFuture<'a> = Pin<Box<dyn Future<Output = ()> + 'a>>;

/// Raw FFI submission parameters handed from the C++ engine to Rust.
#[derive(Clone, Copy)]
pub(crate) struct HostSubmitCtx {
    pub user_data: *mut c_void,
    pub op_id: u64,
    pub op: *const AwHostOp,
    pub complete: AwHostCompleteFn,
    pub complete_ctx: *mut c_void,
}

/// Safe parsed copy of an `AwHostOp` prepared by `submit_binding_op`.
pub(crate) struct ParsedHostOp {
    pub op_id: u64,
    pub binding: String,
    pub method: WorkerMethod,
    pub url: String,
    pub header_li: Vec<HeaderItem>,
    pub body: Vec<u8>,
    pub request_stream: *const AwHostStream,
}

/// Shared cancellation and completion flags for one in-flight host operation.
pub(crate) struct HostOpCtx {
    cancelled: Rc<Cell<bool>>,
    completed: Rc<Cell<bool>>,
    unknown_commit: Rc<Cell<bool>>,
    bridge: Weak<HostBridgeState>,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
    wake: i32,
}

impl HostOpCtx {
    pub(crate) fn wake_fd(&self) -> i32 {
        self.wake
    }

    pub(crate) fn bridge_state(&self) -> Option<Rc<HostBridgeState>> {
        self.bridge.upgrade()
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.get()
    }

    pub(crate) fn try_claim_complete(&self) -> bool {
        if self.cancelled.get() || self.completed.get() {
            return false;
        }
        self.completed.set(true);
        true
    }

    pub(crate) fn mark_unknown_commit(&self) {
        if !self.cancelled.get() {
            self.unknown_commit.set(true);
        }
    }

    /// Claims completion and delivers a payload result to the waiting host call.
    pub(crate) fn complete_payload(
        &self,
        status: i32,
        http_status: i32,
        header_pairs: &[(&str, &str)],
        body: &[u8],
    ) {
        let _ =
            self.complete_payload_stream(status, http_status, header_pairs, body, ptr::null_mut());
    }

    /// Claims completion and delivers a payload plus an optional response stream to the host call.
    pub(crate) fn complete_payload_stream(
        &self,
        status: i32,
        http_status: i32,
        header_pairs: &[(&str, &str)],
        body: &[u8],
        stream: *mut AwHostStream,
    ) -> bool {
        if !self.try_claim_complete() {
            return false;
        }
        let names: Vec<CString> = header_pairs
            .iter()
            .map(|(n, _)| CString::new(*n).unwrap_or_default())
            .collect();
        let values: Vec<CString> = header_pairs
            .iter()
            .map(|(_, v)| CString::new(*v).unwrap_or_default())
            .collect();
        let headers: Vec<AwHeader> = names
            .iter()
            .zip(values.iter())
            .map(|(name, value)| AwHeader {
                name: name.as_ptr(),
                value: value.as_ptr(),
            })
            .collect();
        let result = AwHostResult {
            status,
            http_status,
            message: ptr::null(),
            body: if body.is_empty() {
                ptr::null()
            } else {
                body.as_ptr()
            },
            body_len: body.len(),
            headers: if headers.is_empty() {
                ptr::null()
            } else {
                headers.as_ptr()
            },
            header_count: headers.len(),
            stream: stream.cast_const(),
        };
        // SAFETY: C++ copies the result synchronously before returning.
        unsafe { (self.complete)(self.complete_ctx, ptr::from_ref(&result)) };
        wake_fd(self.wake);
        true
    }

    /// Claims completion and delivers a failure result to the waiting host call.
    pub(crate) fn complete_error(&self, status: i32, message: &str) {
        if !self.try_claim_complete() {
            return;
        }
        complete_error(self.complete, self.complete_ctx, status, message);
        wake_fd(self.wake);
    }

    /// Claims completion and hands a connected stream handle back to the host call.
    pub(crate) fn complete_stream(&self, stream: *mut AwHostStream) {
        if !self.try_claim_complete() {
            return;
        }
        let result = AwHostResult {
            status: AW_OK,
            http_status: 200,
            message: ptr::null(),
            body: ptr::null(),
            body_len: 0,
            headers: ptr::null(),
            header_count: 0,
            stream,
        };
        // SAFETY: C++ copies the result synchronously before returning.
        unsafe { (self.complete)(self.complete_ctx, ptr::from_ref(&result)) };
        wake_fd(self.wake);
    }
}

pub(crate) struct HostSpawnMeta {
    pub(crate) op_id: u64,
    pub(crate) complete: AwHostCompleteFn,
    pub(crate) complete_ctx: *mut c_void,
    pub(crate) wake: i32,
    pub(crate) abort_on_call_drop: bool,
}

struct OpEntry {
    slot: Rc<RefCell<Option<HostOpFuture>>>,
    join: Option<hio::JoinHandle<()>>,
    cancelled: Rc<Cell<bool>>,
    completed: Rc<Cell<bool>>,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
    wake: i32,
    abort_on_call_drop: bool,
}

/// Tracks active host operations and their cancellation state.
pub(crate) struct HostBridgeState {
    ops: RefCell<HashMap<u64, OpEntry>>,
    closed: Cell<bool>,
    call_cancelled: Cell<bool>,
    unknown_commit: Rc<Cell<bool>>,
}

impl Default for HostBridgeState {
    fn default() -> Self {
        Self::new()
    }
}

impl HostBridgeState {
    pub(crate) fn new() -> Self {
        Self {
            ops: RefCell::new(HashMap::new()),
            closed: Cell::new(false),
            call_cancelled: Cell::new(false),
            unknown_commit: Rc::new(Cell::new(false)),
        }
    }

    pub(crate) fn can_accept(&self) -> bool {
        !self.closed.get() && !self.call_cancelled.get()
    }

    pub(crate) fn mark_call_cancelled(&self) {
        self.call_cancelled.set(true);
    }

    pub(crate) fn active_cnt(&self) -> usize {
        self.ops.borrow().len()
    }

    pub(crate) fn take_unknown_commit(&self) -> bool {
        let unknown = self.unknown_commit.get();
        self.reset_call_flags();
        unknown
    }

    /// Clears per-call flags so stale state never leaks into the next call.
    pub(crate) fn reset_call_flags(&self) {
        self.unknown_commit.set(false);
        self.call_cancelled.set(false);
    }

    pub(crate) fn spawn_op<F>(
        self: &Rc<Self>,
        op_id: u64,
        complete: AwHostCompleteFn,
        complete_ctx: *mut c_void,
        wake: i32,
        build: F,
    ) where
        F: FnOnce(HostOpCtx) -> HostOpFuture,
    {
        self.spawn_op_with_meta(
            HostSpawnMeta {
                op_id,
                complete,
                complete_ctx,
                wake,
                abort_on_call_drop: true,
            },
            build,
        );
    }

    pub(crate) fn spawn_op_with_meta<F>(self: &Rc<Self>, meta: HostSpawnMeta, build: F)
    where
        F: FnOnce(HostOpCtx) -> HostOpFuture,
    {
        let HostSpawnMeta {
            op_id,
            complete,
            complete_ctx,
            wake,
            abort_on_call_drop,
        } = meta;
        if !self.can_accept() {
            let reason = if self.closed.get() {
                "host bridge closed"
            } else {
                "host call cancelled"
            };
            complete_error(complete, complete_ctx, AW_ERR_HOST, reason);
            return;
        }
        let slot: Rc<RefCell<Option<HostOpFuture>>> = Rc::new(RefCell::new(None));
        let cancelled = Rc::new(Cell::new(false));
        let completed = Rc::new(Cell::new(false));
        let op_ctx = HostOpCtx {
            cancelled: Rc::clone(&cancelled),
            completed: Rc::clone(&completed),
            unknown_commit: Rc::clone(&self.unknown_commit),
            bridge: Rc::downgrade(self),
            complete,
            complete_ctx,
            wake,
        };
        if let Ok(mut guard) = slot.try_borrow_mut() {
            *guard = Some(build(op_ctx));
        } else {
            complete_error(complete, complete_ctx, AW_ERR_HOST, "host op init failed");
            return;
        }
        let slot_task = Rc::clone(&slot);
        let completed_task = Rc::clone(&completed);
        let cancelled_task = Rc::clone(&cancelled);
        let weak = Rc::downgrade(self);
        let join = hio::spawn_local(poll_fn(move |cx| {
            let ready = {
                let mut guard = match slot_task.try_borrow_mut() {
                    Ok(guard) => guard,
                    Err(_) => return Poll::Ready(()),
                };
                if cancelled_task.get() {
                    guard.take();
                    return Poll::Ready(());
                }
                let poll = match guard.as_mut() {
                    Some(fut) => fut.as_mut().poll(cx),
                    None => return Poll::Ready(()),
                };
                match poll {
                    Poll::Ready(()) => {
                        guard.take();
                        true
                    }
                    Poll::Pending => {
                        if cancelled_task.get() {
                            guard.take();
                            true
                        } else {
                            false
                        }
                    }
                }
            };
            if !ready {
                return Poll::Pending;
            }
            if let Some(state) = weak.upgrade() {
                state.ops.borrow_mut().remove(&op_id);
            }
            if !completed_task.get() {
                completed_task.set(true);
                complete_error(
                    complete,
                    complete_ctx,
                    AW_ERR_HOST,
                    "host operation did not complete",
                );
                wake_fd(wake);
            }
            Poll::Ready(())
        }));
        self.ops.borrow_mut().insert(
            op_id,
            OpEntry {
                slot,
                join: Some(join),
                cancelled,
                completed,
                complete,
                complete_ctx,
                wake,
                abort_on_call_drop,
            },
        );
    }

    pub(crate) fn cancel_op(&self, op_id: u64, notify_complete: bool) {
        let entry = self.ops.borrow_mut().remove(&op_id);
        let Some(entry) = entry else {
            return;
        };
        entry.cancelled.set(true);
        let _ = entry.slot.try_borrow_mut().map(|mut slot| slot.take());
        if let Some(join) = entry.join.as_ref() {
            join.cancel();
        }
        if !entry.completed.get() {
            entry.completed.set(true);
            if notify_complete {
                complete_error(
                    entry.complete,
                    entry.complete_ctx,
                    AW_ERR_HOST,
                    "host operation cancelled",
                );
                wake_fd(entry.wake);
            }
        }
    }

    /// Cancels only abort-safe operations on call drop so non-abortable host I/O keeps its
    /// `HostOpGuard` alive and drains cleanly through `CoreSlot::Retiring`.
    pub(crate) fn cancel_call_ops(&self) {
        let ids: Vec<u64> = self
            .ops
            .borrow()
            .iter()
            .filter_map(|(&op_id, entry)| entry.abort_on_call_drop.then_some(op_id))
            .collect();
        for op_id in ids {
            self.cancel_op(op_id, true);
        }
    }

    pub(crate) fn cancel_active_ops(&self) {
        let ids: Vec<u64> = self.ops.borrow().keys().copied().collect();
        for op_id in ids {
            self.cancel_op(op_id, true);
        }
    }

    pub(crate) fn close_and_cancel_all(&self) {
        self.closed.set(true);
        self.cancel_active_ops();
    }
}

pub(crate) fn is_unknown_commit_msg(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("08007")
        || lower.contains("commit outcome is unknown")
        || lower.contains("commit outcome unknown")
        || lower.contains("outcome undetermined")
}

pub(crate) fn wake_fd(fd: i32) {
    let value: u64 = 1;
    // SAFETY: writes an 8-byte eventfd counter to an owned fd.
    unsafe {
        let _ = libc::write(fd, ptr::from_ref(&value).cast::<c_void>(), 8);
    }
}

pub(crate) fn cstr_raw(ptr: *const c_char) -> String {
    if ptr.is_null() {
        return String::new();
    }
    // SAFETY: C ABI strings remain NUL-terminated for the callback duration.
    unsafe { CStr::from_ptr(ptr) }
        .to_string_lossy()
        .into_owned()
}

pub(crate) fn copy_bytes(ptr: *const u8, len: usize) -> Vec<u8> {
    if ptr.is_null() || len == 0 {
        return Vec::new();
    }
    // SAFETY: C ABI buffer covers len bytes for the callback duration.
    unsafe { slice::from_raw_parts(ptr, len) }.to_vec()
}

fn method_from(raw: &str) -> WorkerMethod {
    match raw {
        "GET" => WorkerMethod::Get,
        "HEAD" => WorkerMethod::Head,
        "POST" => WorkerMethod::Post,
        "PUT" => WorkerMethod::Put,
        "PATCH" => WorkerMethod::Patch,
        "DELETE" => WorkerMethod::Delete,
        "OPTIONS" => WorkerMethod::Options,
        _ => WorkerMethod::Get,
    }
}

pub(crate) fn complete_error(
    complete: AwHostCompleteFn,
    ctx: *mut c_void,
    status: i32,
    message: &str,
) {
    let msg = CString::new(message).unwrap_or_default();
    let result = AwHostResult {
        status,
        http_status: 0,
        message: msg.as_ptr(),
        body: ptr::null(),
        body_len: 0,
        headers: ptr::null(),
        header_count: 0,
        stream: ptr::null(),
    };
    // SAFETY: C++ consumes the result synchronously before returning.
    unsafe { complete(ctx, ptr::from_ref(&result)) };
}

fn complete_fetch(op_ctx: &HostOpCtx, res: WorkerResult<WorkerRes>) {
    match res {
        Ok(res) => {
            let pairs: Vec<(&str, &str)> = res
                .header_li
                .iter()
                .map(|h| (h.name.as_ref(), h.val.as_ref()))
                .collect();
            op_ctx.complete_payload(AW_OK, i32::from(res.status), &pairs, &res.body);
        }
        Err(err) => op_ctx.complete_error(AW_ERR_HOST, &err.to_string()),
    }
}

pub struct HostBridge<H: WorkerHost> {
    pub host: *const H,
    pub wake_fd: i32,
    pub(crate) state: Rc<HostBridgeState>,
}

impl<H: WorkerHost> HostBridge<H> {
    pub fn new(host: &H, wake_fd: i32) -> Self {
        Self {
            host: ptr::from_ref(host),
            wake_fd,
            state: Rc::new(HostBridgeState::new()),
        }
    }
}

fn parse_request(request: &AwRequest) -> (WorkerMethod, String, Vec<HeaderItem>, Vec<u8>) {
    let method = method_from(&cstr_raw(request.method));
    let url = cstr_raw(request.url);
    let mut header_li = Vec::new();
    if !request.headers.is_null() && request.header_count > 0 {
        // SAFETY: headers contains header_count entries for this callback.
        let headers = unsafe { slice::from_raw_parts(request.headers, request.header_count) };
        for h in headers {
            header_li.push(HeaderItem::new(cstr_raw(h.name), cstr_raw(h.value)));
        }
    }
    let body = copy_bytes(request.body, request.body_len);
    (method, url, header_li, body)
}

/// Validates C ABI pointers, parses `op`, registers `HostOpCtx`, and spawns the async handler.
pub(crate) fn submit_binding_op<H: WorkerHost + 'static, F>(
    submit: HostSubmitCtx,
    expected_kind: i32,
    handler: F,
) -> i32
where
    F: for<'a> FnOnce(&'a H, ParsedHostOp, HostOpCtx) -> LocalBoxFuture<'a> + 'static,
{
    if submit.user_data.is_null() || submit.op.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
    let bridge = unsafe { &*submit.user_data.cast::<HostBridge<H>>() };
    if !bridge.state.can_accept() {
        return AW_ERR_HOST;
    }
    // SAFETY: op stays valid for this callback and fields are copied immediately.
    let op = unsafe { &*submit.op };
    if op.kind != expected_kind {
        return AW_ERR_UNSUPPORTED;
    }
    let (method, url, header_li, body) = if !op.request.is_null() {
        // SAFETY: request is owned by the C++ host call state during this callback.
        let request = unsafe { &*op.request };
        parse_request(request)
    } else if !op.payload.is_null()
        || (op.payload_len == 0 && matches!(expected_kind, AW_HOST_SQL | AW_HOST_VALKEY))
    {
        (
            WorkerMethod::Post,
            String::new(),
            Vec::new(),
            copy_bytes(op.payload, op.payload_len),
        )
    } else {
        return AW_ERR_UNSUPPORTED;
    };
    let parsed = ParsedHostOp {
        op_id: submit.op_id,
        binding: cstr_raw(op.binding),
        method,
        url,
        header_li,
        body,
        request_stream: op.request_stream,
    };
    let host = bridge.host;
    let wake = bridge.wake_fd;
    let state = Rc::clone(&bridge.state);
    state.spawn_op_with_meta(
        HostSpawnMeta {
            op_id: submit.op_id,
            complete: submit.complete,
            complete_ctx: submit.complete_ctx,
            wake,
            abort_on_call_drop: expected_kind == AW_HOST_SQL,
        },
        move |op_ctx| {
            Box::pin(async move {
                if op_ctx.is_cancelled() {
                    return;
                }
                // SAFETY: host outlives the engine and every in-flight call.
                let host_ref = unsafe { &*host };
                handler(host_ref, parsed, op_ctx).await;
            })
        },
    );
    AW_OK
}

fn fetch_submit_ctx<H: WorkerHost + 'static>(submit: HostSubmitCtx) -> i32 {
    submit_binding_op::<H, _>(submit, AW_HOST_FETCH, |host, op, op_ctx| {
        Box::pin(async move {
            let req = WorkerReq {
                method: op.method,
                url: op.url.into_boxed_str(),
                header_li: op.header_li,
                body: op.body,
            };
            let result = host.fetch(req, HOST_TIMEOUT, HOST_MAX_RES_BYTE).await;
            complete_fetch(&op_ctx, result);
        })
    })
}

fn read_op_kind(op: *const AwHostOp) -> Option<i32> {
    if op.is_null() {
        None
    } else {
        // SAFETY: op points to a live AwHostOp during the synchronous submit call.
        Some(unsafe { (*op).kind })
    }
}

fn dispatch_core_op<H: WorkerHost + 'static>(ctx: HostSubmitCtx) -> i32
where
    H::Stream: 'static,
{
    let Some(kind) = read_op_kind(ctx.op) else {
        return AW_ERR_HOST;
    };
    match kind {
        AW_HOST_FETCH => fetch_submit_ctx::<H>(ctx),
        AW_HOST_CONNECT => {
            // SAFETY: delegates to existing connect_submit while stream.rs stays untouched.
            unsafe {
                connect_submit::<H>(
                    ctx.user_data,
                    ctx.op_id,
                    ctx.op,
                    ctx.complete,
                    ctx.complete_ctx,
                )
            }
        }
        AW_HOST_SQL => sql::submit::<H>(ctx),
        AW_HOST_OBJ => obj::submit::<H>(ctx),
        _ => AW_ERR_UNSUPPORTED,
    }
}

fn make_ctx(
    user_data: *mut c_void,
    op_id: u64,
    op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> HostSubmitCtx {
    HostSubmitCtx {
        user_data,
        op_id,
        op,
        complete,
        complete_ctx,
    }
}

pub unsafe extern "C" fn host_submit_base<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> i32
where
    H::Stream: 'static,
{
    dispatch_core_op::<H>(make_ctx(user_data, op_id, op, complete, complete_ctx))
}

pub unsafe extern "C" fn host_submit_email<H: WorkerHost + EmailBinding + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> i32
where
    H::Stream: 'static,
{
    let ctx = make_ctx(user_data, op_id, op, complete, complete_ctx);
    match read_op_kind(op) {
        Some(AW_HOST_EMAIL_SEND) => email_send_submit::<H>(ctx),
        Some(AW_HOST_EMAIL_READ) => email_read_submit::<H>(ctx),
        Some(_) => dispatch_core_op::<H>(ctx),
        None => AW_ERR_HOST,
    }
}

pub unsafe extern "C" fn host_submit_valkey<H: WorkerHost + ValkeyHost + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> i32
where
    H::Stream: 'static,
{
    let ctx = make_ctx(user_data, op_id, op, complete, complete_ctx);
    match read_op_kind(op) {
        Some(AW_HOST_VALKEY) => valkey::submit::<H>(ctx),
        Some(_) => dispatch_core_op::<H>(ctx),
        None => AW_ERR_HOST,
    }
}

pub unsafe extern "C" fn host_submit_all<H: WorkerHost + EmailBinding + ValkeyHost + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> i32
where
    H::Stream: 'static,
{
    let ctx = make_ctx(user_data, op_id, op, complete, complete_ctx);
    match read_op_kind(op) {
        Some(AW_HOST_EMAIL_SEND) => email_send_submit::<H>(ctx),
        Some(AW_HOST_EMAIL_READ) => email_read_submit::<H>(ctx),
        Some(AW_HOST_VALKEY) => valkey::submit::<H>(ctx),
        Some(_) => dispatch_core_op::<H>(ctx),
        None => AW_ERR_HOST,
    }
}

pub unsafe extern "C" fn host_wake<H: WorkerHost>(user_data: *mut c_void) {
    if user_data.is_null() {
        return;
    }
    // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
    let bridge = unsafe { &*user_data.cast::<HostBridge<H>>() };
    wake_fd(bridge.wake_fd);
}

pub unsafe extern "C" fn host_cancel<H: WorkerHost>(user_data: *mut c_void, op_id: u64) {
    if user_data.is_null() {
        return;
    }
    // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
    let bridge = unsafe { &*user_data.cast::<HostBridge<H>>() };
    bridge.state.cancel_op(op_id, false);
}
