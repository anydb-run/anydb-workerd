use std::cell::Cell;
use std::cell::RefCell;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_void;
use std::future::poll_fn;
use std::ptr;
use std::rc::Rc;
use std::slice;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::task::Waker;

use anydb_spi_worker::ObjChunkSource;
use anydb_spi_worker::ObjHost;
use anydb_spi_worker::WorkerErr;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerResult;
use ihash::HashMap;
use ihash::HashMapExt;

use super::super::AW_ERR_HOST;
use super::super::HostBody;
use super::super::HostBridgeState;
use super::super::HostOpCtx;
use super::super::cstr_raw;
use super::super::wake_fd;
use crate::ffi::AW_OK;
use crate::ffi::AwHostResult;
use crate::ffi::AwHostStream;
use crate::ffi::AwStreamDoneFn;

pub(super) const OBJ_STREAM_CHUNK_BYTE: usize = 256 * 1024;
/// Distinct tag bit pattern so object stream op keys never collide with host or socket op keys.
const OBJ_STREAM_OP_TAG: u64 = 3 << 62;
static NEXT_OBJ_STREAM_OP_KEY: AtomicU64 = AtomicU64::new(1);

fn next_obj_stream_op_key() -> u64 {
    let seq = NEXT_OBJ_STREAM_OP_KEY.fetch_add(1, Ordering::Relaxed);
    OBJ_STREAM_OP_TAG | (seq & !OBJ_STREAM_OP_TAG)
}

struct ReqChunkWaiter {
    done: Cell<bool>,
    abandoned: Cell<bool>,
    res: RefCell<Option<WorkerResult<Vec<u8>>>>,
    waker: RefCell<Option<Waker>>,
}

struct ReqChunkCancelGuard {
    stream: *const AwHostStream,
    op_id: u64,
    waiter: Rc<ReqChunkWaiter>,
}

impl Drop for ReqChunkCancelGuard {
    fn drop(&mut self) {
        if !self.waiter.done.get() {
            self.waiter.abandoned.set(true);
            *self.waiter.waker.borrow_mut() = None;
            // SAFETY: stream remains valid while the owning host op future is alive.
            let stream_ref = unsafe { &*self.stream };
            if let Some(cancel) = stream_ref.cancel {
                // SAFETY: invokes C++ stream cancel callback with op_id.
                unsafe { cancel(stream_ref.user_data, self.op_id) };
            }
        }
    }
}

unsafe extern "C" fn on_req_chunk_done(
    ctx: *mut c_void,
    status: i32,
    message: *const c_char,
    data: *const u8,
    len: usize,
) {
    if ctx.is_null() {
        return;
    }
    // SAFETY: ctx was created via Rc::into_raw for this single read operation.
    let waiter = unsafe { Rc::from_raw(ctx.cast::<ReqChunkWaiter>()) };
    if waiter.abandoned.get() {
        return;
    }
    let result = if status == AW_OK {
        if data.is_null() || len == 0 {
            Ok(Vec::new())
        } else {
            // SAFETY: C++ guarantees `data` covers `len` bytes for the callback duration.
            let chunk = unsafe { slice::from_raw_parts(data, len) }.to_vec();
            Ok(chunk)
        }
    } else {
        let msg = if message.is_null() {
            String::from("request stream read failed")
        } else {
            cstr_raw(message)
        };
        Err(WorkerErr::Obj(Box::from(msg)))
    };
    *waiter.res.borrow_mut() = Some(result);
    waiter.done.set(true);
    if let Some(waker) = waiter.waker.borrow_mut().take() {
        waker.wake();
    }
}

pub(super) struct ReqStreamChunkSource {
    stream: *const AwHostStream,
    wake_fd: i32,
    next_op_id: u64,
}

impl ReqStreamChunkSource {
    pub(super) fn new(stream: *const AwHostStream, wake_fd: i32) -> Self {
        Self {
            stream,
            wake_fd,
            next_op_id: 1,
        }
    }
}

impl ObjChunkSource for ReqStreamChunkSource {
    async fn next_chunk(&mut self) -> WorkerResult<Vec<u8>> {
        if self.stream.is_null() {
            return Ok(Vec::new());
        }
        // SAFETY: `request_stream` remains valid until `obj_submit` completes or cancels.
        let stream_ref = unsafe { &*self.stream };
        let Some(read_fn) = stream_ref.read else {
            return Err(WorkerErr::Obj(Box::from("request stream missing read")));
        };
        let op_id = self.next_op_id;
        self.next_op_id = self.next_op_id.wrapping_add(1);
        let waiter = Rc::new(ReqChunkWaiter {
            done: Cell::new(false),
            abandoned: Cell::new(false),
            res: RefCell::new(None),
            waker: RefCell::new(None),
        });
        let raw_ctx = Rc::into_raw(Rc::clone(&waiter)).cast::<c_void>().cast_mut();
        // SAFETY: C++ invokes `on_req_chunk_done` once if AW_OK is returned.
        let accepted = unsafe {
            read_fn(
                stream_ref.user_data,
                op_id,
                OBJ_STREAM_CHUNK_BYTE,
                on_req_chunk_done,
                raw_ctx,
            )
        };
        if accepted != AW_OK {
            // SAFETY: rejected call will not invoke `on_req_chunk_done`.
            unsafe { drop(Rc::from_raw(raw_ctx.cast::<ReqChunkWaiter>())) };
            return Err(WorkerErr::Obj(Box::from("request stream read rejected")));
        }
        if !waiter.done.get() {
            wake_fd(self.wake_fd);
        }
        let _guard = ReqChunkCancelGuard {
            stream: self.stream,
            op_id,
            waiter: Rc::clone(&waiter),
        };
        poll_fn(|cx| {
            if waiter.done.get() {
                let res = waiter
                    .res
                    .borrow_mut()
                    .take()
                    .unwrap_or_else(|| Err(WorkerErr::Obj(Box::from("missing chunk result"))));
                return Poll::Ready(res);
            }
            *waiter.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

#[repr(C)]
struct ObjReadStreamState<H: WorkerHost + 'static> {
    table: AwHostStream,
    host: *const H,
    binding: Box<str>,
    key: Box<str>,
    offset: Cell<u64>,
    remaining: Cell<u64>,
    closed: Rc<Cell<bool>>,
    wake_fd: i32,
    bridge: Rc<HostBridgeState>,
    op_keys: Rc<RefCell<HashMap<u64, u64>>>,
}

struct ObjStreamDoneBridge {
    done: AwStreamDoneFn,
    ctx: *mut c_void,
    op_id: u64,
    op_keys: Rc<RefCell<HashMap<u64, u64>>>,
    closed: Rc<Cell<bool>>,
}

unsafe fn emit_stream_done(
    done: AwStreamDoneFn,
    ctx: *mut c_void,
    status: i32,
    message: &str,
    data: &[u8],
) {
    let msg = if status == AW_OK {
        CString::default()
    } else {
        CString::new(message).unwrap_or_default()
    };
    // SAFETY: C++ copies `data` and `message` synchronously before returning.
    unsafe {
        done(
            ctx,
            status,
            if status == AW_OK {
                ptr::null()
            } else {
                msg.as_ptr()
            },
            if data.is_empty() {
                ptr::null()
            } else {
                data.as_ptr()
            },
            data.len(),
        );
    }
}

unsafe extern "C" fn obj_stream_op_fail(ctx: *mut c_void, result: *const AwHostResult) {
    if ctx.is_null() {
        return;
    }
    // SAFETY: ctx is the Box<ObjStreamDoneBridge> owned by this stream op.
    let bridge = unsafe { Box::from_raw(ctx.cast::<ObjStreamDoneBridge>()) };
    bridge.op_keys.borrow_mut().remove(&bridge.op_id);
    bridge.closed.set(true);
    let message = if result.is_null() {
        String::from("object stream read cancelled")
    } else {
        // SAFETY: result remains valid for callback duration.
        let res = unsafe { &*result };
        if res.message.is_null() {
            String::from("object stream read cancelled")
        } else {
            cstr_raw(res.message)
        }
    };
    // SAFETY: done callback remains valid until settled.
    unsafe { emit_stream_done(bridge.done, bridge.ctx, AW_ERR_HOST, &message, &[]) };
}

unsafe extern "C" fn obj_stream_read<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    max_len: usize,
    done: AwStreamDoneFn,
    ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() {
        return AW_ERR_HOST;
    }
    let raw_state = user_data.cast::<ObjReadStreamState<H>>();
    // SAFETY: `user_data` holds a live `Rc<ObjReadStreamState<H>>` until `obj_stream_close`.
    unsafe { Rc::increment_strong_count(raw_state) };
    // SAFETY: paired with increment_strong_count above.
    let state = unsafe { Rc::from_raw(raw_state) };
    if state.closed.get() || !state.bridge.can_accept() {
        return AW_ERR_HOST;
    }
    let rem = state.remaining.get();
    if rem == 0 || max_len == 0 {
        // SAFETY: EOF read settles synchronously with 0 bytes.
        unsafe { emit_stream_done(done, ctx, AW_OK, "", &[]) };
        return AW_OK;
    }
    let chunk_len = usize::try_from(rem)
        .unwrap_or(OBJ_STREAM_CHUNK_BYTE)
        .min(max_len)
        .min(OBJ_STREAM_CHUNK_BYTE);
    let off = state.offset.get();
    state.offset.set(off.saturating_add(chunk_len as u64));
    state.remaining.set(rem.saturating_sub(chunk_len as u64));

    let bridge_key = next_obj_stream_op_key();
    state.op_keys.borrow_mut().insert(op_id, bridge_key);
    let done_ptr = Box::into_raw(Box::new(ObjStreamDoneBridge {
        done,
        ctx,
        op_id,
        op_keys: Rc::clone(&state.op_keys),
        closed: Rc::clone(&state.closed),
    }));
    let wake = state.wake_fd;
    let state_task = Rc::clone(&state);
    state.bridge.spawn_op(
        bridge_key,
        obj_stream_op_fail,
        done_ptr.cast::<c_void>(),
        wake,
        move |op_ctx| {
            Box::pin(async move {
                // SAFETY: host outlives the engine and every active stream op.
                let host_ref = unsafe { &*state_task.host };
                let res = match host_ref.obj_binding(&state_task.binding) {
                    Ok(obj_host) => obj_host.read_chunk(&state_task.key, off, chunk_len).await,
                    Err(err) => Err(err),
                };
                state_task.op_keys.borrow_mut().remove(&op_id);
                if !op_ctx.try_claim_complete() {
                    return;
                }
                // SAFETY: claimed completion prevents `obj_stream_op_fail` from firing.
                let bridge = unsafe { Box::from_raw(done_ptr) };
                let done_fn = bridge.done;
                let done_ctx = bridge.ctx;
                drop(bridge);
                match res {
                    Ok(data) => {
                        // SAFETY: done callback remains valid until return.
                        unsafe { emit_stream_done(done_fn, done_ctx, AW_OK, "", &data) };
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        // SAFETY: done callback remains valid until return.
                        unsafe { emit_stream_done(done_fn, done_ctx, AW_ERR_HOST, &msg, &[]) };
                    }
                }
                wake_fd(wake);
            })
        },
    );
    AW_OK
}

unsafe extern "C" fn obj_stream_close<H: WorkerHost + 'static>(user_data: *mut c_void) {
    if user_data.is_null() {
        return;
    }
    // SAFETY: reclaims the original `Rc::into_raw` created in `complete_obj_stream`.
    let state = unsafe { Rc::from_raw(user_data.cast::<ObjReadStreamState<H>>()) };
    state.closed.set(true);
    let keys: Vec<u64> = {
        let mut op_keys = state.op_keys.borrow_mut();
        let keys: Vec<u64> = op_keys.values().copied().collect();
        op_keys.clear();
        keys
    };
    for key in keys {
        state.bridge.cancel_op(key, true);
    }
}

unsafe extern "C" fn obj_stream_cancel<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    op_id: u64,
) {
    if user_data.is_null() {
        return;
    }
    // SAFETY: `user_data` remains valid until `obj_stream_close`.
    let state = unsafe { &*user_data.cast::<ObjReadStreamState<H>>() };
    if let Some(key) = state.op_keys.borrow_mut().remove(&op_id) {
        state.closed.set(true);
        state.bridge.cancel_op(key, true);
    }
}

pub(super) struct ObjStreamStart<H: WorkerHost + 'static> {
    pub(super) host: *const H,
    pub(super) binding: Box<str>,
    pub(super) key: Box<str>,
    pub(super) offset: u64,
    pub(super) remaining: u64,
}

pub(super) fn complete_obj_stream<H: WorkerHost + 'static>(
    op_ctx: &HostOpCtx,
    meta_json: &mut String,
    start: ObjStreamStart<H>,
) {
    let Some(bridge) = op_ctx.bridge_state() else {
        op_ctx.complete_error(AW_ERR_HOST, "host bridge closed");
        return;
    };
    let wake_fd = op_ctx.wake_fd();
    let size = meta_json.len().to_string();
    let state = Rc::new(ObjReadStreamState::<H> {
        table: AwHostStream {
            user_data: ptr::null_mut(),
            write: None,
            read: Some(obj_stream_read::<H>),
            shutdown_write: None,
            close: Some(obj_stream_close::<H>),
            cancel: Some(obj_stream_cancel::<H>),
        },
        host: start.host,
        binding: start.binding,
        key: start.key,
        offset: Cell::new(start.offset),
        remaining: Cell::new(start.remaining),
        closed: Rc::new(Cell::new(false)),
        wake_fd,
        bridge,
        op_keys: Rc::new(RefCell::new(HashMap::new())),
    });
    let raw = Rc::into_raw(state).cast_mut();
    // SAFETY: `raw` is uniquely owned here until handed to C++.
    let table_ptr = unsafe {
        (*raw).table.user_data = raw.cast::<c_void>();
        ptr::from_mut(&mut (*raw).table)
    };
    let claimed = op_ctx.complete_body_stream(
        AW_OK,
        200,
        &[("CF-R2-Metadata-Size", &size)],
        HostBody::from_string_or_slice(meta_json),
        table_ptr,
    );
    if !claimed {
        // SAFETY: C++ did not take ownership, so reclaim the leaked Rc immediately.
        unsafe { drop(Rc::from_raw(raw)) };
    }
}
