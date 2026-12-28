use std::cell::Cell;
use std::cell::RefCell;
use std::ffi::CString;
use std::ffi::c_void;
use std::future::Future;
use std::ptr;
use std::rc::Rc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anydb_spi_worker::SocketStream;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerResult;
use ihash::HashMap;
use ihash::HashMapExt;

use super::AW_ERR_HOST;
use super::AW_ERR_UNSUPPORTED;
use super::HostBridge;
use super::HostBridgeState;
use super::copy_bytes;
use super::cstr_raw;
use super::wake_fd;
use crate::ffi::AW_OK;
use crate::ffi::AwHostCompleteFn;
use crate::ffi::AwHostOp;
use crate::ffi::AwHostResult;
use crate::ffi::AwHostStream;
use crate::ffi::AwStreamDoneFn;

const AW_HOST_CONNECT: i32 = 2;
const STREAM_TIMEOUT: Duration = Duration::from_secs(30);
/// High bit tags bridge keys owned by stream operations so they never collide with host op ids.
const STREAM_OP_TAG: u64 = 1 << 63;
static NEXT_STREAM_OP_KEY: AtomicU64 = AtomicU64::new(1);

/// Allocates a host bridge key that cannot clash with a C++ host operation id.
fn next_stream_op_key() -> u64 {
    let seq = NEXT_STREAM_OP_KEY.fetch_add(1, Ordering::Relaxed);
    STREAM_OP_TAG | (seq & !STREAM_OP_TAG)
}

#[repr(C)]
struct HostStreamState<H: WorkerHost + 'static> {
    table: AwHostStream,
    stream: Rc<RefCell<Option<H::Stream>>>,
    closed: Rc<Cell<bool>>,
    wake_fd: i32,
    bridge: Rc<HostBridgeState>,
    /// Maps a C++ stream operation id to its host bridge operation key.
    op_keys: Rc<RefCell<HashMap<u64, u64>>>,
}

/// State handed to the host bridge so rejected or cancelled stream ops still complete once.
struct StreamDoneBridge {
    done: AwStreamDoneFn,
    ctx: *mut c_void,
    op_id: u64,
    op_keys: Rc<RefCell<HashMap<u64, u64>>>,
    closed: Rc<Cell<bool>>,
}

unsafe fn stream_done(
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
    // SAFETY: C++ consumes the callback data synchronously before returning.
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

/// Completes a rejected or cancelled stream operation through its done callback.
unsafe extern "C" fn stream_op_fail(ctx: *mut c_void, result: *const AwHostResult) {
    if ctx.is_null() {
        return;
    }
    // SAFETY: ctx is the Box<StreamDoneBridge> handed to spawn_op for this operation.
    let bridge = unsafe { Box::from_raw(ctx.cast::<StreamDoneBridge>()) };
    bridge.op_keys.borrow_mut().remove(&bridge.op_id);
    bridge.closed.set(true);
    let message = if result.is_null() {
        String::from("host stream operation cancelled")
    } else {
        // SAFETY: result remains valid for the callback duration.
        let result = unsafe { &*result };
        if result.message.is_null() {
            String::from("host stream operation cancelled")
        } else {
            // SAFETY: message is NUL-terminated for the callback duration.
            unsafe { cstr_raw(result.message) }
        }
    };
    // SAFETY: done callback is valid until completion returns.
    unsafe { stream_done(bridge.done, bridge.ctx, AW_ERR_HOST, &message, &[]) };
}

/// Runs one stream operation under `HostBridgeState` so cancellation reclaims it immediately.
fn start_stream_op<H, F, Fut>(
    state: &HostStreamState<H>,
    op_id: u64,
    done: AwStreamDoneFn,
    ctx: *mut c_void,
    run: F,
) -> i32
where
    H: WorkerHost + 'static,
    F: FnOnce(H::Stream) -> Fut + 'static,
    Fut: Future<Output = (H::Stream, WorkerResult<Vec<u8>>)> + 'static,
{
    if state.closed.get() || !state.bridge.can_accept() {
        return AW_ERR_HOST;
    }
    let Some(stream) = state.stream.borrow_mut().take() else {
        return AW_ERR_HOST;
    };
    let key = next_stream_op_key();
    state.op_keys.borrow_mut().insert(op_id, key);
    let stream_cell = Rc::clone(&state.stream);
    let closed = Rc::clone(&state.closed);
    let op_keys = Rc::clone(&state.op_keys);
    let wake = state.wake_fd;
    let bridge_ptr = Box::into_raw(Box::new(StreamDoneBridge {
        done,
        ctx,
        op_id,
        op_keys: Rc::clone(&op_keys),
        closed: Rc::clone(&closed),
    }));
    state.bridge.spawn_op(
        key,
        stream_op_fail,
        bridge_ptr.cast::<c_void>(),
        wake,
        move |op_ctx| {
            Box::pin(async move {
                let (stream, res) = run(stream).await;
                op_keys.borrow_mut().remove(&op_id);
                if !closed.get() {
                    *stream_cell.borrow_mut() = Some(stream);
                }
                if !op_ctx.try_claim_complete() {
                    return;
                }
                // SAFETY: claimed completion means spawn_op will not invoke stream_op_fail.
                let bridge = unsafe { Box::from_raw(bridge_ptr) };
                let done = bridge.done;
                let done_ctx = bridge.ctx;
                drop(bridge);
                match res {
                    Ok(data) => {
                        // SAFETY: done callback is valid until completion returns.
                        unsafe { stream_done(done, done_ctx, AW_OK, "", &data) };
                    }
                    Err(err) => {
                        let message = err.to_string();
                        // SAFETY: done callback is valid until completion returns.
                        unsafe { stream_done(done, done_ctx, AW_ERR_HOST, &message, &[]) };
                    }
                }
                wake_fd(wake);
            })
        },
    );
    AW_OK
}

unsafe extern "C" fn stream_read<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    max_len: usize,
    done: AwStreamDoneFn,
    ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data points to the leaked HostStreamState<H>.
    let state = unsafe { &*user_data.cast::<HostStreamState<H>>() };
    start_stream_op(state, op_id, done, ctx, move |stream| async move {
        let mut stream = stream;
        let res = stream.read(max_len, STREAM_TIMEOUT).await;
        (stream, res)
    })
}

unsafe extern "C" fn stream_write<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    data: *const u8,
    len: usize,
    done: AwStreamDoneFn,
    ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data points to the leaked HostStreamState<H>.
    let state = unsafe { &*user_data.cast::<HostStreamState<H>>() };
    let payload = copy_bytes(data, len);
    start_stream_op(state, op_id, done, ctx, move |stream| async move {
        let mut stream = stream;
        let res = stream
            .write_all(&payload, STREAM_TIMEOUT)
            .await
            .map(|_| Vec::new());
        (stream, res)
    })
}

unsafe extern "C" fn stream_shutdown<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    op_id: u64,
    done: AwStreamDoneFn,
    ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data points to the leaked HostStreamState<H>.
    let state = unsafe { &*user_data.cast::<HostStreamState<H>>() };
    start_stream_op(state, op_id, done, ctx, move |stream| async move {
        let mut stream = stream;
        let res = stream.shutdown_write().await.map(|_| Vec::new());
        (stream, res)
    })
}

unsafe extern "C" fn stream_close<H: WorkerHost + 'static>(user_data: *mut c_void) {
    if user_data.is_null() {
        return;
    }
    // SAFETY: user_data points to the leaked HostStreamState<H>.
    let state = unsafe { &*user_data.cast::<HostStreamState<H>>() };
    state.closed.set(true);
    state.stream.borrow_mut().take();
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

unsafe extern "C" fn stream_cancel<H: WorkerHost + 'static>(user_data: *mut c_void, op_id: u64) {
    if user_data.is_null() {
        return;
    }
    // SAFETY: user_data points to the leaked HostStreamState<H>.
    let state = unsafe { &*user_data.cast::<HostStreamState<H>>() };
    let key = state.op_keys.borrow_mut().remove(&op_id);
    if let Some(key) = key {
        state.closed.set(true);
        state.bridge.cancel_op(key, true);
    }
}

pub unsafe extern "C" fn connect_submit<H: WorkerHost + 'static>(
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
    if op.kind != AW_HOST_CONNECT || op.request.is_null() {
        return AW_ERR_UNSUPPORTED;
    }
    // SAFETY: request is owned by the C++ host call state during this callback.
    let request = unsafe { &*op.request };
    let target = cstr_raw(request.url);
    let host_raw = bridge.host;
    let wake = bridge.wake_fd;
    let state = Rc::clone(&bridge.state);
    let bridge_state = Rc::clone(&state);
    state.spawn_op(op_id, complete, complete_ctx, wake, move |op_ctx| {
        Box::pin(async move {
            if op_ctx.is_cancelled() {
                return;
            }
            let rest = target
                .strip_prefix("tcp://")
                .or_else(|| target.strip_prefix("tls://"))
                .unwrap_or(&target);
            let use_tls = target.starts_with("tls://");
            let (host, port) = match rest.rsplit_once(':') {
                Some((h, p)) => (h, p.parse::<u16>().unwrap_or(0)),
                None => (rest, 0),
            };
            // SAFETY: host outlives the engine and every in-flight call.
            let host_ref = unsafe { &*host_raw };
            let connected = if use_tls {
                host_ref.connect_tls(host, port, STREAM_TIMEOUT).await
            } else {
                host_ref.connect_tcp(host, port, STREAM_TIMEOUT).await
            };
            match connected {
                Ok(stream) => {
                    if op_ctx.is_cancelled() {
                        return;
                    }
                    let stream_state = Box::new(HostStreamState::<H> {
                        table: AwHostStream {
                            user_data: ptr::null_mut(),
                            write: Some(stream_write::<H>),
                            read: Some(stream_read::<H>),
                            shutdown_write: Some(stream_shutdown::<H>),
                            close: Some(stream_close::<H>),
                            cancel: Some(stream_cancel::<H>),
                        },
                        stream: Rc::new(RefCell::new(Some(stream))),
                        closed: Rc::new(Cell::new(false)),
                        wake_fd: wake,
                        bridge: bridge_state,
                        op_keys: Rc::new(RefCell::new(HashMap::new())),
                    });
                    let boxed = Box::into_raw(stream_state);
                    // SAFETY: boxed remains allocated until stream_close (state itself is intentionally leaked).
                    unsafe {
                        (*boxed).table.user_data = boxed.cast::<c_void>();
                    }
                    op_ctx.complete_stream(boxed.cast::<AwHostStream>());
                }
                Err(err) => op_ctx.complete_error(AW_ERR_HOST, &err.to_string()),
            }
        })
    });
    AW_OK
}
