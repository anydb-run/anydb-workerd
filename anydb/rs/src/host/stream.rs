use std::cell::Cell;
use std::cell::RefCell;
use std::ffi::CString;
use std::ffi::c_void;
use std::ptr;
use std::rc::Rc;
use std::time::Duration;

use anydb_spi_worker::SocketStream;
use anydb_spi_worker::WorkerHost;

use super::AW_ERR_HOST;
use super::AW_ERR_UNSUPPORTED;
use super::HostBridge;
use super::complete_error;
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

#[repr(C)]
struct HostStreamState<H: WorkerHost + 'static> {
    table: AwHostStream,
    stream: Rc<RefCell<Option<H::Stream>>>,
    closed: Rc<Cell<bool>>,
    wake_fd: i32,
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

unsafe extern "C" fn stream_read<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    _op_id: u64,
    max_len: usize,
    done: AwStreamDoneFn,
    ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data points to the leaked HostStreamState<H>.
    let state = unsafe { &*(user_data as *const HostStreamState<H>) };
    if state.closed.get() {
        return AW_ERR_HOST;
    }
    let Some(mut stream) = state.stream.borrow_mut().take() else {
        return AW_ERR_HOST;
    };
    let stream_cell = Rc::clone(&state.stream);
    let closed = Rc::clone(&state.closed);
    let wake = state.wake_fd;
    hio::spawn_local(async move {
        let res = stream.read(max_len, STREAM_TIMEOUT).await;
        if !closed.get() {
            *stream_cell.borrow_mut() = Some(stream);
        }
        match res {
            Ok(data) => {
                // SAFETY: done callback is valid until completion returns.
                unsafe { stream_done(done, ctx, AW_OK, "", &data) };
            }
            Err(err) => {
                // SAFETY: done callback is valid until completion returns.
                unsafe { stream_done(done, ctx, AW_ERR_HOST, &err.to_string(), &[]) };
            }
        }
        wake_fd(wake);
    });
    AW_OK
}

unsafe extern "C" fn stream_write<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    _op_id: u64,
    data: *const u8,
    len: usize,
    done: AwStreamDoneFn,
    ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data points to the leaked HostStreamState<H>.
    let state = unsafe { &*(user_data as *const HostStreamState<H>) };
    if state.closed.get() {
        return AW_ERR_HOST;
    }
    let Some(mut stream) = state.stream.borrow_mut().take() else {
        return AW_ERR_HOST;
    };
    let payload = copy_bytes(data, len);
    let stream_cell = Rc::clone(&state.stream);
    let closed = Rc::clone(&state.closed);
    let wake = state.wake_fd;
    hio::spawn_local(async move {
        let res = stream.write_all(&payload, STREAM_TIMEOUT).await;
        if !closed.get() {
            *stream_cell.borrow_mut() = Some(stream);
        }
        match res {
            Ok(()) => {
                // SAFETY: done callback is valid until completion returns.
                unsafe { stream_done(done, ctx, AW_OK, "", &[]) };
            }
            Err(err) => {
                // SAFETY: done callback is valid until completion returns.
                unsafe { stream_done(done, ctx, AW_ERR_HOST, &err.to_string(), &[]) };
            }
        }
        wake_fd(wake);
    });
    AW_OK
}

unsafe extern "C" fn stream_shutdown<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    _op_id: u64,
    done: AwStreamDoneFn,
    ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data points to the leaked HostStreamState<H>.
    let state = unsafe { &*(user_data as *const HostStreamState<H>) };
    let Some(mut stream) = state.stream.borrow_mut().take() else {
        return AW_OK;
    };
    let stream_cell = Rc::clone(&state.stream);
    let closed = Rc::clone(&state.closed);
    let wake = state.wake_fd;
    hio::spawn_local(async move {
        let res = stream.shutdown_write().await;
        if !closed.get() {
            *stream_cell.borrow_mut() = Some(stream);
        }
        match res {
            Ok(()) => {
                // SAFETY: done callback is valid until completion returns.
                unsafe { stream_done(done, ctx, AW_OK, "", &[]) };
            }
            Err(err) => {
                // SAFETY: done callback is valid until completion returns.
                unsafe { stream_done(done, ctx, AW_ERR_HOST, &err.to_string(), &[]) };
            }
        }
        wake_fd(wake);
    });
    AW_OK
}

unsafe extern "C" fn stream_close<H: WorkerHost + 'static>(user_data: *mut c_void) {
    if user_data.is_null() {
        return;
    }
    // SAFETY: user_data points to the leaked HostStreamState<H>.
    let state = unsafe { &*(user_data as *const HostStreamState<H>) };
    state.closed.set(true);
    state.stream.borrow_mut().take();
}

pub unsafe extern "C" fn connect_submit<H: WorkerHost + 'static>(
    user_data: *mut c_void,
    _op_id: u64,
    op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() || op.is_null() {
        return AW_ERR_HOST;
    }
    // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
    let bridge = unsafe { &*(user_data as *const HostBridge<H>) };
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
    hio::spawn_local(async move {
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
                let state = Box::new(HostStreamState::<H> {
                    table: AwHostStream {
                        user_data: ptr::null_mut(),
                        write: Some(stream_write::<H>),
                        read: Some(stream_read::<H>),
                        shutdown_write: Some(stream_shutdown::<H>),
                        close: Some(stream_close::<H>),
                        cancel: None,
                    },
                    stream: Rc::new(RefCell::new(Some(stream))),
                    closed: Rc::new(Cell::new(false)),
                    wake_fd: wake,
                });
                let boxed = Box::into_raw(state);
                // SAFETY: boxed remains allocated until stream_close (state itself is intentionally leaked).
                unsafe {
                    (*boxed).table.user_data = boxed.cast::<c_void>();
                }
                let result = AwHostResult {
                    status: AW_OK,
                    http_status: 200,
                    message: ptr::null(),
                    body: ptr::null(),
                    body_len: 0,
                    headers: ptr::null(),
                    header_count: 0,
                    stream: boxed.cast::<AwHostStream>(),
                };
                // SAFETY: C++ copies the result synchronously before returning.
                unsafe { complete(complete_ctx, &result) };
            }
            Err(err) => complete_error(complete, complete_ctx, AW_ERR_HOST, &err.to_string()),
        }
        wake_fd(wake);
    });
    AW_OK
}
