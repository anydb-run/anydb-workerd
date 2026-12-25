mod obj;
mod sql;
mod stream;

use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_void;
use std::ptr;
use std::slice;
use std::time::Duration;

use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerMethod;
use anydb_spi_worker::WorkerReq;
use anydb_spi_worker::WorkerRes;
use anydb_spi_worker::WorkerResult;
pub use obj::obj_submit;
pub use sql::sql_submit;
pub use stream::connect_submit;

use crate::ffi::AW_OK;
use crate::ffi::AwHeader;
use crate::ffi::AwHostCompleteFn;
use crate::ffi::AwHostOp;
use crate::ffi::AwHostResult;
use crate::ffi::AwRequest;

const AW_HOST_FETCH: i32 = 1;
pub(crate) const AW_ERR_HOST: i32 = -5;
pub(crate) const AW_ERR_UNSUPPORTED: i32 = -6;
const HOST_TIMEOUT: Duration = Duration::from_secs(30);
const HOST_MAX_RES_BYTE: usize = 64 * 1024 * 1024;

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

pub(crate) fn header_value(request: &AwRequest, target: &str) -> Option<String> {
    if request.headers.is_null() || request.header_count == 0 {
        return None;
    }
    // SAFETY: headers covers header_count entries for this callback.
    let headers = unsafe { slice::from_raw_parts(request.headers, request.header_count) };
    for h in headers {
        if cstr_raw(h.name).eq_ignore_ascii_case(target) {
            return Some(cstr_raw(h.value));
        }
    }
    None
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
    unsafe { complete(ctx, &result) };
}

pub(crate) fn complete_payload(
    complete: AwHostCompleteFn,
    ctx: *mut c_void,
    wake: i32,
    status: i32,
    http_status: i32,
    header_pairs: &[(&str, &str)],
    body: &[u8],
) {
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
        body: body.as_ptr(),
        body_len: body.len(),
        headers: if headers.is_empty() {
            ptr::null()
        } else {
            headers.as_ptr()
        },
        header_count: headers.len(),
        stream: ptr::null(),
    };
    // SAFETY: C++ copies the result synchronously before returning.
    unsafe { complete(ctx, &result) };
    wake_fd(wake);
}

fn complete_fetch(
    complete: AwHostCompleteFn,
    ctx: *mut c_void,
    wake: i32,
    res: WorkerResult<WorkerRes>,
) {
    match res {
        Ok(res) => {
            let names: Vec<CString> = res
                .header_li
                .iter()
                .map(|h| CString::new(h.name.as_ref()).unwrap_or_default())
                .collect();
            let values: Vec<CString> = res
                .header_li
                .iter()
                .map(|h| CString::new(h.val.as_ref()).unwrap_or_default())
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
                status: AW_OK,
                http_status: i32::from(res.status),
                message: ptr::null(),
                body: res.body.as_ptr(),
                body_len: res.body.len(),
                headers: if headers.is_empty() {
                    ptr::null()
                } else {
                    headers.as_ptr()
                },
                header_count: headers.len(),
                stream: ptr::null(),
            };
            // SAFETY: C++ copies the result synchronously before returning.
            unsafe { complete(ctx, &result) };
        }
        Err(err) => complete_error(complete, ctx, AW_ERR_HOST, &err.to_string()),
    }
    wake_fd(wake);
}

pub struct HostBridge<H: WorkerHost> {
    pub host: *const H,
    pub wake_fd: i32,
}

impl<H: WorkerHost> HostBridge<H> {
    pub fn new(host: &H, wake_fd: i32) -> Self {
        Self {
            host: ptr::from_ref(host),
            wake_fd,
        }
    }
}

pub unsafe extern "C" fn fetch_submit<H: WorkerHost + 'static>(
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
    if op.kind != AW_HOST_FETCH || op.request.is_null() {
        return AW_ERR_UNSUPPORTED;
    }
    // SAFETY: request is owned by the C++ host call state during this callback.
    let request = unsafe { &*op.request };
    let method = method_from(&cstr_raw(request.method));
    let url = cstr_raw(request.url).into_boxed_str();
    let mut header_li = Vec::new();
    if !request.headers.is_null() && request.header_count > 0 {
        // SAFETY: headers contains header_count entries for this callback.
        let headers = unsafe { slice::from_raw_parts(request.headers, request.header_count) };
        for h in headers {
            header_li.push(HeaderItem::new(cstr_raw(h.name), cstr_raw(h.value)));
        }
    }
    let req = WorkerReq {
        method,
        url,
        header_li,
        body: copy_bytes(request.body, request.body_len),
    };
    let host = bridge.host;
    let wake = bridge.wake_fd;
    hio::spawn_local(async move {
        // SAFETY: host outlives the engine and every in-flight call.
        let host_ref = unsafe { &*host };
        let result = host_ref.fetch(req, HOST_TIMEOUT, HOST_MAX_RES_BYTE).await;
        complete_fetch(complete, complete_ctx, wake, result);
    });
    AW_OK
}

pub unsafe extern "C" fn unsupported_submit(
    _user_data: *mut c_void,
    _op_id: u64,
    _op: *const AwHostOp,
    _complete: AwHostCompleteFn,
    _complete_ctx: *mut c_void,
) -> i32 {
    AW_ERR_UNSUPPORTED
}

pub unsafe extern "C" fn host_wake<H: WorkerHost>(user_data: *mut c_void) {
    if user_data.is_null() {
        return;
    }
    // SAFETY: user_data is the HostBridge<H> pointer installed at engine creation.
    let bridge = unsafe { &*(user_data as *const HostBridge<H>) };
    wake_fd(bridge.wake_fd);
}
