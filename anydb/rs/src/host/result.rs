use std::cell::Cell;
use std::ffi::CString;
use std::ffi::c_void;
use std::mem::ManuallyDrop;
use std::mem::take;
use std::ptr;
use std::rc::Rc;
use std::rc::Weak;

use super::HostBridgeState;
use super::wake_fd;
use crate::ffi::AW_OK;
use crate::ffi::AwHeader;
use crate::ffi::AwHostCompleteFn;
use crate::ffi::AwHostDropFn;
use crate::ffi::AwHostResult;
use crate::ffi::AwHostStream;

/// Payloads at or below this byte limit copy synchronously from a thread-local buffer.
pub(crate) const ZERO_COPY_THRESHOLD: usize = 4096;

/// Payload source handed across the C ABI boundary to `aw_host_result`.
pub(crate) enum HostBody<'a> {
    Borrowed(&'a [u8]),
    OwnedVec(Vec<u8>),
}

impl<'a> HostBody<'a> {
    /// Borrows `buf` up to `ZERO_COPY_THRESHOLD` bytes and moves larger buffers zero-copy.
    pub(crate) fn from_vec_or_slice(buf: &'a mut Vec<u8>) -> Self {
        if buf.len() > ZERO_COPY_THRESHOLD {
            Self::OwnedVec(take(buf))
        } else {
            Self::Borrowed(buf.as_slice())
        }
    }

    /// Borrows `buf` up to `ZERO_COPY_THRESHOLD` bytes and moves larger strings zero-copy.
    pub(crate) fn from_string_or_slice(buf: &'a mut String) -> Self {
        if buf.len() > ZERO_COPY_THRESHOLD {
            Self::OwnedVec(take(buf).into_bytes())
        } else {
            Self::Borrowed(buf.as_bytes())
        }
    }

    fn into_raw(self) -> RawHostBody {
        match self {
            Self::Borrowed(bytes) => RawHostBody {
                ptr: if bytes.is_empty() {
                    ptr::null()
                } else {
                    bytes.as_ptr()
                },
                len: bytes.len(),
                drop_fn: None,
                drop_ctx: ptr::null_mut(),
            },
            Self::OwnedVec(vec) => {
                if vec.is_empty() {
                    return RawHostBody {
                        ptr: ptr::null(),
                        len: 0,
                        drop_fn: None,
                        drop_ctx: ptr::null_mut(),
                    };
                }
                let mut md = ManuallyDrop::new(vec);
                let ptr = md.as_mut_ptr().cast_const();
                let len = md.len();
                let cap = md.capacity();
                RawHostBody {
                    ptr,
                    len,
                    drop_fn: Some(drop_owned_vec),
                    drop_ctx: ptr::without_provenance_mut(cap),
                }
            }
        }
    }
}

struct RawHostBody {
    ptr: *const u8,
    len: usize,
    drop_fn: AwHostDropFn,
    drop_ctx: *mut c_void,
}

unsafe extern "C" fn drop_owned_vec(ctx: *mut c_void, ptr: *mut u8, len: usize) {
    if ptr.is_null() {
        return;
    }
    let cap = ctx.addr();
    if cap == 0 {
        return;
    }
    // SAFETY: `ptr`, `len`, and `cap` were unpacked from `ManuallyDrop<Vec<u8>>`
    // in `HostBody::into_raw`, and C++ invokes this destructor at most once.
    unsafe {
        drop(Vec::from_raw_parts(ptr, len, cap));
    }
}

/// Shared cancellation and completion flags for one in-flight host operation.
pub(crate) struct HostOpCtx {
    pub(super) cancelled: Rc<Cell<bool>>,
    pub(super) completed: Rc<Cell<bool>>,
    pub(super) unknown_commit: Rc<Cell<bool>>,
    pub(super) bridge: Weak<HostBridgeState>,
    pub(super) complete: AwHostCompleteFn,
    pub(super) complete_ctx: *mut c_void,
    pub(super) wake: i32,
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

    /// Claims completion and delivers a borrowed payload result to the waiting host call.
    pub(crate) fn complete_payload(
        &self,
        status: i32,
        http_status: i32,
        header_pairs: &[(&str, &str)],
        body: &[u8],
    ) {
        let _ = self.complete_body_stream(
            status,
            http_status,
            header_pairs,
            HostBody::Borrowed(body),
            ptr::null_mut(),
        );
    }

    /// Claims completion and delivers an owned `Vec<u8>`, borrowing small payloads and handing
    /// off larger payloads zero-copy.
    pub(crate) fn complete_payload_vec(
        &self,
        status: i32,
        http_status: i32,
        header_pairs: &[(&str, &str)],
        body: Vec<u8>,
    ) {
        let body = if body.len() > ZERO_COPY_THRESHOLD {
            HostBody::OwnedVec(body)
        } else {
            HostBody::Borrowed(&body)
        };
        let _ = self.complete_body_stream(status, http_status, header_pairs, body, ptr::null_mut());
    }

    /// Claims completion and delivers a `HostBody` payload to the waiting host call.
    pub(crate) fn complete_body(
        &self,
        status: i32,
        http_status: i32,
        header_pairs: &[(&str, &str)],
        body: HostBody<'_>,
    ) {
        let _ = self.complete_body_stream(status, http_status, header_pairs, body, ptr::null_mut());
    }

    /// Claims completion and delivers a `HostBody` plus an optional response stream.
    pub(crate) fn complete_body_stream(
        &self,
        status: i32,
        http_status: i32,
        header_pairs: &[(&str, &str)],
        body: HostBody<'_>,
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
        let raw_body = body.into_raw();
        let result = AwHostResult {
            status,
            http_status,
            message: ptr::null(),
            body: raw_body.ptr,
            body_len: raw_body.len,
            headers: if headers.is_empty() {
                ptr::null()
            } else {
                headers.as_ptr()
            },
            header_count: headers.len(),
            stream: stream.cast_const(),
            drop_fn: raw_body.drop_fn,
            drop_ctx: raw_body.drop_ctx,
        };
        // SAFETY: C++ copies borrowed payloads synchronously or assumes ownership via `drop_fn`.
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
            drop_fn: None,
            drop_ctx: ptr::null_mut(),
        };
        // SAFETY: C++ consumes the stream pointer synchronously before returning.
        unsafe { (self.complete)(self.complete_ctx, ptr::from_ref(&result)) };
        wake_fd(self.wake);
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
        drop_fn: None,
        drop_ctx: ptr::null_mut(),
    };
    // SAFETY: C++ consumes the result synchronously before returning.
    unsafe { complete(ctx, ptr::from_ref(&result)) };
}
