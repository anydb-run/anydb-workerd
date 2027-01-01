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

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::ffi::CStr;
    use std::slice;

    use super::super::AW_ERR_HOST;
    use super::*;

    struct CaptureState {
        calls: usize,
        status: i32,
        message: String,
        body: Vec<u8>,
        had_drop_fn: bool,
        drop_calls: usize,
    }

    unsafe extern "C" fn capture_complete(ctx: *mut c_void, result: *const AwHostResult) {
        // SAFETY: `ctx` points to a live `RefCell<CaptureState>` for the duration of the test call.
        let cell = unsafe { &*ctx.cast::<RefCell<CaptureState>>() };
        // SAFETY: `result` points to a live `AwHostResult` for the callback duration.
        let res = unsafe { &*result };
        let mut st = cell.borrow_mut();
        st.calls += 1;
        st.status = res.status;
        st.message = if res.message.is_null() {
            String::new()
        } else {
            // SAFETY: `res.message` is NUL-terminated for the duration of this callback.
            unsafe { CStr::from_ptr(res.message) }
                .to_string_lossy()
                .into_owned()
        };
        st.had_drop_fn = res.drop_fn.is_some();
        if !res.body.is_null() && res.body_len > 0 {
            // SAFETY: `res.body` covers `res.body_len` valid bytes during this callback.
            st.body = unsafe { slice::from_raw_parts(res.body, res.body_len) }.to_vec();
        } else {
            st.body.clear();
        }
        if let Some(drop_fn) = res.drop_fn {
            st.drop_calls += 1;
            // SAFETY: `drop_fn` owns `(res.drop_ctx, res.body, res.body_len)` and is called once.
            unsafe { drop_fn(res.drop_ctx, res.body.cast_mut(), res.body_len) };
        }
    }

    fn make_ctx(cap_cell: &mut RefCell<CaptureState>, cancelled: bool) -> HostOpCtx {
        HostOpCtx {
            cancelled: Rc::new(Cell::new(cancelled)),
            completed: Rc::new(Cell::new(false)),
            unknown_commit: Rc::new(Cell::new(false)),
            bridge: Weak::new(),
            complete: capture_complete,
            complete_ctx: ptr::from_mut(cap_cell).cast::<c_void>(),
            wake: -1,
        }
    }

    #[test]
    fn host_body_threshold_selects_borrowed_vs_owned_zero_copy() {
        let mut empty_vec = Vec::new();
        assert!(matches!(
            HostBody::from_vec_or_slice(&mut empty_vec),
            HostBody::Borrowed(slice) if slice.is_empty()
        ));
        let raw_empty_vec = HostBody::from_vec_or_slice(&mut empty_vec).into_raw();
        assert!(raw_empty_vec.ptr.is_null());
        assert_eq!(raw_empty_vec.len, 0);
        assert!(raw_empty_vec.drop_fn.is_none());
        assert!(raw_empty_vec.drop_ctx.is_null());

        let mut empty_str = String::new();
        assert!(matches!(
            HostBody::from_string_or_slice(&mut empty_str),
            HostBody::Borrowed(slice) if slice.is_empty()
        ));
        let raw_empty_str = HostBody::from_string_or_slice(&mut empty_str).into_raw();
        assert!(raw_empty_str.ptr.is_null());
        assert_eq!(raw_empty_str.len, 0);
        assert!(raw_empty_str.drop_fn.is_none());
        assert!(raw_empty_str.drop_ctx.is_null());

        let mut small = vec![0x11_u8; ZERO_COPY_THRESHOLD];
        match HostBody::from_vec_or_slice(&mut small) {
            HostBody::Borrowed(slice) => assert_eq!(slice.len(), ZERO_COPY_THRESHOLD),
            HostBody::OwnedVec(_) => panic!("exact threshold must stay borrowed"),
        }
        assert_eq!(small.len(), ZERO_COPY_THRESHOLD);

        let mut large = vec![0x22_u8; ZERO_COPY_THRESHOLD + 1];
        let large_ptr = large.as_ptr();
        let raw = match HostBody::from_vec_or_slice(&mut large) {
            HostBody::OwnedVec(v) => HostBody::OwnedVec(v).into_raw(),
            HostBody::Borrowed(_) => panic!("above threshold must transfer ownership"),
        };
        assert!(large.is_empty());
        assert_eq!(raw.ptr, large_ptr);
        assert_eq!(raw.len, ZERO_COPY_THRESHOLD + 1);
        let drop_fn = raw.drop_fn.expect("owned large body must attach drop_fn");
        // SAFETY: `raw` came from `HostBody::into_raw` and is freed once here.
        unsafe { drop_fn(raw.drop_ctx, raw.ptr.cast_mut(), raw.len) };

        let mut small_str = "a".repeat(ZERO_COPY_THRESHOLD);
        assert!(matches!(
            HostBody::from_string_or_slice(&mut small_str),
            HostBody::Borrowed(_)
        ));
        let mut large_str = "b".repeat(ZERO_COPY_THRESHOLD + 7);
        let str_ptr = large_str.as_ptr();
        let raw_str = HostBody::from_string_or_slice(&mut large_str).into_raw();
        assert!(large_str.is_empty());
        assert_eq!(raw_str.ptr, str_ptr);
        let str_drop = raw_str.drop_fn.expect("large string must attach drop_fn");
        // SAFETY: `raw_str` came from `HostBody::into_raw` and is freed once here.
        unsafe { str_drop(raw_str.drop_ctx, raw_str.ptr.cast_mut(), raw_str.len) };
    }

    #[test]
    fn empty_owned_vec_never_passes_drop_fn() {
        let empty = Vec::with_capacity(8192);
        let raw = HostBody::OwnedVec(empty).into_raw();
        assert!(raw.ptr.is_null());
        assert_eq!(raw.len, 0);
        assert!(raw.drop_fn.is_none());
        assert!(raw.drop_ctx.is_null());
    }

    #[test]
    fn complete_payload_vec_and_errors_handle_empty_small_large_and_cancelled() {
        let mut cap = RefCell::new(CaptureState {
            calls: 0,
            status: 0,
            message: String::new(),
            body: Vec::new(),
            had_drop_fn: false,
            drop_calls: 0,
        });

        let ctx_empty = make_ctx(&mut cap, false);
        ctx_empty.complete_payload_vec(AW_OK, 200, &[], Vec::new());
        assert_eq!(cap.borrow().calls, 1);
        assert_eq!(cap.borrow().status, AW_OK);
        assert!(!cap.borrow().had_drop_fn);
        assert!(cap.borrow().body.is_empty());
        assert_eq!(cap.borrow().drop_calls, 0);

        let ctx_small = make_ctx(&mut cap, false);
        ctx_small.complete_payload_vec(AW_OK, 200, &[], vec![7_u8; ZERO_COPY_THRESHOLD]);
        assert_eq!(cap.borrow().calls, 2);
        assert!(!cap.borrow().had_drop_fn);
        assert_eq!(cap.borrow().body.len(), ZERO_COPY_THRESHOLD);
        assert_eq!(cap.borrow().drop_calls, 0);

        let ctx_large = make_ctx(&mut cap, false);
        ctx_large.complete_payload_vec(AW_OK, 200, &[], vec![9_u8; ZERO_COPY_THRESHOLD + 64]);
        assert_eq!(cap.borrow().calls, 3);
        assert!(cap.borrow().had_drop_fn);
        assert_eq!(cap.borrow().body.len(), ZERO_COPY_THRESHOLD + 64);
        assert_eq!(cap.borrow().drop_calls, 1);

        let ctx_err = make_ctx(&mut cap, false);
        ctx_err.complete_error(AW_ERR_HOST, "host err");
        assert_eq!(cap.borrow().calls, 4);
        assert_eq!(cap.borrow().status, AW_ERR_HOST);
        assert_eq!(cap.borrow().message, "host err");
        assert!(!cap.borrow().had_drop_fn);
        assert!(cap.borrow().body.is_empty());
        assert_eq!(cap.borrow().drop_calls, 1);

        let ctx_err_owned = make_ctx(&mut cap, false);
        ctx_err_owned.complete_body(
            AW_ERR_HOST,
            500,
            &[],
            HostBody::OwnedVec(vec![5_u8; ZERO_COPY_THRESHOLD + 16]),
        );
        assert_eq!(cap.borrow().calls, 5);
        assert_eq!(cap.borrow().status, AW_ERR_HOST);
        assert!(cap.borrow().had_drop_fn);
        assert_eq!(cap.borrow().drop_calls, 2);

        let ctx_cancelled = make_ctx(&mut cap, true);
        ctx_cancelled.complete_payload_vec(AW_OK, 200, &[], vec![3_u8; ZERO_COPY_THRESHOLD + 64]);
        assert_eq!(cap.borrow().calls, 5);
        assert_eq!(cap.borrow().drop_calls, 2);
    }
}
