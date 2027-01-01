use std::cell::Cell;
use std::cell::RefCell;
use std::ffi::CStr;
use std::ffi::c_void;
use std::rc::Rc;
use std::slice;

use anydb_spi_worker::HeaderItem;

use crate::ffi::AwCallResult;
use crate::host::HostBridgeState;

/// Heap-allocated result slot shared between a call future and the C++ callback.
pub(super) struct CallSlot {
    done: Cell<bool>,
    cancelled: Cell<bool>,
    status: Cell<i32>,
    http_status: Cell<i32>,
    event_outcome: Cell<i32>,
    scheduled_retry: Cell<bool>,
    message: RefCell<String>,
    body: RefCell<Vec<u8>>,
    headers: RefCell<Vec<HeaderItem>>,
}

impl CallSlot {
    pub(super) fn new() -> Self {
        Self {
            done: Cell::new(false),
            cancelled: Cell::new(false),
            status: Cell::new(0),
            http_status: Cell::new(0),
            event_outcome: Cell::new(0),
            scheduled_retry: Cell::new(false),
            message: RefCell::new(String::new()),
            body: RefCell::new(Vec::new()),
            headers: RefCell::new(Vec::new()),
        }
    }

    pub(super) fn is_done(&self) -> bool {
        self.done.get()
    }

    pub(super) fn is_cancelled(&self) -> bool {
        self.cancelled.get()
    }

    pub(super) fn status(&self) -> i32 {
        self.status.get()
    }

    pub(super) fn http_status(&self) -> i32 {
        self.http_status.get()
    }

    pub(super) fn event_outcome(&self) -> i32 {
        self.event_outcome.get()
    }

    pub(super) fn scheduled_retry(&self) -> bool {
        self.scheduled_retry.get()
    }

    pub(super) fn message(&self) -> String {
        self.message.borrow().clone()
    }

    pub(super) fn take_body(&self) -> Vec<u8> {
        self.body.borrow_mut().split_off(0)
    }

    pub(super) fn take_headers(&self) -> Vec<HeaderItem> {
        self.headers.borrow_mut().split_off(0)
    }

    pub(super) fn mark_cancelled(&self) {
        self.cancelled.set(true);
    }
}

pub(super) unsafe extern "C" fn on_call_done(
    user: *mut c_void,
    _call_id: u64,
    result: *const AwCallResult,
) {
    if user.is_null() {
        return;
    }
    // SAFETY: user points to the CallSlot kept alive in WorkerdEngine::call_slots.
    let slot = unsafe { &*user.cast::<CallSlot>() };
    slot.done.set(true);
    if result.is_null() {
        slot.status.set(-4);
        return;
    }
    // SAFETY: result remains valid for the callback duration.
    let result = unsafe { &*result };
    slot.status.set(result.status);
    slot.http_status.set(result.http_status);
    slot.event_outcome.set(result.event_outcome);
    slot.scheduled_retry.set(result.scheduled_retry != 0);
    if !result.message.is_null() {
        // SAFETY: message is NUL-terminated for the callback duration.
        let message = unsafe { CStr::from_ptr(result.message) }
            .to_string_lossy()
            .into_owned();
        *slot.message.borrow_mut() = message;
    }
    if !result.body.is_null() && result.body_len > 0 {
        // SAFETY: body covers body_len bytes for the callback duration.
        let body = unsafe { slice::from_raw_parts(result.body, result.body_len) }.to_vec();
        *slot.body.borrow_mut() = body;
    }
    if !result.headers.is_null() && result.header_count > 0 {
        // SAFETY: headers covers header_count entries for the callback duration.
        let raw_headers = unsafe { slice::from_raw_parts(result.headers, result.header_count) };
        let mut parsed = Vec::with_capacity(raw_headers.len());
        for header in raw_headers {
            if header.name.is_null() || header.value.is_null() {
                continue;
            }
            // SAFETY: header name and value are NUL-terminated for the callback duration.
            let name = unsafe { CStr::from_ptr(header.name) }.to_string_lossy();
            // SAFETY: header value is NUL-terminated for the callback duration.
            let val = unsafe { CStr::from_ptr(header.value) }.to_string_lossy();
            parsed.push(HeaderItem::new(name, val));
        }
        *slot.headers.borrow_mut() = parsed;
    }
}

/// Cancels active host operations and marks the slot when a call future is dropped early.
pub(super) struct CallGuard {
    slot: Rc<CallSlot>,
    state: Rc<HostBridgeState>,
    armed: Cell<bool>,
}

impl CallGuard {
    pub(super) fn new(slot: Rc<CallSlot>, state: Rc<HostBridgeState>) -> Self {
        Self {
            slot,
            state,
            armed: Cell::new(true),
        }
    }

    pub(super) fn disarm(&self) {
        self.armed.set(false);
    }
}

impl Drop for CallGuard {
    fn drop(&mut self) {
        if self.armed.get() {
            self.slot.mark_cancelled();
            self.state.mark_call_cancelled();
        }
        self.state.cancel_call_ops();
    }
}
