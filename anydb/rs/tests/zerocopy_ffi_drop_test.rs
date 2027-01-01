use std::cell::RefCell;
use std::ffi::CStr;
use std::ffi::c_void;
use std::ptr;
use std::slice;
use std::thread::sleep;
use std::time::Duration;

use anydb_worker_workerd::ffi::AW_MODULE_ESM;
use anydb_worker_workerd::ffi::AW_OK;
use anydb_worker_workerd::ffi::AwBundle;
use anydb_worker_workerd::ffi::AwCallResult;
use anydb_worker_workerd::ffi::AwEngine;
use anydb_worker_workerd::ffi::AwEngineConfig;
use anydb_worker_workerd::ffi::AwHostCompleteFn;
use anydb_worker_workerd::ffi::AwHostOp;
use anydb_worker_workerd::ffi::AwHostResult;
use anydb_worker_workerd::ffi::AwHostVtable;
use anydb_worker_workerd::ffi::AwModule;
use anydb_worker_workerd::ffi::AwRequest;
use anydb_worker_workerd::ffi::AwWorker;
use anydb_worker_workerd::ffi::aw_engine_call_fetch;
use anydb_worker_workerd::ffi::aw_engine_free;
use anydb_worker_workerd::ffi::aw_engine_last_error;
use anydb_worker_workerd::ffi::aw_engine_new;
use anydb_worker_workerd::ffi::aw_engine_next_timer_ns;
use anydb_worker_workerd::ffi::aw_engine_preload;
use anydb_worker_workerd::ffi::aw_engine_pump;

const AW_ERR_HOST: i32 = -5;

struct DropProbe {
    calls: usize,
    last_ptr: *mut u8,
    last_len: usize,
    owned: Option<Vec<u8>>,
}

impl DropProbe {
    fn new() -> Self {
        Self {
            calls: 0,
            last_ptr: ptr::null_mut(),
            last_len: 0,
            owned: None,
        }
    }

    fn reset_with(&mut self, len: usize) -> *const u8 {
        self.calls = 0;
        self.last_ptr = ptr::null_mut();
        self.last_len = 0;
        if len == 0 {
            self.owned = None;
            ptr::null()
        } else {
            let buf = vec![0xab_u8; len];
            let ptr = buf.as_ptr();
            self.owned = Some(buf);
            ptr
        }
    }
}

unsafe extern "C" fn probe_drop(ctx: *mut c_void, ptr: *mut u8, len: usize) {
    // SAFETY: `ctx` points to a live `RefCell<DropProbe>` for the duration of this test.
    let cell = unsafe { &*ctx.cast::<RefCell<DropProbe>>() };
    let mut st = cell.borrow_mut();
    st.calls += 1;
    st.last_ptr = ptr;
    st.last_len = len;
    let _ = st.owned.take();
}

struct PendingOp {
    complete: AwHostCompleteFn,
    ctx: *mut c_void,
}

struct HostProbeState {
    pending: Option<PendingOp>,
}

unsafe extern "C" fn submit_capture(
    user_data: *mut c_void,
    _op_id: u64,
    _op: *const AwHostOp,
    complete: AwHostCompleteFn,
    complete_ctx: *mut c_void,
) -> i32 {
    // SAFETY: `user_data` points to `RefCell<HostProbeState>` kept alive by the test.
    let cell = unsafe { &*user_data.cast::<RefCell<HostProbeState>>() };
    cell.borrow_mut().pending = Some(PendingOp {
        complete,
        ctx: complete_ctx,
    });
    AW_OK
}

struct CallDoneState {
    done: bool,
    status: i32,
    http_status: i32,
    body: Vec<u8>,
}

impl CallDoneState {
    fn new() -> Self {
        Self {
            done: false,
            status: 0,
            http_status: 0,
            body: Vec::new(),
        }
    }
}

unsafe extern "C" fn on_call_done(user: *mut c_void, _call_id: u64, result: *const AwCallResult) {
    // SAFETY: `user` points to `RefCell<CallDoneState>` kept alive until pumping finishes.
    let cell = unsafe { &*user.cast::<RefCell<CallDoneState>>() };
    let mut st = cell.borrow_mut();
    st.done = true;
    if result.is_null() {
        return;
    }
    // SAFETY: `result` remains valid for the callback duration.
    let res = unsafe { &*result };
    st.status = res.status;
    st.http_status = res.http_status;
    if !res.body.is_null() && res.body_len > 0 {
        // SAFETY: `res.body` covers `res.body_len` bytes for the callback duration.
        st.body = unsafe { slice::from_raw_parts(res.body, res.body_len) }.to_vec();
    } else {
        st.body.clear();
    }
}

fn pump_until_done(engine: *mut AwEngine, done_state: &RefCell<CallDoneState>) {
    for _ in 0..2000 {
        // SAFETY: `engine` is a live `AwEngine` pointer.
        unsafe { aw_engine_pump(engine) };
        if done_state.borrow().done {
            // Pump one extra turn so finished TaskSet entries and deferred cancels drop cleanly.
            // SAFETY: `engine` is a live `AwEngine` pointer.
            unsafe { aw_engine_pump(engine) };
            return;
        }
        // SAFETY: `engine` is a live `AwEngine` pointer.
        let ns = unsafe { aw_engine_next_timer_ns(engine) };
        let ms = if ns == u64::MAX {
            1
        } else {
            (ns / 1_000_000).clamp(1, 10)
        };
        sleep(Duration::from_millis(ms));
    }
    panic!("engine call did not finish");
}

fn pump_until_pending(engine: *mut AwEngine, host_state: &RefCell<HostProbeState>) -> PendingOp {
    for _ in 0..2000 {
        // SAFETY: `engine` is a live `AwEngine` pointer.
        unsafe { aw_engine_pump(engine) };
        if let Some(op) = host_state.borrow_mut().pending.take() {
            return op;
        }
        sleep(Duration::from_millis(1));
    }
    panic!("host submit was not invoked");
}

#[test]
fn ffi_drop_fn_guards_detached_null_ctx_error_and_empty_results() {
    let mut host_state = RefCell::new(HostProbeState { pending: None });
    let mut probe = RefCell::new(DropProbe::new());
    let probe_ctx = ptr::from_mut(&mut probe).cast::<c_void>();

    let vtable = AwHostVtable {
        user_data: ptr::from_mut(&mut host_state).cast::<c_void>(),
        wake: None,
        submit: Some(submit_capture),
        cancel: None,
    };
    let config = AwEngineConfig {
        host: ptr::from_ref(&vtable),
        memory_budget_bytes: 32 * 1024 * 1024,
        max_workers: 4,
    };
    let mut engine: *mut AwEngine = ptr::null_mut();
    // SAFETY: `config` and `vtable` outlive `aw_engine_new`.
    let st = unsafe { aw_engine_new(ptr::from_ref(&config), ptr::from_mut(&mut engine)) };
    assert_eq!(st, AW_OK);
    assert!(!engine.is_null());

    let source = br#"
      export default {
        async fetch(req) {
          const url = new URL(req.url);
          if (url.pathname === '/race') {
            const ac = new AbortController();
            setTimeout(() => ac.abort(), 5);
            try {
              await fetch('https://host.test/slow', { signal: ac.signal });
              return new Response('unexpected', { status: 500 });
            } catch (_e) {
              return new Response('aborted', { status: 200 });
            }
          }
          try {
            const res = await fetch('https://host.test' + url.pathname);
            const buf = await res.arrayBuffer();
            return new Response(String(buf.byteLength), { status: 200 });
          } catch (e) {
            return new Response('err:' + e.message, { status: 502 });
          }
        }
      };
    "#;
    let module = AwModule {
        name: c"main.js".as_ptr(),
        body: source.as_ptr(),
        body_len: source.len(),
        kind: AW_MODULE_ESM,
        reserved: [0; 3],
    };
    let bundle = AwBundle {
        tenant_id: 95,
        module_name: c"ffi_drop".as_ptr(),
        version_etag: c"v1".as_ptr(),
        compat_date: c"2025-01-01".as_ptr(),
        compat_flags: ptr::null(),
        compat_flag_count: 0,
        entry_module: c"main.js".as_ptr(),
        modules: ptr::from_ref(&module),
        module_count: 1,
        memory_limit_bytes: 0,
        env_vars: ptr::null(),
        env_var_count: 0,
        bindings: ptr::null(),
        binding_count: 0,
    };
    let mut worker: *mut AwWorker = ptr::null_mut();
    // SAFETY: `engine` and `bundle` remain valid for `aw_engine_preload`.
    let preload_st = unsafe {
        aw_engine_preload(
            engine,
            ptr::from_ref(&bundle),
            ptr::from_mut(&mut worker),
        )
    };
    if preload_st != AW_OK {
        // SAFETY: `engine` is live and `aw_engine_last_error` returns a C string.
        let msg = unsafe { CStr::from_ptr(aw_engine_last_error(engine)) }.to_string_lossy();
        panic!("preload failed: {preload_st}: {msg}");
    }

    // 1. Late completion after Promise.race timeout detached `opId` (`detachHostCall == nullptr`),
    // plus `ctx == nullptr` branch inside `hostCompleteThunk`.
    let mut race_done = RefCell::new(CallDoneState::new());
    let race_req = AwRequest {
        method: c"GET".as_ptr(),
        url: c"https://worker.test/race".as_ptr(),
        headers: ptr::null(),
        header_count: 0,
        body: ptr::null(),
        body_len: 0,
    };
    // SAFETY: pointers remain valid through `aw_engine_call_fetch` and `pump_until_done`.
    let call_st = unsafe {
        aw_engine_call_fetch(
            engine,
            worker,
            ptr::from_ref(&race_req),
            1,
            on_call_done,
            ptr::from_mut(&mut race_done).cast::<c_void>(),
        )
    };
    assert_eq!(call_st, AW_OK);
    let raced_op = pump_until_pending(engine, &host_state);
    pump_until_done(engine, &race_done);
    assert_eq!(race_done.borrow().status, AW_OK);
    assert_eq!(race_done.borrow().body, b"aborted");

    let null_ctx_ptr = probe.borrow_mut().reset_with(8192);
    let null_ctx_res = AwHostResult {
        status: AW_OK,
        http_status: 200,
        message: ptr::null(),
        body: null_ctx_ptr,
        body_len: 8192,
        headers: ptr::null(),
        header_count: 0,
        stream: ptr::null(),
        drop_fn: Some(probe_drop),
        drop_ctx: probe_ctx,
    };
    // SAFETY: `raced_op.complete` is a valid C function pointer for `hostCompleteThunk`.
    unsafe { (raced_op.complete)(ptr::null_mut(), ptr::from_ref(&null_ctx_res)) };
    assert_eq!(probe.borrow().calls, 1);
    assert_eq!(probe.borrow().last_ptr, null_ctx_ptr.cast_mut());
    assert_eq!(probe.borrow().last_len, 8192);

    let late_ptr = probe.borrow_mut().reset_with(8192);
    let late_res = AwHostResult {
        status: AW_OK,
        http_status: 200,
        message: ptr::null(),
        body: late_ptr,
        body_len: 8192,
        headers: ptr::null(),
        header_count: 0,
        stream: ptr::null(),
        drop_fn: Some(probe_drop),
        drop_ctx: probe_ctx,
    };
    // SAFETY: `cancel` is null so `raced_op.ctx` stays valid until this late completion consumes it.
    unsafe { (raced_op.complete)(raced_op.ctx, ptr::from_ref(&late_res)) };
    assert_eq!(probe.borrow().calls, 1);
    assert_eq!(probe.borrow().last_ptr, late_ptr.cast_mut());
    assert_eq!(probe.borrow().last_len, 8192);

    // 2. Error status (`AW_ERR_HOST != AW_OK`) carrying `drop_fn != nullptr`.
    let mut err_done = RefCell::new(CallDoneState::new());
    let err_req = AwRequest {
        method: c"GET".as_ptr(),
        url: c"https://worker.test/err".as_ptr(),
        headers: ptr::null(),
        header_count: 0,
        body: ptr::null(),
        body_len: 0,
    };
    // SAFETY: pointers remain valid through `aw_engine_call_fetch` and `pump_until_done`.
    assert_eq!(
        unsafe {
            aw_engine_call_fetch(
                engine,
                worker,
                ptr::from_ref(&err_req),
                2,
                on_call_done,
                ptr::from_mut(&mut err_done).cast::<c_void>(),
            )
        },
        AW_OK
    );
    let err_op = pump_until_pending(engine, &host_state);
    let err_ptr = probe.borrow_mut().reset_with(8192);
    let err_res = AwHostResult {
        status: AW_ERR_HOST,
        http_status: 500,
        message: c"forced host err".as_ptr(),
        body: err_ptr,
        body_len: 8192,
        headers: ptr::null(),
        header_count: 0,
        stream: ptr::null(),
        drop_fn: Some(probe_drop),
        drop_ctx: probe_ctx,
    };
    // SAFETY: `err_op` is active and consumes `err_res` exactly once.
    unsafe { (err_op.complete)(err_op.ctx, ptr::from_ref(&err_res)) };
    assert_eq!(probe.borrow().calls, 1);
    assert_eq!(probe.borrow().last_ptr, err_ptr.cast_mut());
    assert_eq!(probe.borrow().last_len, 8192);
    pump_until_done(engine, &err_done);
    assert_eq!(err_done.borrow().http_status, 502);

    // 3. `body_len == 0` with `drop_fn != nullptr` must still invoke `drop_fn` once.
    let mut empty_done = RefCell::new(CallDoneState::new());
    let empty_req = AwRequest {
        method: c"GET".as_ptr(),
        url: c"https://worker.test/empty-drop".as_ptr(),
        headers: ptr::null(),
        header_count: 0,
        body: ptr::null(),
        body_len: 0,
    };
    // SAFETY: pointers remain valid through `aw_engine_call_fetch` and `pump_until_done`.
    assert_eq!(
        unsafe {
            aw_engine_call_fetch(
                engine,
                worker,
                ptr::from_ref(&empty_req),
                3,
                on_call_done,
                ptr::from_mut(&mut empty_done).cast::<c_void>(),
            )
        },
        AW_OK
    );
    let empty_op = pump_until_pending(engine, &host_state);
    let empty_ptr = probe.borrow_mut().reset_with(0);
    let empty_res = AwHostResult {
        status: AW_OK,
        http_status: 200,
        message: ptr::null(),
        body: empty_ptr,
        body_len: 0,
        headers: ptr::null(),
        header_count: 0,
        stream: ptr::null(),
        drop_fn: Some(probe_drop),
        drop_ctx: probe_ctx,
    };
    // SAFETY: `empty_op` is active and consumes `empty_res` exactly once.
    unsafe { (empty_op.complete)(empty_op.ctx, ptr::from_ref(&empty_res)) };
    assert_eq!(probe.borrow().calls, 1);
    assert!(probe.borrow().last_ptr.is_null());
    assert_eq!(probe.borrow().last_len, 0);
    pump_until_done(engine, &empty_done);
    assert_eq!(empty_done.borrow().http_status, 200);
    assert_eq!(empty_done.borrow().body, b"0");

    // SAFETY: `engine` has no remaining in-flight calls and is uniquely owned here.
    unsafe { aw_engine_free(engine) };
}
