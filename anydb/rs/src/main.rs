use std::ffi::CStr;
use std::ffi::c_char;
use std::ffi::c_void;
use std::io::Error;
use std::os::fd::AsRawFd;
use std::os::fd::FromRawFd;
use std::os::fd::OwnedFd;
use std::ptr;
use std::slice;
use std::time::Duration;

use hio::Runtime;
use hio::time::timeout;
use hio::watch::RawPollKind;
use hio::watch::wait_raw_fd;

const AW_OK: i32 = 0;
const AW_MODULE_ESM: u8 = 1;

type AwEngine = c_void;
type AwWorker = c_void;

#[repr(C)]
struct AwModule {
    name: *const c_char,
    body: *const u8,
    body_len: usize,
    kind: u8,
    reserved: [u8; 3],
}

#[repr(C)]
struct AwEnvVar {
    name: *const c_char,
    value: *const c_char,
}

#[repr(C)]
struct AwDbBinding {
    binding: *const c_char,
    tenant_id: u64,
    db_name: *const c_char,
    read_only: u8,
    reserved: [u8; 7],
}

#[repr(C)]
struct AwBucketBinding {
    binding: *const c_char,
    tenant_id: u64,
    prefix: *const c_char,
    read_only: u8,
    reserved: [u8; 7],
}

#[repr(C)]
struct AwBundle {
    tenant_id: u64,
    module_name: *const c_char,
    version_etag: *const c_char,
    compat_date: *const c_char,
    compat_flags: *const *const c_char,
    compat_flag_count: usize,
    entry_module: *const c_char,
    modules: *const AwModule,
    module_count: usize,
    memory_limit_bytes: u64,
    env_vars: *const AwEnvVar,
    env_var_count: usize,
    db_bindings: *const AwDbBinding,
    db_binding_count: usize,
    bucket_bindings: *const AwBucketBinding,
    bucket_binding_count: usize,
    email_bindings: *const c_void,
    email_binding_count: usize,
}

#[repr(C)]
struct AwHeader {
    name: *const c_char,
    value: *const c_char,
}

#[repr(C)]
struct AwRequest {
    method: *const c_char,
    url: *const c_char,
    headers: *const AwHeader,
    header_count: usize,
    body: *const u8,
    body_len: usize,
}

#[repr(C)]
struct AwScheduledEvent {
    scheduled_time_ms: i64,
    cron: *const c_char,
}

#[repr(C)]
struct AwCallResult {
    status: i32,
    http_status: i32,
    event_outcome: i32,
    scheduled_retry: u8,
    reserved: [u8; 3],
    message: *const c_char,
    body: *const u8,
    body_len: usize,
    headers: *const AwHeader,
    header_count: usize,
    receipts: *const c_void,
    receipt_count: usize,
}

#[repr(C)]
struct AwEngineConfig {
    host: *const AwHostVtable,
    memory_budget_bytes: u64,
    max_workers: usize,
}

#[repr(C)]
struct AwHostResult {
    status: i32,
    http_status: i32,
    message: *const c_char,
    body: *const u8,
    body_len: usize,
    headers: *const c_void,
    header_count: usize,
}

type AwHostCompleteFn = unsafe extern "C" fn(*mut c_void, *const AwHostResult);

type AwHostSubmitFn = Option<
    unsafe extern "C" fn(
        *mut c_void,
        u64,
        *const c_void,
        Option<AwHostCompleteFn>,
        *mut c_void,
    ) -> i32,
>;

#[repr(C)]
struct AwHostVtable {
    user_data: *mut c_void,
    wake: Option<unsafe extern "C" fn(*mut c_void)>,
    fetch: AwHostSubmitFn,
    connect: AwHostSubmitFn,
    sql: AwHostSubmitFn,
    sql_begin: AwHostSubmitFn,
    obj: AwHostSubmitFn,
    email_send: AwHostSubmitFn,
    email_read: AwHostSubmitFn,
    cancel: Option<unsafe extern "C" fn(*mut c_void, u64)>,
}

unsafe extern "C" {
    fn aw_engine_new(config: *const AwEngineConfig, out_engine: *mut *mut AwEngine) -> i32;
    fn aw_engine_free(engine: *mut AwEngine);
    fn aw_engine_last_error(engine: *const AwEngine) -> *const c_char;
    fn aw_engine_preload(
        engine: *mut AwEngine,
        bundle: *const AwBundle,
        out_worker: *mut *mut AwWorker,
    ) -> i32;
    fn aw_engine_call_fetch(
        engine: *mut AwEngine,
        worker: *mut AwWorker,
        request: *const AwRequest,
        call_id: u64,
        done: Option<unsafe extern "C" fn(*mut c_void, u64, *const AwCallResult)>,
        user_data: *mut c_void,
    ) -> i32;
    fn aw_engine_call_scheduled(
        engine: *mut AwEngine,
        worker: *mut AwWorker,
        event: *const AwScheduledEvent,
        call_id: u64,
        done: Option<unsafe extern "C" fn(*mut c_void, u64, *const AwCallResult)>,
        user_data: *mut c_void,
    ) -> i32;
    fn aw_engine_pending_calls(engine: *const AwEngine) -> u64;
    fn aw_engine_pump(engine: *mut AwEngine) -> u32;
    fn aw_engine_next_timer_ns(engine: *const AwEngine) -> u64;
}

struct DoneState {
    count: u32,
    call_id: u64,
    status: i32,
    http_status: i32,
    body: Vec<u8>,
    message: String,
}

impl DoneState {
    fn new() -> Self {
        Self {
            count: 0,
            call_id: 0,
            status: 0,
            http_status: 0,
            body: Vec::new(),
            message: String::new(),
        }
    }
}

unsafe extern "C" fn on_done(user_data: *mut c_void, call_id: u64, result: *const AwCallResult) {
    let state = unsafe { &mut *(user_data as *mut DoneState) };
    state.count += 1;
    state.call_id = call_id;
    if result.is_null() {
        return;
    }
    let result = unsafe { &*result };
    state.status = result.status;
    state.http_status = result.http_status;
    state.body.clear();
    state.message.clear();
    if result.status != AW_OK || result.http_status != 0 {
        if !result.body.is_null() && result.body_len > 0 {
            state.body = unsafe { slice::from_raw_parts(result.body, result.body_len) }.to_vec();
        }
        if !result.message.is_null() {
            state.message = unsafe { CStr::from_ptr(result.message) }
                .to_string_lossy()
                .into_owned();
        }
    }
}

struct HostState {
    wake_fd: i32,
    pending: Option<(u64, AwHostCompleteFn, *mut c_void)>,
    fetch_count: u32,
}

unsafe extern "C" fn host_wake(user_data: *mut c_void) {
    if user_data.is_null() {
        return;
    }
    let state = unsafe { &*(user_data as *const HostState) };
    let value: u64 = 1;
    unsafe {
        let _ = libc::write(state.wake_fd, (&value as *const u64).cast::<c_void>(), 8);
    }
}

unsafe extern "C" fn host_fetch(
    user_data: *mut c_void,
    op_id: u64,
    op: *const c_void,
    complete: Option<AwHostCompleteFn>,
    complete_ctx: *mut c_void,
) -> i32 {
    if user_data.is_null() || op.is_null() {
        return -1;
    }
    let Some(complete) = complete else {
        return -1;
    };
    let kind = unsafe { *(op as *const i32) };
    if kind != 1 {
        return -1;
    }
    let state = unsafe { &mut *(user_data as *mut HostState) };
    state.fetch_count += 1;
    state.pending = Some((op_id, complete, complete_ctx));
    let value: u64 = 1;
    unsafe {
        let _ = libc::write(state.wake_fd, (&value as *const u64).cast::<c_void>(), 8);
    }
    AW_OK
}

fn complete_pending_host(state: *mut HostState) {
    if state.is_null() {
        return;
    }
    let state = unsafe { &mut *state };
    let Some((_op_id, complete, ctx)) = state.pending.take() else {
        return;
    };
    let body = b"host-ok";
    let result = AwHostResult {
        status: AW_OK,
        http_status: 200,
        message: ptr::null(),
        body: body.as_ptr(),
        body_len: body.len(),
        headers: ptr::null(),
        header_count: 0,
    };
    unsafe { complete(ctx, &result) };
}

fn create_eventfd() -> i32 {
    let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
    assert!(fd >= 0, "eventfd failed: {}", Error::last_os_error());
    fd
}

fn drain_eventfd(fd: i32) {
    let mut value: u64 = 0;
    loop {
        let n = unsafe { libc::read(fd, (&mut value as *mut u64).cast::<c_void>(), 8) };
        if n < 0 {
            break;
        }
        if n == 0 {
            break;
        }
    }
}

async fn wait_host(engine: *mut AwEngine, wake_fd: i32) {
    let timer_ns = unsafe { aw_engine_next_timer_ns(engine) };
    if timer_ns == 0 {
        return;
    }
    let wait = async {
        if timer_ns == u64::MAX {
            let _ = wait_raw_fd(wake_fd, RawPollKind::Read).await;
        } else {
            let duration = Duration::from_nanos(timer_ns.min(5_000_000_000));
            let _ = timeout(duration, wait_raw_fd(wake_fd, RawPollKind::Read)).await;
        }
    };
    wait.await;
    drain_eventfd(wake_fd);
}

async fn drain(engine: *mut AwEngine, wake_fd: i32, host_state: *mut HostState) {
    for _ in 0..10_000 {
        unsafe {
            aw_engine_pump(engine);
        }
        complete_pending_host(host_state);
        unsafe {
            aw_engine_pump(engine);
        }
        if unsafe { aw_engine_pending_calls(engine) } == 0 {
            return;
        }
        wait_host(engine, wake_fd).await;
    }
    panic!("workerd engine did not settle");
}

fn main() {
    let runtime = Runtime::new().expect("build hio runtime");
    runtime.block_on(async { run_smoke().await });
}

async fn run_smoke() {
    let wake_fd = create_eventfd();
    let wake_fd_owned = unsafe { OwnedFd::from_raw_fd(wake_fd) };
    let mut host_state = HostState {
        wake_fd: wake_fd_owned.as_raw_fd(),
        pending: None,
        fetch_count: 0,
    };
    let host_state_ptr = (&mut host_state as *mut HostState).cast::<c_void>();
    let host = AwHostVtable {
        user_data: host_state_ptr,
        wake: Some(host_wake),
        fetch: Some(host_fetch),
        connect: None,
        sql: None,
        sql_begin: None,
        obj: None,
        email_send: None,
        email_read: None,
        cancel: None,
    };
    let config = AwEngineConfig {
        host: &host,
        memory_budget_bytes: 64 * 1024 * 1024,
        max_workers: 8,
    };
    let mut engine: *mut AwEngine = ptr::null_mut();
    let status = unsafe { aw_engine_new(&config, &mut engine) };
    assert_eq!(status, AW_OK, "aw_engine_new failed: {status}");

    let source = br#"
      import mathWasm from './math.wasm';
      export default {
        async fetch(request, env) {
          await new Promise(resolve => setTimeout(resolve, 5));
          const echo = await fetch('https://host.example/echo');
          const instance = await WebAssembly.instantiate(mathWasm);
          const kinds = `${typeof env.DB}:${typeof env.BUCKET}`;
          return new Response(`${await echo.text()}:${instance.exports.f()}:${env.GREETING}:${kinds}`, { status: 201 });
        },
        async scheduled(event, env, ctx) {
          ctx.waitUntil(Promise.resolve());
        }
      };
    "#;
    let env_vars = [AwEnvVar {
        name: c"GREETING".as_ptr(),
        value: c"hi".as_ptr(),
    }];
    let db_bindings = [AwDbBinding {
        binding: c"DB".as_ptr(),
        tenant_id: 1,
        db_name: c"main".as_ptr(),
        read_only: 0,
        reserved: [0; 7],
    }];
    let bucket_bindings = [AwBucketBinding {
        binding: c"BUCKET".as_ptr(),
        tenant_id: 1,
        prefix: c"".as_ptr(),
        read_only: 0,
        reserved: [0; 7],
    }];
    static WASM: [u8; 34] = [
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f,
        0x03, 0x02, 0x01, 0x00, 0x07, 0x05, 0x01, 0x01, 0x66, 0x00, 0x00, 0x0a, 0x06, 0x01, 0x04,
        0x00, 0x41, 0x2a, 0x0b,
    ];
    let modules = [
        AwModule {
            name: c"main.js".as_ptr(),
            body: source.as_ptr(),
            body_len: source.len(),
            kind: AW_MODULE_ESM,
            reserved: [0; 3],
        },
        AwModule {
            name: c"math.wasm".as_ptr(),
            body: WASM.as_ptr(),
            body_len: WASM.len(),
            kind: 5,
            reserved: [0; 3],
        },
    ];
    let bundle = AwBundle {
        tenant_id: 1,
        module_name: c"smoke".as_ptr(),
        version_etag: c"v1".as_ptr(),
        compat_date: c"2025-01-01".as_ptr(),
        compat_flags: ptr::null(),
        compat_flag_count: 0,
        entry_module: c"main.js".as_ptr(),
        modules: modules.as_ptr(),
        module_count: modules.len(),
        memory_limit_bytes: 0,
        env_vars: env_vars.as_ptr(),
        env_var_count: env_vars.len(),
        db_bindings: db_bindings.as_ptr(),
        db_binding_count: db_bindings.len(),
        bucket_bindings: bucket_bindings.as_ptr(),
        bucket_binding_count: bucket_bindings.len(),
        email_bindings: ptr::null(),
        email_binding_count: 0,
    };
    let mut worker: *mut AwWorker = ptr::null_mut();
    let status = unsafe { aw_engine_preload(engine, &bundle, &mut worker) };
    if status != AW_OK {
        let error = unsafe { CStr::from_ptr(aw_engine_last_error(engine)) }.to_string_lossy();
        panic!("aw_engine_preload failed: {status}: {error}");
    }

    let request = AwRequest {
        method: c"GET".as_ptr(),
        url: c"https://example.test/".as_ptr(),
        headers: ptr::null(),
        header_count: 0,
        body: ptr::null(),
        body_len: 0,
    };
    let mut fetch_done = DoneState::new();
    let status = unsafe {
        aw_engine_call_fetch(
            engine,
            worker,
            &request,
            7,
            Some(on_done),
            (&mut fetch_done as *mut DoneState).cast::<c_void>(),
        )
    };
    assert_eq!(status, AW_OK, "aw_engine_call_fetch failed: {status}");
    drain(engine, wake_fd, host_state_ptr.cast::<HostState>()).await;
    assert_eq!(fetch_done.count, 1, "fetch callback count");
    assert_eq!(fetch_done.call_id, 7, "fetch callback id");
    assert_eq!(
        fetch_done.status, AW_OK,
        "fetch status: {}",
        fetch_done.message
    );
    assert_eq!(fetch_done.http_status, 201, "fetch http status");
    assert_eq!(
        fetch_done.body, b"host-ok:42:hi:object:object",
        "fetch body"
    );
    let state = &mut host_state;
    assert_eq!(state.fetch_count, 1, "host fetch callback count");
    assert!(state.pending.is_none(), "host fetch completion pending");

    let scheduled = AwScheduledEvent {
        scheduled_time_ms: 1_735_689_600_000,
        cron: c"* * * * *".as_ptr(),
    };
    let mut scheduled_done = DoneState::new();
    let status = unsafe {
        aw_engine_call_scheduled(
            engine,
            worker,
            &scheduled,
            8,
            Some(on_done),
            (&mut scheduled_done as *mut DoneState).cast::<c_void>(),
        )
    };
    assert_eq!(status, AW_OK, "aw_engine_call_scheduled failed: {status}");
    drain(engine, wake_fd, host_state_ptr.cast::<HostState>()).await;
    assert_eq!(scheduled_done.count, 1, "scheduled callback count");
    assert_eq!(scheduled_done.call_id, 8, "scheduled callback id");
    assert_eq!(
        scheduled_done.status, AW_OK,
        "scheduled status: {}",
        scheduled_done.message
    );

    unsafe { aw_engine_free(engine) };
    println!("anydb_workerd hio smoke OK");
}
