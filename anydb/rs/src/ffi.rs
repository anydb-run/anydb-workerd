use std::ffi::c_char;
use std::ffi::c_void;

pub const AW_OK: i32 = 0;
pub const AW_MODULE_ESM: u8 = 1;
pub const AW_MODULE_CJS: u8 = 2;
pub const AW_MODULE_TEXT: u8 = 3;
pub const AW_MODULE_DATA: u8 = 4;
pub const AW_MODULE_WASM: u8 = 5;
pub const AW_MODULE_JSON: u8 = 6;

#[repr(C)]
pub struct AwEngine {
    _private: [u8; 0],
}
#[repr(C)]
pub struct AwWorker {
    _private: [u8; 0],
}

#[repr(C)]
pub struct AwModule {
    pub name: *const c_char,
    pub body: *const u8,
    pub body_len: usize,
    pub kind: u8,
    pub reserved: [u8; 3],
}

#[repr(C)]
pub struct AwEnvVar {
    pub name: *const c_char,
    pub value: *const c_char,
}

#[repr(C)]
pub struct AwDbBinding {
    pub binding: *const c_char,
    pub tenant_id: u64,
    pub db_name: *const c_char,
    pub read_only: u8,
    pub reserved: [u8; 7],
}

#[repr(C)]
pub struct AwBucketBinding {
    pub binding: *const c_char,
    pub tenant_id: u64,
    pub prefix: *const c_char,
    pub read_only: u8,
    pub reserved: [u8; 7],
}

#[repr(C)]
pub struct AwEmailBinding {
    pub binding: *const c_char,
    pub tenant_id: u64,
    pub allow_domains: *const *const c_char,
    pub allow_domain_count: usize,
    pub max_send_per_call: u32,
    pub reserved: u32,
}

#[repr(C)]
pub struct AwBundle {
    pub tenant_id: u64,
    pub module_name: *const c_char,
    pub version_etag: *const c_char,
    pub compat_date: *const c_char,
    pub compat_flags: *const *const c_char,
    pub compat_flag_count: usize,
    pub entry_module: *const c_char,
    pub modules: *const AwModule,
    pub module_count: usize,
    pub memory_limit_bytes: u64,
    pub env_vars: *const AwEnvVar,
    pub env_var_count: usize,
    pub db_bindings: *const AwDbBinding,
    pub db_binding_count: usize,
    pub bucket_bindings: *const AwBucketBinding,
    pub bucket_binding_count: usize,
    pub email_bindings: *const AwEmailBinding,
    pub email_binding_count: usize,
}

#[repr(C)]
pub struct AwHeader {
    pub name: *const c_char,
    pub value: *const c_char,
}

#[repr(C)]
pub struct AwRequest {
    pub method: *const c_char,
    pub url: *const c_char,
    pub headers: *const AwHeader,
    pub header_count: usize,
    pub body: *const u8,
    pub body_len: usize,
}

#[repr(C)]
pub struct AwScheduledEvent {
    pub scheduled_time_ms: i64,
    pub cron: *const c_char,
}

#[repr(C)]
pub struct AwTriggerEvent {
    pub scheduled_time_ms: i64,
    pub cron: *const c_char,
    pub payload: *const u8,
    pub payload_len: usize,
}

#[repr(C)]
pub struct AwTriggerReceipt {
    pub index: u64,
    pub status: i32,
    pub event_outcome: i32,
    pub scheduled_retry: u8,
    pub reserved: [u8; 3],
    pub message: *const c_char,
}

#[repr(C)]
pub struct AwCallResult {
    pub status: i32,
    pub http_status: i32,
    pub event_outcome: i32,
    pub scheduled_retry: u8,
    pub reserved: [u8; 3],
    pub message: *const c_char,
    pub body: *const u8,
    pub body_len: usize,
    pub headers: *const AwHeader,
    pub header_count: usize,
    pub receipts: *const AwTriggerReceipt,
    pub receipt_count: usize,
}

pub type AwCallDoneFn = unsafe extern "C" fn(*mut c_void, u64, *const AwCallResult);

#[repr(C)]
pub struct AwEmailEvent {
    pub tenant_id: u64,
    pub message_id: u64,
    pub account_id: u64,
    pub from: *const c_char,
    pub to: *const c_char,
    pub object_key: *const c_char,
    pub raw_size: u64,
    pub headers: *const AwHeader,
    pub header_count: usize,
    pub trace_id: u64,
    pub hop_depth: u8,
    pub can_be_forwarded: u8,
    pub reserved: [u8; 6],
}

#[repr(C)]
pub struct AwHostResult {
    pub status: i32,
    pub http_status: i32,
    pub message: *const c_char,
    pub body: *const u8,
    pub body_len: usize,
    pub headers: *const AwHeader,
    pub header_count: usize,
    pub stream: *const AwHostStream,
}

#[repr(C)]
pub struct AwHostOp {
    pub kind: i32,
    pub request: *const AwRequest,
    pub binding: *const c_char,
    pub sql: *const c_char,
    pub payload: *const u8,
    pub payload_len: usize,
    pub bucket: *const c_char,
    pub key: *const c_char,
    pub host: *const c_char,
    pub database: *const c_char,
    pub prefix: *const c_char,
    pub tenant_id: u64,
    pub port: u16,
    pub read_only: u8,
    pub reserved0: u8,
}

pub type AwHostCompleteFn = unsafe extern "C" fn(*mut c_void, *const AwHostResult);
pub type AwStreamDoneFn = unsafe extern "C" fn(*mut c_void, i32, *const c_char, *const u8, usize);

#[repr(C)]
pub struct AwHostStream {
    pub user_data: *mut c_void,
    pub write: Option<
        unsafe extern "C" fn(
            *mut c_void,
            u64,
            *const u8,
            usize,
            AwStreamDoneFn,
            *mut c_void,
        ) -> i32,
    >,
    pub read:
        Option<unsafe extern "C" fn(*mut c_void, u64, usize, AwStreamDoneFn, *mut c_void) -> i32>,
    pub shutdown_write:
        Option<unsafe extern "C" fn(*mut c_void, u64, AwStreamDoneFn, *mut c_void) -> i32>,
    pub close: Option<unsafe extern "C" fn(*mut c_void)>,
    pub cancel: Option<unsafe extern "C" fn(*mut c_void, u64)>,
}

pub type AwHostSubmitFn = Option<
    unsafe extern "C" fn(*mut c_void, u64, *const AwHostOp, AwHostCompleteFn, *mut c_void) -> i32,
>;

#[repr(C)]
pub struct AwHostVtable {
    pub user_data: *mut c_void,
    pub wake: Option<unsafe extern "C" fn(*mut c_void)>,
    pub fetch: AwHostSubmitFn,
    pub connect: AwHostSubmitFn,
    pub sql: AwHostSubmitFn,
    pub sql_begin: AwHostSubmitFn,
    pub obj: AwHostSubmitFn,
    pub email_send: AwHostSubmitFn,
    pub email_read: AwHostSubmitFn,
    pub cancel: Option<unsafe extern "C" fn(*mut c_void, u64)>,
}

#[repr(C)]
pub struct AwEngineConfig {
    pub host: *const AwHostVtable,
    pub memory_budget_bytes: u64,
    pub max_workers: usize,
}

#[repr(C)]
#[derive(Default)]
pub struct AwEngineStatsData {
    pub memory_budget_bytes: u64,
    pub memory_used_bytes: u64,
    pub preload_hits: u64,
    pub evictions: u64,
    pub pending_calls: u64,
    pub live_workers: usize,
    pub reserved: usize,
}

unsafe extern "C" {
    pub fn aw_engine_new(config: *const AwEngineConfig, out_engine: *mut *mut AwEngine) -> i32;
    pub fn aw_engine_free(engine: *mut AwEngine);
    pub fn aw_engine_last_error(engine: *const AwEngine) -> *const c_char;
    pub fn aw_engine_set_mem_budget(engine: *mut AwEngine, bytes: u64);
    pub fn aw_engine_stats(engine: *const AwEngine, out_stats: *mut AwEngineStatsData) -> i32;
    pub fn aw_engine_pump(engine: *mut AwEngine) -> u32;
    pub fn aw_engine_next_timer_ns(engine: *const AwEngine) -> u64;
    pub fn aw_engine_preload(
        engine: *mut AwEngine,
        bundle: *const AwBundle,
        out_worker: *mut *mut AwWorker,
    ) -> i32;
    pub fn aw_engine_evict(engine: *mut AwEngine, worker: *mut AwWorker) -> i32;
    pub fn aw_engine_call_fetch(
        engine: *mut AwEngine,
        worker: *mut AwWorker,
        request: *const AwRequest,
        call_id: u64,
        done: AwCallDoneFn,
        user_data: *mut c_void,
    ) -> i32;
    pub fn aw_engine_call_scheduled(
        engine: *mut AwEngine,
        worker: *mut AwWorker,
        event: *const AwScheduledEvent,
        call_id: u64,
        done: AwCallDoneFn,
        user_data: *mut c_void,
    ) -> i32;
    pub fn aw_engine_call_trigger_batch(
        engine: *mut AwEngine,
        worker: *mut AwWorker,
        events: *const AwTriggerEvent,
        event_count: usize,
        call_id: u64,
        done: AwCallDoneFn,
        user_data: *mut c_void,
    ) -> i32;
    pub fn aw_engine_call_email(
        engine: *mut AwEngine,
        worker: *mut AwWorker,
        event: *const AwEmailEvent,
        call_id: u64,
        done: AwCallDoneFn,
        user_data: *mut c_void,
    ) -> i32;
}
