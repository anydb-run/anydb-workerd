mod bundle;
mod call;
mod parse;
mod wrapper;

use std::cell::RefCell;
use std::ffi::CStr;
use std::ffi::c_void;
use std::os::fd::AsRawFd;
use std::os::fd::OwnedFd;
use std::ptr;
use std::rc::Rc;
use std::time::Duration;

use anydb_spi_type::EngineId;
use anydb_spi_type::TenantId;
use anydb_spi_worker::EmailBinding;
use anydb_spi_worker::EngineStats;
use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::InboundEmailAction;
use anydb_spi_worker::InboundEmailEvent;
use anydb_spi_worker::ScheduledEvent;
use anydb_spi_worker::TriggerEvent;
use anydb_spi_worker::TriggerOutcome;
use anydb_spi_worker::ValkeyHost;
use anydb_spi_worker::WorkerBundle;
use anydb_spi_worker::WorkerEngine;
use anydb_spi_worker::WorkerErr;
use anydb_spi_worker::WorkerHost;
use anydb_spi_worker::WorkerMethod;
use anydb_spi_worker::WorkerReq;
use anydb_spi_worker::WorkerRes;
use anydb_spi_worker::WorkerResult;
use bundle::CacheKey;
use bundle::OwnedRequest;
use bundle::build_bundle;
use bundle::build_request;
use bundle::bundle_key;
use bundle::try_cstring;
use call::CallGuard;
use call::CallSlot;
use call::on_call_done;
use hio::time::timeout;
use hio::watch::RawPollKind;
use hio::watch::wait_raw_fd;
use ihash::HashMap;
use ihash::HashMapExt;
use ihash::HashSet;
use ihash::HashSetExt;
use parse::parse_email_action;
use parse::parse_trigger_outcome;
use size_lru::Lhd;
use size_lru::OnRm;

use crate::ffi::AW_OK;
use crate::ffi::AwEmailEvent;
use crate::ffi::AwEngine;
use crate::ffi::AwEngineConfig;
use crate::ffi::AwEngineStatsData;
use crate::ffi::AwHeader;
use crate::ffi::AwHostCompleteFn;
use crate::ffi::AwHostOp;
use crate::ffi::AwHostVtable;
use crate::ffi::AwScheduledEvent;
use crate::ffi::AwWorker;
use crate::ffi::aw_engine_call_email;
use crate::ffi::aw_engine_call_fetch;
use crate::ffi::aw_engine_call_scheduled;
use crate::ffi::aw_engine_evict;
use crate::ffi::aw_engine_free;
use crate::ffi::aw_engine_last_error;
use crate::ffi::aw_engine_new;
use crate::ffi::aw_engine_next_timer_ns;
use crate::ffi::aw_engine_preload;
use crate::ffi::aw_engine_pump;
use crate::ffi::aw_engine_set_mem_budget;
use crate::ffi::aw_engine_stats;
use crate::host::HostBridge;
use crate::host::host_cancel;
use crate::host::host_submit_all;
use crate::host::host_submit_base;
use crate::host::host_submit_email;
use crate::host::host_submit_valkey;
use crate::host::host_wake;
use crate::host::is_unknown_commit_msg;
use crate::json::quote;

const WAIT_CAP: Duration = Duration::from_secs(5);
const AW_OUTCOME_OK: i32 = 1;

fn event_outcome_name(code: i32) -> &'static str {
    match code {
        0 => "Unknown",
        1 => "Ok",
        2 => "Exception",
        3 => "ExceededCpu",
        4 => "KillSwitch",
        5 => "DaemonDown",
        6 => "ScriptNotFound",
        7 => "Canceled",
        8 => "ExceededMemory",
        9 => "LoadShed",
        10 => "ResponseStreamDisconnected",
        11 => "InternalError",
        12 => "ExceededWallTime",
        13 => "Aborted",
        _ => "Unrecognized",
    }
}

// Computes the cache weight of a bundle from its chunk payload bytes.
fn bundle_weight_byte(bundle: &WorkerBundle) -> u32 {
    let total: usize = bundle.chunk_li.iter().map(|chunk| chunk.data.len()).sum();
    u32::try_from(total.saturating_mul(2).max(1024)).unwrap_or(u32::MAX)
}

type SubmitFn =
    unsafe extern "C" fn(*mut c_void, u64, *const AwHostOp, AwHostCompleteFn, *mut c_void) -> i32;

struct EvictQueue {
    removed: Rc<RefCell<Vec<*mut AwWorker>>>,
    removed_keys: Rc<RefCell<Vec<CacheKey>>>,
}

type WorkerdCache = Lhd<CacheKey, *mut AwWorker, EvictQueue>;

impl OnRm<CacheKey, WorkerdCache> for EvictQueue {
    fn call(&mut self, key: &CacheKey, cache: &WorkerdCache) {
        if let Some(&worker) = cache.peek(key) {
            self.removed.borrow_mut().push(worker);
            self.removed_keys.borrow_mut().push(key.clone());
        }
    }
}

#[cfg(target_os = "linux")]
fn eventfd() -> WorkerResult<OwnedFd> {
    use std::os::fd::FromRawFd;
    // SAFETY: eventfd returns a fresh owned descriptor or -1.
    let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
    if fd < 0 {
        return Err(WorkerErr::Engine(Box::from("eventfd failed")));
    }
    // SAFETY: fd is newly created and uniquely owned.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(not(target_os = "linux"))]
fn eventfd() -> WorkerResult<OwnedFd> {
    Err(WorkerErr::Engine(Box::from(
        "workerd requires linux eventfd",
    )))
}

fn drain_fd(fd: i32) {
    let mut value: u64 = 0;
    loop {
        // SAFETY: fd is a valid nonblocking eventfd and buffer holds 8 bytes.
        let n = unsafe { libc::read(fd, ptr::from_mut(&mut value).cast::<c_void>(), 8) };
        if n <= 0 {
            break;
        }
    }
}

/// Per-core workerd engine embedding hio as the only event loop.
pub struct WorkerdEngine<H: WorkerHost + 'static> {
    engine: *mut AwEngine,
    wake_fd: OwnedFd,
    cache: WorkerdCache,
    removed: Rc<RefCell<Vec<*mut AwWorker>>>,
    removed_keys: Rc<RefCell<Vec<CacheKey>>>,
    key_set: HashSet<CacheKey>,
    call_slots: HashMap<u64, Rc<CallSlot>>,
    next_call_id: u64,
    _bridge: Box<HostBridge<H>>,
}

impl<H: WorkerHost + 'static> WorkerdEngine<H>
where
    H::Stream: 'static,
{
    /// Creates an engine bound to the running hio runtime and `host` without email or valkey bindings.
    pub fn new(host: &H, memory_budget: u64, max_workers: usize) -> WorkerResult<Self> {
        Self::build_with_submit(host, memory_budget, max_workers, host_submit_base::<H>)
    }

    /// Creates an engine bound to the running hio runtime and `host` with email bindings enabled.
    pub fn new_with_email(host: &H, memory_budget: u64, max_workers: usize) -> WorkerResult<Self>
    where
        H: EmailBinding,
    {
        Self::build_with_submit(host, memory_budget, max_workers, host_submit_email::<H>)
    }

    /// Creates an engine bound to the running hio runtime and `host` with Valkey bindings enabled.
    pub fn new_with_valkey(host: &H, memory_budget: u64, max_workers: usize) -> WorkerResult<Self>
    where
        H: ValkeyHost,
    {
        Self::build_with_submit(host, memory_budget, max_workers, host_submit_valkey::<H>)
    }

    /// Creates an engine bound to the running hio runtime and `host` with email and Valkey bindings enabled.
    pub fn new_with_email_and_valkey(
        host: &H,
        memory_budget: u64,
        max_workers: usize,
    ) -> WorkerResult<Self>
    where
        H: EmailBinding + ValkeyHost,
    {
        Self::build_with_submit(host, memory_budget, max_workers, host_submit_all::<H>)
    }

    fn build_with_submit(
        host: &H,
        memory_budget: u64,
        max_workers: usize,
        submit: SubmitFn,
    ) -> WorkerResult<Self> {
        let wake_fd = eventfd()?;
        let bridge = Box::new(HostBridge::new(host, wake_fd.as_raw_fd()));
        let user_data = ptr::from_ref(bridge.as_ref()).cast_mut().cast::<c_void>();
        let host_vtable = AwHostVtable {
            user_data,
            wake: Some(host_wake::<H>),
            submit: Some(submit),
            cancel: Some(host_cancel::<H>),
        };
        let config = AwEngineConfig {
            host: ptr::from_ref(&host_vtable),
            memory_budget_bytes: memory_budget,
            max_workers,
        };
        let mut engine = ptr::null_mut();
        // SAFETY: config and vtable remain valid during engine construction.
        let status = unsafe { aw_engine_new(ptr::from_ref(&config), ptr::from_mut(&mut engine)) };
        if status != AW_OK || engine.is_null() {
            return Err(WorkerErr::Engine(Box::from("aw_engine_new failed")));
        }
        let removed = Rc::new(RefCell::new(Vec::new()));
        let removed_keys = Rc::new(RefCell::new(Vec::new()));
        let cache = Lhd::with_on_rm(
            usize::try_from(memory_budget).unwrap_or(usize::MAX),
            EvictQueue {
                removed: Rc::clone(&removed),
                removed_keys: Rc::clone(&removed_keys),
            },
        );
        Ok(Self {
            engine,
            wake_fd,
            cache,
            removed,
            removed_keys,
            key_set: HashSet::new(),
            call_slots: HashMap::new(),
            next_call_id: 1,
            _bridge: bridge,
        })
    }

    /// Returns the number of host operations currently tracked as active.
    pub fn active_host_op_cnt(&self) -> usize {
        self._bridge.state.active_cnt()
    }

    fn register_call(&mut self) -> (u64, Rc<CallSlot>, *mut c_void) {
        if !self.call_slots.is_empty() {
            // SAFETY: engine is alive; pump cancelled operations so on_call_done marks slots done.
            unsafe {
                aw_engine_pump(self.engine);
            }
        }
        self.call_slots.retain(|_, slot| !slot.is_done());
        let _ = self._bridge.state.take_unknown_commit();
        let call_id = self.next_call_id;
        self.next_call_id = self.next_call_id.wrapping_add(1);
        let slot = Rc::new(CallSlot::new());
        let slot_ptr = Rc::as_ptr(&slot).cast_mut().cast::<c_void>();
        self.call_slots.insert(call_id, Rc::clone(&slot));
        (call_id, slot, slot_ptr)
    }

    fn settle_call(&mut self, slot: &CallSlot, guard: CallGuard, ok: bool) {
        if ok {
            guard.disarm();
        }
        drop(guard);
        if !slot.is_done() {
            // SAFETY: engine is alive; pump once so cancelled host ops settle their CallSlot.
            unsafe {
                aw_engine_pump(self.engine);
            }
        }
        self.call_slots.retain(|_, entry| !entry.is_done());
    }

    fn last_error(&self) -> String {
        // SAFETY: engine is alive and last_error returns a NUL-terminated string.
        unsafe { CStr::from_ptr(aw_engine_last_error(self.engine)) }
            .to_string_lossy()
            .into_owned()
    }

    fn flush_removed(&mut self) {
        let removed: Vec<*mut AwWorker> = self.removed.borrow_mut().drain(..).collect();
        let removed_keys: Vec<CacheKey> = self.removed_keys.borrow_mut().drain(..).collect();
        for worker in removed {
            // SAFETY: workers stored in the cache came from aw_engine_preload.
            unsafe {
                let _ = aw_engine_evict(self.engine, worker);
            }
        }
        for key in removed_keys {
            self.key_set.remove(&key);
        }
    }

    fn compile(&mut self, bundle: &WorkerBundle) -> WorkerResult<*mut AwWorker> {
        let owned = build_bundle(bundle)?;
        let mut worker: *mut AwWorker = ptr::null_mut();
        // SAFETY: owned bundle remains alive through the preload call.
        let status = unsafe {
            aw_engine_preload(
                self.engine,
                ptr::from_ref(&owned.bundle),
                ptr::from_mut(&mut worker),
            )
        };
        if status != AW_OK || worker.is_null() {
            return Err(WorkerErr::Engine(Box::from(self.last_error())));
        }
        Ok(worker)
    }

    fn get_or_compile(&mut self, bundle: &WorkerBundle) -> WorkerResult<(*mut AwWorker, bool)> {
        let key = bundle_key(bundle)?;
        if let Some(&worker) = self.cache.get(&key) {
            return Ok((worker, false));
        }
        let worker = self.compile(bundle)?;
        let weight = bundle_weight_byte(bundle);
        let weight_usize = usize::try_from(weight).unwrap_or(usize::MAX);
        if weight_usize > self.cache.max() {
            return Ok((worker, true));
        }
        let stored_key = key.clone();
        self.cache.set(key, worker, weight);
        self.flush_removed();
        if self.cache.peek(&stored_key).is_some() {
            self.key_set.insert(stored_key);
            Ok((worker, false))
        } else {
            Ok((worker, true))
        }
    }

    fn release_one_shot(&mut self, worker: *mut AwWorker) {
        // SAFETY: worker is valid and no longer used after this call.
        unsafe {
            let _ = aw_engine_evict(self.engine, worker);
        }
    }

    async fn wait_engine(&self) {
        // SAFETY: engine pointer remains valid for the lifetime of self.
        let timer_ns = unsafe { aw_engine_next_timer_ns(self.engine) };
        let fd = self.wake_fd.as_raw_fd();
        if timer_ns == u64::MAX {
            let _ = wait_raw_fd(fd, RawPollKind::Read).await;
        } else {
            let wait = Duration::from_nanos(timer_ns).min(WAIT_CAP);
            let _ = timeout(wait, wait_raw_fd(fd, RawPollKind::Read)).await;
        }
        drain_fd(fd);
    }

    async fn drive_call(&mut self, slot: &Rc<CallSlot>) -> WorkerResult<()> {
        for _ in 0..100_000 {
            // SAFETY: engine is alive and pumps KJ event loop on this thread.
            unsafe {
                aw_engine_pump(self.engine);
            }
            if slot.is_done() {
                if slot.is_cancelled() {
                    return Err(WorkerErr::Engine(Box::from("call cancelled")));
                }
                return Ok(());
            }
            self.wait_engine().await;
        }
        Err(WorkerErr::Engine(Box::from(
            "workerd engine did not settle",
        )))
    }

    async fn call_worker_fetch(
        &mut self,
        worker: *mut AwWorker,
        owned_req: &OwnedRequest,
    ) -> WorkerResult<WorkerRes> {
        let (call_id, slot, slot_ptr) = self.register_call();
        // SAFETY: engine, worker and request remain alive until the callback fires.
        let status = unsafe {
            aw_engine_call_fetch(
                self.engine,
                worker,
                ptr::from_ref(&owned_req.request),
                call_id,
                on_call_done,
                slot_ptr,
            )
        };
        if status != AW_OK {
            self.call_slots.remove(&call_id);
            return Err(WorkerErr::Engine(Box::from(self.last_error())));
        }
        let guard = CallGuard::new(Rc::clone(&slot), Rc::clone(&self._bridge.state));
        let drive = self.drive_call(&slot).await;
        self.settle_call(&slot, guard, drive.is_ok());
        drive?;
        if slot.status() != AW_OK {
            return Err(WorkerErr::Engine(Box::from(slot.message())));
        }
        Ok(WorkerRes {
            status: u16::try_from(slot.http_status()).unwrap_or(500),
            header_li: slot.take_headers(),
            body: slot.take_body(),
        })
    }

    /// Invokes the worker's `email` handler for one inbound message.
    pub async fn call_email<H2: WorkerHost + EmailBinding>(
        &mut self,
        bundle: &WorkerBundle,
        event: &InboundEmailEvent,
        _host: &H2,
    ) -> WorkerResult<InboundEmailAction> {
        let from = try_cstring(&event.from)?;
        let to = try_cstring(&event.to)?;
        let object_key = try_cstring(&event.blob.object_key)?;
        let mut header_strings = Vec::with_capacity(event.header_li.len() * 2);
        let mut headers = Vec::with_capacity(event.header_li.len());
        for header in &event.header_li {
            let name = try_cstring(&header.name)?;
            let val = try_cstring(&header.val)?;
            headers.push(AwHeader {
                name: name.as_ptr(),
                value: val.as_ptr(),
            });
            header_strings.push(name);
            header_strings.push(val);
        }
        let (worker, one_shot) = self.get_or_compile(bundle)?;
        let aw_event = AwEmailEvent {
            tenant_id: event.tenant_id.into(),
            message_id: event.message_id,
            account_id: event.blob.account_id,
            from: from.as_ptr(),
            to: to.as_ptr(),
            object_key: object_key.as_ptr(),
            raw_size: event.raw_size_byte,
            headers: if headers.is_empty() {
                ptr::null()
            } else {
                headers.as_ptr()
            },
            header_count: headers.len(),
            trace_id: event.trace_id,
            hop_depth: event.hop_depth,
            can_be_forwarded: u8::from(event.can_be_forwarded),
            reserved: [0; 6],
        };
        let (call_id, slot, slot_ptr) = self.register_call();
        // SAFETY: engine, worker, event strings and headers remain alive until the callback.
        let status = unsafe {
            aw_engine_call_email(
                self.engine,
                worker,
                ptr::from_ref(&aw_event),
                call_id,
                on_call_done,
                slot_ptr,
            )
        };
        if status != AW_OK {
            self.call_slots.remove(&call_id);
            if one_shot {
                self.release_one_shot(worker);
            }
            return Err(WorkerErr::Engine(Box::from(self.last_error())));
        }
        let guard = CallGuard::new(Rc::clone(&slot), Rc::clone(&self._bridge.state));
        let drive = self.drive_call(&slot).await;
        self.settle_call(&slot, guard, drive.is_ok());
        if one_shot {
            self.release_one_shot(worker);
        }
        drive?;
        if slot.status() != AW_OK || slot.http_status() != 200 {
            return Err(WorkerErr::Engine(Box::from(slot.message())));
        }
        let body = slot.take_body();
        parse_email_action(&body)
    }
}

impl<H: WorkerHost + 'static> Drop for WorkerdEngine<H>
where
    H::Stream: 'static,
{
    fn drop(&mut self) {
        self._bridge.state.close_and_cancel_all();
        self.cache.set_max(0);
        self.flush_removed();
        // SAFETY: engine is uniquely owned and no calls remain pending.
        unsafe { aw_engine_free(self.engine) };
        self.call_slots.clear();
    }
}

impl<H: WorkerHost + 'static> WorkerEngine for WorkerdEngine<H>
where
    H::Stream: 'static,
{
    fn preload(&mut self, bundle: &WorkerBundle) -> WorkerResult<()> {
        let key = bundle_key(bundle)?;
        if self.cache.get(&key).is_some() {
            return Ok(());
        }
        let worker = self.compile(bundle)?;
        let weight = bundle_weight_byte(bundle);
        if usize::try_from(weight).unwrap_or(usize::MAX) <= self.cache.max() {
            let stored_key = key.clone();
            self.cache.set(key, worker, weight);
            self.flush_removed();
            if self.cache.peek(&stored_key).is_some() {
                self.key_set.insert(stored_key);
            }
        } else {
            self.release_one_shot(worker);
        }
        Ok(())
    }

    fn evict(&mut self, tenant_id: TenantId, module: &str) -> usize {
        let keys: Vec<CacheKey> = self
            .key_set
            .iter()
            .filter(|key| key.tenant_id == tenant_id && key.module.as_ref() == module)
            .cloned()
            .collect();
        let count = keys.len();
        for key in keys {
            self.cache.rm(&key);
            self.flush_removed();
        }
        count
    }

    fn set_mem_budget(&mut self, budget_byte: usize) {
        self.cache.set_max(budget_byte);
        self.flush_removed();
        let budget = u64::try_from(budget_byte).map_or(u64::MAX, |val| val);
        // SAFETY: engine is alive; budget fits in u64 on supported targets.
        unsafe { aw_engine_set_mem_budget(self.engine, budget) };
    }

    fn stats(&self) -> EngineStats {
        let mut data = AwEngineStatsData::default();
        // SAFETY: engine and output pointer are valid.
        unsafe {
            let _ = aw_engine_stats(self.engine, ptr::from_mut(&mut data));
        }
        EngineStats {
            cached_bundle_cnt: self.cache.len(),
            cached_byte: self.cache.size(),
            budget_byte: self.cache.max(),
            evict_cnt: data.evictions,
            call_cnt: data.preload_hits,
        }
    }

    async fn call_fetch<H2: WorkerHost>(
        &mut self,
        bundle: &WorkerBundle,
        req: WorkerReq,
        _host: &H2,
    ) -> WorkerResult<WorkerRes> {
        let owned_req = build_request(&req)?;
        let (worker, one_shot) = self.get_or_compile(bundle)?;
        let res = self.call_worker_fetch(worker, &owned_req).await;
        if one_shot {
            self.release_one_shot(worker);
        }
        res
    }

    async fn call_scheduled<H2: WorkerHost>(
        &mut self,
        bundle: &WorkerBundle,
        event: &ScheduledEvent,
        _host: &H2,
    ) -> WorkerResult<()> {
        let cron = try_cstring(&event.cron)?;
        let scheduled_time_ms = i64::try_from(event.scheduled_time_ms)
            .map_err(|_| WorkerErr::Engine(Box::from("scheduled_time_ms exceeds i64::MAX")))?;
        let (worker, one_shot) = self.get_or_compile(bundle)?;
        let aw_event = AwScheduledEvent {
            scheduled_time_ms,
            cron: cron.as_ptr(),
        };
        let (call_id, slot, slot_ptr) = self.register_call();
        // SAFETY: engine, worker and cron string remain alive until the callback fires.
        let status = unsafe {
            aw_engine_call_scheduled(
                self.engine,
                worker,
                ptr::from_ref(&aw_event),
                call_id,
                on_call_done,
                slot_ptr,
            )
        };
        if status != AW_OK {
            self.call_slots.remove(&call_id);
            if one_shot {
                self.release_one_shot(worker);
            }
            return Err(WorkerErr::Engine(Box::from(self.last_error())));
        }
        let guard = CallGuard::new(Rc::clone(&slot), Rc::clone(&self._bridge.state));
        let drive = self.drive_call(&slot).await;
        self.settle_call(&slot, guard, drive.is_ok());
        if one_shot {
            self.release_one_shot(worker);
        }
        drive?;
        if slot.status() != AW_OK {
            return Err(WorkerErr::Engine(Box::from(slot.message())));
        }
        let outcome = slot.event_outcome();
        if outcome != AW_OUTCOME_OK {
            let name = event_outcome_name(outcome);
            let retry = slot.scheduled_retry();
            let msg = slot.message();
            let detail = if msg.is_empty() {
                format!(
                    "scheduled handler failed with event_outcome={name}({outcome}), retry={retry}"
                )
            } else {
                format!(
                    "scheduled handler failed with event_outcome={name}({outcome}), retry={retry}: {msg}"
                )
            };
            return Err(WorkerErr::Engine(Box::from(detail)));
        }
        Ok(())
    }

    async fn call_trigger_batch<H2: WorkerHost>(
        &mut self,
        bundle: &WorkerBundle,
        event_li: &[TriggerEvent],
        _host: &H2,
    ) -> WorkerResult<Vec<TriggerOutcome>> {
        let (worker, one_shot) = self.get_or_compile(bundle)?;
        let mut out = Vec::with_capacity(event_li.len());
        for event in event_li {
            let source = match event.source {
                EngineId::PG => "pg",
                EngineId::SYS => "kv",
                EngineId::CRON => "cron",
                _ => "worker",
            };
            let payload = String::from_utf8_lossy(&event.payload);
            let body = format!(
                "{{\"event_id\":{},\"source\":{},\"source_path\":{},\"event_kind\":{},\"ts_ms\":{},\"attempt\":{},\"payload\":{}}}",
                event.event_id,
                quote(source),
                quote(&event.source_path),
                quote(&event.event_kind),
                event.ts.physical_ms,
                event.attempt,
                quote(&payload),
            );
            let req = WorkerReq {
                method: WorkerMethod::Post,
                url: Box::from("https://anydb.internal/trigger"),
                header_li: vec![
                    HeaderItem::new("x-anydb-trigger", "1"),
                    HeaderItem::new("content-type", "application/json"),
                ],
                body: body.into_bytes(),
            };
            let fetch_res = match build_request(&req) {
                Ok(owned_req) => self.call_worker_fetch(worker, &owned_req).await,
                Err(err) => Err(err),
            };
            let (outcome, message) = match fetch_res {
                Ok(res) => {
                    let parsed = parse_trigger_outcome(&res.body);
                    let msg = match &parsed {
                        TriggerOutcome::Retry { msg, .. } | TriggerOutcome::Reject { msg, .. } => {
                            msg.to_string()
                        }
                        TriggerOutcome::Ack => String::new(),
                    };
                    (parsed, msg)
                }
                Err(err) => {
                    let message = err.to_string();
                    (
                        TriggerOutcome::Retry {
                            code: Box::from("WORKER_ERR"),
                            msg: message.clone().into_boxed_str(),
                        },
                        message,
                    )
                }
            };
            let unknown_commit =
                self._bridge.state.take_unknown_commit() || is_unknown_commit_msg(&message);
            let outcome = if unknown_commit {
                let msg = if message.is_empty() {
                    Box::from("commit outcome unknown")
                } else {
                    message.into_boxed_str()
                };
                TriggerOutcome::Reject {
                    code: Box::from("COMMIT_OUTCOME_UNKNOWN"),
                    msg,
                }
            } else {
                outcome
            };
            out.push(outcome);
        }
        if one_shot {
            self.release_one_shot(worker);
        }
        Ok(out)
    }
}
