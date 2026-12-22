use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char, c_void};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::ptr;
use std::rc::Rc;
use std::time::Duration;

use anydb_worker_spi::{
  EmailBindingSpec, EngineId, EngineStats, HeaderItem, InboundEmailAction, InboundEmailEvent,
  ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerChunkKind, WorkerEngine,
  WorkerErr, WorkerHost, WorkerReq, WorkerRes, WorkerResult,
};
use hio::watch::{RawPollKind, wait_raw_fd};
use ihash::{HashSet, HashSetExt};
use size_lru::{Lhd, OnRm};

use crate::ffi::{
  AW_MODULE_DATA, AW_MODULE_ESM, AW_MODULE_JSON, AW_MODULE_TEXT, AW_MODULE_WASM, AW_OK,
  AwBucketBinding, AwBundle, AwCallResult, AwDbBinding, AwEmailBinding, AwEmailEvent, AwEngine,
  AwEngineConfig, AwEngineStatsData, AwEnvVar, AwHeader, AwHostVtable, AwModule, AwRequest,
  AwScheduledEvent, AwWorker, aw_engine_call_email, aw_engine_call_fetch,
  aw_engine_call_scheduled, aw_engine_evict, aw_engine_free, aw_engine_last_error, aw_engine_new,
  aw_engine_next_timer_ns, aw_engine_preload, aw_engine_pump, aw_engine_set_mem_budget,
  aw_engine_stats,
};
use crate::email_host::{email_read_submit, email_send_submit};
use crate::host::{HostBridge, connect_submit, fetch_submit, host_wake, obj_submit, sql_submit, unsupported_submit};

const WAIT_CAP: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey {
  tenant_id: u64,
  module: Box<str>,
  version: Box<str>,
}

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

struct OwnedBundle {
  _strings: Vec<CString>,
  _modules: Vec<AwModule>,
  _env: Vec<AwEnvVar>,
  _db: Vec<AwDbBinding>,
  _bucket: Vec<AwBucketBinding>,
  _email: Vec<AwEmailBinding>,
  _email_names: Vec<CString>,
  _email_domains: Vec<Vec<CString>>,
  _email_domain_ptrs: Vec<Vec<*const c_char>>,
  _flags: Vec<*const c_char>,
  _wrapper: Vec<u8>,
  bundle: AwBundle,
}

fn cstring(text: &str) -> CString {
  CString::new(text).unwrap_or_else(|_| CString::new("").expect("empty CString"))
}

fn chunk_kind(kind: WorkerChunkKind) -> u8 {
  match kind {
    WorkerChunkKind::Esm => AW_MODULE_ESM,
    WorkerChunkKind::Wasm => AW_MODULE_WASM,
    WorkerChunkKind::Text => AW_MODULE_TEXT,
    WorkerChunkKind::Data => AW_MODULE_DATA,
    WorkerChunkKind::Json => AW_MODULE_JSON,
  }
}

fn bundle_key(bundle: &WorkerBundle) -> WorkerResult<CacheKey> {
  let version = bundle.path.version.as_deref().ok_or_else(|| {
    WorkerErr::Bundle(Box::from("immutable worker bundle requires version_etag"))
  })?;
  if version.is_empty() {
    return Err(WorkerErr::Bundle(Box::from("empty version_etag")));
  }
  Ok(CacheKey {
    tenant_id: bundle.path.tenant_id,
    module: bundle.path.module.clone(),
    version: Box::from(version),
  })
}

fn wrapper_source(entry: &str, email_binding_li: &[EmailBindingSpec]) -> String {
  let entry_path = entry.trim_start_matches("./").trim_start_matches('/');
  let import_lit = crate::json::quote(&format!("./{entry_path}"));
  let email_bindings = email_binding_li
    .iter()
    .map(|spec| crate::json::quote(&spec.binding))
    .collect::<Vec<_>>()
    .join(",");
  let template = r#"import INNER from __ENTRY_LIT__;
const HDR = 'x-anydb-trigger';
const EMAIL_BINDINGS = [__EMAIL_BINDINGS__];
let CURRENT_TRACE_ID = 0;
let CURRENT_HOP_DEPTH = 0;
let RAW_STUB = null;
function encodeBytes(value) {
  if (value === null || value === undefined) return [];
  if (typeof value === 'string') return Array.from(new TextEncoder().encode(value));
  if (value instanceof Uint8Array) return Array.from(value);
  if (value instanceof ArrayBuffer) return Array.from(new Uint8Array(value));
  if (ArrayBuffer.isView(value)) return Array.from(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
  if (Array.isArray(value)) return value.map((item) => Number(item) & 255);
  return [];
}
function headerList(headers) {
  const list = [];
  if (!headers) return list;
  if (typeof headers.forEach === 'function') {
    headers.forEach((value, name) => list.push({ name: String(name), val: String(value) }));
  } else if (Array.isArray(headers)) {
    for (const item of headers) {
      if (!item) continue;
      list.push({ name: String(item.name), val: String(item.val !== undefined ? item.val : item.value) });
    }
  } else {
    for (const name of Object.keys(headers)) list.push({ name, val: String(headers[name]) });
  }
  return list;
}
function prepareEnv(env) {
  if (!env) return env;
  if (!env.__anydb_email_prepared__) {
    RAW_STUB = env.__anydb_email_raw__ || null;
    try { delete env.__anydb_email_raw__; } catch (_) {}
    try { Object.defineProperty(env, '__anydb_email_prepared__', { value: true, enumerable: false }); } catch (_) {}
    for (const name of EMAIL_BINDINGS) {
      const stub = env[name];
      if (!stub || typeof stub.fetch !== 'function') continue;
      env[name] = {
        async send(msg) {
          const body = msg || {};
          const reqBody = {
            from: body.from === undefined ? '' : String(body.from),
            to: body.to === undefined ? '' : String(body.to),
            subject: body.subject === undefined ? '' : String(body.subject),
            body: encodeBytes(body.body),
            header_li: headerList(body.header_li || body.headers),
            trace_id: CURRENT_TRACE_ID,
            hop_depth: CURRENT_HOP_DEPTH,
          };
          const res = await stub.fetch('https://anydb.internal/email/send', {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify(reqBody),
          });
          if (!res.ok) throw new Error(await res.text());
          return await res.json();
        },
      };
    }
  }
  return env;
}
function makeRawStream(blob) {
  let offset = 0;
  return new ReadableStream({
    async pull(controller) {
      if (offset >= blob.len) { controller.close(); return; }
      const readLen = Math.min(65536, blob.len - offset);
      if (!RAW_STUB) { controller.error(new Error('raw email stream unavailable')); return; }
      const res = await RAW_STUB.fetch('https://anydb.internal/email/raw', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ ...blob, offset, read_len: readLen }),
      });
      if (!res.ok) { controller.error(new Error(await res.text())); return; }
      const bytes = new Uint8Array(await res.arrayBuffer());
      if (bytes.length === 0) { controller.close(); return; }
      controller.enqueue(bytes);
      offset += bytes.length;
    },
  });
}
function makeMessage(data) {
  const headerObj = new Headers();
  for (const h of data.headers || []) {
    if (h && h.name !== undefined && h.val !== undefined) headerObj.set(String(h.name), String(h.val));
  }
  let action = { action: 'accept' };
  return {
    from: data.from,
    to: data.to,
    headers: headerObj,
    rawSize: data.raw_size,
    get raw() {
      return makeRawStream({
        tenant_id: data.tenant_id,
        account_id: data.account_id,
        message_id: data.message_id,
        object_key: data.object_key,
        len: data.raw_size,
      });
    },
    async forward(to, extraHeaders) {
      action = { action: 'forward', to: String(to), header_li: headerList(extraHeaders) };
    },
    setReject(reason) {
      action = { action: 'reject', reason: reason === undefined ? '' : String(reason) };
    },
    async reply(msg) {
      action = { action: 'reply', body: encodeBytes(msg) };
    },
    async store(mailbox) {
      action = { action: 'store', mailbox: mailbox === undefined || mailbox === null ? null : String(mailbox) };
    },
    _anydbAction() { return action; },
  };
}
function triggerEvent(data) {
  const text = typeof data.payload === 'string' ? data.payload : '';
  return {
    event_id: data.event_id,
    source: data.source,
    source_path: data.source_path,
    event_kind: data.event_kind,
    tsMs: data.ts_ms,
    attempt: data.attempt,
    payload: text,
    json() { return JSON.parse(text || '{}'); },
  };
}
async function handleTrigger(req, env, ctx) {
  try {
    if (typeof INNER.trigger !== 'function') {
      return new Response(JSON.stringify({ status: 'reject', code: 'NO_TRIGGER', msg: 'module has no trigger handler' }), { status: 200, headers: { 'content-type': 'application/json' } });
    }
    const data = await req.json();
    const out = await INNER.trigger(triggerEvent(data), env, ctx);
    return new Response(JSON.stringify(out || { status: 'ack' }), { status: 200, headers: { 'content-type': 'application/json' } });
  } catch (err) {
    return new Response(JSON.stringify({ status: 'retry', code: 'WORKER_ERR', msg: String(err && err.message ? err.message : err) }), { status: 200, headers: { 'content-type': 'application/json' } });
  }
}
async function handleEmail(req, env, ctx) {
  try {
    const data = await req.json();
    prepareEnv(env);
    const message = makeMessage(data || {});
    const prevTrace = CURRENT_TRACE_ID;
    const prevHop = CURRENT_HOP_DEPTH;
    CURRENT_TRACE_ID = Number(data.trace_id || 0);
    CURRENT_HOP_DEPTH = Number(data.hop_depth || 0);
    try {
      if (typeof INNER.email === 'function') await INNER.email(message, env, ctx);
    } finally {
      CURRENT_TRACE_ID = prevTrace;
      CURRENT_HOP_DEPTH = prevHop;
    }
    return new Response(JSON.stringify(message._anydbAction()), {
      status: 200,
      headers: { 'content-type': 'application/json' },
    });
  } catch (err) {
    return new Response(String(err && err.message ? err.message : err), { status: 500 });
  }
}
export default {
  async fetch(req, env, ctx) {
    prepareEnv(env);
    if (req.headers.get(HDR) === '1') return handleTrigger(req, env, ctx);
    if (req.headers.get('x-anydb-email') === '1') return handleEmail(req, env, ctx);
    if (typeof INNER.fetch === 'function') return INNER.fetch(req, env, ctx);
    return new Response('not found', { status: 404 });
  },
  async scheduled(ctrl, env, ctx) {
    prepareEnv(env);
    if (typeof INNER.scheduled === 'function') return INNER.scheduled(ctrl, env, ctx);
  },
  async alarm(ctrl, env, ctx) {
    prepareEnv(env);
    if (typeof INNER.alarm === 'function') return INNER.alarm(ctrl, env, ctx);
  },
  async email(message, env, ctx) {
    prepareEnv(env);
    if (typeof INNER.email === 'function') return INNER.email(message, env, ctx);
  },
};
"#;
  template
    .replace("__ENTRY_LIT__", &import_lit)
    .replace("__EMAIL_BINDINGS__", &email_bindings)
}

fn build_bundle(bundle: &WorkerBundle) -> WorkerResult<OwnedBundle> {
  let key = bundle_key(bundle)?;
  let wrapper_name = "__anydb_entry__.js";
  let wrapper_bytes = wrapper_source(&bundle.entry, &bundle.email_binding_li).into_bytes();
  let mut strings: Vec<CString> = vec![
    cstring(&key.module),
    cstring(&key.version),
    cstring(&bundle.compat_date),
    cstring(wrapper_name),
  ];
  let mut flags: Vec<*const c_char> = Vec::new();
  for flag in &bundle.compat_flag_li {
    strings.push(cstring(flag));
    flags.push(strings.last().expect("flag").as_ptr());
  }
  let mut modules: Vec<AwModule> = Vec::new();
  let mut names = Vec::new();
  for chunk in &bundle.chunk_li {
    names.push(cstring(&chunk.path));
    modules.push(AwModule {
      name: names.last().expect("name").as_ptr(),
      body: if chunk.data.is_empty() { ptr::null() } else { chunk.data.as_ptr() },
      body_len: chunk.data.len(),
      kind: chunk_kind(chunk.kind),
      reserved: [0; 3],
    });
  }
  let wrapper_c = cstring(wrapper_name);
  modules.push(AwModule {
    name: wrapper_c.as_ptr(),
    body: wrapper_bytes.as_ptr(),
    body_len: wrapper_bytes.len(),
    kind: AW_MODULE_ESM,
    reserved: [0; 3],
  });
  names.push(wrapper_c);
  strings.extend(names);
  let mut env = Vec::new();
  let mut env_names = Vec::new();
  let mut env_values = Vec::new();
  for (name, value) in &bundle.env_var_li {
    env_names.push(cstring(name));
    env_values.push(cstring(value));
    env.push(AwEnvVar {
      name: env_names.last().expect("env name").as_ptr(),
      value: env_values.last().expect("env value").as_ptr(),
    });
  }
  strings.extend(env_names);
  strings.extend(env_values);
  let mut db = Vec::new();
  let mut db_names = Vec::new();
  let mut db_databases = Vec::new();
  for spec in &bundle.db_binding_li {
    db_names.push(cstring(&spec.binding));
    db_databases.push(cstring(&spec.db_name));
    db.push(AwDbBinding {
      binding: db_names.last().expect("db binding").as_ptr(),
      tenant_id: spec.tenant_id,
      db_name: db_databases.last().expect("db name").as_ptr(),
      read_only: u8::from(spec.read_only),
      reserved: [0; 7],
    });
  }
  strings.extend(db_names);
  strings.extend(db_databases);
  let mut bucket = Vec::new();
  let mut bucket_names = Vec::new();
  let mut bucket_prefix = Vec::new();
  for spec in &bundle.bucket_binding_li {
    bucket_names.push(cstring(&spec.binding));
    bucket_prefix.push(cstring(&spec.prefix));
    bucket.push(AwBucketBinding {
      binding: bucket_names.last().expect("bucket binding").as_ptr(),
      tenant_id: spec.tenant_id,
      prefix: bucket_prefix.last().expect("bucket prefix").as_ptr(),
      read_only: u8::from(spec.read_only),
      reserved: [0; 7],
    });
  }
  strings.extend(bucket_names);
  strings.extend(bucket_prefix);
  let mut email = Vec::new();
  let mut email_names: Vec<CString> = Vec::new();
  let mut email_domains: Vec<Vec<CString>> = Vec::new();
  let mut email_domain_ptrs: Vec<Vec<*const c_char>> = Vec::new();
  for spec in &bundle.email_binding_li {
    email_names.push(cstring(&spec.binding));
    let domains: Vec<CString> = spec
      .allow_domain_li
      .iter()
      .map(|domain| cstring(domain))
      .collect();
    let ptrs: Vec<*const c_char> = domains.iter().map(|domain| domain.as_ptr()).collect();
    email.push(AwEmailBinding {
      binding: email_names.last().expect("email binding").as_ptr(),
      tenant_id: key.tenant_id,
      allow_domains: if ptrs.is_empty() { ptr::null() } else { ptrs.as_ptr() },
      allow_domain_count: ptrs.len(),
      max_send_per_call: spec.max_send_per_call,
      reserved: 0,
    });
    email_domains.push(domains);
    email_domain_ptrs.push(ptrs);
  }
  let aw = AwBundle {
    tenant_id: key.tenant_id,
    module_name: strings[0].as_ptr(),
    version_etag: strings[1].as_ptr(),
    compat_date: strings[2].as_ptr(),
    compat_flags: if flags.is_empty() { ptr::null() } else { flags.as_ptr() },
    compat_flag_count: flags.len(),
    entry_module: strings[3].as_ptr(),
    modules: if modules.is_empty() { ptr::null() } else { modules.as_ptr() },
    module_count: modules.len(),
    memory_limit_bytes: bundle.quota.max_mem_byte as u64,
    env_vars: if env.is_empty() { ptr::null() } else { env.as_ptr() },
    env_var_count: env.len(),
    db_bindings: if db.is_empty() { ptr::null() } else { db.as_ptr() },
    db_binding_count: db.len(),
    bucket_bindings: if bucket.is_empty() { ptr::null() } else { bucket.as_ptr() },
    bucket_binding_count: bucket.len(),
    email_bindings: if email.is_empty() { ptr::null() } else { email.as_ptr() },
    email_binding_count: email.len(),
  };
  Ok(OwnedBundle {
    _strings: strings,
    _modules: modules,
    _env: env,
    _db: db,
    _bucket: bucket,
    _email: email,
    _email_names: email_names,
    _email_domains: email_domains,
    _email_domain_ptrs: email_domain_ptrs,
    _flags: flags,
    _wrapper: wrapper_bytes,
    bundle: aw,
  })
}

fn parse_trigger_outcome(body: &[u8]) -> TriggerOutcome {
  let Ok(value) = crate::json::parse(body) else {
    return TriggerOutcome::Retry {
      code: Box::from("BAD_RESPONSE"),
      msg: Box::from("invalid trigger response"),
    };
  };
  let status = value.get("status").and_then(crate::json::JVal::as_str).unwrap_or("ack");
  let code = value.get("code").and_then(crate::json::JVal::as_str).unwrap_or("WORKER_ERR");
  let msg = value.get("msg").and_then(crate::json::JVal::as_str).unwrap_or("");
  match status {
    "ack" => TriggerOutcome::Ack,
    "reject" => TriggerOutcome::Reject {
      code: Box::from(code),
      msg: Box::from(msg),
    },
    _ => TriggerOutcome::Retry {
      code: Box::from(code),
      msg: Box::from(msg),
    },
  }
}

struct CallState {
  done: bool,
  status: i32,
  http_status: i32,
  message: String,
  body: Vec<u8>,
}

impl CallState {
  fn new() -> Self {
    Self { done: false, status: 0, http_status: 0, message: String::new(), body: Vec::new() }
  }
}

unsafe extern "C" fn on_call_done(user: *mut c_void, _call_id: u64, result: *const AwCallResult) {
  if user.is_null() {
    return;
  }
  // SAFETY: state lives on the caller stack until this callback flips done.
  let state = unsafe { &mut *(user as *mut CallState) };
  state.done = true;
  if result.is_null() {
    state.status = -4;
    return;
  }
  // SAFETY: result remains valid for the callback duration.
  let result = unsafe { &*result };
  state.status = result.status;
  state.http_status = result.http_status;
  if !result.message.is_null() {
    // SAFETY: message is NUL-terminated for the callback duration.
    state.message = unsafe { CStr::from_ptr(result.message) }.to_string_lossy().into_owned();
  }
  if !result.body.is_null() && result.body_len > 0 {
    // SAFETY: body covers body_len bytes for the callback duration.
    state.body = unsafe { std::slice::from_raw_parts(result.body, result.body_len) }.to_vec();
  }
}

fn eventfd() -> WorkerResult<OwnedFd> {
  // SAFETY: eventfd returns a fresh owned descriptor or -1.
  let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
  if fd < 0 {
    return Err(WorkerErr::Engine(Box::from("eventfd failed")));
  }
  // SAFETY: fd is newly created and uniquely owned.
  Ok(unsafe { OwnedFd::from_raw_fd(fd) })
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
  _bridge: Box<HostBridge<H>>,
}

impl<H: WorkerHost + 'static> WorkerdEngine<H>
where
  H::Stream: 'static,
{
  /// Creates an engine bound to the running hio runtime and `host`.
  pub fn new(host: &H, memory_budget: u64, max_workers: usize) -> WorkerResult<Self> {
    let wake_fd = eventfd()?;
    let bridge = Box::new(HostBridge::new(host, wake_fd.as_raw_fd()));
    let user_data = ptr::from_ref(bridge.as_ref()).cast_mut().cast::<c_void>();
    let host_vtable = AwHostVtable {
      user_data,
      wake: Some(host_wake::<H>),
      fetch: Some(fetch_submit::<H>),
      connect: Some(connect_submit::<H>),
      sql: Some(sql_submit::<H>),
      sql_begin: Some(unsupported_submit),
      obj: Some(obj_submit::<H>),
      email_send: Some(email_send_submit::<H>),
      email_read: Some(email_read_submit::<H>),
      cancel: None,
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
      _bridge: bridge,
    })
  }

  fn last_error(&self) -> String {
    // SAFETY: engine is alive and last_error returns a NUL-terminated string.
    unsafe { CStr::from_ptr(aw_engine_last_error(self.engine)) }.to_string_lossy().into_owned()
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
      aw_engine_preload(self.engine, ptr::from_ref(&owned.bundle), ptr::from_mut(&mut worker))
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
    let weight = bundle.estimated_weight_byte();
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
    let timer_ns = unsafe { aw_engine_next_timer_ns(self.engine) };
    let fd = self.wake_fd.as_raw_fd();
    if timer_ns == u64::MAX {
      let _ = wait_raw_fd(fd, RawPollKind::Read).await;
    } else {
      let wait = Duration::from_nanos(timer_ns).min(WAIT_CAP);
      let _ = hio::time::timeout(wait, wait_raw_fd(fd, RawPollKind::Read)).await;
    }
    drain_fd(fd);
  }

  async fn drive_call(&mut self, state_ptr: *mut CallState) -> WorkerResult<()> {
    for _ in 0..100_000 {
      // SAFETY: engine is alive and pumps KJ event loop on this thread.
      unsafe {
        aw_engine_pump(self.engine);
      }
      // SAFETY: state_ptr points to a stack value alive across this await.
      if unsafe { (*state_ptr).done } {
        return Ok(());
      }
      self.wait_engine().await;
    }
    Err(WorkerErr::Engine(Box::from("workerd engine did not settle")))
  }

  async fn call_worker_fetch(&mut self, worker: *mut AwWorker, req: &WorkerReq) -> WorkerResult<WorkerRes> {
    let (_strings, _headers, request) = build_request(req)?;
    let mut state = CallState::new();
    let state_ptr = ptr::from_mut(&mut state);
    // SAFETY: engine, worker and request remain alive until the callback fires.
    let status = unsafe {
      aw_engine_call_fetch(
        self.engine,
        worker,
        ptr::from_ref(&request),
        1,
        on_call_done,
        state_ptr.cast::<c_void>(),
      )
    };
    if status != AW_OK {
      return Err(WorkerErr::Engine(Box::from(self.last_error())));
    }
    self.drive_call(state_ptr).await?;
    if state.status != AW_OK {
      return Err(WorkerErr::Engine(Box::from(state.message)));
    }
    Ok(WorkerRes {
      status: u16::try_from(state.http_status).unwrap_or(500),
      header_li: Vec::new(),
      body: state.body,
    })
  }
}

impl<H: WorkerHost + 'static> Drop for WorkerdEngine<H>
where
  H::Stream: 'static,
{
  fn drop(&mut self) {
    self.cache.set_max(0);
    self.flush_removed();
    // SAFETY: engine is uniquely owned and no calls remain pending.
    unsafe { aw_engine_free(self.engine) };
  }
}

fn build_request(req: &WorkerReq) -> WorkerResult<(Vec<CString>, Vec<AwHeader>, AwRequest)> {
  let mut strings = vec![cstring(req.method.as_str()), cstring(&req.url)];
  let mut headers = Vec::new();
  for HeaderItem { name, val } in &req.header_li {
    strings.push(cstring(name));
    strings.push(cstring(val));
    let n = strings.len();
    headers.push(AwHeader { name: strings[n - 2].as_ptr(), value: strings[n - 1].as_ptr() });
  }
  let request = AwRequest {
    method: strings[0].as_ptr(),
    url: strings[1].as_ptr(),
    headers: if headers.is_empty() { ptr::null() } else { headers.as_ptr() },
    header_count: headers.len(),
    body: if req.body.is_empty() { ptr::null() } else { req.body.as_ptr() },
    body_len: req.body.len(),
  };
  Ok((strings, headers, request))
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
    let weight = bundle.estimated_weight_byte();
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

  fn evict(&mut self, tenant_id: u64, module: &str) -> usize {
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
    // SAFETY: engine is alive; budget fits in u64 on supported targets.
    unsafe { aw_engine_set_mem_budget(self.engine, budget_byte as u64) };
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
    let (worker, one_shot) = self.get_or_compile(bundle)?;
    let res = self.call_worker_fetch(worker, &req).await;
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
    let (worker, one_shot) = self.get_or_compile(bundle)?;
    let cron = cstring(&event.cron);
    let aw_event = AwScheduledEvent {
      scheduled_time_ms: i64::try_from(event.scheduled_time_ms).unwrap_or(i64::MAX),
      cron: cron.as_ptr(),
    };
    let mut state = CallState::new();
    let state_ptr = ptr::from_mut(&mut state);
    // SAFETY: engine, worker and cron string remain alive until the callback fires.
    let status = unsafe {
      aw_engine_call_scheduled(
        self.engine,
        worker,
        ptr::from_ref(&aw_event),
        2,
        on_call_done,
        state_ptr.cast::<c_void>(),
      )
    };
    if status != AW_OK {
      if one_shot {
        self.release_one_shot(worker);
      }
      return Err(WorkerErr::Engine(Box::from(self.last_error())));
    }
    let drive = self.drive_call(state_ptr).await;
    if one_shot {
      self.release_one_shot(worker);
    }
    drive?;
    if state.status != AW_OK {
      return Err(WorkerErr::Engine(Box::from(state.message)));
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
        crate::json::quote(source),
        crate::json::quote(&event.source_path),
        crate::json::quote(&event.event_kind),
        event.ts.physical_ms,
        event.attempt,
        crate::json::quote(&payload),
      );
      let req = WorkerReq {
        method: anydb_worker_spi::WorkerMethod::Post,
        url: Box::from("https://anydb.internal/trigger"),
        header_li: vec![
          HeaderItem::new("x-anydb-trigger", "1"),
          HeaderItem::new("content-type", "application/json"),
        ],
        body: body.into_bytes(),
      };
      let outcome = match self.call_worker_fetch(worker, &req).await {
        Ok(res) => parse_trigger_outcome(&res.body),
        Err(err) => TriggerOutcome::Retry {
          code: Box::from("WORKER_ERR"),
          msg: err.to_string().into_boxed_str(),
        },
      };
      out.push(outcome);
    }
    if one_shot {
      self.release_one_shot(worker);
    }
    Ok(out)
  }

  async fn call_email<H2: WorkerHost>(
    &mut self,
    bundle: &WorkerBundle,
    event: &InboundEmailEvent,
    _host: &H2,
  ) -> WorkerResult<InboundEmailAction> {
    let (worker, one_shot) = self.get_or_compile(bundle)?;
    let from = cstring(&event.from);
    let to = cstring(&event.to);
    let object_key = cstring(&event.blob.object_key);
    let mut header_names = Vec::new();
    let mut header_values = Vec::new();
    let mut headers = Vec::new();
    for header in &event.header_li {
      header_names.push(cstring(&header.name));
      header_values.push(cstring(&header.val));
      headers.push(AwHeader {
        name: header_names.last().expect("header name").as_ptr(),
        value: header_values.last().expect("header value").as_ptr(),
      });
    }
    let aw_event = AwEmailEvent {
      tenant_id: event.tenant_id,
      message_id: event.message_id,
      account_id: event.blob.account_id,
      from: from.as_ptr(),
      to: to.as_ptr(),
      object_key: object_key.as_ptr(),
      raw_size: event.raw_size_byte,
      headers: if headers.is_empty() { ptr::null() } else { headers.as_ptr() },
      header_count: headers.len(),
      trace_id: event.trace_id,
      hop_depth: event.hop_depth,
      reserved: [0; 7],
    };
    let mut state = CallState::new();
    let state_ptr = ptr::from_mut(&mut state);
    // SAFETY: engine, worker, event strings and headers remain alive until the callback.
    let status = unsafe {
      aw_engine_call_email(
        self.engine,
        worker,
        ptr::from_ref(&aw_event),
        3,
        on_call_done,
        state_ptr.cast::<c_void>(),
      )
    };
    if status != AW_OK {
      if one_shot {
        self.release_one_shot(worker);
      }
      return Err(WorkerErr::Engine(Box::from(self.last_error())));
    }
    let drive = self.drive_call(state_ptr).await;
    if one_shot {
      self.release_one_shot(worker);
    }
    drive?;
    if state.status != AW_OK {
      return Err(WorkerErr::Engine(Box::from(state.message)));
    }
    if state.http_status != 200 {
      return Err(WorkerErr::Engine(Box::from(state.message)));
    }
    parse_email_action(&state.body)
  }
}

fn parse_header_li(value: &crate::json::JVal) -> Vec<HeaderItem> {
  let Some(items) = value.get("header_li").and_then(crate::json::JVal::as_arr) else {
    return Vec::new();
  };
  items
    .iter()
    .filter_map(|item| {
      let name = item.get("name").and_then(crate::json::JVal::as_str)?;
      let val = item
        .get("val")
        .or_else(|| item.get("value"))
        .and_then(crate::json::JVal::as_str)?;
      Some(HeaderItem::new(name, val))
    })
    .collect()
}

fn parse_action_body(value: &crate::json::JVal) -> Option<Vec<u8>> {
  match value.get("body") {
    Some(crate::json::JVal::Str(text)) => Some(text.as_bytes().to_vec()),
    Some(crate::json::JVal::Arr(items)) => Some(
      items
        .iter()
        .filter_map(|item| match item {
          crate::json::JVal::Num(num) if (0.0..=255.0).contains(num) => Some(*num as u8),
          _ => None,
        })
        .collect(),
    ),
    _ => None,
  }
}

fn parse_email_action(body: &[u8]) -> WorkerResult<InboundEmailAction> {
  let value = crate::json::parse(body)
    .map_err(|err| WorkerErr::Engine(format!("invalid email action json: {err}").into_boxed_str()))?;
  let action = value
    .get("action")
    .and_then(crate::json::JVal::as_str)
    .unwrap_or("accept");
  match action {
    "accept" => Ok(InboundEmailAction::Accept),
    "forward" => {
      let to = value.get("to").and_then(crate::json::JVal::as_str).unwrap_or("");
      if to.is_empty() {
        return Err(WorkerErr::Engine(Box::from("forward action missing recipient")));
      }
      Ok(InboundEmailAction::Forward {
        to: Box::from(to),
        header_li: parse_header_li(&value),
      })
    }
    "reject" => Ok(InboundEmailAction::Reject {
      reason: value
        .get("reason")
        .and_then(crate::json::JVal::as_str)
        .unwrap_or("")
        .into(),
    }),
    "reply" => Ok(InboundEmailAction::Reply {
      body: parse_action_body(&value).unwrap_or_default(),
    }),
    "store" => Ok(InboundEmailAction::Store {
      mailbox: value
        .get("mailbox")
        .and_then(crate::json::JVal::as_str)
        .map(Box::from),
    }),
    other => Err(WorkerErr::Engine(
      format!("unknown email action `{other}`").into_boxed_str(),
    )),
  }
}

