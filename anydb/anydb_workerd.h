#pragma once

#include <stddef.h>
#include <stdint.h>

#if defined(__GNUC__) && !defined(_WIN32)
#define AW_API __attribute__((visibility("default")))
#else
#define AW_API
#endif

#ifdef __cplusplus
extern "C" {
#endif

typedef struct aw_engine aw_engine;
typedef struct aw_worker aw_worker;

typedef enum aw_status {
  AW_OK = 0,
  AW_ERR_INVALID = -1,
  AW_ERR_NOMEM = -2,
  AW_ERR_COMPILE = -3,
  AW_ERR_RUNTIME = -4,
  AW_ERR_HOST = -5,
  AW_ERR_UNSUPPORTED = -6,
  AW_ERR_BUSY = -7,
  AW_ERR_NOT_FOUND = -8,
} aw_status;

typedef enum aw_module_kind {
  AW_MODULE_ESM = 1,
  AW_MODULE_CJS = 2,
  AW_MODULE_TEXT = 3,
  AW_MODULE_DATA = 4,
  AW_MODULE_WASM = 5,
  AW_MODULE_JSON = 6,
} aw_module_kind;

typedef struct aw_module {
  const char* name;
  const uint8_t* body;
  size_t body_len;
  uint8_t kind;
  uint8_t reserved[3];
} aw_module;

typedef struct aw_env_var {
  const char* name;
  const char* value;
} aw_env_var;

typedef enum aw_service_kind {
  AW_SERVICE_SQL = 1,
  AW_SERVICE_BUCKET = 2,
  AW_SERVICE_EMAIL_SEND = 3,
  AW_SERVICE_EMAIL_READ = 4,
  AW_SERVICE_VALKEY = 5,
} aw_service_kind;

typedef struct aw_service_binding {
  aw_service_kind kind;
  uint32_t flags;
  const char* binding;
  uint64_t tenant_id;
  uint64_t resource_id;
  const char* target;
  const uint8_t* extra_blob;
  size_t extra_len;
  uint8_t read_only;
  uint8_t reserved[7];
} aw_service_binding;

typedef struct aw_bundle {
  uint64_t tenant_id;
  const char* module_name;
  const char* version_etag;
  const char* compat_date;
  const char* const* compat_flags;
  size_t compat_flag_count;
  const char* entry_module;
  const aw_module* modules;
  size_t module_count;
  uint64_t memory_limit_bytes;
  const aw_env_var* env_vars;
  size_t env_var_count;
  const aw_service_binding* bindings;
  size_t binding_count;
} aw_bundle;

typedef struct aw_header {
  const char* name;
  const char* value;
} aw_header;

typedef struct aw_request {
  const char* method;
  const char* url;
  const aw_header* headers;
  size_t header_count;
  const uint8_t* body;
  size_t body_len;
} aw_request;

typedef struct aw_scheduled_event {
  int64_t scheduled_time_ms;
  const char* cron;
} aw_scheduled_event;

typedef struct aw_trigger_event {
  int64_t scheduled_time_ms;
  const char* cron;
  const uint8_t* payload;
  size_t payload_len;
} aw_trigger_event;

typedef struct aw_trigger_receipt {
  uint64_t index;
  int32_t status;
  int32_t event_outcome;
  uint8_t scheduled_retry;
  uint8_t reserved[3];
  const char* message;
} aw_trigger_receipt;

typedef struct aw_call_result {
  int32_t status;
  int32_t http_status;
  int32_t event_outcome;
  uint8_t scheduled_retry;
  uint8_t reserved[3];
  const char* message;
  const uint8_t* body;
  size_t body_len;
  const aw_header* headers;
  size_t header_count;
  const aw_trigger_receipt* receipts;
  size_t receipt_count;
} aw_call_result;

typedef void (*aw_call_done_fn)(
    void* user_data, uint64_t call_id, const aw_call_result* result);

// Host operation kinds carried by aw_host_op. The host owns the actual async work and must
// call complete exactly once. When aw_host_result.drop_fn is NULL, result data only needs to
// remain valid until the callback returns; when drop_fn is non-NULL, ownership of
// body[0..body_len] transfers to the engine, which invokes drop_fn(drop_ctx, ptr, body_len)
// exactly once (including if the host call was already cancelled or detached).
typedef enum aw_host_op_kind {
  AW_HOST_FETCH = 1,
  AW_HOST_CONNECT = 2,
  AW_HOST_SQL = 3,
  AW_HOST_OBJ = 5,
  AW_HOST_EMAIL_SEND = 6,
  AW_HOST_EMAIL_READ = 7,
  AW_HOST_VALKEY = 8,
} aw_host_op_kind;

typedef void (*aw_host_drop_fn)(void* ctx, uint8_t* ptr, size_t len);

typedef struct aw_host_result {
  int32_t status;
  int32_t http_status;
  const char* message;
  const uint8_t* body;
  size_t body_len;
  const aw_header* headers;
  size_t header_count;
  const struct aw_host_stream* stream;
  aw_host_drop_fn drop_fn;
  void* drop_ctx;
} aw_host_result;

typedef void (*aw_host_complete_fn)(void* ctx, const aw_host_result* result);

typedef void (*aw_stream_done_fn)(void* ctx,
    int32_t status,
    const char* message,
    const uint8_t* data,
    size_t len);

// Duplex host stream returned by AW_HOST_CONNECT. Calls complete exactly once.
typedef struct aw_host_stream {
  void* user_data;
  int32_t (*write)(void* user_data,
      uint64_t op_id,
      const uint8_t* data,
      size_t len,
      aw_stream_done_fn done,
      void* ctx);
  int32_t (*read)(void* user_data,
      uint64_t op_id,
      size_t max_len,
      aw_stream_done_fn done,
      void* ctx);
  int32_t (*shutdown_write)(void* user_data,
      uint64_t op_id,
      aw_stream_done_fn done,
      void* ctx);
  void (*close)(void* user_data);
  // Aborts one in-flight stream operation. The operation's done callback still fires exactly once
  // with a non-OK status, even when the abort happens before the host I/O settles.
  void (*cancel)(void* user_data, uint64_t op_id);
} aw_host_stream;

typedef struct aw_host_op {
  aw_host_op_kind kind;
  uint32_t flags;
  // HTTP-wrapped host ops populate `request`. Direct binary ops (AW_HOST_SQL / AW_HOST_VALKEY)
  // set `request = nullptr` and pass the compact frame in `payload` / `payload_len` (read or
  // copied synchronously inside `submit`).
  const aw_request* request;
  const struct aw_host_stream* request_stream;
  const char* binding;
  const char* sql;
  const uint8_t* payload;
  size_t payload_len;
  const char* bucket;
  const char* key;
  const char* host;
  const char* database;
  const char* prefix;
  uint64_t tenant_id;
  uint64_t resource_id;
  uint16_t port;
  uint8_t read_only;
  uint8_t reserved0[5];
} aw_host_op;

typedef int32_t (*aw_host_submit_fn)(void* user_data,
    uint64_t op_id,
    const aw_host_op* op,
    aw_host_complete_fn complete,
    void* complete_ctx);

typedef struct aw_host_vtable {
  void* user_data;
  // Wake the host event loop after cross-thread KJ wake-ups or host callback completion.
  void (*wake)(void* user_data);
  // Single async host dispatcher. Returns AW_OK if accepted, otherwise the operation fails
  // synchronously and complete will not be called.
  aw_host_submit_fn submit;
  // Optional cancellation hook; null means the host does not support cancellation. When set, the
  // host must drop the operation and a late completion for the cancelled op_id is ignored.
  void (*cancel)(void* user_data, uint64_t op_id);
} aw_host_vtable;

typedef struct aw_engine_config {
  const aw_host_vtable* host;
  uint64_t memory_budget_bytes;
  size_t max_workers;
} aw_engine_config;

typedef struct aw_engine_stats_data {
  uint64_t memory_budget_bytes;
  uint64_t memory_used_bytes;
  uint64_t preload_hits;
  uint64_t evictions;
  uint64_t pending_calls;
  size_t live_workers;
  size_t reserved;
} aw_engine_stats_data;

AW_API aw_status aw_engine_new(const aw_engine_config* config, aw_engine** out_engine);
AW_API void aw_engine_free(aw_engine* engine);

AW_API const char* aw_engine_last_error(const aw_engine* engine);
AW_API const aw_host_vtable* aw_engine_host(const aw_engine* engine);
AW_API void aw_engine_set_mem_budget(aw_engine* engine, uint64_t bytes);
AW_API uint64_t aw_engine_memory_budget(const aw_engine* engine);
AW_API aw_status aw_engine_stats(const aw_engine* engine, aw_engine_stats_data* out_stats);
AW_API uint64_t aw_engine_pending_calls(const aw_engine* engine);

// Turn the KJ event loop and timers. The host calls this after its wake callback or timer.
// Returns the number of KJ events turned.
AW_API uint32_t aw_engine_pump(aw_engine* engine);

typedef struct aw_email_event {
  uint64_t tenant_id;
  uint64_t message_id;
  uint64_t account_id;
  const char* from;
  const char* to;
  const char* object_key;
  uint64_t raw_size;
  const aw_header* headers;
  size_t header_count;
  uint64_t trace_id;
  uint8_t hop_depth;
  uint8_t can_be_forwarded;
  uint8_t reserved[6];
} aw_email_event;

typedef enum aw_email_action {
  AW_EMAIL_ACCEPT = 0,
  AW_EMAIL_FORWARD = 1,
  AW_EMAIL_REJECT = 2,
  AW_EMAIL_REPLY = 3,
  AW_EMAIL_STORE = 4,
} aw_email_action;

// Nanoseconds until the earliest KJ timer, or UINT64_MAX if none is armed.
AW_API uint64_t aw_engine_next_timer_ns(const aw_engine* engine);

// Wake the KJ loop (coalesced); safe to call from any thread.
AW_API void aw_engine_wake(aw_engine* engine);

AW_API aw_status aw_engine_preload(
    aw_engine* engine, const aw_bundle* bundle, aw_worker** out_worker);
AW_API aw_status aw_engine_evict(aw_engine* engine, aw_worker* worker);

AW_API aw_status aw_engine_call_fetch(aw_engine* engine,
    aw_worker* worker,
    const aw_request* request,
    uint64_t call_id,
    aw_call_done_fn done,
    void* user_data);

AW_API aw_status aw_engine_call_scheduled(aw_engine* engine,
    aw_worker* worker,
    const aw_scheduled_event* event,
    uint64_t call_id,
    aw_call_done_fn done,
    void* user_data);

AW_API aw_status aw_engine_call_trigger_batch(aw_engine* engine,
    aw_worker* worker,
    const aw_trigger_event* events,
    size_t event_count,
    uint64_t call_id,
    aw_call_done_fn done,
    void* user_data);

AW_API aw_status aw_engine_call_email(aw_engine* engine,
    aw_worker* worker,
    const aw_email_event* event,
    uint64_t call_id,
    aw_call_done_fn done,
    void* user_data);

#ifdef __cplusplus
}
#endif
