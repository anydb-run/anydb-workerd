#include "anydb_workerd.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static int done_count = 0;
static aw_call_result last_result;
static uint8_t last_body[4096];
static char last_message[4096];

static void on_done(void* user_data, uint64_t call_id, const aw_call_result* result) {
  (void)user_data;
  (void)call_id;
  ++done_count;
  if (result == NULL) return;
  last_result = *result;
  last_result.body = NULL;
  last_result.message = NULL;
  if (result->body != NULL && result->body_len <= sizeof(last_body)) {
    memcpy(last_body, result->body, result->body_len);
    last_result.body = last_body;
    last_result.body_len = result->body_len;
  } else {
    last_result.body_len = 0;
  }
  if (result->message != NULL) {
    size_t len = strlen(result->message);
    if (len >= sizeof(last_message)) len = sizeof(last_message) - 1;
    memcpy(last_message, result->message, len);
    last_message[len] = '\0';
    last_result.message = last_message;
  }
}

static void sleep_ns(uint64_t ns) {
  if (ns == 0 || ns == UINT64_MAX) return;
  if (ns > 20ull * 1000 * 1000) ns = 20ull * 1000 * 1000;
  struct timespec ts;
  ts.tv_sec = (time_t)(ns / 1000000000ull);
  ts.tv_nsec = (long)(ns % 1000000000ull);
  nanosleep(&ts, NULL);
}

static int drain(aw_engine* engine) {
  for (int i = 0; i < 1000; ++i) {
    if (aw_engine_pending_calls(engine) == 0) return 0;
    aw_engine_pump(engine);
    if (aw_engine_pending_calls(engine) == 0) return 0;
    uint64_t ns = aw_engine_next_timer_ns(engine);
    if (ns == UINT64_MAX) {
      /* Give the host callback path a turn if a promise was queued outside the timer. */
      sleep_ns(1000 * 1000);
    } else {
      sleep_ns(ns);
    }
  }
  return -1;
}

int main(void) {
  aw_engine* engine = NULL;
  aw_engine_config config;
  memset(&config, 0, sizeof(config));
  config.memory_budget_bytes = 64ull * 1024 * 1024;
  config.max_workers = 8;
  aw_status st = aw_engine_new(&config, &engine);
  if (st != AW_OK) {
    fprintf(stderr, "engine new failed: %d\n", st);
    return 1;
  }

  const char* source =
      "import mathWasm from './math.wasm';"
      "export default {"
      "  async fetch(request) {"
      "    await new Promise(resolve => setTimeout(resolve, 5));"
      "    const instance = await WebAssembly.instantiate(mathWasm);"
      "    return new Response(String(instance.exports.f()), { status: 201 });"
      "  },"
      "  async scheduled(event, env, ctx) {"
      "    ctx.waitUntil(Promise.resolve());"
      "  }"
      "};";
  static const uint8_t wasm[] = {
      0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x05, 0x01, 0x60,
      0x00, 0x01, 0x7f, 0x03, 0x02, 0x01, 0x00, 0x07, 0x05, 0x01, 0x01, 0x66,
      0x00, 0x00, 0x0a, 0x06, 0x01, 0x04, 0x00, 0x41, 0x2a, 0x0b,
  };
  aw_module modules[2];
  memset(modules, 0, sizeof(modules));
  modules[0].name = "main.js";
  modules[0].body = (const uint8_t*)source;
  modules[0].body_len = strlen(source);
  modules[0].kind = AW_MODULE_ESM;
  modules[1].name = "math.wasm";
  modules[1].body = wasm;
  modules[1].body_len = sizeof(wasm);
  modules[1].kind = AW_MODULE_WASM;

  aw_bundle bundle;
  memset(&bundle, 0, sizeof(bundle));
  bundle.tenant_id = 1;
  bundle.module_name = "smoke";
  bundle.version_etag = "v1";
  bundle.compat_date = "2025-01-01";
  bundle.entry_module = "main.js";
  bundle.modules = modules;
  bundle.module_count = 2;

  aw_worker* worker = NULL;
  st = aw_engine_preload(engine, &bundle, &worker);
  if (st != AW_OK) {
    fprintf(stderr, "preload failed: %d: %s\n", st, aw_engine_last_error(engine));
    aw_engine_free(engine);
    return 2;
  }

  aw_request request;
  memset(&request, 0, sizeof(request));
  request.method = "GET";
  request.url = "https://example.test/";
  st = aw_engine_call_fetch(engine, worker, &request, 7, on_done, NULL);
  if (st != AW_OK) {
    fprintf(stderr, "fetch start failed: %d\n", st);
    aw_engine_free(engine);
    return 3;
  }
  if (drain(engine) != 0) {
    fprintf(stderr, "fetch did not finish\n");
    aw_engine_free(engine);
    return 4;
  }
  if (done_count != 1 || last_result.status != AW_OK || last_result.http_status != 201 ||
      last_result.body_len != 2 || memcmp(last_result.body, "42", 2) != 0) {
    fprintf(stderr, "fetch result mismatch: done=%d status=%d http=%d body=%.*s\n", done_count,
        last_result.status, last_result.http_status, (int)last_result.body_len,
        last_result.body == NULL ? "" : (const char*)last_result.body);
    aw_engine_free(engine);
    return 5;
  }

  aw_scheduled_event scheduled;
  memset(&scheduled, 0, sizeof(scheduled));
  scheduled.scheduled_time_ms = 1735689600000ll;
  scheduled.cron = "* * * * *";
  st = aw_engine_call_scheduled(engine, worker, &scheduled, 8, on_done, NULL);
  if (st != AW_OK) {
    fprintf(stderr, "scheduled start failed: %d\n", st);
    aw_engine_free(engine);
    return 6;
  }
  if (drain(engine) != 0) {
    fprintf(stderr, "scheduled did not finish\n");
    aw_engine_free(engine);
    return 7;
  }
  if (done_count != 2 || last_result.status != AW_OK) {
    fprintf(stderr, "scheduled result mismatch: done=%d status=%d msg=%s\n", done_count,
        last_result.status, last_result.message == NULL ? "" : last_result.message);
    aw_engine_free(engine);
    return 8;
  }

  printf("anydb_workerd smoke OK\n");
  aw_engine_free(engine);
  return 0;
}
