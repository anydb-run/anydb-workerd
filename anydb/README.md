# anydb workerd fork

AnyDB-specific customizations for the in-process static library embedding layer.

## Targets

- `//anydb:anydb_workerd` exposes the C ABI in `anydb_workerd.h` and keeps all
  custom embedding code in this directory.
- `//anydb:anydb_workerd_smoke` runs the single-threaded C smoke test.
- `//anydb:anydb_workerd_shared` builds a shared object for the hio Rust smoke.
- `//anydb:anydb_workerd_static` merges C++ objects, precompiled Rust archives,
  and V8 objects into a standalone `libanydb_workerd.a`.
- `export_static.sh` copies the standalone archive, header, LLVM C++ runtime
  archives on Linux, license, linking notes, and `SHA256SUMS` into
  `anydb/dist/<platform>-<arch>` or `OUT_DIR`.

## Event loop and host bridge

The engine uses `hio_event_port` as the only `kj::EventPort`. No KJ event
loop thread, tokio runtime, or cross-core lock is created by the bridge.
Fetch, D1 SQL, and R2 object requests go through `aw_host_vtable` callbacks
without internal HTTP. The current C ABI does not yet expose a streaming
host stream for `cloudflare:sockets` connect; `HostWorkerInterface::connect`
returns `UNIMPLEMENTED` until the host adapter phase adds it.

## Upstream hooks

Three minimal hooks are required to keep prohibited tokio paths out of the
dependency closure:

- `src/workerd/server/workerd-api.c++` guards `fallback-client` registration
  with `ANYDB_WORKERD_EMBED`.
- `src/workerd/server/BUILD.bazel` defines `workerd-api-anydb` without
  `fallback-service-client`.
- `src/rust/memory-cache/BUILD.bazel` points at `anydb/memory_cache.rs`, which
  replaces tokio synchronization primitives with a local async gate.
