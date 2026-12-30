#include "anydb_workerd.h"

#include "hio_event_port.h"

#include <workerd/io/actor-id.h>
#include <workerd/api/memory-cache.h>
#include <workerd/api/pyodide/pyodide.h>
#include <workerd/api/r2-bucket.h>
#include <workerd/api/service-stub.h>
#include <workerd/api/service-target.h>
#include <workerd/io/actor-cache.h>
#include <workerd/io/bundle-fs.h>
#include <workerd/io/compatibility-date.h>
#include <workerd/io/features.h>
#include <workerd/io/io-channels.h>
#include <workerd/io/io-thread-context.h>
#include <workerd/io/limit-enforcer.h>
#include <workerd/io/observer.h>
#include <workerd/io/tracer.h>
#include <workerd/io/tracked-wasm-instance.h>
#include <workerd/io/worker-entrypoint.h>
#include <workerd/io/worker-interface.h>
#include <workerd/io/worker-source.h>
#include <workerd/io/worker.h>
#include <workerd/jsg/jsg.h>
#include <workerd/jsg/setup.h>
#include <workerd/server/workerd-api.h>
#include <workerd/util/entropy.h>

#include <capnp/message.h>
#include <kj/async.h>
#include <kj/debug.h>
#include <kj/exception.h>
#include <kj/vector.h>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <utility>

namespace anydb_workerd {

using namespace workerd;

class Engine;
class BundleStorage;

namespace {

constexpr const char* kWorkerScriptId = "anydb-worker";

constexpr kj::StringPtr kCloudflareEmailModule = R"(
export class EmailMessage {
  constructor(from, to, raw) {
    if (typeof from !== 'string' || !from) {
      throw new TypeError('EmailMessage requires a non-empty from address');
    }
    if (typeof to !== 'string' || !to) {
      throw new TypeError('EmailMessage requires a non-empty to address');
    }
    this.from = from;
    this.to = to;
    if (raw instanceof ReadableStream) {
      this.raw = raw;
    } else if (typeof raw === 'string') {
      const bytes = new TextEncoder().encode(raw);
      this.raw = new ReadableStream({
        start(controller) {
          if (bytes.length > 0) controller.enqueue(bytes);
          controller.close();
        },
      });
    } else if (raw instanceof Uint8Array || raw instanceof ArrayBuffer || ArrayBuffer.isView(raw)) {
      const bytes = raw instanceof Uint8Array
        ? raw
        : raw instanceof ArrayBuffer
          ? new Uint8Array(raw)
          : new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength);
      this.raw = new ReadableStream({
        start(controller) {
          if (bytes.length > 0) controller.enqueue(bytes);
          controller.close();
        },
      });
    } else {
      throw new TypeError('EmailMessage raw must be a ReadableStream or string');
    }
  }
}

export default { EmailMessage };
)"_kj;

capnp::List<workerd::server::config::Extension>::Reader buildEmailExtensions(
    capnp::MallocMessageBuilder& arena) {
  auto cfg = arena.initRoot<workerd::server::config::Config>();
  auto list = cfg.initExtensions(1);
  auto mods = list[0].initModules(1);
  mods[0].setName("cloudflare-internal:email");
  mods[0].setInternal(true);
  mods[0].setEsModule(capnp::Text::Reader(kCloudflareEmailModule.begin(), kCloudflareEmailModule.size()));
  return list.asReader();
}

kj::String readString(const char* value) {
  return value == nullptr ? kj::str("") : kj::str(value);
}

kj::String compactMessage(kj::StringPtr message) {
  constexpr size_t kMaxMessage = 2048;
  if (message.size() <= kMaxMessage) {
    return kj::str(message);
  }
  return kj::str(message.slice(0, kMaxMessage), "...");
}

kj::String jsonQuote(kj::StringPtr value) {
  std::string out;
  out.reserve(value.size() + 2);
  out.push_back('"');
  for (char ch : value) {
    switch (ch) {
      case '"': out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default:
        if (static_cast<unsigned char>(ch) < 0x20) {
          char buf[8];
          std::snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned char>(ch));
          out += buf;
        } else {
          out.push_back(ch);
        }
    }
  }
  out.push_back('"');
  return kj::str(out.c_str());
}

kj::String joinErrors(const kj::Vector<kj::String>& errors) {
  if (errors.size() == 0) {
    return kj::str("");
  }
  kj::Vector<kj::String> parts;
  parts.reserve(errors.size() + errors.size() / 2);
  for (auto& error : errors) {
    parts.add(kj::str(error));
  }
  kj::String result = kj::mv(parts[0]);
  for (size_t i = 1; i < parts.size(); ++i) {
    result = kj::str(result, "; ", parts[i]);
  }
  return result;
}

jsg::V8System& processV8System() {
  // V8 cannot be restarted safely after teardown. Keep the process-wide platform alive for the
  // lifetime of the host process.
  static jsg::V8System* system = new jsg::V8System();
  return *system;
}

class ErrorReporterImpl final: public Worker::ValidationErrorReporter {
 public:
  void addError(kj::String error) override {
    errors_.add(kj::mv(error));
  }
  void addWarning(kj::String) override {}
  void addEntrypoint(kj::Maybe<kj::StringPtr>, kj::Array<kj::String>) override {}
  void addActorClass(kj::StringPtr) override {}
  void addWorkflowClass(kj::StringPtr, kj::Array<kj::String>) override {}

  bool hasErrors() const {
    return errors_.size() > 0;
  }
  kj::String message() const {
    return joinErrors(errors_);
  }

 private:
  kj::Vector<kj::String> errors_;
};

class EntropySourceImpl final: public kj::EntropySource {
 public:
  void generate(kj::ArrayPtr<kj::byte> buffer) override {
    workerd::getEntropy(buffer);
  }
};

class LimitEnforcerImpl final: public LimitEnforcer {
 public:
  kj::Own<void> enterJs(jsg::Lock&, IoContext&) override {
    return kj::heap(kj::defer([]() {}));
  }
  void topUpActor() override {}
  void newSubrequest(bool) override {}
  void newKvRequest(KvOpType) override {}
  void newAnalyticsEngineRequest() override {}
  kj::Promise<void> limitDrain() override {
    return kj::NEVER_DONE;
  }
  kj::Promise<void> limitScheduled() override {
    return kj::NEVER_DONE;
  }
  kj::Duration getAlarmLimit() override {
    return 15 * kj::MINUTES;
  }
  size_t getBufferingLimit() override {
    return kj::maxValue;
  }
  kj::Maybe<EventOutcome> getLimitsExceeded() override {
    return kj::none;
  }
  kj::Promise<void> onLimitsExceeded() override {
    return kj::NEVER_DONE;
  }
  void setCpuLimitNearlyExceededCallback(kj::Function<void()>) override {}
  void requireLimitsNotExceeded() override {}
  void reportMetrics(RequestObserver&) override {}
  kj::Duration consumeTimeElapsedForPeriodicLogging() override {
    return 0 * kj::SECONDS;
  }
  size_t getSqliteMemoryUsage() const override {
    return 0;
  }
};

class IsolateLimitEnforcerImpl final: public IsolateLimitEnforcer {
 public:
  v8::Isolate::CreateParams getCreateParams() override {
    return {};
  }
  void customizeIsolate(v8::Isolate*) override {}
  ActorCacheSharedLruOptions getActorCacheLruOptions() override {
    return {
      .softLimit = 16 * (1ull << 20),
      .hardLimit = 128 * (1ull << 20),
      .staleTimeout = 30 * kj::SECONDS,
      .dirtyListByteLimit = 8 * (1ull << 20),
      .maxKeysPerRpc = 128,
      .neverFlush = true,
    };
  }
  kj::Own<void> enterStartupJs(
      jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>&) const override {
    return {};
  }
  kj::Own<void> enterStartupPython(
      jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>&) const override {
    return {};
  }
  kj::Own<void> enterDynamicImportJs(
      jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>&) const override {
    return {};
  }
  kj::Own<void> enterLoggingJs(
      jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>&) const override {
    return {};
  }
  kj::Own<void> enterInspectorJs(
      jsg::Lock&, kj::OneOf<kj::Exception, kj::Duration>&) const override {
    return {};
  }
  void completedRequest(kj::StringPtr) const override {}
  bool exitJs(jsg::Lock&) const override {
    return false;
  }
  void reportMetrics(IsolateObserver&) const override {}
  kj::Maybe<size_t> checkPbkdfIterations(jsg::Lock&, size_t) const override {
    return kj::none;
  }
  bool hasExcessivelyExceededHeapLimit() const override {
    return false;
  }
  const TrackedWasmInstanceList& getTrackedWasmInstances() const override {
    return trackedWasmInstances_;
  }

 private:
  TrackedWasmInstanceList trackedWasmInstances_;
};

class TimerChannelImpl final: public TimerChannel {
 public:
  explicit TimerChannelImpl(kj::Timer& timer): timer_(timer) {}

  void syncTime() override {}
  kj::Date now(kj::Maybe<kj::Date>) override {
    return kj::systemPreciseCalendarClock().now();
  }
  kj::Promise<void> atTime(kj::Date when) override {
    auto now = kj::systemPreciseCalendarClock().now();
    if (when <= now) {
      return kj::READY_NOW;
    }
    return timer_.afterDelay(when - now);
  }
  kj::Promise<void> afterLimitTimeout(kj::Duration t) override {
    return timer_.afterDelay(t);
  }

 private:
  kj::Timer& timer_;
};

class CacheClientImpl final: public CacheClient {
 public:
  kj::Own<kj::HttpClient> getDefault(CacheClient::SubrequestMetadata) override {
    KJ_FAIL_REQUIRE("anydb workerd cache client is not implemented yet");
  }
  kj::Own<kj::HttpClient> getNamespace(
      kj::StringPtr, CacheClient::SubrequestMetadata metadata) override {
    return getDefault(kj::mv(metadata));
  }
};

// Minimal channel factory for WK06: local handlers and timers work. Outbound fetch, service
// bindings and actor channels are wired to the host vtable in the following card.
class IoChannelFactoryImpl final: public IoChannelFactory {
 public:
  IoChannelFactoryImpl(Engine& engine, TimerChannel& timer, const BundleStorage& storage)
      : engine_(engine), timer_(timer), storage_(&storage) {}

  void abortIsolate(kj::StringPtr reason) override {
    KJ_FAIL_REQUIRE("anydb workerd abortIsolate is not implemented yet", reason);
  }
  kj::Own<WorkerInterface> startSubrequest(
      uint channel, SubrequestMetadata metadata) override;
  kj::Rc<SubrequestChannel> getSubrequestChannelResolved(uint channel,
      kj::Maybe<Frankenvalue> props,
      kj::Maybe<VersionRequest> versionRequest,
      Persistent persistent) override {
    KJ_FAIL_REQUIRE("anydb workerd service binding channel is not implemented yet", channel);
  }
  kj::Rc<ActorClassChannel> getActorClassResolved(
      uint channel, kj::Maybe<Frankenvalue> props, Persistent persistent) override {
    KJ_FAIL_REQUIRE("anydb workerd actor class channel is not implemented yet", channel);
  }
  capnp::Capability::Client getCapability(uint channel) override {
    KJ_FAIL_REQUIRE("anydb workerd capability channel is not implemented yet", channel);
  }
  kj::Own<CacheClient> getCache() override {
    return kj::heap<CacheClientImpl>();
  }
  TimerChannel& getTimer() override {
    return timer_;
  }
  kj::Promise<void> writeLogfwdr(
      uint channel, kj::FunctionParam<void(capnp::AnyPointer::Builder)> buildMessage) override {
    KJ_FAIL_REQUIRE("anydb workerd logfwdr channel is not implemented yet", channel);
  }
  kj::Rc<ActorChannel> getGlobalActor(uint channel,
      const ActorIdFactory::ActorId& id,
      kj::Maybe<kj::String> locationHint,
      ActorGetMode mode,
      bool enableReplicaRouting,
      ActorRoutingMode routingMode,
      SpanParent parentSpan,
      kj::Maybe<ActorVersion> version,
      Persistent persistent) override {
    KJ_FAIL_REQUIRE("anydb workerd actor channel is not implemented yet", channel);
  }
  kj::Rc<ActorChannel> getColoLocalActor(
      uint channel, kj::StringPtr id, SpanParent parentSpan) override {
    KJ_FAIL_REQUIRE("anydb workerd local actor channel is not implemented yet", channel);
  }

 private:
  Engine& engine_;
  TimerChannel& timer_;
  const BundleStorage* storage_;
};

class MemoryOutputStream final: public kj::AsyncOutputStream, public kj::Refcounted {
 public:
  kj::Promise<void> write(kj::ArrayPtr<const byte> buffer) override {
    content.addAll(buffer);
    return kj::READY_NOW;
  }
  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const byte>> pieces) override {
    for (auto piece : pieces) {
      content.addAll(piece);
    }
    return kj::READY_NOW;
  }
  kj::Promise<void> whenWriteDisconnected() override {
    return kj::NEVER_DONE;
  }

  kj::Vector<byte> content;
};

class MemoryInputStream final: public kj::AsyncInputStream {
 public:
  explicit MemoryInputStream(kj::Array<byte> data): data_(kj::mv(data)) {}

  kj::Promise<size_t> tryRead(void* buffer, size_t minBytes, size_t maxBytes) override {
    size_t available = data_.size() - offset_;
    if (available == 0) {
      return kj::Promise<size_t>(size_t(0));
    }
    size_t count = kj::min(maxBytes, available);
    std::memcpy(buffer, data_.begin() + offset_, count);
    offset_ += count;
    return kj::Promise<size_t>(count);
  }
  kj::Maybe<uint64_t> tryGetLength() override {
    return data_.size() - offset_;
  }

 private:
  kj::Array<byte> data_;
  size_t offset_ = 0;
};

struct CollectedResponse final: public kj::HttpService::Response {
  uint statusCode = 0;
  kj::Vector<kj::String> headerNames;
  kj::Vector<kj::String> headerValues;
  kj::Own<MemoryOutputStream> body = kj::refcounted<MemoryOutputStream>();

  kj::Own<kj::AsyncOutputStream> send(uint statusCode,
      kj::StringPtr statusText,
      const kj::HttpHeaders& headers,
      kj::Maybe<uint64_t> expectedBodySize = kj::none) override {
    this->statusCode = statusCode;
    headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
      headerNames.add(kj::str(name));
      headerValues.add(kj::str(value));
    });
    return kj::addRef(*body);
  }
  kj::Own<kj::WebSocket> acceptWebSocket(const kj::HttpHeaders&) override {
    KJ_FAIL_REQUIRE("websocket upgrade is not supported by this call path");
  }
};

class RequestObserverImpl final: public RequestObserver {
 public:
  void reportFailure(const kj::Exception& e, FailureSource source = FailureSource::OTHER) override {
    KJ_LOG(ERROR, "anydb workerd request failed", e);
  }
};

class TaskErrorHandler final: public kj::TaskSet::ErrorHandler {
 public:
  void taskFailed(kj::Exception&& exception) override {
    KJ_LOG(WARNING, "anydb workerd background task failed", exception);
  }
};

kj::HttpMethod parseMethod(kj::StringPtr method) {
  if (method == "GET") return kj::HttpMethod::GET;
  if (method == "HEAD") return kj::HttpMethod::HEAD;
  if (method == "POST") return kj::HttpMethod::POST;
  if (method == "PUT") return kj::HttpMethod::PUT;
  if (method == "DELETE") return kj::HttpMethod::DELETE;
  if (method == "PATCH") return kj::HttpMethod::PATCH;
  if (method == "OPTIONS") return kj::HttpMethod::OPTIONS;
  return kj::HttpMethod::GET;
}

}  // namespace

class BundleStorage final: public kj::Refcounted {
 public:
  struct EnvVar {
    kj::String name;
    kj::String value;
  };
  struct DbBinding {
    kj::String binding;
    uint64_t tenantId = 0;
    kj::String dbName;
    bool readOnly = false;
  };
  struct BucketBinding {
    kj::String binding;
    uint64_t tenantId = 0;
    kj::String prefix;
    bool readOnly = false;
  };
  struct EmailBinding {
    kj::String binding;
    uint64_t tenantId = 0;
    kj::Array<kj::String> allowDomains;
    uint32_t maxSendPerCall = 0;
  };

  explicit BundleStorage(const aw_bundle& bundle)
      : tenantId(bundle.tenant_id),
        moduleName(readString(bundle.module_name)),
        versionEtag(readString(bundle.version_etag)),
        compatDate((bundle.compat_date != nullptr && bundle.compat_date[0] != '\0')
                ? kj::str(bundle.compat_date)
                : newestCompatDateStr()),
        compatFlags(kj::heapArray<kj::String>(bundle.compat_flag_count)),
        entryModule((bundle.entry_module != nullptr && bundle.entry_module[0] != '\0')
                ? kj::str(bundle.entry_module)
                : (bundle.module_count > 0 && bundle.modules[0].name != nullptr
                          ? kj::str(bundle.modules[0].name)
                          : kj::str(""))),
        moduleNames(kj::heapArray<kj::String>(bundle.module_count)),
        moduleBodies(kj::heapArray<kj::Array<byte>>(bundle.module_count)),
        envVars(kj::heapArray<EnvVar>(bundle.env_var_count)),
        dbBindings(kj::heapArray<DbBinding>(bundle.db_binding_count)),
        bucketBindings(kj::heapArray<BucketBinding>(bundle.bucket_binding_count)),
        emailBindings(kj::heapArray<EmailBinding>(bundle.email_binding_count)) {
    for (size_t i = 0; i < compatFlags.size(); ++i) {
      compatFlags[i] = (bundle.compat_flags != nullptr && bundle.compat_flags[i] != nullptr)
          ? kj::str(bundle.compat_flags[i])
          : kj::str("");
    }
    for (size_t i = 0; i < moduleNames.size(); ++i) {
      const auto& module = bundle.modules[i];
      moduleNames[i] = readString(module.name);
      // Reserve a trailing NUL for text modules because KJ StringPtr requires NUL-terminated
      // storage even when an explicit length is supplied.
      auto body = kj::heapArray<byte>(module.body_len + 1);
      if (module.body_len > 0) {
        KJ_REQUIRE(module.body != nullptr, "module body is null");
        std::memcpy(body.begin(), module.body, module.body_len);
      }
      body[module.body_len] = 0;
      moduleBodies[i] = kj::mv(body);
    }
    for (size_t i = 0; i < envVars.size(); ++i) {
      if (bundle.env_vars != nullptr) {
        envVars[i].name = readString(bundle.env_vars[i].name);
        envVars[i].value = readString(bundle.env_vars[i].value);
      }
    }
    for (size_t i = 0; i < dbBindings.size(); ++i) {
      if (bundle.db_bindings != nullptr) {
        dbBindings[i].binding = readString(bundle.db_bindings[i].binding);
        dbBindings[i].tenantId = bundle.db_bindings[i].tenant_id;
        dbBindings[i].dbName = readString(bundle.db_bindings[i].db_name);
        dbBindings[i].readOnly = bundle.db_bindings[i].read_only != 0;
      }
    }
    for (size_t i = 0; i < bucketBindings.size(); ++i) {
      if (bundle.bucket_bindings != nullptr) {
        bucketBindings[i].binding = readString(bundle.bucket_bindings[i].binding);
        bucketBindings[i].tenantId = bundle.bucket_bindings[i].tenant_id;
        bucketBindings[i].prefix = readString(bundle.bucket_bindings[i].prefix);
        bucketBindings[i].readOnly = bundle.bucket_bindings[i].read_only != 0;
      }
    }
    for (size_t i = 0; i < emailBindings.size(); ++i) {
      if (bundle.email_bindings != nullptr) {
        const auto& email = bundle.email_bindings[i];
        emailBindings[i].binding = readString(email.binding);
        emailBindings[i].tenantId = email.tenant_id;
        emailBindings[i].maxSendPerCall = email.max_send_per_call;
        emailBindings[i].allowDomains =
            kj::heapArray<kj::String>(email.allow_domain_count);
        for (size_t j = 0; j < emailBindings[i].allowDomains.size(); ++j) {
          emailBindings[i].allowDomains[j] =
              email.allow_domains == nullptr ? kj::str("") : readString(email.allow_domains[j]);
        }
      }
    }
    auto modules = kj::heapArray<WorkerSource::Module>(bundle.module_count);
    for (size_t i = 0; i < moduleNames.size(); ++i) {
      modules[i].name = moduleNames[i];
      modules[i].content = makeModuleContent(bundle.modules[i].kind, moduleBodies[i]);
    }
    source = kj::heap<WorkerSource>(WorkerSource::ModulesSource{
      .mainModule = entryModule,
      .modules = kj::mv(modules),
      .capnpSchemas = capnp::List<capnp::schema::Node>::Reader{},
      .isPython = false,
      .pythonMemorySnapshot = kj::none,
    });
  }

  size_t accountedBytes() const {
    size_t total = 4096;
    total += moduleName.size() + versionEtag.size() + compatDate.size() + entryModule.size();
    for (auto& name : moduleNames) {
      total += name.size();
    }
    for (auto& body : moduleBodies) {
      total += body.size();
    }
    for (auto& flag : compatFlags) {
      total += flag.size();
    }
    for (auto& env : envVars) {
      total += env.name.size() + env.value.size();
    }
    for (auto& db : dbBindings) {
      total += db.binding.size() + db.dbName.size();
    }
    for (auto& bucket : bucketBindings) {
      total += bucket.binding.size() + bucket.prefix.size();
    }
    for (auto& email : emailBindings) {
      total += email.binding.size();
      for (auto& domain : email.allowDomains) {
        total += domain.size();
      }
    }
    return total;
  }

  bool matches(const aw_bundle& bundle) const {
    if (tenantId != bundle.tenant_id) return false;
    if (moduleName != kj::StringPtr(bundle.module_name == nullptr ? "" : bundle.module_name)) {
      return false;
    }
    if (versionEtag !=
        kj::StringPtr(bundle.version_etag == nullptr ? "" : bundle.version_etag)) {
      return false;
    }
    if (compatFlags.size() != bundle.compat_flag_count) return false;
    for (size_t i = 0; i < compatFlags.size(); ++i) {
      const char* flag = bundle.compat_flags == nullptr || bundle.compat_flags[i] == nullptr
          ? ""
          : bundle.compat_flags[i];
      if (compatFlags[i] != kj::StringPtr(flag)) return false;
    }
    return true;
  }

  uint64_t tenantId;
  kj::String moduleName;
  kj::String versionEtag;
  kj::String compatDate;
  kj::Array<kj::String> compatFlags;
  kj::String entryModule;
  kj::Array<kj::String> moduleNames;
  kj::Array<kj::Array<byte>> moduleBodies;
  kj::Array<EnvVar> envVars;
  kj::Array<DbBinding> dbBindings;
  kj::Array<BucketBinding> bucketBindings;
  kj::Array<EmailBinding> emailBindings;
  kj::Own<WorkerSource> source;

 private:
  static size_t bodyLength(const kj::Array<byte>& body) {
    return body.size() == 0 ? 0 : body.size() - 1;
  }

  static kj::StringPtr bodyChars(const kj::Array<byte>& body) {
    return kj::StringPtr(reinterpret_cast<const char*>(body.begin()), bodyLength(body));
  }

  static WorkerSource::ModuleContent makeModuleContent(
      uint8_t kind, const kj::Array<byte>& body) {
    switch (kind) {
      case AW_MODULE_ESM:
        return WorkerSource::EsModule{.body = bodyChars(body)};
      case AW_MODULE_CJS:
        return WorkerSource::CommonJsModule{
          .body = bodyChars(body),
          .namedExports = kj::none,
        };
      case AW_MODULE_TEXT:
        return WorkerSource::TextModule{.body = bodyChars(body)};
      case AW_MODULE_DATA:
        return WorkerSource::DataModule{
          .body = kj::arrayPtr(body.begin(), bodyLength(body)),
        };
      case AW_MODULE_WASM:
        return WorkerSource::WasmModule{
          .body = kj::arrayPtr(body.begin(), bodyLength(body)),
        };
      case AW_MODULE_JSON:
        return WorkerSource::JsonModule{.body = bodyChars(body)};
      default:
        return WorkerSource::EsModule{.body = bodyChars(body)};
    }
  }
};

struct WorkerHandle {
  kj::Rc<BundleStorage> storage;
  kj::Own<Worker> worker;
};

}  // namespace anydb_workerd

struct aw_worker {
  aw_worker(kj::Rc<anydb_workerd::BundleStorage> storage, kj::Own<workerd::Worker> worker)
      : handle{.storage = kj::mv(storage), .worker = kj::mv(worker)} {}

  anydb_workerd::WorkerHandle handle;
};

namespace anydb_workerd {

struct HostResponse {
  int32_t status = AW_OK;
  int32_t httpStatus = 200;
  kj::String message = kj::str("");
  kj::Array<byte> body;
  kj::Vector<kj::String> headerNames;
  kj::Vector<kj::String> headerValues;
  const aw_host_stream* stream = nullptr;
};

struct HostCallState {
  Engine* engine = nullptr;
  uint64_t opId = 0;
  aw_host_op op{};
  aw_request request{};
  kj::String method;
  kj::String url;
  kj::String binding;
  kj::String database;
  kj::String prefix;
  kj::Vector<kj::String> headerNames;
  kj::Vector<kj::String> headerValues;
  kj::Array<aw_header> headerArray;
  kj::Array<byte> body;
  kj::Own<kj::PromiseFulfiller<HostResponse>> fulfiller;
};

class Engine {
 public:
  explicit Engine(const aw_engine_config& config);
  ~Engine() noexcept(false);

  const aw_host_vtable* hostVtable() const {
    return hasHost_ ? &host_ : nullptr;
  }
  kj::HttpHeaderTable& headerTable() {
    return *headerTable_;
  }
  kj::TaskSet::ErrorHandler& taskErrorHandler() {
    return errorHandler_;
  }
  kj::TaskSet& tasks() {
    return *tasks_;
  }
  void setLastError(kj::String error) {
    lastError_ = kj::mv(error);
  }
  kj::StringPtr lastError() const {
    return lastError_;
  }
  void clearLastError() {
    lastError_ = kj::str("");
  }

  aw_status preload(const aw_bundle& bundle, aw_worker** outWorker);
  aw_status evict(aw_worker* worker);
  aw_status startFetch(aw_worker* worker,
      const aw_request& request,
      uint64_t callId,
      aw_call_done_fn done,
      void* userData);
  aw_status startScheduled(aw_worker* worker,
      const aw_scheduled_event& event,
      uint64_t callId,
      aw_call_done_fn done,
      void* userData);
  aw_status startEmail(aw_worker* worker,
      const aw_email_event& event,
      uint64_t callId,
      aw_call_done_fn done,
      void* userData);
  aw_status startTriggerBatch(aw_worker* worker,
      const aw_trigger_event* events,
      size_t eventCount,
      uint64_t callId,
      aw_call_done_fn done,
      void* userData);

  uint32_t pump();
  uint64_t nextTimerNanos() const;
  void wake();
  void setMemoryBudget(uint64_t bytes) {
    memoryBudget_ = bytes;
    evictForBudget();
  }
  uint64_t memoryBudget() const {
    return memoryBudget_;
  }
  void stats(aw_engine_stats_data* out) const;
  uint64_t pendingCalls() const {
    return pendingCalls_;
  }
  void callStarted() {
    ++pendingCalls_;
  }
  void callFinished() {
    if (pendingCalls_ > 0) {
      --pendingCalls_;
    }
  }
  kj::Own<WorkerInterface> newEntrypoint(
      kj::Own<const Worker> worker, kj::TaskSet& tasks, kj::Rc<BundleStorage> storage);

  kj::Promise<HostResponse> hostFetch(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::Array<byte> body);
  kj::Promise<HostResponse> hostRequest(aw_host_op_kind kind,
      kj::StringPtr binding,
      uint64_t tenantId,
      bool readOnly,
      kj::StringPtr database,
      kj::StringPtr prefix,
      kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::Array<byte> body);
  void completeHostCall(uint64_t opId, const aw_host_result* result);
  void cancelHostCall(uint64_t opId);

 private:
  struct WorkerSlot {
    kj::Own<aw_worker> worker;
    uint64_t lastUsed;
  };

  static void wakeThunk(void* self) {
    auto& engine = *reinterpret_cast<Engine*>(self);
    if (engine.host_.wake != nullptr) {
      engine.host_.wake(engine.host_.user_data);
    }
  }

  kj::Own<aw_worker> compileWorker(const aw_bundle& bundle, aw_status& status);
  void evictForBudget();
  void evictSlotAt(size_t index);
  HostCallState* detachHostCall(uint64_t opId);
  bool hasHost_ = false;
  aw_host_vtable host_{};
  uint64_t memoryBudget_ = 0;
  size_t maxWorkers_ = 0;
  HioEventPort port_;
  EntropySourceImpl entropySource_;
  capnp::ByteStreamFactory byteStreamFactory_;
  kj::HttpHeaderTable::Builder headerTableBuilder_;
  ThreadContext::HeaderIdBundle headerIdBundle_;
  capnp::HttpOverCapnpFactory httpOverCapnpFactory_;
  ThreadContext threadContext_;
  kj::Own<kj::HttpHeaderTable> headerTable_;
  api::MemoryCacheProvider memoryCacheProvider_;
  jsg::V8System& v8System_;
  v8::IsolateGroup isolateGroup_;
  api::pyodide::PythonConfig pythonConfig_{
    .createSnapshot = false,
    .createBaselineSnapshot = false,
  };
  capnp::MallocMessageBuilder emailExtArena_;
  capnp::List<workerd::server::config::Extension>::Reader emailExtensions_;
  TimerChannelImpl timerChannel_;
  TaskErrorHandler errorHandler_;
  kj::Own<kj::TaskSet> tasks_;
  kj::Vector<WorkerSlot> workers_;
  kj::Vector<HostCallState*> hostCalls_;
  uint64_t nextHostOpId_ = 1;
  uint64_t pendingCalls_ = 0;
  uint64_t preloadHits_ = 0;
  uint64_t evictions_ = 0;
  uint64_t memoryUsed_ = 0;
  uint64_t lastUsed_ = 0;
  kj::String lastError_ = kj::str("");
};

namespace {

kj::String httpMethodName(kj::HttpMethod method) {
  return kj::heapString(method.name());
}

struct HostBindingInfo {
  aw_host_op_kind kind = AW_HOST_FETCH;
  kj::String binding;
  uint64_t tenantId = 0;
  bool readOnly = false;
  kj::String database;
  kj::String prefix;
};

// Tracks one in-flight host stream operation and cancels it when the owning promise drops.
template <typename T>
struct HostStreamOp {
  HostStreamOp(kj::Own<kj::PromiseFulfiller<T>> fulfiller,
      const aw_host_stream* table,
      uint64_t opId)
      : fulfiller(kj::mv(fulfiller)), table(table), opId(opId) {}
  ~HostStreamOp() noexcept(false) {
    cancelled = true;
    if (!settled && table != nullptr && table->cancel != nullptr) {
      table->cancel(table->user_data, opId);
    }
  }
  kj::Own<kj::PromiseFulfiller<T>> fulfiller;
  const aw_host_stream* table;
  uint64_t opId;
  bool settled = false;
  bool cancelled = false;
};

class HostStream final : public kj::AsyncIoStream {
 public:
  explicit HostStream(const aw_host_stream& table): table_(table) {}
  ~HostStream() {
    if (table_.close != nullptr) {
      table_.close(table_.user_data);
    }
  }

  kj::Promise<size_t> tryRead(void* buffer, size_t minBytes, size_t maxBytes) override {
    if (maxBytes == 0) {
      return kj::Promise<size_t>(size_t(0));
    }
    if (table_.read == nullptr) {
      return KJ_EXCEPTION(FAILED, "host stream read is not configured");
    }
    struct Op: HostStreamOp<size_t> {
      Op(kj::Own<kj::PromiseFulfiller<size_t>> fulfiller,
          void* buffer,
          size_t maxBytes,
          const aw_host_stream* table,
          uint64_t opId)
          : HostStreamOp<size_t>(kj::mv(fulfiller), table, opId),
            buffer(buffer),
            maxBytes(maxBytes) {}
      void* buffer;
      size_t maxBytes;
    };
    auto paf = kj::newPromiseAndFulfiller<size_t>();
    uint64_t opId = ++nextOp_;
    auto op = kj::heap<Op>(kj::mv(paf.fulfiller), buffer, maxBytes, &table_, opId);
    auto done = [](void* ctx, int32_t status, const char* message, const uint8_t* data,
                    size_t len) {
      auto* op = reinterpret_cast<Op*>(ctx);
      if (op->cancelled) return;
      op->settled = true;
      if (!op->fulfiller->isWaiting()) return;
      if (status != AW_OK) {
        op->fulfiller->reject(KJ_EXCEPTION(FAILED,
            message == nullptr ? "host stream read failed" : message));
      } else {
        size_t count = len < op->maxBytes ? len : op->maxBytes;
        if (count > 0 && data != nullptr) {
          std::memcpy(op->buffer, data, count);
        }
        op->fulfiller->fulfill(kj::mv(count));
      }
    };
    int32_t accepted = table_.read(table_.user_data, opId, maxBytes, done, op.get());
    if (accepted != AW_OK) {
      op->settled = true;
      return KJ_EXCEPTION(FAILED, "host stream read rejected");
    }
    return kj::mv(paf.promise).attach(kj::mv(op));
  }

  kj::Promise<void> write(kj::ArrayPtr<const byte> buffer) override {
    auto pieces = kj::heapArray<kj::ArrayPtr<const byte>>(1);
    pieces[0] = buffer;
    return write(pieces);
  }

  kj::Promise<void> write(kj::ArrayPtr<const kj::ArrayPtr<const byte>> pieces) override {
    size_t total = 0;
    for (auto piece : pieces) {
      total += piece.size();
    }
    auto data = kj::heapArray<byte>(total);
    size_t offset = 0;
    for (auto piece : pieces) {
      if (piece.size() > 0) {
        std::memcpy(data.begin() + offset, piece.begin(), piece.size());
        offset += piece.size();
      }
    }
    if (table_.write == nullptr) {
      return KJ_EXCEPTION(FAILED, "host stream write is not configured");
    }
    struct Op: HostStreamOp<void> {
      Op(kj::Own<kj::PromiseFulfiller<void>> fulfiller,
          kj::Array<byte> data,
          const aw_host_stream* table,
          uint64_t opId)
          : HostStreamOp<void>(kj::mv(fulfiller), table, opId), data(kj::mv(data)) {}
      kj::Array<byte> data;
    };
    auto paf = kj::newPromiseAndFulfiller<void>();
    uint64_t opId = ++nextOp_;
    auto op = kj::heap<Op>(kj::mv(paf.fulfiller), kj::mv(data), &table_, opId);
    auto done = [](void* ctx, int32_t status, const char* message, const uint8_t*, size_t) {
      auto* op = reinterpret_cast<Op*>(ctx);
      if (op->cancelled) return;
      op->settled = true;
      if (!op->fulfiller->isWaiting()) return;
      if (status != AW_OK) {
        op->fulfiller->reject(KJ_EXCEPTION(FAILED,
            message == nullptr ? "host stream write failed" : message));
      } else {
        op->fulfiller->fulfill();
      }
    };
    int32_t accepted = table_.write(table_.user_data, opId, op->data.begin(),
        op->data.size(), done, op.get());
    if (accepted != AW_OK) {
      op->settled = true;
      return KJ_EXCEPTION(FAILED, "host stream write rejected");
    }
    return kj::mv(paf.promise).attach(kj::mv(op));
  }

  kj::Promise<void> whenWriteDisconnected() override {
    return kj::NEVER_DONE;
  }

  void shutdownWrite() override {
    if (table_.shutdown_write == nullptr) {
      return;
    }
    struct Op: HostStreamOp<void> {
      using HostStreamOp<void>::HostStreamOp;
    };
    auto paf = kj::newPromiseAndFulfiller<void>();
    uint64_t opId = ++nextOp_;
    auto op = kj::heap<Op>(kj::mv(paf.fulfiller), &table_, opId);
    auto done = [](void* ctx, int32_t status, const char* message, const uint8_t*, size_t) {
      auto* op = reinterpret_cast<Op*>(ctx);
      if (op->cancelled) return;
      op->settled = true;
      if (!op->fulfiller->isWaiting()) return;
      if (status != AW_OK) {
        op->fulfiller->reject(KJ_EXCEPTION(FAILED,
            message == nullptr ? "host stream shutdown failed" : message));
      } else {
        op->fulfiller->fulfill();
      }
    };
    if (table_.shutdown_write(table_.user_data, opId, done, op.get()) != AW_OK) {
      op->settled = true;
      return;
    }
    shutdownPromise_ = kj::mv(paf.promise).attach(kj::mv(op));
  }

 private:
  const aw_host_stream& table_;
  uint64_t nextOp_ = 0;
  kj::Promise<void> shutdownPromise_ = nullptr;
};

kj::Promise<void> pumpHostStreamSeq(kj::AsyncIoStream& local, kj::AsyncIoStream& remote) {
  auto buffer = kj::heapArray<byte>(16384);
  for (;;) {
    size_t count = co_await local.tryRead(buffer.begin(), size_t(1), buffer.size());
    if (count == 0) {
      remote.shutdownWrite();
      co_return;
    }
    co_await remote.write(buffer.first(count));
    size_t reply = co_await remote.tryRead(buffer.begin(), size_t(1), buffer.size());
    if (reply == 0) {
      local.shutdownWrite();
      co_return;
    }
    co_await local.write(buffer.first(reply));
  }
}

class HostWorkerInterface final: public WorkerInterface {
 public:
  HostWorkerInterface(Engine& engine,
      kj::HttpHeaderTable& headerTable,
      HostBindingInfo info = HostBindingInfo{})
      : engine_(engine), headerTable_(headerTable), info_(kj::mv(info)) {}

  kj::Promise<void> request(kj::HttpMethod method,
      kj::StringPtr url,
      const kj::HttpHeaders& headers,
      kj::AsyncInputStream& requestBody,
      kj::HttpService::Response& response) override {
    auto body = co_await requestBody.readAllBytes();
    auto result = co_await engine_.hostRequest(info_.kind,
        info_.binding.asPtr(),
        info_.tenantId,
        info_.readOnly,
        info_.database.asPtr(),
        info_.prefix.asPtr(),
        method,
        url,
        headers,
        kj::mv(body));
    if (result.status != AW_OK) {
      throw KJ_EXCEPTION(FAILED, "host fetch failed: ", result.message);
    }
    kj::HttpHeaders responseHeaders(headerTable_);
    for (size_t i = 0; i < result.headerNames.size(); ++i) {
      responseHeaders.add(result.headerNames[i].asPtr(), result.headerValues[i].asPtr());
    }
    auto out = response.send(static_cast<uint>(result.httpStatus), kj::StringPtr("OK"), responseHeaders,
        result.body.size());
    if (result.body.size() > 0) {
      co_await out->write(result.body.asPtr());
    }
    co_return;
  }

  kj::Promise<void> connect(kj::StringPtr host,
      const kj::HttpHeaders& headers,
      kj::AsyncIoStream& connection,
      ConnectResponse& response,
      kj::HttpConnectSettings settings) override {
    auto target = settings.useTls ? kj::str("tls://", host) : kj::str("tcp://", host);
    auto result = co_await engine_.hostRequest(AW_HOST_CONNECT,
        kj::StringPtr(""),
        uint64_t(0),
        false,
        kj::StringPtr(""),
        kj::StringPtr(""),
        kj::HttpMethod::CONNECT,
        target.asPtr(),
        headers,
        kj::heapArray<byte>(0));
    if (result.status != AW_OK || result.stream == nullptr) {
      throw KJ_EXCEPTION(FAILED, "host connect failed: ",
          result.message == nullptr ? kj::StringPtr("no stream") : result.message.asPtr());
    }
    auto remote = kj::heap<HostStream>(*result.stream);
    kj::HttpHeaders acceptHeaders(headerTable_);
    response.accept(200, kj::StringPtr("Connection Established"), acceptHeaders);
    co_await pumpHostStreamSeq(connection, *remote);
  }

  kj::Promise<void> prewarm(kj::StringPtr url) override {
    return kj::READY_NOW;
  }

  kj::Promise<ScheduledResult> runScheduled(kj::Date scheduledTime, kj::StringPtr cron) override {
    return KJ_EXCEPTION(UNIMPLEMENTED, "host channel cannot run scheduled events");
  }

  kj::Promise<AlarmResult> runAlarm(kj::Date scheduledTime, uint32_t retryCount) override {
    return KJ_EXCEPTION(UNIMPLEMENTED, "host channel cannot run alarms");
  }

  kj::Promise<CustomEvent::Result> customEvent(kj::Own<CustomEvent> event) override {
    return KJ_EXCEPTION(UNIMPLEMENTED, "host channel cannot run custom events");
  }

 private:
  Engine& engine_;
  kj::HttpHeaderTable& headerTable_;
  HostBindingInfo info_;
};

void hostCompleteThunk(void* ctx, const aw_host_result* result) {
  auto& state = *reinterpret_cast<HostCallState*>(ctx);
  if (state.engine != nullptr) {
    state.engine->completeHostCall(state.opId, result);
  }
}

}  // namespace

kj::Promise<HostResponse> Engine::hostFetch(kj::HttpMethod method,
    kj::StringPtr url,
    const kj::HttpHeaders& headers,
    kj::Array<byte> body) {
  return hostRequest(AW_HOST_FETCH, kj::StringPtr(""), 0, false, kj::StringPtr(""),
      kj::StringPtr(""), method, url, headers,
      kj::mv(body));
}

kj::Promise<HostResponse> Engine::hostRequest(aw_host_op_kind kind,
    kj::StringPtr binding,
    uint64_t tenantId,
    bool readOnly,
    kj::StringPtr database,
    kj::StringPtr prefix,
    kj::HttpMethod method,
    kj::StringPtr url,
    const kj::HttpHeaders& headers,
    kj::Array<byte> body) {
  aw_host_submit_fn submit = nullptr;
  if (hasHost_) {
    switch (kind) {
      case AW_HOST_FETCH:
        submit = host_.fetch;
        break;
      case AW_HOST_CONNECT:
        submit = host_.connect;
        break;
      case AW_HOST_SQL:
        submit = host_.sql;
        break;
      case AW_HOST_SQL_BEGIN:
        submit = host_.sql_begin;
        break;
      case AW_HOST_OBJ:
        submit = host_.obj;
        break;
      case AW_HOST_EMAIL_SEND:
        submit = host_.email_send;
        break;
      case AW_HOST_EMAIL_READ:
        submit = host_.email_read;
        break;
      default:
        submit = nullptr;
        break;
    }
  }
  if (submit == nullptr) {
    return KJ_EXCEPTION(FAILED, "anydb workerd host callback is not configured");
  }

  auto state = std::make_unique<HostCallState>();
  state->engine = this;
  state->opId = nextHostOpId_++;
  state->method = httpMethodName(method);
  state->url = kj::str(url);
  state->binding = kj::str(binding);
  state->database = kj::str(database);
  state->prefix = kj::str(prefix);
  headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    state->headerNames.add(kj::str(name));
    state->headerValues.add(kj::str(value));
  });
  state->headerArray = kj::heapArray<aw_header>(state->headerNames.size());
  for (size_t i = 0; i < state->headerNames.size(); ++i) {
    state->headerArray[i].name = state->headerNames[i].cStr();
    state->headerArray[i].value = state->headerValues[i].cStr();
  }
  state->body = kj::mv(body);
  state->request.method = state->method.cStr();
  state->request.url = state->url.cStr();
  state->request.headers = state->headerArray.size() == 0 ? nullptr : state->headerArray.begin();
  state->request.header_count = state->headerArray.size();
  state->request.body = state->body.size() == 0 ? nullptr : state->body.begin();
  state->request.body_len = state->body.size();
  state->op.kind = kind;
  state->op.binding = state->binding.cStr();
  state->op.database = state->database.cStr();
  state->op.prefix = state->prefix.cStr();
  state->op.tenant_id = tenantId;
  state->op.read_only = readOnly ? 1 : 0;
  state->op.request = &state->request;

  auto paf = kj::newPromiseAndFulfiller<HostResponse>();
  state->fulfiller = kj::mv(paf.fulfiller);
  auto* raw = state.release();
  uint64_t opId = raw->opId;
  hostCalls_.add(raw);
  int32_t accepted = submit(host_.user_data, opId, &raw->op, &hostCompleteThunk, raw);
  if (accepted != AW_OK) {
    delete detachHostCall(opId);
    return KJ_EXCEPTION(FAILED, "host rejected operation");
  }
  // Dropping the returned promise before completion cancels the host operation.
  return kj::mv(paf.promise).attach(kj::defer([this, opId]() {
    cancelHostCall(opId);
  }));
}

HostCallState* Engine::detachHostCall(uint64_t opId) {
  for (size_t i = 0; i < hostCalls_.size(); ++i) {
    if (hostCalls_[i]->opId == opId) {
      HostCallState* state = hostCalls_[i];
      if (i + 1 < hostCalls_.size()) {
        hostCalls_[i] = hostCalls_[hostCalls_.size() - 1];
      }
      hostCalls_.removeLast();
      return state;
    }
  }
  return nullptr;
}

void Engine::cancelHostCall(uint64_t opId) {
  HostCallState* state = detachHostCall(opId);
  if (state == nullptr) return;
  if (hasHost_ && host_.cancel != nullptr) {
    host_.cancel(host_.user_data, opId);
  }
  delete state;
}

void Engine::completeHostCall(uint64_t opId, const aw_host_result* result) {
  HostCallState* state = detachHostCall(opId);
  if (state == nullptr) return;

  HostResponse response;
  if (result == nullptr || result->status != AW_OK) {
    response.status = result == nullptr ? AW_ERR_HOST : result->status;
    response.message = result == nullptr || result->message == nullptr
        ? kj::str("host operation failed")
        : kj::str(result->message);
  } else {
    response.status = AW_OK;
    response.httpStatus = result->http_status;
    response.body = kj::heapArray<byte>(result->body_len);
    if (result->body_len > 0 && result->body != nullptr) {
      std::memcpy(response.body.begin(), result->body, result->body_len);
    }
    if (result->headers != nullptr) {
      for (size_t i = 0; i < result->header_count; ++i) {
        const auto& header = result->headers[i];
        if (header.name == nullptr || header.value == nullptr) continue;
        response.headerNames.add(kj::str(header.name));
        response.headerValues.add(kj::str(header.value));
      }
    }
    response.stream = result->stream;
  }
  if (state->fulfiller->isWaiting()) {
    state->fulfiller->fulfill(kj::mv(response));
  }
  delete state;
}

kj::Own<WorkerInterface> IoChannelFactoryImpl::startSubrequest(
    uint channel, SubrequestMetadata metadata) {
  if (channel == 0) {
    return kj::heap<HostWorkerInterface>(engine_, engine_.headerTable());
  }
  size_t index = channel - 1;
  if (storage_ != nullptr && index < storage_->dbBindings.size()) {
    const auto& db = storage_->dbBindings[index];
    HostBindingInfo info;
    info.kind = AW_HOST_SQL;
    info.binding = kj::str(db.binding);
    info.tenantId = db.tenantId;
    info.readOnly = db.readOnly;
    info.database = kj::str(db.dbName);
    return kj::heap<HostWorkerInterface>(engine_, engine_.headerTable(), kj::mv(info));
  }
  if (storage_ != nullptr) {
    index -= storage_->dbBindings.size();
    if (index < storage_->bucketBindings.size()) {
      const auto& bucket = storage_->bucketBindings[index];
      HostBindingInfo info;
      info.kind = AW_HOST_OBJ;
      info.binding = kj::str(bucket.binding);
      info.tenantId = bucket.tenantId;
      info.readOnly = bucket.readOnly;
      info.prefix = kj::str(bucket.prefix);
      return kj::heap<HostWorkerInterface>(engine_, engine_.headerTable(), kj::mv(info));
    }
    index -= storage_->bucketBindings.size();
    if (index < storage_->emailBindings.size()) {
      const auto& email = storage_->emailBindings[index];
      HostBindingInfo info;
      info.kind = AW_HOST_EMAIL_SEND;
      info.binding = kj::str(email.binding);
      info.tenantId = email.tenantId;
      return kj::heap<HostWorkerInterface>(engine_, engine_.headerTable(), kj::mv(info));
    }
    index -= storage_->emailBindings.size();
    if (index == 0) {
      HostBindingInfo info;
      info.kind = AW_HOST_EMAIL_READ;
      return kj::heap<HostWorkerInterface>(engine_, engine_.headerTable(), kj::mv(info));
    }
  }
  return WorkerInterface::fromException(KJ_EXCEPTION(UNIMPLEMENTED,
      "anydb workerd subrequest channel is not wired yet", channel));
}

class FetchOperation final {
 public:
  FetchOperation(Engine& engine,
      aw_worker& worker,
      const aw_request& request,
      uint64_t callId,
      aw_call_done_fn done,
      void* userData)
      : engine_(engine),
        storage_(worker.handle.storage.addRef()),
        workerRef_(kj::atomicAddRef(*worker.handle.worker)),
        callId_(callId),
        done_(done),
        userData_(userData),
        url_(readString(request.url)),
        bodyData_(copyBody(request)),
        responseHeaders_(kj::heap<kj::HttpHeaders>(engine.headerTable())),
        waitUntilTasks_(engine.taskErrorHandler()) {
    engine_.callStarted();
    method_ = parseMethod(readString(request.method));
    if (request.headers != nullptr) {
      for (size_t i = 0; i < request.header_count; ++i) {
        const auto& header = request.headers[i];
        if (header.name == nullptr || header.value == nullptr) continue;
        responseHeaders_->add(kj::StringPtr(header.name), kj::StringPtr(header.value));
      }
    }
  }
  ~FetchOperation() noexcept(false) {
    if (pendingAccounted_) {
      engine_.callFinished();
    }
  }
  KJ_DISALLOW_COPY_AND_MOVE(FetchOperation);

  kj::Promise<void> start() {
    entrypoint_ =
        engine_.newEntrypoint(kj::atomicAddRef(*workerRef_), waitUntilTasks_, storage_.addRef());
    requestBody_ = kj::heap<MemoryInputStream>(kj::mv(bodyData_));
    return entrypoint_->request(method_, url_.asPtr(), *responseHeaders_, *requestBody_,
               response_)
        .then(
            [this]() {
              finishSuccess();
            },
            [this](kj::Exception&& exception) {
              finishError(kj::mv(exception));
            });
  }

 private:
  static kj::Array<byte> copyBody(const aw_request& request) {
    auto data = kj::heapArray<byte>(request.body_len);
    if (request.body_len > 0) {
      KJ_REQUIRE(request.body != nullptr, "request body is null");
      std::memcpy(data.begin(), request.body, request.body_len);
    }
    return data;
  }

  void finishSuccess() {
    if (finished_) return;
    finished_ = true;
    aw_call_result result{};
    result.status = AW_OK;
    result.http_status = static_cast<int32_t>(response_.statusCode);
    auto body = response_.body->content.asPtr();
    result.body = body.size() == 0 ? nullptr : body.begin();
    result.body_len = body.size();
    result.message = nullptr;
    fillHeaders(result);
    releasePending();
    if (done_ != nullptr) {
      done_(userData_, callId_, &result);
    }
  }

  void finishError(kj::Exception&& exception) {
    if (finished_) return;
    finished_ = true;
    errorMessage_ = compactMessage(exception.getDescription());
    aw_call_result result{};
    result.status = AW_ERR_RUNTIME;
    result.message = errorMessage_.cStr();
    releasePending();
    if (done_ != nullptr) {
      done_(userData_, callId_, &result);
    }
  }

  void fillHeaders(aw_call_result& result) {
    size_t count = response_.headerNames.size();
    if (count == 0) return;
    resultHeaders_ = kj::heapArray<aw_header>(count);
    for (size_t i = 0; i < count; ++i) {
      resultHeaders_[i].name = response_.headerNames[i].cStr();
      resultHeaders_[i].value = response_.headerValues[i].cStr();
    }
    result.headers = resultHeaders_.begin();
    result.header_count = count;
  }

  void releasePending() {
    if (pendingAccounted_) {
      pendingAccounted_ = false;
      engine_.callFinished();
    }
  }

  Engine& engine_;
  kj::Rc<BundleStorage> storage_;
  kj::Own<const Worker> workerRef_;
  uint64_t callId_;
  aw_call_done_fn done_;
  void* userData_;
  kj::String url_;
  kj::HttpMethod method_ = kj::HttpMethod::GET;
  kj::Array<byte> bodyData_;
  kj::Own<kj::HttpHeaders> responseHeaders_;
  CollectedResponse response_;
  kj::Own<MemoryInputStream> requestBody_;
  kj::TaskSet waitUntilTasks_;
  kj::Own<WorkerInterface> entrypoint_;
  kj::Array<aw_header> resultHeaders_;
  kj::String errorMessage_;
  bool finished_ = false;
  bool pendingAccounted_ = true;
};

class ScheduledOperation final {
 public:
  ScheduledOperation(Engine& engine,
      aw_worker& worker,
      const aw_scheduled_event* events,
      size_t eventCount,
      uint64_t callId,
      aw_call_done_fn done,
      void* userData)
      : engine_(engine),
        storage_(worker.handle.storage.addRef()),
        workerRef_(kj::atomicAddRef(*worker.handle.worker)),
        callId_(callId),
        done_(done),
        userData_(userData),
        events_(kj::heapArray<Event>(eventCount)),
        receipts_(kj::heapArray<aw_trigger_receipt>(eventCount)),
        receiptMessages_(kj::heapArray<kj::String>(eventCount)),
        waitUntilTasks_(engine.taskErrorHandler()) {
    engine_.callStarted();
    for (size_t i = 0; i < eventCount; ++i) {
      events_[i].scheduledTimeMs = events[i].scheduled_time_ms;
      events_[i].cron = readString(events[i].cron);
      receipts_[i] = aw_trigger_receipt{
        .index = i,
        .status = AW_ERR_RUNTIME,
        .event_outcome = 0,
        .scheduled_retry = 0,
        .reserved = {0, 0, 0},
        .message = nullptr,
      };
      receiptMessages_[i] = kj::str("");
    }
  }
  ScheduledOperation(Engine& engine,
      aw_worker& worker,
      const aw_trigger_event* events,
      size_t eventCount,
      uint64_t callId,
      aw_call_done_fn done,
      void* userData)
      : engine_(engine),
        storage_(worker.handle.storage.addRef()),
        workerRef_(kj::atomicAddRef(*worker.handle.worker)),
        callId_(callId),
        done_(done),
        userData_(userData),
        events_(kj::heapArray<Event>(eventCount)),
        receipts_(kj::heapArray<aw_trigger_receipt>(eventCount)),
        receiptMessages_(kj::heapArray<kj::String>(eventCount)),
        waitUntilTasks_(engine.taskErrorHandler()) {
    engine_.callStarted();
    for (size_t i = 0; i < eventCount; ++i) {
      events_[i].scheduledTimeMs = events[i].scheduled_time_ms;
      events_[i].cron = readString(events[i].cron);
      receipts_[i] = aw_trigger_receipt{
        .index = i,
        .status = AW_ERR_RUNTIME,
        .event_outcome = 0,
        .scheduled_retry = 0,
        .reserved = {0, 0, 0},
        .message = nullptr,
      };
      receiptMessages_[i] = kj::str("");
    }
  }
  KJ_DISALLOW_COPY_AND_MOVE(ScheduledOperation);

  kj::Promise<void> start() {
    return runEvent(0).then(
        [this]() {
          finishSuccess();
        },
        [this](kj::Exception&& exception) {
          finishError(kj::mv(exception));
        });
  }

 private:
  struct Event {
    int64_t scheduledTimeMs = 0;
    kj::String cron;
  };

  void recordReceipt(size_t index,
      int32_t status,
      int32_t outcome,
      bool retry,
      kj::Maybe<kj::String> message = kj::none) {
    auto& receipt = receipts_[index];
    receipt.status = status;
    receipt.event_outcome = outcome;
    receipt.scheduled_retry = retry ? 1 : 0;
    KJ_IF_SOME(text, message) {
      receiptMessages_[index] = kj::mv(text);
      receipt.message = receiptMessages_[index].cStr();
    } else {
      receiptMessages_[index] = kj::str("");
      receipt.message = nullptr;
    }
  }

  kj::Promise<void> runEvent(size_t index) {
    auto entrypoint = engine_.newEntrypoint(
        kj::atomicAddRef(*workerRef_), waitUntilTasks_, storage_.addRef());
    auto time = kj::UNIX_EPOCH + events_[index].scheduledTimeMs * kj::MILLISECONDS;
    return entrypoint
        ->runScheduled(time, events_[index].cron.asPtr())
        .then(
            [this, index](WorkerInterface::ScheduledResult result) -> kj::Promise<void> {
              int32_t outcome = static_cast<int32_t>(result.outcome);
              lastOutcome_ = outcome;
              lastRetry_ = result.retry ? 1 : 0;
              recordReceipt(index, AW_OK, outcome, result.retry);
              if (index + 1 < events_.size()) {
                return runEvent(index + 1);
              }
              return kj::READY_NOW;
            },
            [this, index](kj::Exception&& exception) -> kj::Promise<void> {
              recordReceipt(index, AW_ERR_RUNTIME, 0, false,
                  compactMessage(exception.getDescription()));
              if (index + 1 < events_.size()) {
                return runEvent(index + 1);
              }
              return kj::READY_NOW;
            })
        .attach(kj::mv(entrypoint));
  }

  void finishSuccess() {
    if (finished_) return;
    finished_ = true;
    aw_call_result result{};
    result.status = AW_OK;
    result.event_outcome = lastOutcome_;
    result.scheduled_retry = lastRetry_;
    result.receipts = receipts_.begin();
    result.receipt_count = receipts_.size();
    releasePending();
    if (done_ != nullptr) {
      done_(userData_, callId_, &result);
    }
  }

  void finishError(kj::Exception&& exception) {
    if (finished_) return;
    finished_ = true;
    errorMessage_ = compactMessage(exception.getDescription());
    aw_call_result result{};
    result.status = AW_ERR_RUNTIME;
    result.message = errorMessage_.cStr();
    releasePending();
    if (done_ != nullptr) {
      done_(userData_, callId_, &result);
    }
  }

  void releasePending() {
    if (pendingAccounted_) {
      pendingAccounted_ = false;
      engine_.callFinished();
    }
  }

  Engine& engine_;
  kj::Rc<BundleStorage> storage_;
  kj::Own<const Worker> workerRef_;
  uint64_t callId_;
  aw_call_done_fn done_;
  void* userData_;
  kj::Array<Event> events_;
  kj::Array<aw_trigger_receipt> receipts_;
  kj::Array<kj::String> receiptMessages_;
  kj::TaskSet waitUntilTasks_;
  kj::String errorMessage_;
  int32_t lastOutcome_ = 0;
  uint8_t lastRetry_ = 0;
  bool finished_ = false;
  bool pendingAccounted_ = true;
};

Engine::Engine(const aw_engine_config& config)
    : hasHost_(config.host != nullptr),
      host_(config.host == nullptr ? aw_host_vtable{} : *config.host),
      memoryBudget_(config.memory_budget_bytes),
      maxWorkers_(config.max_workers),
      port_(this, &Engine::wakeThunk),
      entropySource_(),
      byteStreamFactory_(),
      headerTableBuilder_(),
      headerIdBundle_(headerTableBuilder_),
      httpOverCapnpFactory_(byteStreamFactory_,
          capnp::HttpOverCapnpFactory::HeaderIdBundle(headerTableBuilder_),
          capnp::HttpOverCapnpFactory::LEVEL_2),
      threadContext_(port_.timer(),
          entropySource_,
          headerIdBundle_,
          httpOverCapnpFactory_,
          byteStreamFactory_),
      headerTable_(headerTableBuilder_.build()),
      memoryCacheProvider_(),
      v8System_(processV8System()),
      isolateGroup_(jsg::newIsolateGroup()),
      pythonConfig_{.createSnapshot = false, .createBaselineSnapshot = false},
      emailExtArena_(),
      emailExtensions_(buildEmailExtensions(emailExtArena_)),
      timerChannel_(port_.timer()),
      errorHandler_(),
      tasks_(kj::heap<kj::TaskSet>(errorHandler_)) {}

Engine::~Engine() noexcept(false) {
  // Cancel pending KJ tasks while the loop, timer and thread context are still alive.
  tasks_ = nullptr;
  workers_.clear();
  // Stop any host operation whose awaiting promise outlived the task set.
  while (!hostCalls_.empty()) {
    cancelHostCall(hostCalls_[0]->opId);
  }
}

void Engine::evictSlotAt(size_t index) {
  auto slot = kj::mv(workers_[index]);
  if (index + 1 < workers_.size()) {
    workers_[index] = kj::mv(workers_[workers_.size() - 1]);
  }
  workers_.removeLast();
  memoryUsed_ -= slot.worker->handle.storage->accountedBytes();
  ++evictions_;
}

void Engine::evictForBudget() {
  if (memoryBudget_ == 0) return;
  while (memoryUsed_ > memoryBudget_ && workers_.size() > 0) {
    size_t victim = 0;
    for (size_t i = 1; i < workers_.size(); ++i) {
      if (workers_[i].lastUsed < workers_[victim].lastUsed) {
        victim = i;
      }
    }
    evictSlotAt(victim);
  }
}

aw_status Engine::preload(const aw_bundle& bundle, aw_worker** outWorker) {
  if (outWorker == nullptr) {
    setLastError(kj::str("out_worker is null"));
    return AW_ERR_INVALID;
  }
  *outWorker = nullptr;
  clearLastError();
  if (bundle.modules == nullptr || bundle.module_count == 0 || bundle.entry_module == nullptr ||
      bundle.entry_module[0] == '\0') {
    setLastError(kj::str("bundle modules and entry_module are required"));
    return AW_ERR_INVALID;
  }
  for (size_t i = 0; i < bundle.module_count; ++i) {
    const auto& module = bundle.modules[i];
    if (module.name == nullptr || module.name[0] == '\0') {
      setLastError(kj::str("module name is required"));
      return AW_ERR_INVALID;
    }
    if (module.kind < AW_MODULE_ESM || module.kind > AW_MODULE_JSON) {
      setLastError(kj::str("unsupported module kind"));
      return AW_ERR_INVALID;
    }
    if (module.body_len > 0 && module.body == nullptr) {
      setLastError(kj::str("module body is null"));
      return AW_ERR_INVALID;
    }
  }
  for (size_t i = 0; i < workers_.size(); ++i) {
    auto& slot = workers_[i];
    if (slot.worker->handle.storage->matches(bundle)) {
      slot.lastUsed = ++lastUsed_;
      ++preloadHits_;
      *outWorker = slot.worker.get();
      return AW_OK;
    }
  }
  aw_status status = AW_OK;
  auto worker = compileWorker(bundle, status);
  if (worker.get() == nullptr) {
    return status == AW_OK ? AW_ERR_RUNTIME : status;
  }
  if (maxWorkers_ > 0 && workers_.size() >= maxWorkers_) {
    evictSlotAt(0);
  }
  if (memoryBudget_ > 0) {
    while (memoryUsed_ + worker->handle.storage->accountedBytes() > memoryBudget_ &&
        workers_.size() > 0) {
      evictSlotAt(0);
    }
    // An oversized but legal bundle is returned transiently; the embedding layer runs it
    // once and calls aw_engine_evict immediately instead of treating it as invalid.
  }
  *outWorker = worker.get();
  workers_.add(WorkerSlot{kj::mv(worker), ++lastUsed_});
  memoryUsed_ += workers_[workers_.size() - 1].worker->handle.storage->accountedBytes();
  return AW_OK;
}

kj::Own<aw_worker> Engine::compileWorker(const aw_bundle& bundle, aw_status& status) {
  kj::Own<aw_worker> result;
  KJ_IF_SOME(exception, kj::runCatchingExceptions([&]() {
    auto storage = kj::rc<BundleStorage>(bundle);
    ErrorReporterImpl reporter;

    capnp::MallocMessageBuilder flagsArena;
    auto flagsBuilder = flagsArena.initRoot<CompatibilityFlags>();
    try {
      compileCompatibilityFlags(storage->compatDate,
          storage->compatFlags.asPtr(),
          flagsBuilder,
          reporter,
          false,
          CompatibilityDateValidation::CODE_VERSION,
          nullptr,
          MainModuleIsPython::NO);
    } catch (...) {
      // Report the JSG or KJ exception through the normal path below.
      throw;
    }
    if (reporter.hasErrors()) {
      status = AW_ERR_COMPILE;
      setLastError(kj::str("compile error: ", reporter.message()));
      return;
    }
    auto flags = flagsBuilder.asReader();

    const auto& source = *storage->source;
    auto workerFs = newWorkerFileSystem(
        kj::heap<FsMap>(), getBundleDirectory(source));
    kj::Maybe<kj::Arc<jsg::modules::ModuleRegistry>> newModuleRegistry;
    if (isNewModuleRegistryEnabled(flags)) {
      newModuleRegistry = server::WorkerdApi::newWorkerdModuleRegistry(
          source.variant.tryGet<Worker::Script::ModulesSource>(),
          flags,
          pythonConfig_,
          workerFs->getBundleRoot(),
          emailExtensions_,
          kj::none,
          api::pyodide::ArtifactBundler::makeDisabledBundler());
    }

    auto isolateLimit = kj::refcounted<IsolateLimitEnforcerImpl>();
    auto api = kj::heap<server::WorkerdApi>(v8System_,
        flags,
        emailExtensions_,
        isolateLimit->getCreateParams(),
        isolateGroup_,
        kj::atomicRefcounted<JsgIsolateObserver>(),
        memoryCacheProvider_,
        pythonConfig_);
    auto isolate = kj::atomicRefcounted<Worker::Isolate>(kj::mv(api),
        kj::atomicRefcounted<IsolateObserver>(),
        kWorkerScriptId,
        kj::mv(isolateLimit),
        Worker::Isolate::InspectorPolicy::DISALLOW);
    auto script = isolate->newScript(kWorkerScriptId,
        source,
        IsolateObserver::StartType::COLD,
        SpanParent(nullptr),
        kj::mv(workerFs),
        kj::Maybe<Worker::ValidationErrorReporter&>(reporter),
        kj::none,
        kj::mv(newModuleRegistry));
    if (reporter.hasErrors()) {
      status = AW_ERR_COMPILE;
      setLastError(kj::str("compile error: ", reporter.message()));
      return;
    }
    auto worker = kj::atomicRefcounted<Worker>(kj::mv(script),
        kj::atomicRefcounted<WorkerObserver>(),
        [storage = storage.addRef()](jsg::Lock& js,
            const Worker::Api& api,
            v8::Local<v8::Object> target,
            v8::Local<v8::Object> ctxExports) {
          auto setString = [&](kj::StringPtr name, kj::StringPtr value) {
            auto handle = v8::String::NewFromUtf8(js.v8Isolate, value.cStr(),
                v8::NewStringType::kNormal, static_cast<int>(value.size()));
            KJ_REQUIRE(!handle.IsEmpty(), "failed to allocate env var string");
            js.v8Set(target, name, handle.ToLocalChecked());
          };
          for (auto& env : storage->envVars) {
            setString(env.name.asPtr(), env.value.asPtr());
          }
          auto addD1 = [&](kj::StringPtr name, uint channel) {
            auto stub = api::newServiceStub(js,
                api::ServiceTarget(channel,
                    api::ServiceTarget::RequiresHostAndProtocol::YES));
            auto env = js.obj();
            env.set(js, "fetcher", stub.getHandle(js));
            auto moduleNs = KJ_REQUIRE_NONNULL(
                js.resolveInternalModule("cloudflare-internal:d1-api"),
                "cloudflare-internal:d1-api internal module is unavailable");
            auto entry = moduleNs.get(js, "default");
            auto fn = KJ_REQUIRE_NONNULL(entry.tryCast<jsg::JsFunction>(),
                "cloudflare-internal:d1-api default export is not a function");
            auto instance = fn.callNoReceiver(js, env);
            js.v8Set(target, name, instance);
          };
          size_t channel = 1;
          for (auto& db : storage->dbBindings) {
            addD1(db.binding.asPtr(), channel++);
          }
          for (auto& bucket : storage->bucketBindings) {
            const auto& handler = KJ_REQUIRE_NONNULL(
                js.tryGetTypeHandler<jsg::Ref<api::public_beta::R2Bucket>>(),
                "R2Bucket type handler is not registered");
            auto r2 = js.alloc<api::public_beta::R2Bucket>(
                api.getFeatureFlags(), static_cast<uint>(channel++));
            auto wrapped = handler.wrap(js, kj::mv(r2));
            js.v8Set(target, bucket.binding.asPtr(), wrapped);
          }
          for (auto& email : storage->emailBindings) {
            auto stub = api::newServiceStub(js,
                api::ServiceTarget(channel++,
                    api::ServiceTarget::RequiresHostAndProtocol::YES));
            js.v8Set(target, email.binding.asPtr(), stub.getHandle(js));
          }
          auto rawStub = api::newServiceStub(js,
              api::ServiceTarget(channel++,
                  api::ServiceTarget::RequiresHostAndProtocol::YES));
          js.v8Set(target, "__anydb_email_raw__"_kj, rawStub.getHandle(js));
        },
        IsolateObserver::StartType::COLD,
        SpanParent(nullptr),
        Worker::LockType(Worker::Lock::TakeSynchronously(kj::none)),
        kj::Maybe<Worker::ValidationErrorReporter&>(reporter),
        kj::none);
    if (reporter.hasErrors()) {
      status = AW_ERR_COMPILE;
      setLastError(kj::str("compile error: ", reporter.message()));
      return;
    }
    result = kj::heap<aw_worker>(kj::mv(storage), kj::mv(worker));
  })) {
    status = AW_ERR_RUNTIME;
    setLastError(compactMessage(exception.getDescription()));
    return kj::Own<aw_worker>();
  }
  if (result.get() == nullptr && status == AW_OK) {
    status = AW_ERR_RUNTIME;
    setLastError(kj::str("worker construction failed"));
  }
  return result;
}

kj::Own<WorkerInterface> Engine::newEntrypoint(
    kj::Own<const Worker> worker, kj::TaskSet& tasks, kj::Rc<BundleStorage> storage) {
  kj::Rc<IoChannelFactory> factory =
      kj::rc<IoChannelFactoryImpl>(*this, timerChannel_, *storage);
  return newWorkerEntrypoint(threadContext_,
      kj::mv(worker),
      kj::none,
      Frankenvalue(),
      kj::none,
      kj::heap<LimitEnforcerImpl>(),
      kj::Own<void>(),
      kj::mv(factory),
      kj::refcounted<RequestObserverImpl>(),
      tasks,
      false,
      kj::none,
      kj::none,
      kj::none);
}

aw_status Engine::evict(aw_worker* worker) {
  if (worker == nullptr) return AW_ERR_INVALID;
  for (size_t i = 0; i < workers_.size(); ++i) {
    if (workers_[i].worker.get() == worker) {
      evictSlotAt(i);
      return AW_OK;
    }
  }
  return AW_ERR_NOT_FOUND;
}

aw_status Engine::startFetch(aw_worker* worker,
    const aw_request& request,
    uint64_t callId,
    aw_call_done_fn done,
    void* userData) {
  if (worker == nullptr || request.url == nullptr) return AW_ERR_INVALID;
  auto operation = kj::heap<FetchOperation>(*this, *worker, request, callId, done, userData);
  auto task = operation->start();
  tasks_->add(kj::mv(task).attach(kj::mv(operation)));
  return AW_OK;
}

aw_status Engine::startEmail(aw_worker* worker,
    const aw_email_event& event,
    uint64_t callId,
    aw_call_done_fn done,
    void* userData) {
  if (worker == nullptr || event.from == nullptr || event.to == nullptr ||
      event.object_key == nullptr) {
    return AW_ERR_INVALID;
  }
  std::string body = "{\"tenant_id\":";
  body += std::to_string(event.tenant_id);
  body += ",\"message_id\":" + std::to_string(event.message_id);
  body += ",\"account_id\":" + std::to_string(event.account_id);
  body += ",\"from\":" + std::string(jsonQuote(readString(event.from)).cStr());
  body += ",\"to\":" + std::string(jsonQuote(readString(event.to)).cStr());
  body += ",\"object_key\":" + std::string(jsonQuote(readString(event.object_key)).cStr());
  body += ",\"raw_size\":" + std::to_string(event.raw_size);
  body += ",\"trace_id\":" + std::to_string(event.trace_id);
  body += ",\"hop_depth\":" + std::to_string(static_cast<uint32_t>(event.hop_depth));
  body += ",\"can_be_forwarded\":" + std::string(event.can_be_forwarded != 0 ? "true" : "false");
  body += ",\"headers\":[";
  for (size_t i = 0; i < event.header_count; ++i) {
    if (i > 0) body += ",";
    const auto& header = event.headers[i];
    if (header.name == nullptr || header.value == nullptr) continue;
    body += "{\"name\":" + std::string(jsonQuote(readString(header.name)).cStr());
    body += ",\"val\":" + std::string(jsonQuote(readString(header.value)).cStr()) + "}";
  }
  body += "]}";
  kj::String bodyString = kj::str(body.c_str());
  kj::String url = kj::str("https://anydb.internal/email");
  aw_header headerArray[2] = {
    aw_header{.name = "x-anydb-email", .value = "1"},
    aw_header{.name = "content-type", .value = "application/json"},
  };
  aw_request request{};
  request.method = "POST";
  request.url = url.cStr();
  request.headers = headerArray;
  request.header_count = 2;
  request.body = reinterpret_cast<const uint8_t*>(bodyString.cStr());
  request.body_len = bodyString.size();
  return startFetch(worker, request, callId, done, userData);
}

aw_status Engine::startScheduled(aw_worker* worker,
    const aw_scheduled_event& event,
    uint64_t callId,
    aw_call_done_fn done,
    void* userData) {
  if (worker == nullptr) return AW_ERR_INVALID;
  auto operation = kj::heap<ScheduledOperation>(
      *this, *worker, &event, 1, callId, done, userData);
  auto task = operation->start();
  tasks_->add(kj::mv(task).attach(kj::mv(operation)));
  return AW_OK;
}

aw_status Engine::startTriggerBatch(aw_worker* worker,
    const aw_trigger_event* events,
    size_t eventCount,
    uint64_t callId,
    aw_call_done_fn done,
    void* userData) {
  if (worker == nullptr || events == nullptr || eventCount == 0) return AW_ERR_INVALID;
  auto operation = kj::heap<ScheduledOperation>(
      *this, *worker, events, eventCount, callId, done, userData);
  auto task = operation->start();
  tasks_->add(kj::mv(task).attach(kj::mv(operation)));
  return AW_OK;
}

uint32_t Engine::pump() {
  return port_.pump();
}

uint64_t Engine::nextTimerNanos() const {
  return port_.nextTimerNanos();
}

void Engine::wake() {
  port_.wake();
}

void Engine::stats(aw_engine_stats_data* out) const {
  if (out == nullptr) return;
  *out = aw_engine_stats_data{
    .memory_budget_bytes = memoryBudget_,
    .memory_used_bytes = memoryUsed_,
    .preload_hits = preloadHits_,
    .evictions = evictions_,
    .pending_calls = pendingCalls_,
    .live_workers = workers_.size(),
    .reserved = 0,
  };
}

}  // namespace anydb_workerd

struct aw_engine {
  explicit aw_engine(const aw_engine_config& config): impl(config) {}

  anydb_workerd::Engine impl;
};

extern "C" {

aw_status aw_engine_new(const aw_engine_config* config, aw_engine** out_engine) {
  if (out_engine == nullptr) return AW_ERR_INVALID;
  *out_engine = nullptr;
  aw_engine_config cfg{};
  if (config != nullptr) {
    cfg = *config;
  }
  try {
    *out_engine = new aw_engine(cfg);
    return AW_OK;
  } catch (const std::bad_alloc&) {
    return AW_ERR_NOMEM;
  } catch (...) {
    return AW_ERR_RUNTIME;
  }
}

void aw_engine_free(aw_engine* engine) {
  if (engine == nullptr) return;
  try {
    delete engine;
  } catch (...) {
    // C ABI boundary: never let destructor exceptions escape.
  }
}

const char* aw_engine_last_error(const aw_engine* engine) {
  if (engine == nullptr) return "";
  return engine->impl.lastError().cStr();
}

const aw_host_vtable* aw_engine_host(const aw_engine* engine) {
  if (engine == nullptr) return nullptr;
  return engine->impl.hostVtable();
}

void aw_engine_set_mem_budget(aw_engine* engine, uint64_t bytes) {
  if (engine == nullptr) return;
  engine->impl.setMemoryBudget(bytes);
}

uint64_t aw_engine_memory_budget(const aw_engine* engine) {
  if (engine == nullptr) return 0;
  return engine->impl.memoryBudget();
}

aw_status aw_engine_stats(const aw_engine* engine, aw_engine_stats_data* out_stats) {
  if (engine == nullptr || out_stats == nullptr) return AW_ERR_INVALID;
  engine->impl.stats(out_stats);
  return AW_OK;
}

uint64_t aw_engine_pending_calls(const aw_engine* engine) {
  if (engine == nullptr) return 0;
  return engine->impl.pendingCalls();
}

uint32_t aw_engine_pump(aw_engine* engine) {
  if (engine == nullptr) return 0;
  try {
    return engine->impl.pump();
  } catch (kj::Exception& e) {
    engine->impl.setLastError(anydb_workerd::compactMessage(e.getDescription()));
    return 0;
  } catch (...) {
    engine->impl.setLastError(kj::str("pump failed"));
    return 0;
  }
}

uint64_t aw_engine_next_timer_ns(const aw_engine* engine) {
  if (engine == nullptr) return std::numeric_limits<uint64_t>::max();
  return engine->impl.nextTimerNanos();
}

void aw_engine_wake(aw_engine* engine) {
  if (engine == nullptr) return;
  engine->impl.wake();
}

aw_status aw_engine_preload(
    aw_engine* engine, const aw_bundle* bundle, aw_worker** out_worker) {
  if (engine == nullptr || bundle == nullptr || out_worker == nullptr) return AW_ERR_INVALID;
  try {
    return engine->impl.preload(*bundle, out_worker);
  } catch (kj::Exception& e) {
    engine->impl.setLastError(anydb_workerd::compactMessage(e.getDescription()));
    return AW_ERR_RUNTIME;
  } catch (...) {
    engine->impl.setLastError(kj::str("preload failed"));
    return AW_ERR_RUNTIME;
  }
}

aw_status aw_engine_evict(aw_engine* engine, aw_worker* worker) {
  if (engine == nullptr || worker == nullptr) return AW_ERR_INVALID;
  try {
    return engine->impl.evict(worker);
  } catch (kj::Exception& e) {
    engine->impl.setLastError(anydb_workerd::compactMessage(e.getDescription()));
    return AW_ERR_RUNTIME;
  } catch (...) {
    engine->impl.setLastError(kj::str("evict failed"));
    return AW_ERR_RUNTIME;
  }
}

aw_status aw_engine_call_fetch(aw_engine* engine,
    aw_worker* worker,
    const aw_request* request,
    uint64_t call_id,
    aw_call_done_fn done,
    void* user_data) {
  if (engine == nullptr || worker == nullptr || request == nullptr) return AW_ERR_INVALID;
  try {
    return engine->impl.startFetch(worker, *request, call_id, done, user_data);
  } catch (kj::Exception& e) {
    engine->impl.setLastError(anydb_workerd::compactMessage(e.getDescription()));
    return AW_ERR_RUNTIME;
  } catch (...) {
    engine->impl.setLastError(kj::str("fetch start failed"));
    return AW_ERR_RUNTIME;
  }
}

aw_status aw_engine_call_scheduled(aw_engine* engine,
    aw_worker* worker,
    const aw_scheduled_event* event,
    uint64_t call_id,
    aw_call_done_fn done,
    void* user_data) {
  if (engine == nullptr || worker == nullptr || event == nullptr) return AW_ERR_INVALID;
  try {
    return engine->impl.startScheduled(worker, *event, call_id, done, user_data);
  } catch (kj::Exception& e) {
    engine->impl.setLastError(anydb_workerd::compactMessage(e.getDescription()));
    return AW_ERR_RUNTIME;
  } catch (...) {
    engine->impl.setLastError(kj::str("scheduled start failed"));
    return AW_ERR_RUNTIME;
  }
}

aw_status aw_engine_call_trigger_batch(aw_engine* engine,
    aw_worker* worker,
    const aw_trigger_event* events,
    size_t event_count,
    uint64_t call_id,
    aw_call_done_fn done,
    void* user_data) {
  if (engine == nullptr || worker == nullptr) return AW_ERR_INVALID;
  try {
    return engine->impl.startTriggerBatch(
        worker, events, event_count, call_id, done, user_data);
  } catch (kj::Exception& e) {
    engine->impl.setLastError(anydb_workerd::compactMessage(e.getDescription()));
    return AW_ERR_RUNTIME;
  } catch (...) {
    engine->impl.setLastError(kj::str("trigger batch start failed"));
    return AW_ERR_RUNTIME;
  }
}

aw_status aw_engine_call_email(aw_engine* engine,
    aw_worker* worker,
    const aw_email_event* event,
    uint64_t call_id,
    aw_call_done_fn done,
    void* user_data) {
  if (engine == nullptr || worker == nullptr || event == nullptr) return AW_ERR_INVALID;
  try {
    return engine->impl.startEmail(worker, *event, call_id, done, user_data);
  } catch (kj::Exception& e) {
    engine->impl.setLastError(anydb_workerd::compactMessage(e.getDescription()));
    return AW_ERR_RUNTIME;
  } catch (...) {
    engine->impl.setLastError(kj::str("email start failed"));
    return AW_ERR_RUNTIME;
  }
}

}  // extern "C"
