#include "hio_event_port.h"

#include <kj/debug.h>

#include <cstdint>
#include <limits>
#include <mutex>
#include <vector>

namespace anydb_workerd {

class HioEventPort::SharedState final: public kj::EventPort {
 public:
  SharedState()
      : clock_(kj::systemPreciseMonotonicClock()),
        loop_(*this),
        waitScope_(loop_) {
    // WaitScope::poll() is the only drive point used by the host. Disable the busy-poll
    // mechanism that would otherwise call poll() between turns.
    waitScope_.setBusyPollInterval(0);
  }

  ~SharedState() noexcept(false) {
    // Destruction order matters: waitScope_ first, then loop_.
  }

  KJ_DISALLOW_COPY_AND_MOVE(SharedState);

  static std::shared_ptr<SharedState> acquire(HioEventPort* port) {
    thread_local std::weak_ptr<SharedState> tlsState;
    auto state = tlsState.lock();
    if (!state) {
      state = std::make_shared<SharedState>();
      tlsState = state;
    }
    state->attach(port);
    return state;
  }

  void attach(HioEventPort* port) {
    threadPorts_.push_back(port);
    std::lock_guard<std::mutex> lock(wakeMu_);
    wakePorts_.push_back(port);
  }

  void detach(HioEventPort* port) {
    for (size_t i = 0; i < threadPorts_.size(); ++i) {
      if (threadPorts_[i] == port) {
        threadPorts_[i] = threadPorts_.back();
        threadPorts_.pop_back();
        break;
      }
    }
    std::lock_guard<std::mutex> lock(wakeMu_);
    for (size_t i = 0; i < wakePorts_.size(); ++i) {
      if (wakePorts_[i] == port) {
        wakePorts_[i] = wakePorts_.back();
        wakePorts_.pop_back();
        break;
      }
    }
  }

  void markWoken() const {
    woken_.store(true, std::memory_order_release);
  }

  bool wait() override {
    KJ_FAIL_REQUIRE(
        "workerd KJ loop must be driven by the host hio pump, blocking wait() is disabled");
  }

  bool poll() override {
    // Let timers that became due during a pass fire before KJ considers the queue empty.
    advanceAllTimers(clock_.now());
    return woken_.exchange(false, std::memory_order_acq_rel);
  }

  void wake() const override {
    markWoken();
    std::lock_guard<std::mutex> lock(wakeMu_);
    for (HioEventPort* port : wakePorts_) {
      port->notifyWake();
    }
  }

  void setRunnable(bool runnable) override {
    // KJ only calls this around wait(), which is disabled. Kept as a no-op so that a single
    // wake source remains the host callback.
    (void)runnable;
  }

  uint32_t pump() {
    uint32_t total = 0;
    // WaitScope::poll() drains queued KJ events and reports how many it handled. A promise chain
    // may enqueue another pass, so keep turning until idle or until the host deserves a turn.
    for (uint32_t pass = 0; pass < 64; ++pass) {
      advanceAllTimers(clock_.now());
      uint32_t count = waitScope_.poll();
      total += count;
      if (count == 0) {
        break;
      }
    }
    advanceAllTimers(clock_.now());
    return total;
  }

  kj::EventLoop& loop() {
    return loop_;
  }

  kj::WaitScope& waitScope() {
    return waitScope_;
  }

 private:
  void advanceAllTimers(kj::TimePoint now) {
    // threadPorts_ is mutated only on the event loop thread.
    for (HioEventPort* port : threadPorts_) {
      port->timer_.advanceTo(now);
    }
  }

  const kj::MonotonicClock& clock_;
  kj::EventLoop loop_;
  kj::WaitScope waitScope_;

  std::vector<HioEventPort*> threadPorts_;
  mutable std::mutex wakeMu_;
  std::vector<HioEventPort*> wakePorts_;
  mutable std::atomic<bool> woken_{false};
};

HioEventPort::HioEventPort(void* user_data, WakeFn wake_fn)
    : user_data_(user_data),
      wake_fn_(wake_fn),
      clock_(kj::systemPreciseMonotonicClock()),
      timer_(clock_.now()),
      shared_(SharedState::acquire(this)) {}

HioEventPort::~HioEventPort() noexcept(false) {
  shared_->detach(this);
}

void HioEventPort::notifyWake() const {
  if (!woken_.exchange(true, std::memory_order_acq_rel)) {
    if (wake_fn_ != nullptr) {
      wake_fn_(user_data_);
    }
  }
}

void HioEventPort::wake() const {
  shared_->markWoken();
  notifyWake();
}

kj::EventLoop& HioEventPort::loop() {
  return shared_->loop();
}

kj::WaitScope& HioEventPort::waitScope() {
  return shared_->waitScope();
}

uint32_t HioEventPort::pump() {
  woken_.store(false, std::memory_order_release);
  return shared_->pump();
}

uint64_t HioEventPort::nextTimerNanos() const {
  KJ_IF_SOME(timeoutNs,
      timer_.timeoutToNextEvent(clock_.now(), kj::NANOSECONDS, kj::maxValue)) {
    return timeoutNs;
  }
  return std::numeric_limits<uint64_t>::max();
}

}  // namespace anydb_workerd
