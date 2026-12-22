#include "hio_event_port.h"

#include <kj/debug.h>

#include <cstdint>
#include <limits>

namespace anydb_workerd {

HioEventPort::HioEventPort(void* user_data, WakeFn wake_fn)
    : user_data_(user_data),
      wake_fn_(wake_fn),
      clock_(kj::systemPreciseMonotonicClock()),
      timer_(clock_.now()),
      loop_(kj::heap<kj::EventLoop>(*this)),
      wait_scope_(kj::heap<kj::WaitScope>(*loop_)) {
  // WaitScope::poll() is the only drive point used by the host. Disable the busy-poll
  // mechanism that would otherwise call poll() between turns.
  wait_scope_->setBusyPollInterval(0);
}

HioEventPort::~HioEventPort() noexcept(false) {
  // Destruction order matters: wait scope, then event loop, then timer.
}

bool HioEventPort::wait() {
  KJ_FAIL_REQUIRE(
      "workerd KJ loop must be driven by the host hio pump, blocking wait() is disabled");
}

bool HioEventPort::poll() {
  // Let timers that became due during a pass fire before KJ considers the queue empty.
  timer_.advanceTo(clock_.now());
  return woken_.exchange(false, std::memory_order_acq_rel);
}

void HioEventPort::wake() const {
  if (!woken_.exchange(true, std::memory_order_acq_rel)) {
    if (wake_fn_ != nullptr) {
      wake_fn_(user_data_);
    }
  }
}

void HioEventPort::setRunnable(bool runnable) {
  // KJ only calls this around wait(), which is disabled. Kept as a no-op so that a single
  // wake source remains the host callback.
  (void)runnable;
}

uint32_t HioEventPort::pump() {
  uint32_t total = 0;
  // WaitScope::poll() drains queued KJ events and reports how many it handled. A promise chain
  // may enqueue another pass, so keep turning until idle or until the host deserves a turn.
  for (uint32_t pass = 0; pass < 64; ++pass) {
    timer_.advanceTo(clock_.now());
    uint32_t count = wait_scope_->poll();
    total += count;
    if (count == 0) {
      break;
    }
  }
  timer_.advanceTo(clock_.now());
  return total;
}

uint64_t HioEventPort::nextTimerNanos() const {
  KJ_IF_SOME(timeoutNs,
      timer_.timeoutToNextEvent(clock_.now(), kj::NANOSECONDS, kj::maxValue)) {
    return timeoutNs;
  }
  return std::numeric_limits<uint64_t>::max();
}

}  // namespace anydb_workerd
