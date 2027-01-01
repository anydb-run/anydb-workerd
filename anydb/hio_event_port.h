#pragma once

#include <kj/async.h>
#include <kj/time.h>
#include <kj/timer.h>

#include <atomic>
#include <memory>

namespace anydb_workerd {

// Host event loop ownership inversion for KJ.
//
// The host (hio) owns the thread and the sleep. KJ never blocks in wait(); the host invokes
// pump() whenever it wakes or its timer expires. wake() may be called from any thread and
// forwards a single coalesced notification to the host through the wake callback. Multiple
// engines constructed on the same OS thread share one thread-local KJ EventLoop and WaitScope
// while keeping per-engine timers and wake callbacks isolated.
class HioEventPort final {
 public:
  using WakeFn = void(*)(void*);

  HioEventPort(void* user_data, WakeFn wake_fn);
  ~HioEventPort() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(HioEventPort);

  void wake() const;

  kj::EventLoop& loop();
  kj::WaitScope& waitScope();
  kj::Timer& timer() {
    return timer_;
  }

  // Advance active KJ timers on this thread to the current monotonic time and turn queued events.
  // Returns the number of events handled by the first pass or zero when idle.
  uint32_t pump();

  // Nanoseconds until the earliest KJ timer deadline, or UINT64_MAX when no timer is armed.
  uint64_t nextTimerNanos() const;

 private:
  class SharedState;

  void notifyWake() const;

  void* user_data_;
  WakeFn wake_fn_;

  const kj::MonotonicClock& clock_;
  mutable kj::TimerImpl timer_;
  std::shared_ptr<SharedState> shared_;

  mutable std::atomic<bool> woken_{false};
};

}  // namespace anydb_workerd
