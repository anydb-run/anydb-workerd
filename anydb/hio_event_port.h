#pragma once

#include <kj/async.h>
#include <kj/time.h>
#include <kj/timer.h>

#include <atomic>

namespace anydb_workerd {

// Host event loop ownership inversion for KJ.
//
// The host (hio) owns the thread and the sleep. KJ never blocks in wait(); the host invokes
// pump() whenever it wakes or its timer expires. wake() may be called from any thread and
// forwards a single coalesced notification to the host through the wake callback.
class HioEventPort final: public kj::EventPort {
 public:
  using WakeFn = void(*)(void*);

  HioEventPort(void* user_data, WakeFn wake_fn);
  ~HioEventPort() noexcept(false);
  KJ_DISALLOW_COPY_AND_MOVE(HioEventPort);

  bool wait() override;
  bool poll() override;
  void wake() const override;
  void setRunnable(bool runnable) override;

  kj::EventLoop& loop() {
    return *loop_;
  }
  kj::WaitScope& waitScope() {
    return *wait_scope_;
  }
  kj::Timer& timer() {
    return timer_;
  }

  // Advance the KJ timer to the current monotonic time and turn queued events.
  // Returns the number of events handled by the first pass or zero when idle.
  uint32_t pump();

  // Nanoseconds until the earliest KJ timer deadline, or UINT64_MAX when no timer is armed.
  uint64_t nextTimerNanos() const;

 private:
  void* user_data_;
  WakeFn wake_fn_;

  const kj::MonotonicClock& clock_;
  mutable kj::TimerImpl timer_;
  kj::Own<kj::EventLoop> loop_;
  kj::Own<kj::WaitScope> wait_scope_;

  mutable std::atomic<bool> woken_{false};
};

}  // namespace anydb_workerd
