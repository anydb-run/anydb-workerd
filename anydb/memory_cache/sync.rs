use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use super::SharedValue;
use super::lock;

// Minimal single-permit async gate replacing tokio::sync::Mutex for fallback leadership.
pub(super) struct GateState {
    locked: bool,
    waiters: VecDeque<Waker>,
}

pub(super) struct AsyncGate {
    state: Mutex<GateState>,
}

pub(super) struct OwnedGateGuard {
    gate: Arc<AsyncGate>,
}

pub(super) struct GateLockFuture {
    gate: Arc<AsyncGate>,
}

impl AsyncGate {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(GateState {
                locked: false,
                waiters: VecDeque::new(),
            }),
        }
    }

    pub(super) fn try_lock_owned(self: &Arc<Self>) -> Result<OwnedGateGuard, ()> {
        let mut state = lock(&self.state);
        if state.locked {
            return Err(());
        }
        state.locked = true;
        Ok(OwnedGateGuard {
            gate: Arc::clone(self),
        })
    }

    pub(super) fn lock_owned(self: &Arc<Self>) -> GateLockFuture {
        GateLockFuture {
            gate: Arc::clone(self),
        }
    }

    pub(super) fn unlock(&self) {
        let waiters: Vec<Waker> = {
            let mut state = lock(&self.state);
            state.locked = false;
            state.waiters.drain(..).collect()
        };
        for waker in waiters {
            waker.wake();
        }
    }
}

impl Future for GateLockFuture {
    type Output = OwnedGateGuard;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        if let Ok(guard) = self.gate.try_lock_owned() {
            return Poll::Ready(guard);
        }
        let mut state = lock(&self.gate.state);
        if !state.locked {
            drop(state);
            return match self.gate.try_lock_owned() {
                Ok(guard) => Poll::Ready(guard),
                Err(()) => {
                    let mut state = lock(&self.gate.state);
                    state.waiters.push_back(context.waker().clone());
                    Poll::Pending
                }
            };
        }
        state.waiters.push_back(context.waker().clone());
        Poll::Pending
    }
}

impl Drop for OwnedGateGuard {
    fn drop(&mut self) {
        self.gate.unlock();
    }
}

// Minimal broadcast completion replacing tokio::sync::watch.
pub(super) struct CompletionState {
    value: Option<SharedValue>,
    waiters: VecDeque<Waker>,
}

pub(super) struct Completion {
    state: Mutex<CompletionState>,
}

pub(super) struct CompletionWait {
    completion: Arc<Completion>,
}

impl Completion {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(CompletionState {
                value: None,
                waiters: VecDeque::new(),
            }),
        }
    }

    pub(super) fn current(&self) -> Option<SharedValue> {
        lock(&self.state).value.clone()
    }

    pub(super) fn wait(self: &Arc<Self>) -> CompletionWait {
        CompletionWait {
            completion: Arc::clone(self),
        }
    }

    pub(super) fn publish(&self, value: SharedValue) -> Option<SharedValue> {
        let (previous, waiters) = {
            let mut state = lock(&self.state);
            let previous = state.value.replace(value);
            (previous, state.waiters.drain(..).collect::<Vec<Waker>>())
        };
        for waker in waiters {
            waker.wake();
        }
        previous
    }
}

impl Future for CompletionWait {
    type Output = SharedValue;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = lock(&self.completion.state);
        if let Some(value) = &state.value {
            return Poll::Ready(value.clone());
        }
        state.waiters.push_back(context.waker().clone());
        Poll::Pending
    }
}
