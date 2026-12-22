use super::CacheError;
use super::FallbackPermit;
use super::ReadKind;
use super::ReadTrace;
use super::Value;
use super::Waiter;
use super::WaitKind;

/// The immediate result of a read, pairing telemetry with exactly one outcome payload.
pub struct ReadDecision {
    pub(super) trace: ReadTrace,
    pub(super) outcome: ReadOutcome,
}

/// The result of awaiting a coalesced fallback: either its value or leadership of the same operation.
pub struct WaitOutcome {
    pub(super) outcome: WaitResult,
}

pub(super) enum ReadOutcome {
    Miss,
    Value(Option<Value>),
    Leader(Option<FallbackPermit>),
    Waiter(Option<Waiter>),
}

pub(super) enum WaitResult {
    Value(Option<Value>),
    Leader(Option<FallbackPermit>),
}

impl ReadDecision {
    pub fn kind(&self) -> ReadKind {
        match self.outcome {
            ReadOutcome::Miss => ReadKind::Miss,
            ReadOutcome::Value(_) => ReadKind::Value,
            ReadOutcome::Leader(_) => ReadKind::Leader,
            ReadOutcome::Waiter(_) => ReadKind::Waiter,
        }
    }

    pub fn trace(&self) -> ReadTrace {
        self.trace
    }

    pub fn take_value(&mut self) -> Result<Value, CacheError> {
        match &mut self.outcome {
            ReadOutcome::Value(value) => value.take().ok_or(CacheError::InvalidDecision(
                "read decision value was already taken",
            )),
            _ => Err(CacheError::InvalidDecision(
                "read decision does not contain a value",
            )),
        }
    }

    pub fn take_permit(&mut self) -> Result<FallbackPermit, CacheError> {
        match &mut self.outcome {
            ReadOutcome::Leader(permit) => permit.take().ok_or(CacheError::InvalidDecision(
                "read decision fallback permit was already taken",
            )),
            _ => Err(CacheError::InvalidDecision(
                "read decision does not contain a fallback permit",
            )),
        }
    }

    pub fn take_waiter(&mut self) -> Result<Waiter, CacheError> {
        match &mut self.outcome {
            ReadOutcome::Waiter(waiter) => waiter.take().ok_or(CacheError::InvalidDecision(
                "read decision waiter was already taken",
            )),
            _ => Err(CacheError::InvalidDecision(
                "read decision does not contain a waiter",
            )),
        }
    }
}

impl WaitOutcome {
    pub fn kind(&self) -> WaitKind {
        match self.outcome {
            WaitResult::Value(_) => WaitKind::Value,
            WaitResult::Leader(_) => WaitKind::Leader,
        }
    }

    pub fn take_value(&mut self) -> Result<Value, CacheError> {
        match &mut self.outcome {
            WaitResult::Value(value) => value.take().ok_or(CacheError::InvalidDecision(
                "wait outcome value was already taken",
            )),
            WaitResult::Leader(_) => Err(CacheError::InvalidDecision(
                "wait outcome does not contain a value",
            )),
        }
    }

    pub fn take_permit(&mut self) -> Result<FallbackPermit, CacheError> {
        match &mut self.outcome {
            WaitResult::Leader(permit) => permit.take().ok_or(CacheError::InvalidDecision(
                "wait outcome fallback permit was already taken",
            )),
            WaitResult::Value(_) => Err(CacheError::InvalidDecision(
                "wait outcome does not contain a fallback permit",
            )),
        }
    }
}
