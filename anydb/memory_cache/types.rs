use std::error::Error;
use std::fmt;
use std::sync::Arc;

/// Identifies which payload a synchronous read decision contains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadKind {
    Miss,
    Value,
    Leader,
    Waiter,
}

/// Controls whether a miss is returned immediately or joins singleflight fallback coordination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadMode {
    CacheOnly,
    WithFallback,
}

/// Identifies whether a completed wait produced a value or promoted the waiter to leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitKind {
    Value,
    Leader,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictionReason {
    Expiration,
    Lru,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    Success {
        is_update: bool,
        total_after: usize,
        entries_after: usize,
    },
    ValueTooLarge {
        max_value_size: usize,
    },
    AlreadyExpired,
}

/// The configured capacity requested by one binding or computed for a cache cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Limits {
    pub max_keys: u32,
    pub max_value_size: u32,
    pub max_total_value_size: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheError {
    IdExhausted(&'static str),
    CounterOverflow(&'static str),
    InvalidDecision(&'static str),
}

impl fmt::Display for CacheError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IdExhausted(kind) => write!(formatter, "memory cache {kind} IDs exhausted"),
            Self::CounterOverflow(kind) => {
                write!(formatter, "memory cache {kind} counter overflow")
            }
            Self::InvalidDecision(message) => formatter.write_str(message),
        }
    }
}

impl Error for CacheError {}

#[derive(Clone, Copy)]
pub struct ReadTrace {
    pub cache_hit: bool,
    pub entry_size: usize,
    pub total_value_size: usize,
    pub entry_count: usize,
    pub waiters_ahead: usize,
    pub lock_wait_ns: u64,
}

pub struct EvictionTrace {
    pub reason: EvictionReason,
    pub key: Arc<[u8]>,
    pub value_size: usize,
    pub total_before: usize,
    pub entries_before: usize,
}

pub struct WriteTrace {
    pub value_size: usize,
    pub has_expiration: bool,
    pub outcome: WriteOutcome,
    pub evictions: Vec<EvictionTrace>,
    pub waiters_notified: usize,
}

pub struct Stats {
    pub limits: Limits,
    pub bindings: usize,
    pub entries: usize,
    pub in_flight_fallbacks: usize,
    pub waiters: usize,
    pub canceled_waiters: usize,
}

impl Limits {
    pub(super) fn normalize(mut self) -> Self {
        if self.max_keys == 0 || self.max_value_size == 0 || self.max_total_value_size == 0 {
            return Self::default();
        }
        self.max_value_size = self
            .max_value_size
            .min(self.max_total_value_size.try_into().unwrap_or(u32::MAX));
        self
    }

    pub(super) fn component_max(self, other: Self) -> Self {
        Self {
            max_keys: self.max_keys.max(other.max_keys),
            max_value_size: self.max_value_size.max(other.max_value_size),
            max_total_value_size: self.max_total_value_size.max(other.max_total_value_size),
        }
    }
}
