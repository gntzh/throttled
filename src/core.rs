use std::{
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

const ONE_U32: NonZeroU32 = NonZeroU32::new(1).expect("one is not zero");
const ONE_SECOND_US: NonZeroU64 = NonZeroU64::new(1_000_000).expect("1_000_000 is not zero");
const ONE_MINUTE_US: NonZeroU64 =
    NonZeroU64::new(60 * 1_000_000).expect("60 * 1_000_000 is not zero");
const ONE_HOUR_US: NonZeroU64 =
    NonZeroU64::new(60 * 60 * 1_000_000).expect("60 * 60 * 1_000_000 is not zero");
const fn u32_to_u64(u32: NonZeroU32) -> NonZeroU64 {
    NonZeroU64::new(u32.get() as u64).expect("NonZeroU32 is not zero")
}

/// A type representing a time in microseconds(us) since the unix epoch.
pub struct Tat(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Quota {
    interval_us: NonZeroU64,
    burst: NonZeroU32,
}
impl Quota {
    const fn new(interval_us: NonZeroU64, burst: NonZeroU32) -> Self {
        Self { interval_us, burst }
    }
    pub const fn interval(&self) -> Duration {
        Duration::from_micros(self.interval_us.get())
    }
    pub const fn interval_us(&self) -> NonZeroU64 {
        self.interval_us
    }
    pub const fn burst(&self) -> NonZeroU32 {
        self.burst
    }
    pub const fn per_second(rate: NonZeroU32) -> Self {
        let interval_us = ONE_SECOND_US.div_ceil(u32_to_u64(rate));
        Self::new(interval_us, ONE_U32)
    }
    pub const fn per_minute(rate: NonZeroU32) -> Self {
        let interval_us = ONE_MINUTE_US.div_ceil(u32_to_u64(rate));
        Self::new(interval_us, ONE_U32)
    }
    pub const fn per_hour(rate: NonZeroU32) -> Self {
        let interval_us = ONE_HOUR_US.div_ceil(u32_to_u64(rate));
        Self::new(interval_us, ONE_U32)
    }
    #[must_use]
    pub const fn with_burst(self, burst: NonZeroU32) -> Self {
        Self { burst, ..self }
    }
}

/// Result of a limit check.
#[derive(Debug, Clone)]
pub enum LimitResult {
    Allowed {
        remaining: u32,
        reset_after: Duration,
    },
    Limited {
        retry_after: Duration,
        reset_after: Duration,
    },
}

impl LimitResult {
    pub const fn is_allowed(&self) -> bool {
        matches!(self, LimitResult::Allowed { .. })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InsufficientCapacity(pub u32);

pub trait RateLimiter<K> {
    type Error: std::error::Error + Send + Sync + 'static;

    fn check(
        &self,
        key: K,
        quota: Quota,
    ) -> impl Future<Output = Result<LimitResult, Self::Error>> + Send;

    fn check_n(
        &self,
        key: K,
        quota: Quota,
        n: NonZeroU32,
    ) -> impl Future<Output = Result<Result<LimitResult, InsufficientCapacity>, Self::Error>> + Send;
}
