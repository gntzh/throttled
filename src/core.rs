use std::{
    num::{NonZeroU32, NonZeroU64},
    ops::{Add, Div, Mul, Sub},
    time::Duration,
};

const ONE_U32: NonZeroU32 = NonZeroU32::new(1).expect("1 is not zero");
const ONE_SECOND_US: NonZeroU64 = NonZeroU64::new(1_000_000).expect("1_000_000 is not zero");
const ONE_MINUTE_US: NonZeroU64 =
    NonZeroU64::new(60 * 1_000_000).expect("60 * 1_000_000 is not zero");
const ONE_HOUR_US: NonZeroU64 =
    NonZeroU64::new(60 * 60 * 1_000_000).expect("60 * 60 * 1_000_000 is not zero");
const fn u32_to_u64(u32: NonZeroU32) -> NonZeroU64 {
    NonZeroU64::new(u32.get() as u64).expect("NonZeroU32 is not zero")
}

/// A type representing a time in microseconds(us) since a fixed epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Micros(u64);

impl Micros {
    pub const fn new(u: u64) -> Self {
        Self(u)
    }
    pub const fn from_i64(i: i64) -> Self {
        Self(i as u64)
    }
    pub const fn get(self) -> u64 {
        self.0
    }
}
impl From<Micros> for Duration {
    fn from(val: Micros) -> Self {
        Duration::from_micros(val.0)
    }
}
impl From<Duration> for Micros {
    fn from(value: Duration) -> Self {
        Self(value.as_micros() as u64)
    }
}
impl Add for Micros {
    type Output = Self;

    fn add(self, rhs: Self) -> Self::Output {
        Self(Add::add(self.0, rhs.0))
    }
}
impl Sub for Micros {
    type Output = Self;

    fn sub(self, rhs: Self) -> Self::Output {
        Self(Sub::sub(self.0, rhs.0))
    }
}
impl Mul<NonZeroU32> for Micros {
    type Output = Self;

    fn mul(self, rhs: NonZeroU32) -> Self::Output {
        Self(Mul::mul(self.0, rhs.get() as u64))
    }
}
impl Div for Micros {
    type Output = u64;

    fn div(self, rhs: Self) -> Self::Output {
        Div::div(self.0, rhs.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Quota {
    interval_us: NonZeroU64,
    burst: NonZeroU32,
}

impl Quota {
    const fn new(interval_us: NonZeroU64, burst: NonZeroU32) -> Self {
        Self { interval_us, burst }
    }
    #[must_use]
    pub const fn with_burst(self, burst: NonZeroU32) -> Self {
        Self { burst, ..self }
    }
    pub const fn interval(&self) -> Duration {
        Duration::from_micros(self.interval_us.get())
    }
    pub const fn interval_us(&self) -> Micros {
        Micros::new(self.interval_us.get())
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
}

/// Result of a limit check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

pub trait Store<K>: Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    fn measure_and_replace<F>(
        &self,
        key: K,
        decide: F,
    ) -> impl Future<Output = Result<LimitResult, Self::Error>> + Send
    where
        F: Fn(Micros, Option<Micros>) -> (LimitResult, Option<Micros>) + Send;
}

pub struct StoreLimiter<S> {
    store: S,
}

impl<S> StoreLimiter<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }
}

impl<K, S> RateLimiter<K> for StoreLimiter<S>
where
    S: Store<K>,
    K: Send,
{
    type Error = S::Error;

    async fn check(&self, key: K, quota: Quota) -> Result<LimitResult, Self::Error> {
        self.store
            .measure_and_replace(key, |now, tat| {
                gcra_decide_unchecked(now, tat, quota, ONE_U32)
            })
            .await
    }

    async fn check_n(
        &self,
        key: K,
        quota: Quota,
        n: NonZeroU32,
    ) -> Result<Result<LimitResult, InsufficientCapacity>, Self::Error> {
        if n > quota.burst() {
            return Ok(Err(InsufficientCapacity(quota.burst().get())));
        }
        self.store
            .measure_and_replace(key, |now, tat| gcra_decide_unchecked(now, tat, quota, n))
            .await
            .map(Ok)
    }
}

fn gcra_decide_unchecked(
    now: Micros,
    tat: Option<Micros>,
    quota: Quota,
    n: NonZeroU32,
) -> (LimitResult, Option<Micros>) {
    let increment = quota.interval_us() * n;
    let delay_variation_tolerance = quota.interval_us() * quota.burst();
    let tat = tat.unwrap_or(now);
    let new_tat = now.max(tat) + increment;

    let time_to_full = new_tat - now;

    if delay_variation_tolerance < time_to_full {
        let retry_after = time_to_full - delay_variation_tolerance;
        let reset_after = tat - now;

        (
            LimitResult::Limited {
                retry_after: retry_after.into(),
                reset_after: reset_after.into(),
            },
            None,
        )
    } else {
        let remaining = ((delay_variation_tolerance - time_to_full) / quota.interval_us()) as u32;
        let reset_after = new_tat - now;
        (
            LimitResult::Allowed {
                remaining,
                reset_after: reset_after.into(),
            },
            Some(new_tat),
        )
    }
}
