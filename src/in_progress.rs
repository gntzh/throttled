use std::{convert::Infallible, future, hash::Hash, num::NonZeroU32, time::Instant};

use dashmap::DashMap;

use crate::{InsufficientCapacity, LimitResult, Quota, RateLimiter};

struct Limiter {
    tat: Instant,
}

impl Limiter {
    pub fn new() -> Self {
        Self {
            tat: Instant::now(),
        }
    }

    pub fn check(&mut self, quota: Quota) -> LimitResult {
        let increment = quota.interval();
        let delay_variation_tolerance = quota.burst().get() * quota.interval();

        let now = Instant::now();
        let new_tat = now.max(self.tat) + increment;
        let time_to_full = new_tat - now;

        if delay_variation_tolerance < time_to_full {
            let retry_after = time_to_full - delay_variation_tolerance;
            let reset_after = self.tat - now;

            LimitResult::Limited {
                retry_after,
                reset_after,
            }
        } else {
            let remaining = ((delay_variation_tolerance - time_to_full).as_micros() as u64
                / quota.interval().as_micros() as u64) as u32;
            let reset_after = new_tat - now;
            self.tat = new_tat;
            LimitResult::Allowed {
                remaining,
                reset_after,
            }
        }
    }
    pub fn check_n(
        &mut self,
        quota: Quota,
        n: NonZeroU32,
    ) -> Result<LimitResult, InsufficientCapacity> {
        if n > quota.burst() {
            return Err(InsufficientCapacity(quota.burst().get()));
        }

        let increment = n.get() * quota.interval();
        let delay_variation_tolerance = quota.burst().get() * quota.interval();
        let now = Instant::now();
        let new_tat = now.max(self.tat) + increment;

        let time_to_full = new_tat - now;

        let rst = if delay_variation_tolerance < time_to_full {
            let retry_after = time_to_full - delay_variation_tolerance;
            let reset_after = self.tat - now;

            LimitResult::Limited {
                retry_after,
                reset_after,
            }
        } else {
            let remaining = ((delay_variation_tolerance - time_to_full).as_micros() as u64
                / quota.interval().as_micros() as u64) as u32;
            let reset_after = new_tat - now;
            self.tat = new_tat;
            LimitResult::Allowed {
                remaining,
                reset_after,
            }
        };
        Ok(rst)
    }
}

pub struct LocalRateLimiter<K> {
    inner: DashMap<K, Limiter>,
}

impl<K> LocalRateLimiter<K>
where
    K: Hash + Eq,
{
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            inner: DashMap::new(),
        }
    }
}

impl<K> RateLimiter<K> for LocalRateLimiter<K>
where
    K: Hash + Eq,
{
    type Error = Infallible;

    fn check(
        &self,
        key: K,
        quota: crate::Quota,
    ) -> impl Future<Output = Result<LimitResult, Self::Error>> + Send {
        let mut limiter = self.inner.entry(key).or_insert_with(Limiter::new);
        let rst = limiter.check(quota);
        future::ready(Ok(rst))
    }

    fn check_n(
        &self,
        key: K,
        quota: crate::core::Quota,
        n: std::num::NonZeroU32,
    ) -> impl Future<Output = Result<Result<LimitResult, Self::Error>, InsufficientCapacity>> + Send
    {
        let mut limiter = self.inner.entry(key).or_insert_with(Limiter::new);
        let rst = limiter.check_n(quota, n);
        future::ready(rst.map(Ok))
    }
}
