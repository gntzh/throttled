use std::{convert::Infallible, future, hash::Hash};

use dashmap::DashMap;
use governor::clock::Clock;

use crate::{InsufficientCapacity, LimitResult, RateLimiter};

pub struct LocalRateLimiter<K> {
    inner: DashMap<
        K,
        governor::RateLimiter<
            governor::state::NotKeyed,
            governor::state::InMemoryState,
            governor::clock::DefaultClock,
            governor::middleware::StateInformationMiddleware,
        >,
    >,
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
        let key = self.inner.entry(key);
        let interval = quota.interval();
        let burst = quota.burst();

        let limiter = key.or_insert_with(|| {
            let quota = governor::Quota::with_period(interval)
                .expect("interval must be non-zero")
                .allow_burst(burst);
            governor::RateLimiter::direct(quota).with_middleware()
        });
        let rst = match limiter.check() {
            Ok(state) => {
                let remaining = state.remaining_burst_capacity();
                Ok(LimitResult::Allowed {
                    remaining,
                    reset_after: (burst.get().saturating_sub(remaining)) * interval,
                })
            }
            Err(not_until) => {
                let retry_after = not_until.wait_time_from(limiter.clock().now());
                let reset_after = retry_after + burst.get().saturating_sub(1) * interval;
                Ok(LimitResult::Limited {
                    retry_after,
                    reset_after,
                })
            }
        };
        future::ready(rst)
    }

    fn check_n(
        &self,
        key: K,
        quota: crate::core::Quota,
        n: std::num::NonZeroU32,
    ) -> impl Future<Output = Result<Result<LimitResult, Self::Error>, InsufficientCapacity>> + Send
    {
        let key = self.inner.entry(key);
        let interval = quota.interval();
        let burst = quota.burst();

        let limiter = key.or_insert_with(|| {
            let quota = governor::Quota::with_period(interval)
                .expect("interval must be non-zero")
                .allow_burst(burst);
            governor::RateLimiter::direct(quota)
                .with_middleware::<governor::middleware::StateInformationMiddleware>()
        });
        let rst = match limiter.check_n(n) {
            Err(insufficient_capacity) => Err(InsufficientCapacity(insufficient_capacity.0)),
            Ok(Ok(state)) => {
                let remaining = state.remaining_burst_capacity();
                Ok(Ok(LimitResult::Allowed {
                    remaining,
                    reset_after: (burst.get() - remaining) * interval,
                }))
            }
            Ok(Err(not_until)) => {
                // utils `n` is allowed
                let retry_after = not_until.wait_time_from(limiter.clock().now());
                let reset_after = retry_after + burst.get().saturating_sub(n.get()) * interval;
                Ok(Ok(LimitResult::Limited {
                    retry_after,
                    reset_after,
                }))
            }
        };
        future::ready(rst)
    }
}
