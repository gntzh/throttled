use std::{num::NonZero, sync::LazyLock, time::Duration};

use redis::{RedisError, Script, aio::ConnectionManager};

use crate::{InsufficientCapacity, LimitResult, RateLimiter};

static CHECK_SCRIPT: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("./scripts/check.lua")));

pub struct RedisRateLimiter {
    conn: ConnectionManager,
}

impl RedisRateLimiter {
    pub fn new(conn: ConnectionManager) -> Self {
        Self { conn }
    }
}

impl<K> RateLimiter<K> for RedisRateLimiter
where
    K: AsRef<str> + Send + Sync,
{
    type Error = RedisError;

    async fn check(&self, key: K, quota: crate::Quota) -> Result<LimitResult, Self::Error> {
        self.check_n(key, quota, NonZero::new(1).expect("one is not zero"))
            .await
            .map(|err| err.expect("1 < burst"))
    }

    async fn check_n(
        &self,
        key: K,
        quota: crate::core::Quota,
        n: std::num::NonZeroU32,
    ) -> Result<Result<LimitResult, InsufficientCapacity>, Self::Error> {
        let burst = quota.burst();
        let interval_us = quota.interval_us().get();

        if n > burst {
            return Ok(Err(InsufficientCapacity(burst.get())));
        }

        let mut conn = self.conn.clone();
        let (is_limited, remaining, retry_after, reset_after): (u8, u32, u64, u64) =
            match CHECK_SCRIPT
                .key(key.as_ref())
                .arg(burst)
                .arg(interval_us)
                .arg(n.get())
                .invoke_async(&mut conn)
                .await
            {
                Ok(v) => v,
                Err(err) => {
                    return Err(err);
                }
            };

        let rst = if is_limited == 0 {
            crate::LimitResult::Allowed {
                remaining,
                reset_after: Duration::from_micros(reset_after),
            }
        } else {
            crate::LimitResult::Limited {
                retry_after: Duration::from_micros(retry_after),
                reset_after: Duration::from_micros(reset_after),
            }
        };
        Ok(Ok(rst))
    }
}
