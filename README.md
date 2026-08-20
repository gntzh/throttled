# throttled

A rate limiter implementing the [Generic Cell Rate Algorithm (GCRA)](https://en.wikipedia.org/wiki/Generic_cell_rate_algorithm), with pluggable backends for in-process, Redis, and SQL storage.

GCRA spaces requests evenly over time while allowing a configurable burst, so you get the pacing of a token bucket without the clock-drift problems of naive sliding-window counters.

## Features

- `check` / `check_n` API returning remaining, retry-after, and reset-after durations
- Constant request spacing plus configurable burst
- Pluggable [`Store`] trait for custom backends
- Backends:
  - **In-memory** (`memory`): concurrent `DashMap` store, no async runtime required
  - **Redis** (`redis`): atomic Lua script, safe across processes
  - **SQL** (`sqlx-postgres`, `sqlx-mysql`, `sqlx-sqlite`): atomic upserts that read the time from the database itself, so every process sharing the database agrees on a single clock

## Quick start

```toml
[dependencies]
throttled = { version = "0.1", features = ["memory"] }
```

### In-process

```rust
use std::num::NonZeroU32;
use throttled::{MemoryStore, Quota, RateLimiter, StoreLimiter};

let limiter = StoreLimiter::new(MemoryStore::new());
let quota = Quota::per_second(NonZeroU32::new(10).unwrap());

match limiter.check("user:42", quota).await? {
    throttled::LimitResult::Allowed { remaining, .. } => {
        // Serve the request; `remaining` requests are left in the burst window.
    }
    throttled::LimitResult::Limited { retry_after, .. } => {
        // Tell the client to back off for `retry_after`.
    }
}
# Ok::<(), std::convert::Infallible>(())
```

Use `check_n` to reserve several units at once:

```rust
let n = NonZeroU32::new(3).unwrap();
match limiter.check_n("user:42", quota, n).await? {
    Ok(rst) => println!("reserved: {rst:?}"),
    Err(throttled::InsufficientCapacity(capacity)) => {
        // The key's burst is too small for `n`; `capacity` is the max.
    }
}
# Ok::<(), std::convert::Infallible>(())
```

### Redis

Enable the `redis` feature and depend on the [`redis`](https://crates.io/crates/redis) crate yourself (with `tokio-comp`), then build a [`RedisRateLimiter`] from a Redis connection manager:

```rust
use std::num::NonZeroU32;
use throttled::{Quota, RateLimiter, RedisRateLimiter};

let client = redis::Client::open("redis://127.0.0.1/")?;
let conn = redis::aio::ConnectionManager::new(client).await?;
let limiter = RedisRateLimiter::new(conn);

let quota = Quota::per_second(NonZeroU32::new(100).unwrap());
if limiter.check("user:42", quota).await?.is_allowed() {
    // ...
}
# Ok::<(), Box<dyn std::error::Error>>(())
```

### SQL

Enable a `sqlx-*` feature, add the matching `sqlx` crate (with its `runtime-tokio` feature) to your own dependencies, and wrap a sqlx pool in the matching store. The store expects a table with a `key` column and a `tat` column (both configurable via [`Table`]); this example uses the defaults:

```rust
use std::num::NonZeroU32;
use sqlx::sqlite::SqlitePoolOptions;
use throttled::sqlx::SqlxSqliteStore;
use throttled::{Quota, RateLimiter, StoreLimiter};

let pool = SqlitePoolOptions::new().connect("sqlite::memory:").await?;
sqlx::query(
    "CREATE TABLE rate_limits (
        key TEXT PRIMARY KEY NOT NULL,
        tat INTEGER
    )",
)
.execute(&pool)
.await?;

let limiter = StoreLimiter::new(SqlxSqliteStore::new(pool, None));
let quota = Quota::per_second(NonZeroU32::new(2).unwrap())
    .with_burst(NonZeroU32::new(4).unwrap());
assert!(limiter.check("key", quota).await?.is_allowed());
# Ok::<(), sqlx::Error>(())
```

`SqlxPostgresStore` and `SqlxMySqlStore` follow the same pattern; see the module docs for the recommended schemas and each backend's clock behavior.

## Cargo features

| Feature | Description |
| --- | --- |
| `memory` | In-process [`MemoryStore`] backed by `DashMap` |
| `redis` | [`RedisRateLimiter`] using a Redis Lua script |
| `sqlx-postgres` | [`SqlxPostgresStore`] via sqlx + Tokio |
| `sqlx-mysql` | [`SqlxMySqlStore`] via sqlx + Tokio |
| `sqlx-sqlite` | [`SqlxSqliteStore`] via sqlx + Tokio |

All features are optional; the crate is usable with `default-features = false` and no backends.

## MSRV

The minimum supported Rust version is **1.94**, driven by the `sqlx` 0.9 dependency.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
