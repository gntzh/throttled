local key = KEYS[1]
-- equivalent to the token bucket capacity:
-- the maximum number of single-cost requests
-- that can be accepted consecutively after being idle.
local burst = tonumber(ARGV[1])
local interval_us = tonumber(ARGV[2])
local n = tonumber(ARGV[3])

-- all in microseconds (us)
-- redis Lua uses IEEE-754 double-precision floating-point numbers for `number`.
-- integers are represented exactly only within the range [-2^53, 2^53].
-- 2^53 us is approximately 285.6 years, so Unix timestamps in microseconds
-- remain exactly representable until around the year 2255.
local increment = interval_us * n
local delay_variation_tolerance = interval_us * burst
-- now
local now = redis.call("TIME")
now = now[1] * 1000 * 1000 + now[2]

-- current state
local tat = tonumber(redis.call("GET", key)) or now

local new_tat = math.max(tat, now) + increment
-- use time_to_full instead allow_at (= new_tat - delay_variation_tolerance)
-- to avoid lower bound overflow.
local time_to_full = new_tat - now

-- return: is_limited, remaining, retry_after, reset_after
local is_limited
local remaining
local retry_after
local reset_after
if delay_variation_tolerance < time_to_full then
  -- limited
  is_limited = 1
  remaining = 0
  retry_after = time_to_full - delay_variation_tolerance
  reset_after = tat - now
else
  -- allowed
  is_limited = 0
  remaining = math.floor((delay_variation_tolerance - time_to_full) / interval_us)
  retry_after = 0
  reset_after = time_to_full
  redis.call("SET", key, new_tat, "PX", math.ceil(reset_after / 1000))
end
return {is_limited, remaining, retry_after, reset_after}
