-- Token bucket for one rule and one caller (W5-02).
-- KEYS[1]  bucket hash rl:{rule}:{key} with fields tokens, last_refill (Redis time in microseconds)
-- ARGV[1]  capacity: the burst, and the tokens added per window
-- ARGV[2]  window in microseconds
-- Returns {allowed (1/0), whole tokens left, microseconds until the next token (0 when allowed),
--          microseconds until the bucket is full again}.
-- Time comes from Redis (TIME), never from the API instances, so every instance sees the same clock.
local capacity = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])

local state = redis.call('HMGET', KEYS[1], 'tokens', 'last_refill')
local tokens = tonumber(state[1])
local last = tonumber(state[2])
if tokens == nil or last == nil then
  -- No bucket (first request, or it expired after refilling): it is full.
  tokens = capacity
  last = now
end
if now > last then
  tokens = math.min(capacity, tokens + (now - last) * capacity / window)
  last = now
end

local allowed = 0
local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  wait = math.ceil((1 - tokens) * window / capacity)
end
local full = math.ceil((capacity - tokens) * window / capacity)

redis.call('HSET', KEYS[1], 'tokens', string.format('%.6f', tokens), 'last_refill', string.format('%d', last))
-- A bucket left alone refills completely; after that a missing key means the same thing, so let it go.
redis.call('PEXPIRE', KEYS[1], math.ceil(full / 1000) + 1000)
return {allowed, math.floor(tokens), wait, full}
