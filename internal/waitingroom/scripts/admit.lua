-- Admit the next users of one event's queue at no more than `rate` per second, whoever calls and how often.
-- KEYS: 1 queue zset, 2 admission clock, 3 per-event admit rate, 4 admitted zset (user -> expiry ms),
--       5 admission id counter, 6 set of events with a queue
-- ARGV: 1 default rate, 2 admission ttl ms, 3 event id, 4 admit key prefix ("admit:{event}:")
-- Returns {admitted, still waiting}.
--
-- The allowance grows with Redis time since the last admission, (now - clock) * rate / 1000, capped at one
-- second's worth, so several workers or an irregular tick cannot raise the rate (W5-01 pitfall). After a pause
-- with users waiting (sold out, sale not started, worker down) at most one second's worth is admitted at once.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local rate = tonumber(redis.call('GET', KEYS[3]) or ARGV[1])
local ttl = tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[4], '-inf', now)

local waiting = redis.call('ZCARD', KEYS[1])
if waiting == 0 then
  redis.call('SET', KEYS[2], now)
  redis.call('SREM', KEYS[6], ARGV[3])
  return {0, 0}
end

-- No clock yet: start it now, so a new queue does not open with a burst. While the queue is empty the clock
-- follows Redis time (above), so the allowance only grows while users are waiting.
local clock = redis.call('GET', KEYS[2])
if not clock then
  redis.call('SET', KEYS[2], now)
  return {0, waiting}
end
local last = tonumber(clock)
if last > now then last = now end
local n = math.floor((now - last) * rate / 1000)
local capped = false
if n >= rate then
  n = rate
  capped = true
end
if n < 1 then
  return {0, waiting}
end

local popped = redis.call('ZPOPMIN', KEYS[1], n)
local expires = now + ttl
local count = 0
for i = 1, #popped, 2 do
  local user = popped[i]
  local id = ARGV[3] .. '.' .. redis.call('INCR', KEYS[5])
  redis.call('SET', ARGV[4] .. user, id, 'PX', ttl)
  redis.call('ZADD', KEYS[4], expires, user)
  count = count + 1
end
if capped or count < n then
  redis.call('SET', KEYS[2], now)
else
  redis.call('SET', KEYS[2], tostring(last + n * 1000 / rate))
end
return {count, waiting - count}
