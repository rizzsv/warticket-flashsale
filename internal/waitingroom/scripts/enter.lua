-- Join (ARGV[3] = "1") or read (ARGV[3] = "0") a user's place in an event's waiting room, atomically.
-- KEYS: 1 queue zset, 2 join sequence, 3 admit:{event}:{user}, 4 set of events with a queue,
--       5 sold-out flag, 6 per-event admit rate
-- ARGV: 1 user id, 2 event id, 3 join flag
-- Returns {state, value, ttl_ms, sold_out, rate}:
--   state 2 = admitted (value = admission id, ttl_ms = time left), 1 = waiting (value = 0-based rank),
--   0 = not in the queue. rate is "" when the event uses the default.
local soldout = redis.call('EXISTS', KEYS[5])
local rate = redis.call('GET', KEYS[6]) or ''
local admission = redis.call('GET', KEYS[3])
if admission then
  return {2, admission, redis.call('PTTL', KEYS[3]), soldout, rate}
end
local rank = redis.call('ZRANK', KEYS[1], ARGV[1])
if rank then
  return {1, rank, 0, soldout, rate}
end
if ARGV[3] ~= '1' then
  return {0, 0, 0, soldout, rate}
end
-- A counter, not a clock: scores are doubles and API instances' clocks differ, so a sequence number is the
-- only exact first-come-first-served order. ZADD NX keeps a second join at its original place.
local seq = redis.call('INCR', KEYS[2])
redis.call('ZADD', KEYS[1], 'NX', seq, ARGV[1])
redis.call('SADD', KEYS[4], ARGV[2])
return {1, redis.call('ZRANK', KEYS[1], ARGV[1]), 0, soldout, rate}
