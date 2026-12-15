-- Atomic idempotent quota-capped stock release script (used by cancel & sweeper).
-- KEYS[1]: stock:{category_id}
-- KEYS[2]: released:{reservation_id}
-- ARGV[1]: qty (positive integer)
-- ARGV[2]: quota (maximum allowed stock)
-- ARGV[3]: marker TTL in seconds
-- Returns:
--   >= 0 : new remaining stock (capped at quota)
--   -2   : stock key not initialized
--   -3   : invalid arguments
--   -4   : already released (idempotent no-op)
local qty = tonumber(ARGV[1])
local quota = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
if not qty or qty <= 0 or not quota or quota <= 0 or not ttl or ttl <= 0 then
	return -3
end

local current = tonumber(redis.call('GET', KEYS[1]))
if not current then
	return -2
end

local marked = redis.call('SET', KEYS[2], '1', 'NX', 'EX', ttl)
if not marked then
	return -4
end

local next_val = current + qty
if next_val > quota then
	next_val = quota
end

redis.call('SET', KEYS[1], next_val)
return next_val
