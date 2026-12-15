-- Atomic quota-capped stock release script (used for compensating releases).
-- KEYS[1]: stock:{category_id}
-- ARGV[1]: qty (positive integer)
-- ARGV[2]: quota (maximum allowed stock)
-- Returns:
--   >= 0 : new remaining stock (never exceeds quota)
--   -2   : stock key not initialized
--   -3   : invalid qty or quota
local qty = tonumber(ARGV[1])
local quota = tonumber(ARGV[2])
if not qty or qty <= 0 or not quota or quota <= 0 then
	return -3
end

local current = tonumber(redis.call('GET', KEYS[1]))
if not current then
	return -2
end

local next_val = current + qty
if next_val > quota then
	next_val = quota
end

redis.call('SET', KEYS[1], next_val)
return next_val
