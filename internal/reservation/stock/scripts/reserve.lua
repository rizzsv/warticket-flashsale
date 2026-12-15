-- Atomic ticket stock reservation script.
-- KEYS[1]: stock:{category_id}
-- ARGV[1]: qty (positive integer)
-- Returns:
--   >= 0 : remaining stock after DECRBY
--   -1   : insufficient stock (SOLD_OUT)
--   -2   : stock key not initialized
--   -3   : invalid qty
local qty = tonumber(ARGV[1])
if not qty or qty <= 0 then
	return -3
end

local current = tonumber(redis.call('GET', KEYS[1]))
if not current then
	return -2
end

if current < qty then
	return -1
end

return redis.call('DECRBY', KEYS[1], qty)
