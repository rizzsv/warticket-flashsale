-- Atomic relative stock correction used by reconciliation (W3-05).
-- Adds a signed delta instead of overwriting the counter, so a reservation or release that runs between the
-- reconciler's read and this script is preserved rather than overwritten.
-- KEYS[1]: stock:{category_id}
-- ARGV[1]: delta (signed integer, non-zero)
-- ARGV[2]: quota (maximum allowed stock, positive)
-- Returns:
--   >= 0 : new remaining stock, clamped to [0, quota]
--   -2   : stock key not initialized (nothing to correct; warm it up instead)
--   -3   : invalid arguments
local delta = tonumber(ARGV[1])
local quota = tonumber(ARGV[2])
if not delta or delta == 0 or delta ~= math.floor(delta) or not quota or quota <= 0 then
	return -3
end

local current = tonumber(redis.call('GET', KEYS[1]))
if not current then
	return -2
end

local next_val = current + delta
if next_val < 0 then
	next_val = 0
end
if next_val > quota then
	next_val = quota
end

redis.call('SET', KEYS[1], next_val)
return next_val
