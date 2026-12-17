-- End an admission after its successful reservation, only if it is still the same admission.
-- KEYS: 1 admit:{event}:{user}, 2 admitted zset
-- ARGV: 1 admission id, 2 user id
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('DEL', KEYS[1])
  redis.call('ZREM', KEYS[2], ARGV[2])
  return 1
end
return 0
