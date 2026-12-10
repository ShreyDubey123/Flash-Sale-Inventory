-- KEYS[1]=available  KEYS[2]=buyers  KEYS[3]=holds
-- ARGV[1]=userId    ARGV[2]=orderId
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 1 then return 'DUPLICATE' end
while true do
  local t = redis.call('SPOP', KEYS[1])
  if not t then return 'SOLD_OUT' end
  -- Phantom guard: a ticket that is already held must never be re-held
  -- (that would overwrite the real owner's fencing token). Drop it and pop the next one.
  if redis.call('HEXISTS', KEYS[3], t) == 0 then
    redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
    redis.call('HSET', KEYS[3], t, ARGV[2])
    return t
  end
end
