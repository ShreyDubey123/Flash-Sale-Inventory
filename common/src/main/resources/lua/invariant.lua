-- KEYS[1]=available  KEYS[2]=holds ; returns {scard, hlen, overlapCount}
local overlap = 0
for _, t in ipairs(redis.call('HKEYS', KEYS[2])) do
  if redis.call('SISMEMBER', KEYS[1], t) == 1 then overlap = overlap + 1 end
end
return { redis.call('SCARD', KEYS[1]), redis.call('HLEN', KEYS[2]), overlap }
