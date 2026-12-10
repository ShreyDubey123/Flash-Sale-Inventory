-- KEYS[1]=available  KEYS[2]=buyers  KEYS[3]=holds
-- ARGV[1]=ticketId  ARGV[2]=userId  ARGV[3]=orderId
if redis.call('HGET', KEYS[3], ARGV[1]) == ARGV[3] then
  redis.call('HDEL', KEYS[3], ARGV[1])
  redis.call('SADD', KEYS[1], ARGV[1])
end
if redis.call('HGET', KEYS[2], ARGV[2]) == ARGV[3] then
  redis.call('HDEL', KEYS[2], ARGV[2])
end
return 1
