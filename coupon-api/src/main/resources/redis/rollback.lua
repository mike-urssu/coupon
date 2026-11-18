-- KEYS[1]=stock, KEYS[2]=issued(Set), ARGV[1]=userId
-- Set에서 실제로 제거된 경우에만 재고를 되돌려 중복 보상을 막는다.
if redis.call('SREM', KEYS[2], ARGV[1]) == 1 then
  redis.call('INCR', KEYS[1])
end
return 0
