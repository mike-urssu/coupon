-- KEYS[1]=stock, KEYS[2]=issued(Set), ARGV[1]=userId
-- 반환: 1=ISSUED, 2=DUPLICATE, 3=SOLD_OUT, -1=재고 키 없음(재시작 등으로 유실)
local stock = redis.call('GET', KEYS[1])
if not stock then return -1 end
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return 2 end
if tonumber(stock) <= 0 then return 3 end
redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[1])
return 1
