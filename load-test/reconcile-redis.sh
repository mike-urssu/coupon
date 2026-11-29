#!/usr/bin/env bash
# [맥북] Runbook: 살아 있는 Redis의 발급 상태를 DB(최종 기준)에 맞춘다.
# 사용: bash load-test/reconcile-redis.sh <EVENT_ID>
#
# 언제: verify.sh에서 "Redis 발급자 수 != DB 쿠폰 수"가 나올 때. 대표적인 원인은 Kafka 장애 중
#       발행이 타임아웃(503 + Redis 보상)됐지만 메시지는 실제로 전달돼 DB에 저장된 경우다 (M5 Drill 2).
#       그대로 두면 Redis는 그 자리를 빈자리로 알아 다른 사용자에게 다시 팔고, 그 메시지는 DB 상한에 걸려 DLT로 간다.
# Redis가 비었을 때(재시작)는 reseed-redis.sh를 쓴다.
#
# 처리:
#  - DB에만 있는 사용자: Set에 추가하고 재고를 1씩 줄인다. 사용자마다 "SADD가 새로 추가했을 때만 DECR"을
#    Lua로 원자적으로 실행하므로, 발급 트래픽이 흐르는 중에 실행해도 같은 사용자를 두 번 빼지 않는다.
#  - Redis에만 있는 사용자: 두 경우가 있다. 기본은 보고만 한다.
#    (a) 200을 받았지만 메시지가 DLT로 갔다: replay-dlt.sh가 먼저다.
#    (b) 에러 응답을 받았지만 Redis에는 발급으로 남았다 (M5 Drill 5: Lua 실행 후 응답 타임아웃 추정).
#        k6 ISSUED = DB 쿠폰 수이고 DLT가 늘지 않았다면 (b)다. REMOVE_REDIS_ONLY=1로 rollback.lua와 같은
#        "SREM이 지웠을 때만 INCR"을 실행해 Set에서 빼고 재고를 돌려준다.
set -euo pipefail
REMOVE_REDIS_ONLY=${REMOVE_REDIS_ONLY:-0}
ID=${1:?"사용: bash load-test/reconcile-redis.sh <EVENT_ID>"}
STOCK_KEY="coupon:{$ID}:stock"
SET_KEY="coupon:{$ID}:issued"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

sql()   { kubectl -n coupon exec postgres-0 -c postgres -- psql -U coupon -tA -c "$1"; }
redis() { kubectl -n coupon exec redis-0 -c redis -- redis-cli "$@"; }
kafka() { kubectl -n kafka exec coupon-kafka-dual-role-0 -- "$@"; }

echo "== 대조: event=$ID"
[ "$(redis EXISTS "$STOCK_KEY")" = 1 ] || { echo "재고 키가 없습니다. Redis가 비었다면 reseed-redis.sh를 쓰세요."; exit 1; }

# 아직 저장되지 않은 메시지가 있으면 DB가 최신이 아니다
LAG=unknown
for _ in $(seq 1 24); do
  LAG=$(kafka bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group coupon-consumer 2>/dev/null \
    | awk '$2 == "coupon.issued" { s += $6 } END { print s + 0 }')
  [ "$LAG" = 0 ] && break
  sleep 5
done
[ "$LAG" = 0 ] || { echo "consumer lag이 0이 되지 않았습니다 ($LAG). 중단합니다."; exit 1; }

sql "select user_id from coupon where event_id = $ID" | LC_ALL=C sort > "$TMP/db"
redis SMEMBERS "$SET_KEY" | LC_ALL=C sort > "$TMP/redis"
LC_ALL=C comm -23 "$TMP/db" "$TMP/redis" > "$TMP/db_only"
LC_ALL=C comm -13 "$TMP/db" "$TMP/redis" > "$TMP/redis_only"
echo "   DB $(wc -l < "$TMP/db" | tr -d ' ')명, Redis $(wc -l < "$TMP/redis" | tr -d ' ')명"
echo "   DB에만 있음: $(wc -l < "$TMP/db_only" | tr -d ' ')명 / Redis에만 있음: $(wc -l < "$TMP/redis_only" | tr -d ' ')명"

if [ -s "$TMP/db_only" ]; then
  echo "== DB에만 있는 사용자를 Redis에 반영 (재고 $(redis GET "$STOCK_KEY")에서 차감)"
  head -5 "$TMP/db_only" | sed 's/^/   /'
  LUA='local n = 0
for _, u in ipairs(ARGV) do
  if redis.call("SADD", KEYS[1], u) == 1 then redis.call("DECR", KEYS[2]); n = n + 1 end
end
return n'
  # ponytail: user_id를 명령 인자로 넘긴다. 공백이나 특수문자가 없는 u<숫자> 형태를 전제로 한다
  APPLIED=0
  while read -r BATCH; do
    # shellcheck disable=SC2086
    N=$(redis EVAL "$LUA" 2 "$SET_KEY" "$STOCK_KEY" $BATCH)
    APPLIED=$((APPLIED + N))
  done < <(xargs -n 500 echo < "$TMP/db_only")
  echo "   반영 ${APPLIED}명, 재고 → $(redis GET "$STOCK_KEY")"
fi

if [ -s "$TMP/redis_only" ] && [ "$REMOVE_REDIS_ONLY" = 1 ]; then
  echo "== Redis에만 있는 사용자를 Set에서 빼고 재고 반환 (재고 $(redis GET "$STOCK_KEY")에서)"
  head -5 "$TMP/redis_only" | sed 's/^/   /'
  LUA='local n = 0
for _, u in ipairs(ARGV) do
  if redis.call("SREM", KEYS[1], u) == 1 then redis.call("INCR", KEYS[2]); n = n + 1 end
end
return n'
  REMOVED=0
  while read -r BATCH; do
    # shellcheck disable=SC2086
    N=$(redis EVAL "$LUA" 2 "$SET_KEY" "$STOCK_KEY" $BATCH)
    REMOVED=$((REMOVED + N))
  done < <(xargs -n 500 echo < "$TMP/redis_only")
  echo "   제거 ${REMOVED}명, 재고 → $(redis GET "$STOCK_KEY")"
elif [ -s "$TMP/redis_only" ]; then
  echo "== 주의: Redis에만 있는 사용자 (200을 받았지만 DB에 없음). DLT를 확인하고 replay-dlt.sh를 먼저 실행하세요. 에러 응답을 받은 경우면 REMOVE_REDIS_ONLY=1"
  head -5 "$TMP/redis_only" | sed 's/^/   /'
fi
echo "== 완료. verify.sh로 확인하세요"
