#!/usr/bin/env bash
# [맥북] Runbook: Redis 재시작으로 키가 사라진 뒤, DB 기준으로 한 이벤트의 재고와 발급자 Set을 다시 채운다.
# 사용: bash load-test/reseed-redis.sh <EVENT_ID>
#
# 언제: Redis Pod가 재시작돼 A 방식 발급이 503(stock key missing, failing closed)으로 멈췄을 때.
# 전제: 같은 이벤트에 C 방식(/issue-db)을 섞어 쓰지 않는다 (재적재 중 DB 발급 수가 바뀌면 재고가 어긋난다).
#
# 순서가 중요하다:
#  1) consumer lag 0을 기다린다. Redis가 죽기 전에 200을 받고 Kafka에 들어간 발급이 아직 DB에 없으면,
#     DB 기준 재고가 실제보다 많게 계산돼 초과 발급이 난다. (재고 키가 없는 동안 api는 503만 주므로 새 발행은 없다)
#  2) 발급자 Set을 먼저 채운다.
#  3) 재고 키를 마지막에 쓴다. issue.lua는 재고 키가 없으면 -1(503)을 반환하므로, 재고 키가 생기는 순간이
#     곧 발급 재개 시점이다. Set이 다 채워지기 전에 판정이 일어나 중복 발급되는 일을 막는다.
set -euo pipefail
ID=${1:?"사용: bash load-test/reseed-redis.sh <EVENT_ID>"}
STOCK_KEY="coupon:{$ID}:stock"
SET_KEY="coupon:{$ID}:issued"

sql()   { kubectl -n coupon exec postgres-0 -c postgres -- psql -U coupon -tA -F ' ' -c "$1"; }
redis() { kubectl -n coupon exec redis-0 -c redis -- redis-cli "$@"; }
kafka() { kubectl -n kafka exec coupon-kafka-dual-role-0 -- "$@"; }

echo "== 재적재: event=$ID"

if [ "$(redis EXISTS "$STOCK_KEY")" = 1 ]; then
  echo "재고 키가 이미 있습니다 (현재 $(redis GET "$STOCK_KEY")). 살아 있는 상태를 덮어쓰지 않으려고 중단합니다."
  exit 1
fi

echo "== 1. consumer lag 0 대기 (최대 120초)"
LAG=unknown
for _ in $(seq 1 24); do
  LAG=$(kafka bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group coupon-consumer 2>/dev/null \
    | awk '$2 == "coupon.issued" { s += $6 } END { print s + 0 }')
  [ "$LAG" = 0 ] && break
  sleep 5
done
[ "$LAG" = 0 ] || { echo "consumer lag이 0이 되지 않았습니다 ($LAG). DB가 아직 최신이 아니므로 중단합니다."; exit 1; }

read -r COUNT TOTAL <<< "$(sql "select (select count(*) from coupon where event_id = $ID), total_quantity from coupon_event where id = $ID")"
[ -n "${TOTAL:-}" ] || { echo "이벤트 $ID 가 없습니다"; exit 1; }
echo "   DB 쿠폰 수 = $COUNT, 재고 = $TOTAL"

echo "== 2. 발급자 Set 채우기 (500명씩 SADD)"
redis DEL "$SET_KEY" > /dev/null
# ponytail: user_id를 큰따옴표로 감싸 redis-cli 명령으로 넘긴다. user_id에 큰따옴표나 줄바꿈이 있으면 깨진다
#           (X-User-Id는 지금 u<숫자> 형태). 일반화가 필요하면 RESP 형식으로 만들어 redis-cli --pipe를 쓴다.
sql "select user_id from coupon where event_id = $ID" \
  | awk -v key="$SET_KEY" '{ ids = ids " \"" $0 "\""; n++; if (n == 500) { print "SADD " key ids; ids = ""; n = 0 } }
                           END { if (n) print "SADD " key ids }' \
  | kubectl -n coupon exec -i redis-0 -c redis -- redis-cli > /dev/null
SET=$(redis SCARD "$SET_KEY")
[ "$SET" = "$COUNT" ] || { echo "Set 크기($SET)가 DB 쿠폰 수($COUNT)와 다릅니다. 재고 키를 쓰지 않고 중단합니다 (발급은 계속 503)."; exit 1; }
echo "   발급자 Set = $SET"

echo "== 3. 재고 키 쓰기 (이 순간부터 발급 재개)"
REMAIN=$((TOTAL - COUNT))
# NX: 그 사이 누군가 재고 키를 썼다면 덮어쓰지 않는다
[ "$(redis SET "$STOCK_KEY" "$REMAIN" NX)" = OK ] || { echo "재고 키가 이미 생겼습니다. 상태를 확인하세요."; exit 1; }
echo "   재고 = $(redis GET "$STOCK_KEY")"
echo "== 완료"
