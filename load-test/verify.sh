#!/usr/bin/env bash
# [맥북] 측정 1회의 정합성 판정 (초과 발급, 중복, Redis-DB 일치, consumer lag)
# 사용: bash load-test/verify.sh <redis|db> <EVENT_ID>
set -uo pipefail
MODE=${1:?"사용: bash load-test/verify.sh <redis|db> <EVENT_ID>"}
ID=${2:?"EVENT_ID가 필요합니다"}
FAIL=0
ok()   { echo "  OK    $1"; }
bad()  { echo "  FAIL  $1"; FAIL=1; }
info() { echo "  INFO  $1"; }

sql()   { kubectl -n coupon exec postgres-0 -c postgres -- psql -U coupon -tA -F ' ' -c "$1"; }
redis() { kubectl -n coupon exec redis-0 -c redis -- redis-cli "$@"; }
kafka() { kubectl -n kafka exec coupon-kafka-dual-role-0 -- "$@"; }

echo "== 검증: mode=$MODE event=$ID"

# A 방식은 응답 후 consumer가 비동기로 저장한다. lag이 0이 된 뒤에 세야 정확하다.
if [ "$MODE" = redis ]; then
  LAG=unknown
  for _ in $(seq 1 24); do
    # 열: GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
    LAG=$(kafka bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group coupon-consumer 2>/dev/null \
      | awk '$2 == "coupon.issued" { s += $6 } END { print s + 0 }')
    [ "$LAG" = 0 ] && break
    sleep 5
  done
  [ "$LAG" = 0 ] && ok "consumer lag = 0" || bad "consumer lag = $LAG (120초 안에 0이 되지 않음)"
fi

read -r COUNT ISSUED TOTAL <<< "$(sql "select (select count(*) from coupon where event_id = $ID), issued_quantity, total_quantity from coupon_event where id = $ID")"
[ -n "${TOTAL:-}" ] || { echo "  FAIL  이벤트 $ID 가 없습니다"; exit 1; }
info "DB 쿠폰 수 = $COUNT, issued_quantity = $ISSUED, 재고 = $TOTAL"

[ "$COUNT" -le "$TOTAL" ] && ok "초과 발급 없음 ($COUNT <= $TOTAL)" || bad "초과 발급 ($COUNT > $TOTAL)"
[ "$COUNT" = "$ISSUED" ] && ok "쿠폰 수 = issued_quantity" || bad "쿠폰 수($COUNT) != issued_quantity($ISSUED)"
DUP=$(sql "select count(*) from (select user_id from coupon where event_id = $ID group by user_id having count(*) > 1) d")
[ "$DUP" = 0 ] && ok "중복 발급 없음" || bad "중복 발급 사용자 $DUP 명"
if [ "$COUNT" = "$TOTAL" ]; then ok "재고 전부 발급"
else info "재고 $((TOTAL - COUNT))개 남음 (요청이 재고보다 적었거나 503/보상 발생)"; fi

if [ "$MODE" = redis ]; then
  STOCK=$(redis GET "coupon:{$ID}:stock")
  SET=$(redis SCARD "coupon:{$ID}:issued")
  [ "$STOCK" = "$((TOTAL - COUNT))" ] && ok "Redis 재고($STOCK) = 재고 - 발급 수" || bad "Redis 재고($STOCK) != 재고 - 발급 수($((TOTAL - COUNT)))"
  [ "$SET" = "$COUNT" ] && ok "Redis 발급자 수 = DB 쿠폰 수 ($SET)" || bad "Redis 발급자 수($SET) != DB 쿠폰 수($COUNT)"
fi

# DLT 누적 offset. 측정 전후 값이 같아야 한다 (대시보드 "DLT 적재" 패널과 같은 값)
DLT=$(kafka bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic coupon.issued.DLT 2>/dev/null | awk -F: '{ s += $3 } END { print s + 0 }')
info "DLT 누적 메시지 = $DLT"

[ "$FAIL" = 0 ] && echo "== PASS" || echo "== FAIL"
exit "$FAIL"
