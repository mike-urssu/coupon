#!/usr/bin/env bash
# [맥북] Runbook: coupon.issued.DLT에 쌓인 메시지를 coupon.issued로 다시 보낸다.
# 사용: bash load-test/replay-dlt.sh
#
# 언제: DB 장애 같은 일시 장애가 끝난 뒤. consumer가 재시도(1초 × 3회)를 다 쓰고 DLT로 보낸 발급은
#       사용자가 이미 200을 받았으므로 반드시 DB에 저장돼야 한다.
# 안전한 이유: consumer는 (event_id, user_id) 기준 멱등이라, 같은 메시지를 여러 번 처리해도 쿠폰은 1건이다.
# 진행 위치: consumer group 'dlt-replay'의 offset으로 이미 재처리한 DLT 메시지를 기억한다. 다시 실행하면 새로 쌓인 것만 보낸다.
#   처음부터 다시 보내려면:
#   kubectl -n kafka exec coupon-kafka-dual-role-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
#     --group dlt-replay --topic coupon.issued.DLT --reset-offsets --to-earliest --execute
# 주의: 상한 초과(over capacity)로 DLT에 간 메시지는 다시 보내도 또 DLT로 간다. consumer 로그로 원인을 먼저 확인한다.
set -euo pipefail
BROKER=coupon-kafka-dual-role-0
TMP=$(mktemp)
trap 'rm -f "$TMP"' EXIT
TAB=$'\t'

echo "== 1. DLT에서 아직 재처리하지 않은 메시지 읽기 (새 메시지가 10초 없으면 종료)"
# Kafka 4.x: --property 대신 --formatter-property (예전 옵션은 경고를 표준 출력에 찍어 메시지와 섞인다)
kubectl -n kafka exec "$BROKER" -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic coupon.issued.DLT --group dlt-replay --from-beginning --timeout-ms 10000 \
  --formatter-property print.key=true --formatter-property key.separator="$TAB" 2>/dev/null \
  | grep "$TAB" > "$TMP" || true     # "key<TAB>value" 형태의 줄만 메시지로 본다 (경고, 안내 문구 제외)
N=$(grep -c . "$TMP" || true)
echo "   읽은 메시지 = $N"
[ "$N" -gt 0 ] || { echo "== 재처리할 메시지가 없습니다"; exit 0; }
head -3 "$TMP" | sed 's/^/   예: /'

echo "== 2. coupon.issued로 다시 발행 (key = userId 유지 → 같은 파티션)"
kubectl -n kafka exec -i "$BROKER" -- bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic coupon.issued --reader-property parse.key=true --reader-property key.separator="$TAB" \
  --command-property acks=all < "$TMP"
echo "== 완료: $N 건 재발행. consumer lag이 0이 된 뒤 verify.sh로 확인하세요"
