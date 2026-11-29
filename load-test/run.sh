#!/usr/bin/env bash
# [맥미니] 부하 측정 1회: 워밍업 → 측정용 이벤트 생성 → 본 측정(맥미니 CPU 기록) → EVENT_ID 출력
# 사용:
#   닫힌 모델: bash load-test/run.sh <redis|db> [VUS=200] [ITERATIONS=100000]
#   열린 모델: RATE=800 bash load-test/run.sh <redis|db>     (초당 800건 × DURATION, 기본 2m)
#   STOCK(기본 10000), WARMUP(기본 2000, 0이면 생략), DURATION, MAX_VUS(기본 2000), BASE_URL 환경 변수로 바꿀 수 있다.
set -euo pipefail
cd "$(dirname "$0")/.."

MODE=${1:?"사용: bash load-test/run.sh <redis|db> [VUS] [ITERATIONS]"}
VUS=${2:-200}
ITERATIONS=${3:-100000}
BASE_URL=${BASE_URL:-http://172.30.1.78:30080}
STOCK=${STOCK:-10000}
WARMUP=${WARMUP:-2000}
RATE=${RATE:-}
DURATION=${DURATION:-2m}
MAX_VUS=${MAX_VUS:-2000}
[[ $MODE == redis || $MODE == db ]] || { echo "MODE는 redis 또는 db"; exit 1; }
mkdir -p load-test/results

new_event() {
  curl -sf -XPOST "$BASE_URL/events" -H 'Content-Type: application/json' \
    -d "{\"name\":\"$1\",\"totalQuantity\":$2,\"openAt\":\"2026-01-01T00:00:00Z\"}" \
    | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])'
}

# 워밍업: JIT 컴파일, 커넥션 풀, 이벤트 캐시를 데운다. 결과는 버린다.
# 성능 측정이 아닌 장애 실습에서는 WARMUP=0으로 건너뛴다.
if [ "$WARMUP" -gt 0 ]; then
  echo "== 워밍업 ${WARMUP}건 (mode=$MODE). 정상이면 20초 안에 끝난다. 오래 걸리면 클러스터 상태를 먼저 확인"
  W=$(new_event "warmup-$MODE" "$WARMUP")
  START=$(date +%s)
  k6 run -q -e MODE="$MODE" -e EVENT_ID="$W" -e VUS=50 -e ITERATIONS="$WARMUP" -e QUIET=1 \
    -e BASE_URL="$BASE_URL" load-test/issue-spike.js > /dev/null
  echo "   워밍업 완료: $(( $(date +%s) - START ))초"
  sleep 5
else
  echo "== 워밍업 생략 (WARMUP=0)"
fi

ID=$(new_event "m4-$MODE" "$STOCK")
if [ -n "$RATE" ]; then
  NAME=$MODE-r$RATE-$ID
  echo "== 본 측정 (열린 모델): mode=$MODE event=$ID stock=$STOCK rate=${RATE}/s duration=$DURATION"
else
  NAME=$MODE-$ID
  echo "== 본 측정 (닫힌 모델): mode=$MODE event=$ID stock=$STOCK vus=$VUS iterations=$ITERATIONS"
fi
CPU_LOG=load-test/results/$NAME-cpu.txt

# 맥미니 CPU를 5초마다 기록한다 (k6와 VM이 CPU를 나눠 쓰므로 포화 여부를 확인하려고)
top -l 0 -s 5 -n 0 | grep --line-buffered 'CPU usage' > "$CPU_LOG" &
TOP_PID=$!
trap 'kill "$TOP_PID" 2>/dev/null || true' EXIT

k6 run -e MODE="$MODE" -e EVENT_ID="$ID" -e VUS="$VUS" -e ITERATIONS="$ITERATIONS" \
  -e RATE="$RATE" -e DURATION="$DURATION" -e MAX_VUS="$MAX_VUS" \
  -e BASE_URL="$BASE_URL" load-test/issue-spike.js

kill "$TOP_PID" 2>/dev/null || true
# 형식: "CPU usage: 12.3% user, 4.5% sys, 83.2% idle". 첫 표본은 부팅 이후 누적값이라 버린다.
awk 'NR > 1 { for (i = 1; i <= NF; i++) if ($i == "idle") { v = $(i-1); sub("%", "", v); s += 100 - v; n++; if (100 - v > m) m = 100 - v } }
     END { if (n) printf "== 맥미니 CPU 사용률: 평균 %.1f%%, 최대 %.1f%% (%d개 표본, 90%% 넘으면 무효)\n", s/n, m, n
           else print "== 맥미니 CPU 사용률: 표본 없음 (측정이 5초보다 짧음)" }' "$CPU_LOG"
echo "EVENT_ID=$ID"
