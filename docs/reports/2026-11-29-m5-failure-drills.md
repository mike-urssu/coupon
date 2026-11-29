# M5 장애 실습 리포트

- 계획: `docs/superpowers/plans/2026-11-29-m5-failure-drills.md`
- 공통 부하: A 방식 열린 모델 200 req/s × 4분, 재고 60,000 (`RATE=200 DURATION=4m STOCK=60000 bash load-test/run.sh redis`)
- 장애 주입: 본 측정 시작 약 1분 후
- 결과 파일: `load-test/results/redis-r200-<event id>.json`

## Drill 1: Kafka broker 1대 장애 (event 38)

**가설:** broker 0(worker-1)을 죽여도 남은 2대로 `min.insync.replicas=2`가 충족돼 쓰기가 계속된다. 리더가 바뀌는 동안 일부 요청은 3초 발행 타임아웃으로 503 + Redis 보상이 될 수 있다.

**주입:** `kubectl -n kafka delete pod coupon-kafka-dual-role-0`

**결과**

| 항목 | 값 |
|---|---|
| 요청 | 48,001건 (200.0 req/s), ISSUED 45,738 / DUPLICATE 2,263 |
| 503 / 실패 | 0 / 0% |
| 지연 | p50 7.5ms, p95 9.5ms, p99 13.5ms, **max 496ms** |
| 맥미니 CPU | 평균 44.1%, 최대 70.9% (유효) |
| Pod 재시작 | Killing → Scheduled(같은 lima-worker-1) → Started 약 2초 (이미지 캐시) |
| Grafana | 장애 직후 p99 약 35ms로 일시 상승, consumer lag 최대 6 → 수 초 내 0 |
| 복구 후 ISR | 6개 파티션 모두 `0,1,2`. 리더도 실습 전과 같음 (broker 0: 파티션 2, 4) |
| verify | **PASS** (Redis 재고 = 재고 - 발급 수, 발급자 수 = DB 쿠폰 수, DLT 0) |

**가설과 다른 점:** 503이 한 건도 없었다. 리더 이동이 발행 타임아웃(3초)보다 훨씬 빨리 끝나서, 발행이 잠깐(최대 약 0.5초) 늦어졌을 뿐 실패하지 않았다. Pod가 정상 종료(SIGTERM)되면서 broker가 controller에 리더를 미리 넘겨 주는 controlled shutdown 덕분으로 보인다. 정상 종료가 아닌 갑작스러운 장애(노드 전원 차단, 프로세스 강제 종료)라면 장애 감지 시간만큼 더 길어질 수 있다.

**배운 점**
- 복제 3, `min.insync.replicas=2` 구성은 broker 1대 장애를 사용자에게 드러내지 않는다.
- local-path 볼륨 때문에 broker는 같은 노드에서만 다시 뜬다. Pod 장애는 2초 만에 회복되지만, 노드 장애였다면 노드가 돌아올 때까지 2/3으로 운영된다.
