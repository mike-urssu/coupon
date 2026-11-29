# M5 장애 실습 리포트

- 계획: `docs/superpowers/plans/2026-11-29-m5-failure-drills.md`
- 공통 부하: A 방식 열린 모델 200 req/s × 4분, 재고 60,000 (`RATE=200 DURATION=4m STOCK=60000 bash load-test/run.sh redis`)
- 장애 주입: 본 측정 시작 약 1분 후
- 결과 파일: `load-test/results/redis-r200-<event id>.json`

## 요약

| Drill | 장애 | 사용자 영향 | 정합성 | 핵심 발견 |
|---|---|---|---|---|
| 1 | Kafka broker 1대 삭제 | 없음 (max 496ms) | PASS | RF 3 + `min.insync.replicas=2`가 broker 1대 장애를 숨긴다 |
| 2 | Kafka broker 2대 삭제 | 503 5.5%, p99 2.81s | FAIL → reconcile → PASS | 발행 타임아웃은 "결과 모름". 503을 받은 2명이 DB에 저장됐다 |
| 3 | Redis 재시작 (키 유실) | 503, p99 4.34s, 최대 10s | PASS | Redis 명령 타임아웃 기본 60초 때문에 "느리게 실패"했다 |
| 3b | 같음 + 타임아웃 500ms, 부하 중 재적재 | 503, p99 108ms | PASS | 빠른 실패. "Set 먼저, 재고 키 마지막" 순서로 재적재 중에도 중복 0 |
| 4 | worker-2 drain | 연결 오류 847, DB 중단 중에도 발급 계속 | PASS | 입구(Traefik 1개)와 Prometheus가 단일 장애점. PDB가 drain을 막았다 |
| 4b | DLT 메시지 재처리 | 없음 | PASS | `replay-dlt.sh` → `reconcile-redis.sh` → `verify.sh` 복구 절차 검증 |
| 5 | HPA 확장/축소 (800 req/s) | 1회차 ERROR 53, p99 1.65s | 1회차 FAIL → reconcile → PASS | 확장은 정상. Redis 타임아웃 후 "에러인데 Redis에는 발급"된 50명 |

**전체 결론**
- **200을 받은 발급은 모든 drill에서 DB에 남았다.** 초과 발급과 중복 발급은 한 번도 없었다. DB 상한과 유니크 제약이 최종 방어선 역할을 했다.
- 어긋남은 모두 **타임아웃의 "결과 모름"**에서 나왔다. Drill 2는 Kafka 발행, Drill 5는 Redis Lua였고, 방향은 서로 반대였다 (DB > Redis, Redis > DB). 둘 다 `reconcile-redis.sh`로 DB 기준 복구가 됐다.
- 클러스터 쪽 약점은 상태 저장 서비스보다 **입구와 관측**이었다 (Traefik 1개, Prometheus가 서비스와 같은 노드).
- runbook은 실제로 돌려 봐야 믿을 수 있다. `replay-dlt.sh`는 처음 실행했을 때 동작하지 않았다.

## 후속 과제

| 우선 | 과제 | 근거 |
|---|---|---|
| 높음 | Redis `tryIssue` 타임아웃의 결과 불명 처리 (요청 ID로 Lua 결과를 기록하고 재조회 등) | Drill 5 |
| 높음 | Traefik replica 2개 이상, 노드 분산 | Drill 4 |
| 높음 | 로그 중앙화 (Loki 등), 반복 예외의 스택 트레이스 축약 | Drill 2, 5 (원인 로그가 회전, Pod 삭제로 사라짐) |
| 중간 | 모니터링을 서비스와 다른 장애 영역에 배치 | Drill 4 |
| 중간 | consumer 확장 (파티션 6개까지) 또는 배치 저장 | Drill 5 (저장 초당 약 350건 < 발급 초당 약 760건) |
| 중간 | 보상 중 Redis 예외가 500으로 나가는 경로 정리 (모두 503) | Drill 3b, 4의 기타 5xx |
| 중간 | 주기적 reconcile 또는 불일치 알람 | Drill 2, 5 |
| 낮음 | Kafka broker 배치 2+1 → 노드 3대 분산, local-path 대신 노드 이동 가능한 스토리지 | Drill 2, 4 |
| 낮음 | rollback.lua 재고 키 없을 때 INCR 가드, pod별 시계 차이(Redis TIME), k6 워밍업 지연 원인, C 방식 장애 probe | M1 리뷰, M4 |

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

## Drill 2: Kafka broker 2대 장애, controller 과반 상실 (event 40)

**가설:** worker-2의 broker 1, 2를 함께 죽이면 controller 과반과 `min.insync.replicas=2`를 모두 잃는다. 발행이 3초 안에 성공하지 못해 A 방식은 503을 내고 Redis를 보상한다(fail-closed). 200이 나가지 않으므로 유실도 없다.

**주입:** `kubectl -n kafka delete pod coupon-kafka-dual-role-1 coupon-kafka-dual-role-2` (약 11:09:3x UTC)

**결과**

| 항목 | 값 |
|---|---|
| 요청 | 47,722건, ISSUED 42,929 / DUPLICATE 2,163 / **ERROR(503) 2,630** |
| 실패 | 5.51% (모두 503. 연결 오류 0) |
| 지연 | p50 7.6ms, p95 889ms, **p99 2.81s**, max 3.53s (발행 타임아웃 대기) |
| 적체 | VU 최대 443, dropped 279 (응답을 3초씩 기다리는 동안 요청이 쌓임) |
| 맥미니 CPU | 평균 47.2%, 최대 70.5% (유효) |
| Pod 재시작 | 두 broker 모두 약 2초 만에 컨테이너 시작, 21~22초 뒤 Ready. 사용자에게 보인 장애 약 20~30초 |
| 복구 후 ISR | 모두 `0,1,2`. 복구 직후 **6개 파티션 리더가 전부 broker 0**이었다가, 수 분 뒤 원래 분포(0, 1, 2에 2개씩)로 자동 복귀 (preferred leader election) |
| verify | **FAIL**: DB 쿠폰 42,931, Redis 발급자 42,929, Redis 재고 17,071 (DB 기준이면 17,069) |

**FAIL 원인: 실패로 판정된 발행이 실제로는 전달됐다**

DB에만 있는 사용자 2명(`u14786`, `u14794`)을 찾았다. 둘의 `issued_at`(api가 판정하고 발행을 시작한 시각)은 11:09:37.2로, 장애 주입 직후다.

```
11:09:3x   broker 1, 2 삭제
11:09:37.2 두 사용자 판정 → 리더가 사라진 파티션으로 발행 시작
11:09:40   3초 안에 ack 없음 → api가 실패로 판단 → Redis 보상(SREM + INCR) → 사용자에게 503
           메시지는 producer 재시도 또는 broker 기록으로 살아남음
이후       broker 복구 → consumer가 DB에 저장
```

- Redis Set에서 사용자가 빠지는 경로는 보상(rollback) 하나뿐이다. 그래서 "Redis에는 없고 DB에는 있다"는 사실 자체가 이 경로를 증명한다.
- api 로그로 직접 확인하려 했으나, 503마다 스택 트레이스가 남아 로그가 회전되면서 2,630건 중 1줄만 남아 있었다.
- spec 3장과 M1 리뷰 C1에서 예상한 시나리오다. **초과 발급은 아니다** (42,931 ≤ 60,000). 남는 문제는 두 가지다.
  - 503을 받은 2명이 실제로는 쿠폰을 가지고 있다.
  - Redis는 그 2자리를 빈자리로 안다. 재고가 끝까지 팔리면 Redis가 2명에게 더 200을 주고, 그 메시지는 consumer의 DB 상한에 걸려 DLT로 간다. 그러면 200을 받았는데 쿠폰이 없는 사용자 2명이 생긴다.

**복구:** `load-test/reconcile-redis.sh 40` → 2명 반영, Redis 재고 17,071 → 17,069, verify **PASS**. 스크립트는 이번에 새로 만들었다. DB에만 있는 사용자를 Redis Set에 넣고 그 수만큼 재고를 줄인다. 사용자마다 "SADD로 새로 들어갔을 때만 DECR"을 Lua로 원자적으로 실행하므로, 발급 중에도 안전하고 여러 번 실행해도 결과가 같다.

**배운 점**
- fail-closed는 의도대로 동작했다. 장애 동안 발급을 멈췄고, 초과 발급은 없었다.
- "타임아웃 = 실패"가 아니다. 타임아웃은 "결과를 모른다"이다. 결과를 모르는 상태에서 보상하면 Redis와 DB가 어긋날 수 있고, 그래서 DB 상한(최종 방어선)과 사후 대조(reconcile)가 필요하다.
- 장애 중에는 로그가 폭증해서 원인 추적에 필요한 초반 로그가 먼저 사라진다. 로그를 클러스터 밖(Loki 등)에 모으고, 반복되는 예외의 스택 트레이스를 줄여야 한다.
- 두 broker가 같은 노드에 있으면 노드 하나의 문제로 Kafka 전체가 멈춘다. 2+1 배치의 대가가 그대로 드러났다.

## Drill 3: Redis 재시작과 재적재 (event 42)

**가설:** redis-0을 재시작하면(persistence 꺼짐) 모든 키가 사라져 A 방식은 전부 503이 되고, 200은 나가지 않는다. `reseed-redis.sh`로 DB 기준 재적재하면 발급이 재개되고 중복이나 초과 발급이 없다.

**주입:** `kubectl -n coupon delete pod redis-0` → 3초 만에 `2/2 Running`, `DBSIZE` 0

**결과**

| 항목 | 값 |
|---|---|
| 요청 | 47,467건, ISSUED 13,074 (장애 전) / **ERROR(503) 33,692** / DUPLICATE 665 |
| k6 오류 | `status_network` 36 (k6 10초 타임아웃) |
| 지연 | p50 1.75ms, p95 8.6ms, **p99 4.34s, max 10s** |
| 적체 | VU 최대 734, dropped 534 |
| 재적재 | DB 13,074명 → 발급자 Set 13,074, 재고 46,926 |
| verify | **PASS**. k6 ISSUED 13,074 = DB 쿠폰 13,074 (200을 받은 발급은 하나도 사라지지 않음) |
| 다른 이벤트 | 재적재하지 않은 event 1은 계속 503 (의도대로) |

**확인된 것:** 키가 사라진 뒤 200은 한 건도 나가지 않았다 (fail-closed). DB 기준 재적재로 Redis와 DB가 정확히 맞았다.

**가설과 다른 점 1: 503이 즉시 나오지 않았다.** p99 4.34초, 최대 10초(k6 타임아웃)까지 걸렸다. api에 Redis 명령 타임아웃(`spring.data.redis.timeout`)을 설정하지 않아 Lettuce 기본값 60초가 적용됐고, Redis가 다시 뜨고 재연결되는 몇 초 동안 들어온 요청이 응답 없는 연결을 기다렸다. "빠르게 실패"가 아니라 "느리게 실패"였고, 그 사이 VU 734개가 쌓였다. → Drill 3b에서 타임아웃 500ms로 다시 측정한다.

**가설과 다른 점 2: 재적재가 부하 종료 후에 실행됐다.** 트래픽이 흐르는 중의 재적재(Review Focus 2)는 검증되지 않았다. → Drill 3b에서 부하 중(2분 시점)에 재적재한다.

## Drill 3b: Redis 타임아웃 500ms + 트래픽 중 재적재 (event 44)

Drill 3에서 남은 두 가지를 확인하려고 다시 했다. 변경: `SPRING_DATA_REDIS_TIMEOUT=500ms`, `SPRING_DATA_REDIS_CONNECT_TIMEOUT=1s` (공통 ConfigMap). 1분에 Redis 삭제, **2분에 부하가 흐르는 중 재적재**.

| 항목 | Drill 3 (기본 60초) | Drill 3b (500ms) |
|---|---|---|
| 503 | 33,692 | 18,021 (장애 약 90초) |
| p99 / max | 4.34s / 10s | **108ms / 538ms** |
| k6 연결 오류 (`status_network`) | 36 | **0** |
| 최대 VU / dropped | 734 / 534 | **101 / 0** |
| 기타 5xx (`status_5xx_other`) | 0 | 3 |
| verify | PASS | **PASS** |

- **빠른 실패:** 명령 타임아웃을 두자 Redis 장애 중에도 503이 거의 즉시 나왔고, 요청 적체가 사라졌다.
- **트래픽 중 재적재 (Review Focus 2):** 재적재 시점 DB 11,802건 → 발급자 Set 11,802 → 재고 48,127 기록. 직후 ISSUED가 초당 약 190으로 회복됐다. 최종 **k6 ISSUED 28,959 = DB 28,959 = Redis Set 28,959**, 중복 0. "발급자 Set 먼저, 재고 키 마지막" 순서가 재적재 중의 중복 발급을 막았다.
- **기타 5xx 3건:** 503이 아닌 5xx. 보상(rollback) 중 Redis 예외가 처리되지 않고 500으로 나가는 경로(M1 리뷰에서 미룬 Minor)로 추정한다. 장애 시 응답 코드가 섞이면 클라이언트 재시도 정책이 흔들리므로 후속 과제로 둔다.

**배운 점**
- fail-closed는 "빨리" 실패해야 의미가 있다. 느리게 실패하면 요청 스레드와 클라이언트 연결이 묶여 장애가 다른 곳으로 번진다. 외부 의존성(Redis, Kafka, DB)마다 타임아웃을 명시한다.
- Redis 유실은 DB를 기준으로 재구성할 수 있다. 단, 재구성 순서(상태를 다 만든 뒤 마지막에 "열림" 표시)가 정합성을 결정한다.

## Drill 4: worker-2 drain (event 47)

**가설:** api, consumer는 worker-1로 옮겨 간다. postgres-0과 broker 1/2는 볼륨이 worker-2에 묶여 `Pending`이 되고, Kafka PDB가 두 번째 broker의 eviction을 막아 drain이 멈춘다. DB가 없어도 A 방식은 계속 200을 주고, consumer lag이 쌓인다. 일부 메시지는 DLT로 가지만 DB 커넥션 대기(30초) 때문에 소수일 것이다.

**주입:** `kubectl drain lima-worker-2 --ignore-daemonsets --delete-emptydir-data --timeout=180s`

**drain이 쫓아낸 Pod:** traefik, coupon-api 1, coupon-consumer 1, postgres-0, broker 1, prometheus, prometheus-operator, local-path-provisioner. broker 2는 `Cannot evict pod as it would violate the pod's disruption budget`로 5초마다 거부됐다.

**결과**

| 항목 | 값 |
|---|---|
| 요청 | 46,844건, **ISSUED 43,753** / DUPLICATE 2,211 |
| k6 연결 오류 (`status_network`) | **847** (연결 대기 최대 8.78s, k6 10초 타임아웃) |
| 기타 5xx | 33 |
| 적체 | VU 최대 1,311, dropped 1,157 |
| consumer lag | DB 복구 후 최대 약 5K → 0 |
| DLT | **0** |
| verify | **PASS** (replay 없이). 200을 받은 43,753건이 모두 DB에 있다 |

**가설대로 된 것**
- PDB가 broker 2의 eviction을 막아 Kafka는 2/3(broker 0, 2)으로 계속 동작했다.
- PostgreSQL이 멈춘 동안에도 A 방식은 계속 발급했다. 요청 경로에 DB가 없기 때문이다.
- DLT로 간 메시지는 없었다. consumer가 커넥션을 30초씩 기다리며 재시도하는 사이 DB가 돌아왔고, 밀린 메시지는 lag으로 쌓였다가 모두 저장됐다.

**예상하지 못한 것**
1. **Traefik이 1개뿐이었고 worker-2에 있었다.** 옮겨 가는 동안 NodePort 뒤에 받아 줄 Pod가 없어 연결이 8~10초씩 묶였다 (`status_network` 847, VU 1,311). 외부 입구가 단일 장애점이었다.
2. **Prometheus가 worker-2에 있었다.** local-path 볼륨 때문에 다른 노드로 가지 못하고 멈춰, 장애 구간의 지표가 비었다 (Grafana에 구멍). 장애가 났을 때 모니터링도 같이 죽었다.
3. **`replay-dlt.sh`가 동작하지 않았다.** Kafka 4.3 콘솔 도구가 옵션 사용 중단 경고를 표준 출력에 찍어, 스크립트가 경고 문장을 DLT 메시지 1건으로 읽고 재발행에 실패했다. 이번에는 DLT가 비어 있어 피해가 없었지만, 실제 장애였다면 복구가 실패했다. 새 옵션(`--formatter-property` 등)으로 고치고 Drill 4b에서 실제 메시지로 검증한다.

**배운 점**
- 서비스의 상태 저장 구성 요소(DB, Kafka)뿐 아니라 **입구(Traefik)와 관측(Prometheus)도 장애 영역**이다. 입구는 replica 2개 이상으로 노드에 나눠 두고, 모니터링은 서비스와 다른 장애 영역에 둔다.
- PodDisruptionBudget은 drain 같은 "계획된 중단"에서 Kafka의 과반을 지켜 줬다. 대신 drain이 끝나지 않는다. 볼륨이 노드에 묶인 구성(local-path)에서는 노드 유지보수 자체가 어렵다.
- **한 번도 실제로 돌려 보지 않은 runbook은 믿을 수 없다.**

## Drill 4b: DLT 재처리 실제 검증 (event 46)

**목적:** Drill 4에서 고친 `replay-dlt.sh`가 실제 DLT 메시지를 처리하는지 확인한다.

**주입:** `kafka-console-producer.sh`로 `coupon.issued.DLT`에 테스트 메시지 1건(`userId=dlt-test-1`, key와 값은 탭으로 구분)을 넣었다. consumer가 DB 저장에 실패해 DLT로 보낸 상황을 흉내 낸다.

**결과**

| 단계 | 결과 |
|---|---|
| `replay-dlt.sh` 1회차 | 메시지를 `coupon.issued`로 재발행했다. consumer가 DB에 저장했다 (DB 48 → 49명) |
| `replay-dlt.sh` 2회차 | `읽은 메시지 = 0`. 이미 처리한 메시지를 다시 처리하지 않았다 (consumer group offset) |
| `reconcile-redis.sh 46` | DB에만 있는 사용자 1명(`dlt-test-1`)을 Redis Set에 추가했다. 재고 52 → 51 |
| `verify.sh redis 46` | **PASS**. DB 49 = issued_quantity 49 = Redis Set 49, Redis 재고 51 = 100 - 49 |

**배운 점**
- DLT 복구 절차는 `replay-dlt.sh` → `reconcile-redis.sh` → `verify.sh` 순서로 동작한다. 재처리는 DB를 바꾸지만 Redis는 바꾸지 않으므로, reconcile 단계가 빠지면 verify가 FAIL한다.
- `verify.sh`의 `DLT 누적 메시지`는 토픽에 남은 누적값이라 재처리 후에도 1로 남는다. 알람(`CouponDltMessages`)은 5분 증가량(`increase`) 기준이라 새 메시지가 없으면 5분 뒤 꺼진다.

## Drill 5: HPA 확장과 축소 (event 48, 49)

**목적:** 부하가 오면 coupon-api가 CPU 70% 기준으로 2 → 4개로 늘고, 부하가 끝나면 다시 2개로 줄어드는지 확인한다.

**부하:** `WARMUP=0 RATE=800 DURATION=5m STOCK=1000000 bash load-test/run.sh redis`를 2회 실행했다. 맥미니 CPU는 평균 84.7%로 측정이 유효했다.

**결과**

| 항목 | 1회차 (event 48) | 2회차 (event 49) |
|---|---|---|
| 확장 | 시작 직후 CPU 328%/70% → 같은 분 안에 4개. 새 Pod는 Ready까지 약 31초 | 같음 |
| 축소 | 부하 종료 후 stabilization 60초 뒤 2개 | 같음 |
| ISSUED / DUPLICATE | 227,952 / 11,329 | 228,023 / 11,514 |
| ERROR (5xx) | **53** | 0 |
| p99 | 1.65s | 137ms |
| consumer lag 최대 | 약 108K | 약 23K/파티션 |
| verify | **FAIL**: Redis 228,002명, DB 227,952명 | PASS |

**1회차 FAIL: 에러를 받았는데 Redis에는 발급으로 남은 50명**
- DB 수는 k6 ISSUED와 정확히 같고, DLT도 늘지 않았다. 200을 받은 발급은 모두 저장됐다.
- Redis 안에서는 Set과 재고가 서로 맞았다 (771,998 = 1,000,000 - 228,002). Lua는 실행됐는데 응답은 실패한 요청이다.
- 사용자 입장에서는 에러를 받고 다시 요청하면 DUPLICATE가 나와 쿠폰을 영영 받지 못한다. Drill 2(DB > Redis)와 반대 방향이고, 사용자 피해가 있는 쪽이다.

**원인 (가설, 로그 미확인)**
- `RedisIssueService.decide()`는 `tryIssue`에서 `DataAccessException`이 나면 rollback 없이 ERROR를 반환한다.
- 확장 직후 새 Pod와 기존 Pod가 CPU 포화 상태였다 (p99 1.65s). Lua가 Redis에서는 실행됐지만 응답이 클라이언트 타임아웃(500ms, Drill 3b에서 설정)을 넘었을 수 있다. 앱은 결과를 모르니 ERROR를 내고 끝난다.
- 에러를 낸 Pod는 축소 때 삭제돼 로그가 사라졌다. 2회차는 Pod 로그를 10초마다 파일로 저장하며 돌렸지만 에러가 재현되지 않았다. 1회차는 직전 Drill 뒤 처음 늘어난 Pod였고, 2회차는 그보다 덜 차가운 상태였던 것으로 보인다.

**복구:** `reconcile-redis.sh`에 `REMOVE_REDIS_ONLY=1` 옵션을 추가했다. Redis에만 있는 사용자를 Set에서 빼고 재고를 돌려준다. rollback.lua처럼 "SREM이 지웠을 때만 INCR"이라 두 번 실행해도 안전하다. k6 ISSUED = DB이고 DLT가 늘지 않은 경우에만 쓴다. event 48에 실행해 50명을 제거했고, verify **PASS**.

**배운 점**
- HPA는 계획대로 동작했다. 확장에는 Pod 준비 약 30초가 걸리고, 그동안 기존 Pod가 포화를 버텨야 한다.
- **타임아웃은 "실패"가 아니라 "결과를 모름"이다.** Drill 3b에서 Redis 타임아웃을 줄여 응답 지연은 잡았지만, 대신 "실행됐는지 모르는" 요청이 생겼다. Kafka 발행(Drill 2)과 같은 종류의 문제가 Redis 쪽에도 있다.
- 장애 원인을 남기려면 로그가 Pod 수명보다 오래 살아야 한다. 로그 중앙화가 필요하다.
- HPA는 api에만 걸려 있다. consumer(DB 저장 초당 약 350건)는 발급 속도(초당 약 760건)를 따라가지 못해 lag이 쌓였다. 부하가 끝난 뒤 따라잡았지만, 쿠폰이 DB에 보이기까지 수 분이 걸렸다.

**후속 과제**
- `tryIssue` 타임아웃 처리: 타임아웃이면 rollback을 시도하는 방법이 있다. 다만 원래 결과가 DUPLICATE였다면 정당한 발급자를 지우게 된다. 요청 ID로 Lua 결과를 기록해 두고 다시 조회하는 방식 등을 검토해야 한다.
- consumer 확장 (파티션 6개까지) 또는 배치 저장.
