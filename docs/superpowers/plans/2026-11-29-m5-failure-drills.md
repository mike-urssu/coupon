# M5: 장애 실습 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 발급 트래픽이 흐르는 중에 Kafka broker 장애, Redis 재시작, worker 노드 drain을 일으키고, 시스템이 초과 발급 없이 버티는지(fail-closed) 확인하고, 복구 절차(runbook)를 만들어 검증하고, HPA로 api가 자동 확장되는지 본다.

**Architecture:** 실습마다 "가설 → 부하 시작 → 장애 주입 → 관찰 → 복구 → 정합성 검증 → 기록" 순서로 진행한다. 부하는 M4의 k6 열린 모델(맥미니)로 낮은 속도의 발급을 계속 흘린다. 장애 주입과 관찰은 맥북의 kubectl, Grafana로 한다. 복구 도구(Redis 재적재, DLT 재처리)는 스크립트로 만들어 runbook으로 남긴다.

**Tech Stack:** kubectl, k6, Grafana, Strimzi, bash, HorizontalPodAutoscaler(autoscaling/v2) + metrics-server

**Spec:** `docs/superpowers/specs/2026-11-18-coupon-issuance-design.md` (1장 성공 기준 4, 3장 알려진 한계, 6장 에러 처리, 8장 M5)

## 실행 방식

- **Claude (맥북):** 스크립트, HPA 매니페스트, k6 보완, 실습 리포트를 작성한다.
- **사용자:** 장애 주입과 복구 명령을 직접 실행한다. 부하는 맥미니, 나머지는 맥북에서 한다. 실습마다 k6 요약, verify 출력, Grafana 스크린샷, 관찰한 내용을 Claude에게 준다.
- 모든 실습은 되돌릴 수 있다. **PVC와 PV는 절대 지우지 않는다** (데이터가 사라진다).

## Global Constraints

- 실습 중 부하: `WARMUP=0 RATE=200 DURATION=4m STOCK=60000 bash load-test/run.sh redis` (A 방식, 장애 실습이라 워밍업 생략). 재고가 4분 내내 남아 있어야 발급 경로(Redis → Kafka → consumer → DB)가 계속 동작한다. 200 × 240초 = 48,000건 < 60,000
- 장애는 부하 시작 후 약 1분 뒤에 주입한다 (안정 상태를 먼저 확인)
- 배치 (`k8s/README.md`): worker-1 = broker 0, redis-0 / worker-2 = broker 1, 2, postgres-0
- 정합성 기준(필수): 실습이 끝나고 복구한 뒤 `verify.sh` PASS. 특히 **초과 발급 0**은 어떤 장애에서도 지켜져야 한다
- 장애 중 A 방식의 503은 허용된다(fail-closed). 장애 중 200을 받은 발급은 복구 후 반드시 DB에 있어야 한다
- 결과는 `docs/reports/2026-11-29-m5-failure-drills.md`에 실습별로 기록한다

## Review Focus

1. **장애 중 200을 받았는데 DB에 없는 발급:** consumer가 DB 장애를 3초 재시도 후 DLT로 보내면, 사용자에게 확정된 발급이 사라진다. → Drill 4에서 DLT 적재를 관찰하고, `replay-dlt.sh`로 복구한 뒤 verify PASS를 확인한다. 근본 수정은 리포트의 후속 과제로 남긴다.
2. **Redis 재적재 중 경쟁:** 재적재 도중 요청이 들어오면, 발급자 Set이 덜 채워진 상태에서 판정돼 중복 발급이 날 수 있다. → `reseed-redis.sh`는 발급자 Set을 먼저 채우고 재고 키를 **마지막에** 쓴다. 재고 키가 없으면 Lua가 503을 내므로, 재고 키가 생기는 순간이 곧 재개 시점이 된다. Drill 3에서 부하를 흘리는 중에 재적재하고 verify로 확인한다.
3. **drain이 영원히 멈춤:** local-path 볼륨 때문에 쫓겨난 Pod가 다른 노드에서 뜨지 못하고, Kafka의 PodDisruptionBudget이 다음 eviction을 막는다. → `kubectl drain --timeout=180s`로 시간 제한을 두고, 멈춘 상태 자체를 관찰 대상으로 기록한 뒤 `uncordon`한다.
4. **HPA와 kustomize의 replicas 충돌:** Deployment에 `replicas: 2`가 있으면 `kubectl apply -k`를 할 때마다 HPA가 늘린 수가 2로 되돌아간다. → Task 0에서 Deployment의 `replicas`를 지우고 HPA의 `minReplicas`가 관리하게 한다.
5. **k6 실패 원인 미상:** M4에서 상태 코드를 기록하지 않아 실패 원인을 몰랐다. 장애 중에는 503과 연결 오류를 구분해야 한다. → Task 0에서 상태 코드별 카운터를 추가한다.

---

## File Structure

```
load-test/issue-spike.js            # (수정) result_other를 상태 코드별로 세분
load-test/reseed-redis.sh           # [맥북] DB 기준으로 Redis 재고와 발급자 Set 재적재 (runbook)
load-test/replay-dlt.sh             # [맥북] coupon.issued.DLT → coupon.issued 재발행 (runbook)
k8s/coupon/hpa.yaml                 # coupon-api HPA (min 2, max 4, CPU 70%)
k8s/coupon/coupon-api.yaml          # (수정) replicas 제거
k8s/coupon/kustomization.yaml       # (수정) hpa.yaml 추가
k8s/README.md                       # (수정) runbook 절 추가
docs/reports/2026-11-29-m5-failure-drills.md
```

---

### Task 0: 실습 도구 준비 (Claude)

**Interfaces:**
- `reseed-redis.sh <EVENT_ID>`: consumer lag 0 대기 → DB 쿠폰 보유자를 `coupon:{id}:issued`에 SADD(500명씩) → `SET coupon:{id}:stock (total - count)` → SCARD와 GET으로 확인
- `replay-dlt.sh`: DLT의 key와 value를 그대로 `coupon.issued`에 다시 발행. 끝나면 재처리 건수 출력. consumer가 멱등이라 두 번 실행해도 안전
- k6 카운터 추가: `status_5xx_other`(503 외 5xx), `status_4xx_other`(404 등), `status_network`(상태 0: 연결 실패, 타임아웃)

- [ ] **Step 1:** `issue-spike.js`의 `result_other`를 위 3개로 나눈다 (`result_other`는 그 외)
- [ ] **Step 2:** `reseed-redis.sh`, `replay-dlt.sh` 작성. 주석으로 "언제, 왜, 순서가 중요한 이유"를 단다. `bash -n` 확인
- [ ] **Step 3:** `k8s/coupon/hpa.yaml`(`autoscaling/v2`, target `coupon-api`, min 2, max 4, CPU `averageUtilization: 70`, scaleDown `stabilizationWindowSeconds: 60`), `coupon-api.yaml`에서 `replicas` 제거, kustomization에 추가. `kubectl kustomize` 확인
- [ ] **Step 4:** `k8s/README.md`에 runbook 절(Redis 재시작 후 재적재, DLT 재처리, drain 후 복구) 추가. 커밋 후 push

---

### Drill 1: Kafka broker 1대 장애

**가설:** broker 0(worker-1)을 죽여도 나머지 2대로 `min.insync.replicas=2`가 충족돼 쓰기가 계속된다. broker 0이 리더였던 파티션은 리더가 바뀌는 수 초 동안 발행이 지연되고, 일부는 3초 타임아웃으로 503 + Redis 보상이 될 수 있다. Pod는 같은 노드에서 다시 뜨고(볼륨이 거기 있으므로), 복제가 따라잡으면 ISR이 3으로 돌아온다. 초과 발급 0.

- [ ] **Step 1: [맥미니] 부하 시작:** `cd ~/projects/coupon && git pull && RATE=200 DURATION=4m STOCK=60000 bash load-test/run.sh redis`
- [ ] **Step 2: [맥북] 1분 뒤 장애 주입과 관찰**

```bash
kubectl -n kafka delete pod coupon-kafka-dual-role-0
kubectl -n kafka get pods -w                                   # 다시 Running이 될 때까지
kubectl -n kafka exec coupon-kafka-dual-role-1 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic coupon.issued | grep -o 'Leader: [0-9]*.*Isr: [0-9,]*'
```
관찰: 삭제 직후 Isr에서 0이 빠지고 리더가 1, 2로 옮겨 가는지. 복구 후 Isr이 다시 3개가 되는지. Grafana: 초당 발급 결과의 ERROR, p99, consumer lag.

- [ ] **Step 3: [맥북] 검증:** `bash load-test/verify.sh redis <EVENT_ID>` → PASS. k6 요약의 `result_error`(503) 건수 기록

---

### Drill 2: Kafka broker 2대 장애 (controller 과반 상실)

**가설:** worker-2의 broker 1, 2를 함께 죽이면 controller 과반(2/3)과 `min.insync.replicas=2`를 모두 잃는다. 발행이 3초 안에 성공하지 못해 A 방식은 503을 내고 Redis를 보상한다(fail-closed). 200은 나가지 않으므로 유실도 없다. Pod가 다시 뜨면 자동으로 회복된다. 초과 발급 0.

- [ ] **Step 1: [맥미니] 부하 시작** (Drill 1과 같은 명령)
- [ ] **Step 2: [맥북] 1분 뒤 장애 주입**

```bash
kubectl -n kafka delete pod coupon-kafka-dual-role-1 coupon-kafka-dual-role-2
kubectl -n kafka get pods -w
```
관찰: Grafana 초당 발급 결과에서 `redis ERROR`가 치솟고 `redis ISSUED`가 0이 되는 구간, 회복까지 걸린 시간, api 로그의 `publish failed, rolling back`(`kubectl -n coupon logs deploy/coupon-api --tail=20`).

- [ ] **Step 3: [맥북] 검증:** verify PASS. 특히 `Redis 재고 = 재고 - 발급 수`가 맞아야 보상이 정확했다는 뜻이다

---

### Drill 3: Redis 재시작과 재적재

**가설:** redis-0을 재시작하면(persistence 꺼짐) 모든 키가 사라진다. 이후 A 방식 요청은 전부 503(`stock key missing, failing closed`)이 되고, 200은 하나도 나가지 않는다. C 방식은 영향이 없다. `reseed-redis.sh`로 DB 기준 재적재하면 발급이 재개되고, 재적재 전후로 중복이나 초과 발급이 없다.

- [ ] **Step 1: [맥미니] 부하 시작** (같은 명령)
- [ ] **Step 2: [맥북] 1분 뒤 장애 주입**

```bash
kubectl -n coupon delete pod redis-0
kubectl -n coupon exec redis-0 -c redis -- redis-cli DBSIZE      # 0 (모든 키 유실)
```
관찰: Grafana의 `redis ERROR` 급증, `redis ISSUED` 0.

- [ ] **Step 3: [맥북] 부하가 흐르는 중에 재적재 (runbook)**

```bash
bash load-test/reseed-redis.sh <EVENT_ID>
```
관찰: 재적재 직후 `redis ISSUED`가 다시 나오는지.

- [ ] **Step 4: [맥북] 검증:** verify PASS. 워밍업 이벤트처럼 재적재하지 않은 다른 이벤트는 계속 503인 것도 확인한다 (`curl -XPOST .../events/<다른 id>/issue -H 'X-User-Id: x'` → 503)

---

### Drill 4: worker-2 drain (PostgreSQL과 Kafka 2대가 있는 노드)

**가설:**
- api, consumer Pod는 worker-1로 옮겨 가서 다시 뜬다.
- postgres-0과 broker 1/2는 볼륨이 worker-2에 있어서 다른 노드에서 뜨지 못하고 `Pending`이 된다.
- Kafka의 PodDisruptionBudget(최대 1대 중단)이 두 번째 broker의 eviction을 막아 drain이 멈춘다. 그래서 broker는 1대만 내려가고, 2/3이 살아 있어 Kafka는 동작한다.
- PostgreSQL이 멈추므로 C 방식은 실패하고, consumer는 DB 저장을 3초 재시도한 뒤 메시지를 **DLT로 보낸다** (DLT 알람 발생). A 방식은 계속 200을 준다 → **200을 받았는데 DB에 없는 발급이 생긴다** (Review Focus 1).
- uncordon 후 Pod가 돌아오면 `replay-dlt.sh`로 DLT를 재처리해 복구한다.

- [ ] **Step 1: [맥미니] 부하 시작** (같은 명령)
- [ ] **Step 2: [맥북] 1분 뒤 drain**

```bash
kubectl drain lima-worker-2 --ignore-daemonsets --delete-emptydir-data --timeout=180s
```
- `--ignore-daemonsets`: 노드마다 하나씩 도는 Pod(calico-node, node-exporter)는 옮길 수 없으므로 건너뛴다
- `--delete-emptydir-data`: api의 `/tmp`(emptyDir)는 지워도 되는 임시 데이터다
- `--timeout=180s`: PDB에 막혀 멈추면 3분 뒤 포기한다

관찰 (다른 터미널):
```bash
kubectl get pods -A -o wide | grep -E 'worker-2|Pending'
kubectl get pdb -A
kubectl -n coupon logs deploy/coupon-consumer --tail=20      # sending to DLT
```
Grafana: DLT 적재, consumer lag, `db ERROR`(또는 5xx), Prometheus Alerts의 `CouponDltMessages`.

- [ ] **Step 3: [맥북] 복구 (runbook)**

```bash
kubectl uncordon lima-worker-2
kubectl get pods -A | grep -v Running                         # Pending이 사라질 때까지
bash load-test/replay-dlt.sh
bash load-test/verify.sh redis <EVENT_ID>
```
Expected: replay 전 verify는 FAIL(Redis 발급자 수 > DB 쿠폰 수), replay 후 PASS

---

### Drill 5: HPA (api 자동 확장)

**가설:** api의 CPU 사용률이 요청(250m)의 70%를 넘으면 HPA가 Pod를 최대 4개까지 늘리고, 부하가 끝나면 1분 뒤부터 2개로 줄인다.

- [ ] **Step 1: [맥북] 적용:** `git pull && kubectl apply -k k8s/coupon && kubectl -n coupon get hpa`
- [ ] **Step 2: [맥미니] 부하:** `RATE=1500 DURATION=4m STOCK=10000 bash load-test/run.sh redis`
- [ ] **Step 3: [맥북] 관찰:** `kubectl -n coupon get hpa -w` (TARGETS의 CPU %와 REPLICAS 변화), `kubectl -n coupon get pods -w`. 확장 후 p99와 TPS가 어떻게 바뀌었는지 Grafana로 본다. 맥미니 CPU가 90%를 넘으면 지연 변화는 해석하지 않는다
- [ ] **Step 4: [맥북] 축소 확인:** 부하가 끝나고 몇 분 뒤 REPLICAS가 2로 돌아오는지

---

### Task 6: 실습 리포트 (Claude)

- [ ] `docs/reports/2026-11-29-m5-failure-drills.md`: 실습마다 가설, 실제 결과(503 건수, 회복 시간, DLT 건수, verify), 가설과 다른 점, 배운 점. 마지막에 후속 과제 (consumer의 일시 장애 재시도 전략, Kafka controller 분리, PostgreSQL 볼륨의 노드 종속 해소 등)
- [ ] 커밋 후 push
