# 선착순 쿠폰 발급 서비스 설계

- 작성일: 2026-11-18
- 상태: 승인 대기

## 1. 목적과 범위

### 목적
실무 역량 학습용 개인 프로젝트. 다음 주제를 직접 구축하고 측정한다.
- k8s 클러스터 구축과 운영 (kubeadm, 노드 장애, drain, 업그레이드)
- MSA 환경의 서비스 분리와 독립 배포
- 대용량 순간 트래픽 처리
- Kafka 기반 비동기 처리
- 모니터링과 병목 분석

추후 공연 티케팅 서비스로 확장할 예정이다.

### 범위 (이번 설계)
- 단일 이벤트에 대량 발급하는 시나리오. 예: 10:00 오픈, 쿠폰 1만 장, 사용자 10만 명.
- 1인 1매 제한.
- 사용자 식별은 `X-User-Id` 헤더로만 한다. 인증 서비스는 만들지 않는다.

### 범위 밖 (추가 시점)
| 항목 | 추가 시점 |
|---|---|
| 인증 서비스, API Gateway (Spring Cloud Gateway) | 티케팅 확장 시 |
| 대기열 (waiting room) | 티케팅 확장 시 |
| 분산 트레이싱 (OTel/Tempo), 로그 수집 (Loki) | 기본 지표 대시보드 완성 후 |
| Redis Sentinel/Cluster | 장애 실습에서 필요해질 때 |
| MetalLB | LoadBalancer 실습이 필요할 때 |
| KEDA (consumer lag 기반 스케일링) | HPA 실습 이후 |
| Outbox 패턴 | Kafka 동기 발행이 측정상 병목일 때 |
| Redis-DB 정합성 검증 배치 | 보상 실패 사례가 실제로 관찰될 때 |
| ArgoCD | 수동 배포가 번거로워질 때 |

### 성공 기준
1. 초과 발급과 중복 발급 0건 (필수).
2. A 방식(Redis+Kafka)과 C 방식(DB baseline)의 TPS와 p99 지연을 같은 조건에서 비교한 리포트.
3. Grafana 한 화면에서 병목 지점을 식별할 수 있다.
4. 장애 실습 3종(Kafka broker kill, worker 노드 drain, Redis 재시작)을 수행하고 결과를 기록한다.

## 2. 아키텍처

```
[맥북 k6] ──HTTP──▶ Traefik (NodePort) ──▶ coupon-api (replica N)
                                             │ ① Redis Lua 판정
                                             │ ② Kafka produce
                                             ▼
                          Redis ◀────────────┘
                          Kafka (Strimzi, KRaft, 3 broker)
                                             │
                                             ▼
                                       coupon-consumer (replica M)
                                             │ INSERT ON CONFLICT DO NOTHING
                                             ▼
                                         PostgreSQL
```

### 서비스
Gradle 멀티모듈 모노레포. 서비스마다 독립 이미지로 배포한다.

**coupon-api**
| 메서드 | 경로 | 설명 |
|---|---|---|
| POST | `/events` | 이벤트 생성. DB에 저장하고 Redis에 재고를 적재한다. |
| POST | `/events/{id}/issue` | A 방식 발급 |
| POST | `/events/{id}/issue-db` | C baseline 발급 |
| GET | `/events/{id}/my-coupon` | 내 쿠폰 조회 (DB 기준) |

**coupon-consumer**
- `coupon.issued` 토픽을 소비해서 DB에 저장한다.
- 실패 시 재시도 후 `coupon.issued.DLT`로 보낸다.

### 기술 스택
- Kotlin 2.x, Spring Boot 4.x, JDK 21. 정확한 버전은 구현 계획 작성 시 최신 안정판으로 확정한다.
- PostgreSQL (Spring Data JPA, Flyway), Redis, Kafka (Strimzi, KRaft)

### 레포 구조
```
coupon/
  coupon-domain/    # JPA 엔티티, Repository, Kafka 메시지 계약, Flyway SQL (api/consumer 공유)
  coupon-api/
  coupon-consumer/
  k8s/          # 앱과 인프라 manifest (Kustomize)
  infra/        # Lima VM 정의, kubeadm 셋업 스크립트
  load-test/    # k6 시나리오, 검증 스크립트
  docs/
```

### 확장성 원칙
- 재고를 원자적으로 차감하는 로직은 `coupon-api` 안의 한 클래스로 둔다. 티케팅 추가 시 실제 공통 부분이 확인되면 그때 모듈로 추출한다.
- 경계는 지금부터 분리한다.
  - 서비스는 독립 배포 단위다.
  - Kafka 토픽에 도메인 접두사를 붙인다 (`coupon.*`).
  - DB는 서비스별 스키마로 나눈다.
  - Redis 키에 해시태그(`{eventId}`)를 넣어 Redis Cluster 전환에 대비한다.

## 3. 발급 흐름과 데이터 모델

### Redis 키
| 키 | 타입 | 의미 |
|---|---|---|
| `coupon:{eventId}:stock` | String (int) | 남은 수량 |
| `coupon:{eventId}:issued` | Set | 발급받은 userId |

### A 방식 발급 (`POST /events/{id}/issue`)
1. 오픈 시각을 확인한다. 이벤트 정보는 앱 메모리에 캐시한다. 오픈 전이면 `400 NOT_OPEN`.
2. Lua 스크립트를 원자적으로 실행한다.
   - userId가 Set에 있으면 `DUPLICATE`.
   - 재고가 0 이하면 `SOLD_OUT`.
   - 그 외에는 `DECR` 후 `SADD` 하고 `OK`.
3. `OK`이면 `coupon.issued` 토픽에 동기 발행한다.
   - `acks=all`, idempotent producer, key = userId.
   - 메시지: `{eventId, userId, issuedAt}`.
4. 발행이 실패하면 보상 Lua(`INCR` + `SREM`)를 실행하고 `503`.

### 응답 코드
| 코드 | 본문 | 조건 |
|---|---|---|
| 200 | `ISSUED` | 발급 성공 |
| 409 | `DUPLICATE` / `SOLD_OUT` | 중복 요청 / 재고 소진 |
| 400 | `NOT_OPEN` | 오픈 전 |
| 503 | - | Redis 또는 Kafka 장애 |

### Consumer
- C baseline과 같은 비관적 락 패턴으로 처리한다.
  - 이미 저장된 (event_id, user_id)면 무시한다. 같은 메시지를 재소비해도 결과는 1건이다.
  - `issued_quantity >= total_quantity`면 예외를 던져 재시도 후 DLT로 보낸다.
  - 그 외에는 `issued_quantity + 1`, `coupon` 저장.
- 이유: Kafka 발행이 타임아웃돼 Redis를 보상했는데 메시지는 실제로 전달된 경우, 또는 Redis가 오래된 상태로 복원된 경우에도 DB가 초과 발급을 막는 최종 방어선이 된다.
- Spring Kafka `DefaultErrorHandler`로 3회 재시도한 뒤 `coupon.issued.DLT`로 보낸다.

### C baseline 발급 (`POST /events/{id}/issue-db`)
한 트랜잭션 안에서 이벤트 행을 비관적 락(`SELECT ... FOR UPDATE`)으로 잡고 판정한다. 락이 같은 이벤트 요청을 직렬화하므로 확인과 증가 사이에 경쟁이 없다.
1. 이벤트가 없으면 `404`.
2. 오픈 전이면 `NOT_OPEN`.
3. 이미 받은 사용자면 `DUPLICATE`.
4. `issued_quantity >= total_quantity`면 `SOLD_OUT`.
5. 그 외에는 `issued_quantity + 1`, `coupon` 저장 후 `ISSUED`.

A와 C는 서로 다른 이벤트로 테스트해서 재고가 섞이지 않게 한다.

### DB 스키마
```sql
CREATE TABLE coupon_event (
  id              bigserial PRIMARY KEY,
  name            text        NOT NULL,
  total_quantity  int         NOT NULL,
  issued_quantity int         NOT NULL DEFAULT 0,  -- DB 기준 발급 수. C baseline 판정과 consumer 상한 보장에 사용
  open_at         timestamptz NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE coupon (
  id        bigserial PRIMARY KEY,
  event_id  bigint      NOT NULL REFERENCES coupon_event(id),
  user_id   text        NOT NULL,
  issued_at timestamptz NOT NULL,
  UNIQUE (event_id, user_id)
);
```

### 알려진 한계
- **Kafka 동기 발행:** 처리량 비용이 있다. 측정 결과 병목이면 비동기 발행 + Outbox로 바꾼다.
- **조회 지연:** `GET my-coupon`은 DB를 조회하므로 발급 직후 잠시 보이지 않을 수 있다. 발급 성공 여부의 기준은 issue 응답이다.
- **발행 타임아웃의 모호성:** 타임아웃이 나도 메시지는 브로커에 기록됐을 수 있다. 보상 후 늦게 도착한 메시지는 consumer의 DB 상한에 걸려 DLT로 간다. 이 경우 200을 받은 다른 사용자의 쿠폰이 DB에 없을 수 있다. 초과 발급 대신 이 불일치를 택하고, DLT 알람으로 감지한다.
- **Redis persistence 끔:** 재시작하면 키가 모두 유실되고 발급이 503으로 멈춘다(fail-closed). 오래된 스냅샷이 복원되면 팔린 재고가 되살아나기 때문이다. 재개하려면 재고를 수동으로 다시 적재해야 한다 (stock = total - DB 발급 수 - 처리 중 메시지).
- **보상 실패:** Kafka 발행 실패 후 보상 Lua마저 실패하면 재고 1장이 손실된다. 덜 발급되는 방향이라 초과 발급은 아니다. 학습 단계에서는 허용한다.

## 4. 클러스터와 네트워크

### VM 구성 (맥미니 M4, RAM 32GB, Lima)
| 노드 | CPU | RAM | 배치 |
|---|---|---|---|
| cp-1 | 2 | 4GB | control plane |
| worker-1 | 4 | 10GB | 앱, Kafka, Redis, PostgreSQL |
| worker-2 | 4 | 10GB | 앱, Kafka, 모니터링 |
| 호스트 | - | 8GB | macOS |

Kafka broker 3대는 control plane 노드에도 1대를 배치하거나 anti-affinity를 완화해야 한다. 정확한 배치는 M3 계획에서 정한다.

### 네트워크
- Lima VM은 bridged 네트워크(socket_vmnet)로 LAN IP를 받는다. 맥북의 k6가 직접 접근한다.
- 맥북과 맥미니는 유선 연결을 권장한다. Wi-Fi는 측정을 왜곡한다.
- 부하 생성기(k6)는 맥북에서만 실행한다.

### k8s 구성
- kubeadm, containerd, Calico CNI
- 스토리지: local-path-provisioner
- 외부 노출: Traefik (Helm), Service는 NodePort
- 오토스케일: metrics-server + HPA (coupon-api, CPU 기준)

### 배포 방식
- 우리 앱, PostgreSQL, Redis: Kustomize (일반 YAML + overlay). PostgreSQL과 Redis는 단순 StatefulSet.
- 서드파티(Strimzi, kube-prometheus-stack, Traefik): 공식 Helm 차트를 values 파일로 설치. 차트는 직접 작성하지 않는다.
- Bitnami 차트와 이미지는 사용하지 않는다 (2025년 정책 변경으로 무료 이용 제한).

## 5. 모니터링

kube-prometheus-stack (Prometheus + Grafana).

### 지표
- 앱 (Micrometer)
  - `coupon_issue_total{result=ISSUED|DUPLICATE|SOLD_OUT|NOT_OPEN|ERROR}`
  - HTTP 응답 시간 p50/p99
  - JVM, HikariCP
- Kafka: Strimzi kafka-exporter (consumer lag)
- Redis: redis_exporter sidecar
- PostgreSQL: postgres_exporter sidecar

### 대시보드
Grafana 대시보드 1개에 발급 결과, 지연 시간, consumer lag, Redis·DB 부하를 모은다. 대시보드 JSON은 레포에 커밋한다.

### 알람
- DLT 적재 건수 > 0

## 6. 에러 처리

| 상황 | 처리 |
|---|---|
| Kafka 발행 실패 | Redis 보상 후 `503` |
| Consumer 처리 실패 | 3회 재시도 후 DLT, 알람 |
| Redis 장애 | `503`. 발급을 중단한다(fail-closed). 초과 발급을 막는 것이 우선이다. |
| 중복 메시지 | `ON CONFLICT DO NOTHING`으로 흡수 |

## 7. 테스트

### 통합 테스트 (Testcontainers: Redis, Kafka, PostgreSQL)
- 재고 100, 서로 다른 사용자 1,000명 동시 요청 → 정확히 100건 `ISSUED`. A와 C 모두.
- 같은 사용자 10회 동시 요청 → 1건만 `ISSUED`. A와 C 모두.
- 같은 메시지 2회 소비 → DB 1건.
- Kafka 발행 실패 주입 → Redis 재고와 Set 원상복구.

단위 테스트는 분기 로직이 있는 곳에만 작성한다.

### 부하 테스트 (k6, 맥북)
- 시나리오: 재고 1만, 고유 사용자 10만 명이 오픈 시각에 몰리는 spike. 중복 요청을 섞는다.
- 테스트 후 검증 스크립트:
  - DB `count(coupon)` = 1만
  - `(event_id, user_id)` 중복 0
  - Redis 재고 = 0
  - consumer lag = 0

## 8. 마일스톤

각 마일스톤은 별도의 구현 계획으로 진행한다.

| 단계 | 내용 | 완료 조건 |
|---|---|---|
| M1. 앱 | 맥북 docker-compose 환경에서 coupon-api, coupon-consumer 구현 | 7장의 통합 테스트 통과 |
| M2. 클러스터 | Lima VM 3대, kubeadm, Calico, Traefik, local-path | 맥북에서 테스트 Pod에 HTTP 접근 성공 |
| M3. 배포와 모니터링 | Kustomize 배포, Strimzi, kube-prometheus-stack, 대시보드 | 클러스터에서 발급 성공, 대시보드에 지표 표시 |
| M4. 부하 테스트 | k6 시나리오, 검증 스크립트, A/C 비교 | 초과 발급 0, 비교 리포트 작성 |
| M5. 장애 실습 | 장애 3종, HPA 동작 확인 | 실습 결과 기록 |
