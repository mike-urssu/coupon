# k8s 배포

맥미니 클러스터(`infra/README.md`)에 쿠폰 서비스와 모니터링을 올린다.
모든 명령은 맥북의 `~/projects/coupon`에서, `KUBECONFIG=~/.kube/coupon.conf` 상태로 실행한다.
구축 과정 전체는 `docs/superpowers/plans/2026-11-24-m3-deploy-monitoring.md`에 있다.

## 구성

| 네임스페이스 | 내용 | 디렉터리 |
|---|---|---|
| `coupon` | PostgreSQL(+exporter), Redis(+exporter), NetworkPolicy | `coupon-infra/` |
| `kafka` | Strimzi operator(Helm), Kafka 3노드(KRaft dual-role), 토픽 2개 | `kafka/` |
| `coupon` | coupon-api ×2, coupon-consumer ×2, Ingress | `coupon/` |
| `monitoring` | kube-prometheus-stack(Helm), 수집 대상, 알람, 대시보드 | `monitoring/` |

| 접속 | 주소 |
|---|---|
| 앱 API | `http://172.30.1.78:30080/events/...` (아무 노드 IP) |
| Grafana | `http://172.30.1.78:30300` → Dashboards → Coupon Overview |
| Prometheus | `http://172.30.1.78:30090` (targets, alerts) |

## Secret (git에 넣지 않는다)

```bash
kubectl apply -f k8s/coupon-infra/namespace.yaml
kubectl -n coupon create secret generic postgres-credentials --from-literal=password="$(openssl rand -base64 18)"
kubectl -n coupon create secret docker-registry ghcr-pull \
  --docker-server=ghcr.io --docker-username=mike-urssu --docker-password='<read:packages 토큰>'

kubectl create namespace monitoring
kubectl -n monitoring create secret generic grafana-admin \
  --from-literal=admin-user=admin --from-literal=admin-password="$(openssl rand -base64 18)"
```

- 비밀번호 확인: `kubectl -n monitoring get secret grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d`
- ghcr 토큰이 만료되면(90일) `ghcr-pull`을 지우고 다시 만든다. 그 전까지 새 Pod는 `ImagePullBackOff`가 된다.

## 처음부터 배포하는 순서

```bash
kubectl apply -k k8s/coupon-infra

helm install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator --version 1.3.1 -n kafka --create-namespace
kubectl apply -k k8s/kafka
kubectl -n kafka wait kafka/coupon-kafka --for=condition=Ready --timeout=600s

kubectl apply -k k8s/coupon

helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install kps prometheus-community/kube-prometheus-stack --version 93.9.0 -n monitoring -f k8s/monitoring/values.yaml
kubectl apply -k k8s/monitoring
```

## 앱 재배포 (코드를 바꾼 뒤)

```bash
git commit ...                          # 먼저 코드 커밋 (태그 = 커밋 해시)
bash scripts/build-push.sh              # 빌드, ghcr push, k8s/coupon/kustomization.yaml 태그 갱신
git commit -am "deploy: <태그>" && git push
kubectl apply -k k8s/coupon
kubectl -n coupon rollout status deployment coupon-api
```

되돌리기: `kubectl -n coupon rollout undo deployment coupon-api` (또는 kustomization 태그를 이전 값으로 바꿔 apply)

## 자주 쓰는 확인

```bash
kubectl -n coupon get pods -o wide
kubectl -n coupon logs deploy/coupon-api --tail=50
kubectl -n coupon exec postgres-0 -c postgres -- psql -U coupon -c "select event_id, count(*) from coupon group by event_id;"
kubectl -n coupon exec redis-0 -c redis -- redis-cli GET "coupon:{1}:stock"
kubectl -n kafka exec coupon-kafka-dual-role-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group coupon-consumer
```

- 흐름 로그 켜기: `kubectl -n coupon set env deployment/coupon-api LOGGING_LEVEL_COM_COUPON=DEBUG` (끄기: `LOGGING_LEVEL_COM_COUPON-`). Deployment가 재시작된다.
- 부하 테스트 중에는 DEBUG를 끈다.

## 배치 기록 (M5 장애 실습 참고)

local-path 볼륨은 노드 디스크에 있어서, 아래 Pod는 처음 배치된 노드를 떠날 수 없다.

| Pod | 노드 |
|---|---|
| postgres-0 | lima-worker-2 |
| coupon-kafka-dual-role-0 (broker 0) | lima-worker-1 |
| coupon-kafka-dual-role-1, -2 (broker 1, 2) | lima-worker-2 |

worker-2가 내려가면 PostgreSQL과 Kafka controller 과반(2/3)이 함께 멈춘다.

## Runbook: 장애 후 복구

M5 장애 실습에서 검증한 절차다 (`docs/reports/2026-11-29-m5-failure-drills.md`).

### Redis 재시작으로 발급이 503으로 멈췄을 때

증상: api 로그 `stock key missing, failing closed`, Grafana `redis ERROR` 급증. 의도한 fail-closed 동작이다 (초과 발급 대신 발급 중단).

```bash
kubectl -n coupon exec redis-0 -c redis -- redis-cli DBSIZE     # 0이면 키 유실
bash load-test/reseed-redis.sh <EVENT_ID>                        # 진행 중인 이벤트마다
bash load-test/verify.sh redis <EVENT_ID>
```

재적재는 consumer lag 0 확인 → 발급자 Set → 재고 키 순서로 한다. 이유는 스크립트 주석에 있다.

### verify에서 Redis와 DB가 다를 때 (Kafka 장애 후)

증상: `Redis 발급자 수 != DB 쿠폰 수`. Kafka 장애 중 발행이 타임아웃(503 + 보상)됐지만 메시지가 실제로 전달된 경우다.

```bash
bash load-test/reconcile-redis.sh <EVENT_ID>      # DB에만 있는 사용자를 Redis에 반영 (발급 중에도 안전)
bash load-test/verify.sh redis <EVENT_ID>
```

Redis에만 있는 사용자(200을 받았지만 DB에 없음)는 자동으로 고치지 않는다. DLT를 먼저 확인한다.

### DLT에 메시지가 쌓였을 때 (CouponDltMessages 알람)

증상: Grafana `DLT 적재` > 0, consumer 로그 `retries exhausted, sending to DLT`.

```bash
kubectl -n coupon logs deploy/coupon-consumer --tail=50 | grep -E 'DLT|over capacity|unknown event'
# 원인(DB 장애 등)이 해소됐는지 확인한 뒤
bash load-test/replay-dlt.sh
bash load-test/verify.sh redis <EVENT_ID>
```

`over capacity`(상한 초과)로 간 메시지는 재처리해도 다시 DLT로 간다. 이 경우는 Redis 판정과 DB가 어긋난 것이므로 원인부터 조사한다.

### 노드를 drain한 뒤

```bash
kubectl uncordon <노드>
kubectl get pods -A | grep -v Running      # Pending이 사라질 때까지
```

local-path 볼륨을 쓰는 Pod(postgres-0, Kafka broker)는 원래 노드가 돌아올 때까지 `Pending`이다.

### HPA

```bash
kubectl -n coupon get hpa                 # TARGETS: 현재 CPU% / 70%, REPLICAS
```

HPA를 처음 적용할 때 Deployment에서 `replicas`가 빠지면서 api가 잠깐 1개로 줄었다가 HPA가 2개로 되돌린다. 정상이다.
