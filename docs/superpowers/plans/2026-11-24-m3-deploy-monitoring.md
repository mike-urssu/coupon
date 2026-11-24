# M3: 클러스터 배포와 모니터링 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** coupon-api와 coupon-consumer를 PostgreSQL, Redis, Kafka와 함께 맥미니 클러스터에 배포하고, Grafana 대시보드 한 화면에서 발급 결과, 지연, consumer lag, DB/Redis 부하를 본다.

**Architecture:** 맥북에서 앱 이미지를 빌드해 ghcr.io에 push하고, 클러스터는 imagePullSecret으로 받는다. PostgreSQL과 Redis는 StatefulSet(exporter sidecar 포함), Kafka는 Strimzi operator(KRaft, 3노드 dual-role)로 띄운다. 앱은 Kustomize로 배포하고 Traefik NodePort로 노출한다. 모니터링은 kube-prometheus-stack이며, 수집 대상(ServiceMonitor/PodMonitor), 알람 규칙, 대시보드는 `k8s/monitoring/`이 모아서 관리한다.

**Tech Stack:** Docker Desktop(맥북), ghcr.io, Kustomize(kubectl 내장), Strimzi 1.3.1 (Kafka 4.3.2, `kafka.strimzi.io/v1`), kube-prometheus-stack 93.9.0, postgres:17-alpine, redis:8-alpine, postgres-exporter v0.21.1, redis_exporter v1.99.0, eclipse-temurin:21-jre

**Spec:** `docs/superpowers/specs/2026-11-18-coupon-issuance-design.md` (2장 아키텍처, 4장 클러스터, 5장 모니터링, 8장 M3)

## 실행 방식

- **Claude (맥북):** 앱 코드, Dockerfile, 스크립트, `k8s/` 매니페스트를 작성하고 커밋, push한다.
- **사용자 (맥북):** 이미지 빌드/push, `kubectl`/`helm` 적용, 확인을 직접 실행한다. 클러스터 작업은 모두 맥북에서 한다 (`KUBECONFIG=~/.kube/coupon.conf`, 작업 디렉터리 `~/projects/coupon`).
- 단계마다 "무엇을 / 왜 / 확인"을 적었다. 확인 결과를 Claude에게 알려준다.

## Global Constraints

- 이미지: `ghcr.io/mike-urssu/coupon-api:<git short sha>`, `ghcr.io/mike-urssu/coupon-consumer:<git short sha>`, linux/arm64 (맥북 Apple Silicon 빌드 그대로)
- 네임스페이스: `coupon`(앱, PostgreSQL, Redis), `kafka`(Strimzi, Kafka), `monitoring`(kube-prometheus-stack), `traefik`(기존)
- **비밀 값은 git에 넣지 않는다.** PostgreSQL 비밀번호(`postgres-credentials`), ghcr pull 토큰(`ghcr-pull`), Grafana 관리자 비밀번호(`grafana-admin`)는 사용자가 `kubectl create secret`으로 직접 만든다
- Kafka: 클러스터 이름 `coupon-kafka`, 3노드 dual-role(controller+broker), `default.replication.factor=3`, `min.insync.replicas=2`, `auto.create.topics.enable=false`
- 토픽은 Strimzi `KafkaTopic`이 단일 출처다: `coupon.issued`(파티션 6, 복제 3), `coupon.issued.DLT`(파티션 1, 복제 3). 앱의 `NewTopic` 자동 생성은 `SPRING_KAFKA_ADMIN_AUTO_CREATE=false`로 끈다 (로컬 docker-compose에서는 계속 동작)
- Redis는 persistence를 끈다 (`--save "" --appendonly no`, spec 3장 알려진 한계)
- cp-1(메모리 56% 사용 중)에는 아무것도 추가로 배치하지 않는다. 모든 워크로드는 워커 2대(각 10GiB)에 올라간다
- 외부 노출: 앱 `http://<노드 IP>:30080/` (Traefik), Grafana NodePort `30300`, Prometheus NodePort `30090`
- 메트릭: `coupon_issue_total`, `http_server_requests_seconds_bucket`(p99용 histogram), `kafka_consumergroup_lag`, `hikaricp_connections_pending`, `redis_*`, `pg_*`

## Review Focus

1. **앱이 Kafka 토픽보다 먼저 떠서 복제 1짜리 토픽 생성:** 앱의 `NewTopic`(복제 1)이 먼저 실행되면 Strimzi가 원하는 복제 3과 어긋난다. → Task 3에서 `SPRING_KAFKA_ADMIN_AUTO_CREATE=false`, Task 3 Step 5에서 토픽의 `ReplicationFactor: 3` 확인.
2. **Kafka broker 3대가 워커 2대에 2+1로 배치:** broker 2대가 있는 워커가 죽으면 controller 과반(2/3)을 잃어 Kafka 전체가 멈춘다. 이때 A 방식은 발행 실패로 503(fail-closed)을 내야 하고, 조용히 유실되면 안 된다. → Task 2 Step 4에서 배치 확인, 실제 장애 실습은 M5.
3. **비밀 값이 git에 들어감:** → 모든 Secret은 CLI로 생성. Task 5 Step 1에서 `git grep`으로 확인.
4. **local-path 볼륨이 특정 노드에 묶임:** PostgreSQL과 Kafka Pod는 처음 배치된 노드를 떠날 수 없다. 그 노드가 내려가면 다른 노드에서 다시 뜨지 못한다. → Task 1 Step 4, Task 2 Step 4에서 배치 노드를 기록. 대응은 M5.
5. **consumer가 api보다 먼저 떠서 스키마 검증 실패:** api의 Flyway 마이그레이션 전에는 consumer가 `ddl-auto: validate`에 실패해 재시작을 반복한다. 결국 스스로 복구돼야 한다. → Task 3 Step 4에서 consumer가 최종적으로 `Ready`인지 확인.

---

## File Structure

```
Dockerfile                          # 두 앱 공용 (ARG MODULE)
.dockerignore
scripts/build-push.sh               # bootJar → docker build → push → kustomization 태그 갱신
coupon-api/src/main/resources/application.yml       # (수정) histogram, application 태그
coupon-consumer/src/main/resources/application.yml  # (수정) application 태그
k8s/
  README.md                         # 배포 순서, Secret 생성, 확인 명령
  coupon-infra/                     # Task 1: PostgreSQL, Redis (앱보다 먼저)
    kustomization.yaml
    namespace.yaml
    postgres.yaml                   # StatefulSet + Service + postgres-exporter sidecar
    redis.yaml                      # StatefulSet + Service + redis_exporter sidecar
    network-policy.yaml             # postgres/redis는 coupon 네임스페이스에서만 접근
  kafka/                            # Task 2
    kustomization.yaml
    kafka.yaml                      # KafkaNodePool + Kafka (+ kafkaExporter)
    topics.yaml                     # KafkaTopic 2개
  coupon/                           # Task 3: 앱
    kustomization.yaml              # images: 태그는 build-push.sh가 갱신
    coupon-api.yaml                 # Deployment + Service
    coupon-consumer.yaml            # Deployment + Service
    ingress.yaml
  monitoring/                       # Task 4~5
    values.yaml                     # kube-prometheus-stack Helm values
    kustomization.yaml              # 아래 리소스 + 대시보드 ConfigMap 생성
    scrape-targets.yaml             # ServiceMonitor(api, consumer, postgres, redis) + PodMonitor(kafka-exporter)
    alert-rules.yaml                # PrometheusRule: DLT 적재
    dashboards/coupon-overview.json
```

---

### Task 0: 앱 이미지 빌드와 ghcr.io push

**Files:**
- Create: `Dockerfile`, `.dockerignore`, `scripts/build-push.sh`, `k8s/coupon/kustomization.yaml` (뼈대: namespace와 `images:`만. resources는 Task 3에서 추가)
- Modify: `coupon-api/src/main/resources/application.yml`, `coupon-consumer/src/main/resources/application.yml`
- Test: `coupon-api/src/test/kotlin/com/coupon/api/issue/redis/RedisIssueApiTest.kt` (메트릭 테스트에 histogram 단언 추가)

**Interfaces:**
- Produces: 이미지 `ghcr.io/mike-urssu/coupon-{api,consumer}:<sha>`, `k8s/coupon/kustomization.yaml`의 `newTag`를 갱신하는 스크립트

- [ ] **Step 1: (Claude) 실패하는 테스트.** `RedisIssueApiTest`의 `메트릭이 결과별로 집계된다`에 단언을 추가한다: `/actuator/prometheus` 본문에 `http_server_requests_seconds_bucket`이 포함돼야 한다. 실행: `./gradlew :coupon-api:test --tests '*RedisIssueApiTest'` → FAIL

- [ ] **Step 2: (Claude) 설정 추가 후 GREEN**
  - api `application.yml`: `management.metrics.distribution.percentiles-histogram.http.server.requests: true`, `management.metrics.tags.application: ${spring.application.name}`
  - consumer `application.yml`: `management.metrics.tags.application: ${spring.application.name}`
  - 실행: 같은 테스트 PASS, 그다음 `./gradlew test` 전체 PASS

- [ ] **Step 3: (Claude) `Dockerfile`, `.dockerignore`, `scripts/build-push.sh` 작성**
  - `Dockerfile`: `FROM eclipse-temurin:21-jre`, `ARG MODULE`, `COPY ${MODULE}/build/libs/${MODULE}-*-SNAPSHOT.jar /app/app.jar` (plain jar 제외), uid 10001 일반 사용자로 실행, `ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"`, `ENTRYPOINT ["java","-jar","/app/app.jar"]`
  - `.dockerignore`: 전체 제외 후 `!coupon-*/build/libs/*.jar`만 포함
  - `k8s/coupon/kustomization.yaml`: namespace `coupon`, `images:` 두 항목(`name: coupon-api|coupon-consumer`, `newName: ghcr.io/mike-urssu/...`, `newTag: initial`). build-push.sh가 이 `newTag`를 바꾼다
  - `scripts/build-push.sh`: 작업 트리가 깨끗하지 않으면 중단 → `TAG=$(git rev-parse --short HEAD)` → `./gradlew :coupon-api:bootJar :coupon-consumer:bootJar` → 모듈마다 `docker build --platform linux/arm64 --build-arg MODULE=<m> -t ghcr.io/mike-urssu/<m>:$TAG .` → `docker push` → `k8s/coupon/kustomization.yaml`의 두 `newTag`를 `$TAG`로 sed 치환 → 다음 할 일(커밋) 안내
  - 커밋 후 push

- [ ] **Step 4: [맥북] ghcr.io 로그인 (최초 1회)**

**왜:** push하려면 쓰기 권한 토큰이 필요하다. GitHub 비밀번호는 레지스트리에 쓸 수 없다.
GitHub → Settings → Developer settings → Personal access tokens → **Tokens (classic)** → `write:packages`(자동으로 `read:packages` 포함) 체크, 만료 90일.
```bash
echo '<토큰>' | docker login ghcr.io -u mike-urssu --password-stdin
```
Expected: `Login Succeeded`. 토큰은 비밀번호 관리자에 보관한다 (Task 1 Step 2의 pull secret에도 쓴다).

- [ ] **Step 5: [맥북] 빌드와 push**

```bash
cd ~/projects/coupon && git pull
bash scripts/build-push.sh
```
Expected: 이미지 2개 push 성공, `k8s/coupon/kustomization.yaml`의 태그가 바뀜(`git diff`로 확인). 그 변경을 커밋, push한다 (`git commit -am "deploy: <태그>"`).
확인: https://github.com/mike-urssu?tab=packages 에 `coupon-api`, `coupon-consumer` (Private)

---

### Task 1: PostgreSQL, Redis

**Files:**
- Create: `k8s/coupon-infra/{kustomization,namespace,postgres,redis,network-policy}.yaml`

**Interfaces:**
- Produces: 서비스 `postgres.coupon.svc:5432`(DB/user `coupon`, 비밀번호 Secret `postgres-credentials` 키 `password`), `redis.coupon.svc:6379`, exporter 포트 이름 `metrics`(postgres 9187, redis 9121)

- [ ] **Step 1: (Claude) 매니페스트 작성**
  - `namespace.yaml`: `coupon`
  - `postgres.yaml`: StatefulSet `postgres`(replicas 1) — 컨테이너 `postgres:17-alpine`(env `POSTGRES_DB/USER=coupon`, `POSTGRES_PASSWORD` ← Secret, `PGDATA=/var/lib/postgresql/data/pgdata`, readiness `pg_isready -U coupon`, requests 250m/512Mi limits 1Gi), sidecar `quay.io/prometheuscommunity/postgres-exporter:v0.21.1`(`DATA_SOURCE_URI=localhost:5432/coupon?sslmode=disable`, `DATA_SOURCE_USER=coupon`, `DATA_SOURCE_PASS` ← Secret, 포트 9187 이름 `metrics`, requests 10m/32Mi limits 64Mi), volumeClaimTemplates `data` 5Gi(local-path). Service `postgres`(5432 `postgres`, 9187 `metrics`, 라벨 `app: postgres`)
  - `redis.yaml`: StatefulSet `redis`(replicas 1) — `redis:8-alpine`, args `["--save","","--appendonly","no"]`, readiness `redis-cli ping`, requests 50m/128Mi limits 256Mi; sidecar `oliver006/redis_exporter:v1.99.0`(포트 9121 `metrics`, requests 10m/32Mi limits 64Mi). 볼륨 없음. Service `redis`(6379 `redis`, 9121 `metrics`, 라벨 `app: redis`)
  - `network-policy.yaml`: `postgres`, `redis` Pod로 들어오는 트래픽을 `coupon` 네임스페이스 Pod와 `monitoring` 네임스페이스(지표 수집)에서만 허용
  - 커밋 후 push

- [ ] **Step 2: [맥북] Secret 생성 (git에 넣지 않음)**

```bash
kubectl apply -f k8s/coupon-infra/namespace.yaml
kubectl -n coupon create secret generic postgres-credentials --from-literal=password="$(openssl rand -base64 18)"
kubectl -n coupon create secret docker-registry ghcr-pull \
  --docker-server=ghcr.io --docker-username=mike-urssu --docker-password='<Task 0 Step 4 토큰>'
kubectl -n coupon get secrets
```
Expected: `postgres-credentials`(Opaque), `ghcr-pull`(kubernetes.io/dockerconfigjson)

- [ ] **Step 3: [맥북] 적용**

```bash
kubectl apply -k k8s/coupon-infra
kubectl -n coupon rollout status statefulset postgres --timeout=180s
kubectl -n coupon rollout status statefulset redis --timeout=120s
```

- [ ] **Step 4: [맥북] 확인 (Review Focus 4)**

```bash
kubectl -n coupon get pods,pvc -o wide           # postgres-0 2/2, redis-0 2/2, PVC Bound. postgres-0의 NODE를 기록
kubectl -n coupon exec postgres-0 -c postgres -- psql -U coupon -c 'select version();'
kubectl -n coupon exec redis-0 -c redis -- redis-cli ping            # PONG
kubectl run np-test -n default --rm -it --image=redis:8-alpine --restart=Never -- \
  redis-cli -h redis.coupon.svc -t 3 ping                            # 실패해야 함 (NetworkPolicy)
```
Expected: PVC가 local-path로 `Bound`(M2에서 미뤄 둔 스토리지 검증), 마지막 명령은 timeout 또는 연결 실패

---

### Task 2: Kafka (Strimzi)

**Files:**
- Create: `k8s/kafka/{kustomization,kafka,topics}.yaml`

**Interfaces:**
- Produces: bootstrap `coupon-kafka-kafka-bootstrap.kafka.svc:9092`, 토픽 `coupon.issued`, `coupon.issued.DLT`, kafka-exporter Pod(라벨 `strimzi.io/name: coupon-kafka-kafka-exporter`, 포트 이름 `tcp-prometheus`)

- [ ] **Step 1: (Claude) 매니페스트 작성** (`apiVersion: kafka.strimzi.io/v1`, namespace `kafka`)
  - `KafkaNodePool` `dual-role`: 라벨 `strimzi.io/cluster: coupon-kafka`, replicas 3, roles `[controller, broker]`, storage `persistent-claim` 5Gi `deleteClaim: false`, resources requests 200m/1Gi limits 1536Mi, `jvmOptions` `-Xms512m -Xmx512m`, Pod 템플릿에 `preferredDuringScheduling` podAntiAffinity(`kubernetes.io/hostname`)
  - `Kafka` `coupon-kafka`: version `4.3.2`, listener `plain` 9092 internal tls false, config `offsets.topic.replication.factor: 3`, `transaction.state.log.replication.factor: 3`, `transaction.state.log.min.isr: 2`, `default.replication.factor: 3`, `min.insync.replicas: 2`, `auto.create.topics.enable: false`; `entityOperator`(topicOperator, userOperator 기본); `kafkaExporter`(`topicRegex: ".*"`, `groupRegex: ".*"`)
  - `topics.yaml`: `KafkaTopic` `coupon-issued`(`topicName: coupon.issued`, partitions 6, replicas 3), `coupon-issued-dlt`(`topicName: coupon.issued.DLT`, partitions 1, replicas 3). 리소스 이름에 대문자를 쓸 수 없어서 `topicName`으로 실제 이름을 지정한다
  - 커밋 후 push

- [ ] **Step 2: [맥북] Strimzi operator 설치**

**왜:** Kafka 클러스터를 직접 StatefulSet으로 짜는 대신, operator가 `Kafka` 리소스를 읽고 broker 구성, 인증서, 롤링 재시작을 관리한다.
```bash
helm install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator --version 1.3.1 -n kafka --create-namespace
kubectl -n kafka rollout status deployment strimzi-cluster-operator
```

- [ ] **Step 3: [맥북] Kafka 생성**

```bash
kubectl apply -k k8s/kafka
kubectl -n kafka wait kafka/coupon-kafka --for=condition=Ready --timeout=600s
```
Expected: `condition met` (이미지 다운로드 포함 수 분)

- [ ] **Step 4: [맥북] 배치 확인 (Review Focus 2, 4)**

```bash
kubectl -n kafka get pods -o wide
```
Expected: `coupon-kafka-dual-role-0/1/2`가 워커 2대에 2+1로 배치, entity-operator, kafka-exporter `Running`. 어느 워커에 2대가 있는지 기록한다.

- [ ] **Step 5: [맥북] 토픽 확인 (Review Focus 1)**

```bash
kubectl -n kafka get kafkatopics
kubectl -n kafka exec coupon-kafka-dual-role-0 -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic coupon.issued
```
Expected: 두 KafkaTopic `READY True`, `PartitionCount: 6`, `ReplicationFactor: 3`, 모든 파티션 `Isr` 3개

---

### Task 3: 앱 배포

**Files:**
- Create: `k8s/coupon/{kustomization,coupon-api,coupon-consumer,ingress}.yaml`

**Interfaces:**
- Consumes: Task 0 이미지와 태그, Task 1 서비스와 Secret, Task 2 bootstrap
- Produces: Service `coupon-api`/`coupon-consumer`(포트 이름 `http`, 라벨 `app.kubernetes.io/part-of: coupon`), `http://<노드 IP>:30080/events/...`

- [ ] **Step 1: (Claude) 매니페스트 작성**
  - `kustomization.yaml`(Task 0의 뼈대에 추가): resources 3개. Deployment의 `image:`는 `coupon-api`, `coupon-consumer`로 쓰고 실제 이름과 태그는 `images:`가 바꾼다
  - 공통 env: `SPRING_DATASOURCE_URL=jdbc:postgresql://postgres:5432/coupon`, `SPRING_DATASOURCE_PASSWORD` ← `postgres-credentials`, `SPRING_KAFKA_BOOTSTRAP_SERVERS=coupon-kafka-kafka-bootstrap.kafka.svc:9092`, `SPRING_KAFKA_ADMIN_AUTO_CREATE=false`
  - api만: `SPRING_DATA_REDIS_HOST=redis`
  - Deployment: replicas 2, `imagePullSecrets: [ghcr-pull]`, 포트 8080(api)/8081(consumer) 이름 `http`, `startupProbe` `/actuator/health/liveness`(period 5, failureThreshold 30), `livenessProbe` `/actuator/health/liveness`, `readinessProbe` `/actuator/health/readiness`, requests 250m/512Mi limits 768Mi, `securityContext.runAsNonRoot: true`
  - `ingress.yaml`: `coupon-api`로 path `/` Prefix, `ingressClassName: traefik`
  - 커밋 후 push

- [ ] **Step 2: [맥북] smoke 앱 제거 (Ingress 경로 `/` 충돌 방지)**

```bash
kubectl delete -f infra/smoke/whoami.yaml
```

- [ ] **Step 3: [맥북] 배포**

```bash
git pull   # Claude가 push한 매니페스트 받기 (태그는 Task 0 Step 5에서 이미 커밋됨)
kubectl kustomize k8s/coupon | grep image:     # ghcr.io/...:<태그>
kubectl apply -k k8s/coupon
kubectl -n coupon rollout status deployment coupon-api --timeout=300s
kubectl -n coupon rollout status deployment coupon-consumer --timeout=300s
```

- [ ] **Step 4: [맥북] 확인 (Review Focus 5)**

```bash
kubectl -n coupon get pods -o wide              # api 2, consumer 2 모두 1/1 Running (consumer RESTARTS가 몇 번 있어도 최종 Ready면 정상)
N=http://172.30.1.78:30080
A=$(curl -s -XPOST $N/events -H 'Content-Type: application/json' -d '{"name":"k8s-A","totalQuantity":2,"openAt":"2026-01-01T00:00:00Z"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')
for u in u1 u2 u3 u1; do curl -s -XPOST $N/events/$A/issue -H "X-User-Id: $u"; echo; done
C=$(curl -s -XPOST $N/events -H 'Content-Type: application/json' -d '{"name":"k8s-C","totalQuantity":2,"openAt":"2026-01-01T00:00:00Z"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')
for u in u1 u2 u3 u1; do curl -s -XPOST $N/events/$C/issue-db -H "X-User-Id: $u"; echo; done
sleep 2
kubectl -n coupon exec postgres-0 -c postgres -- psql -U coupon -c "select event_id, count(*) from coupon group by event_id;"
```
Expected: A, C 모두 `ISSUED, ISSUED, SOLD_OUT, DUPLICATE`, DB에 두 이벤트 각 2건

---

### Task 4: 모니터링 스택

**Files:**
- Create: `k8s/monitoring/values.yaml`

**Interfaces:**
- Produces: Prometheus `http://<노드 IP>:30090`, Grafana `http://<노드 IP>:30300`, CRD `ServiceMonitor`/`PodMonitor`/`PrometheusRule`

- [ ] **Step 1: (Claude) `k8s/monitoring/values.yaml` 작성**
  - `prometheus.prometheusSpec`: `serviceMonitorSelectorNilUsesHelmValues: false`, `podMonitorSelectorNilUsesHelmValues: false`, `ruleSelectorNilUsesHelmValues: false` (Helm 라벨이 없는 우리 리소스도 수집), `retention: 7d`, storageSpec PVC 10Gi(local-path), requests 200m/1Gi limits 2Gi
  - `prometheus.service`: NodePort 30090
  - `grafana`: `admin.existingSecret: grafana-admin`(기본 비밀번호 `prom-operator`는 널리 알려져 있어 쓰지 않는다), service NodePort 30300, sidecar dashboards `label: grafana_dashboard`, `searchNamespace: ALL`
  - `alertmanager.enabled: false` (알림 수신처가 없음. 알람 상태는 Prometheus/Grafana에서 본다)
  - `kubeEtcd`, `kubeScheduler`, `kubeControllerManager`, `kubeProxy`: `enabled: false` (kubeadm 기본값으로 127.0.0.1에만 열려 있어 수집 불가 → 항상 DOWN으로 표시되는 소음 제거)
  - 커밋 후 push

- [ ] **Step 2: [맥북] Grafana 관리자 Secret과 설치**

```bash
kubectl create namespace monitoring
kubectl -n monitoring create secret generic grafana-admin \
  --from-literal=admin-user=admin --from-literal=admin-password="$(openssl rand -base64 18)"
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts && helm repo update
helm install kps prometheus-community/kube-prometheus-stack --version 93.9.0 -n monitoring -f k8s/monitoring/values.yaml
kubectl -n monitoring get pods
```
Expected: prometheus, grafana, kube-state-metrics, node-exporter(노드마다) `Running`

- [ ] **Step 3: [맥북] 접속 확인**

```bash
kubectl -n monitoring get secret grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d; echo
open http://172.30.1.78:30300      # admin / 위 비밀번호
open http://172.30.1.78:30090/targets
```
Expected: Grafana 로그인 성공, Prometheus targets에 DOWN 없음

---

### Task 5: 수집 대상, 알람, 대시보드

**Files:**
- Create: `k8s/monitoring/{kustomization,scrape-targets,alert-rules}.yaml`, `k8s/monitoring/dashboards/coupon-overview.json`, `k8s/README.md`

**Interfaces:**
- Consumes: Task 1/3 Service 포트 이름 `metrics`/`http`, Task 2 kafka-exporter 라벨과 포트

- [ ] **Step 1: (Claude) 파일 작성**
  - `scrape-targets.yaml`:
    - ServiceMonitor `coupon-apps`(ns coupon): selector `app.kubernetes.io/part-of: coupon`, port `http`, path `/actuator/prometheus`, interval 15s
    - ServiceMonitor `coupon-postgres`, `coupon-redis`(ns coupon): selector `app: postgres|redis`, port `metrics`
    - PodMonitor `kafka-exporter`(ns kafka): selector `strimzi.io/name: coupon-kafka-kafka-exporter`, port `tcp-prometheus`
  - `alert-rules.yaml`: PrometheusRule `coupon`(ns monitoring) — `CouponDltMessages`: `sum(increase(kafka_topic_partition_current_offset{topic="coupon.issued.DLT"}[5m])) > 0`, for 0m, severity warning
  - `dashboards/coupon-overview.json`: Grafana 대시보드 "Coupon Overview", datasource는 변수 `${datasource}`(Prometheus). 패널과 쿼리:
    - 초당 발급 결과: `sum by (mode, result) (rate(coupon_issue_total[1m]))`
    - 누적 ISSUED: `sum by (mode) (coupon_issue_total{result="ISSUED"})`
    - 발급 p99 지연: `histogram_quantile(0.99, sum by (le, uri) (rate(http_server_requests_seconds_bucket{uri=~"/events/\\{id\\}/issue.*"}[1m])))`
    - consumer lag: `sum(kafka_consumergroup_lag{consumergroup="coupon-consumer"})`
    - DLT 적재: `sum(kafka_topic_partition_current_offset{topic="coupon.issued.DLT"})`
    - DB 커넥션 대기: `sum by (application) (hikaricp_connections_pending)`
    - PostgreSQL TPS: `sum(rate(pg_stat_database_xact_commit{datname="coupon"}[1m]))`
    - Redis 초당 명령: `rate(redis_commands_processed_total[1m])`
    - JVM heap: `sum by (application, pod) (jvm_memory_used_bytes{area="heap"})`
  - `kustomization.yaml`: resources 2개 + `configMapGenerator` `coupon-dashboards`(ns monitoring, 라벨 `grafana_dashboard: "1"`, `disableNameSuffixHash: true`)
  - `k8s/README.md`: 배포 순서(Task 0→5), Secret 3개 생성 명령, 재배포(build-push → commit → apply -k), 확인 명령
  - 커밋 후 push

- [ ] **Step 2: [맥북] 적용과 비밀 값 확인 (Review Focus 3)**

```bash
git pull
git grep -nE 'password=|docker-password|ghp_' -- k8s scripts || echo "OK: 비밀 값 없음"
kubectl apply -k k8s/monitoring
```

- [ ] **Step 3: [맥북] 완료 확인 (M3 완료 기준)**

```bash
open http://172.30.1.78:30090/targets        # coupon-apps(4), coupon-postgres, coupon-redis, kafka-exporter 모두 UP
```
Task 3 Step 4의 발급 명령을 몇 번 더 실행한 뒤 Grafana → Dashboards → **Coupon Overview**.
Expected: 발급 결과, p99, consumer lag(0), DB/Redis 패널에 데이터가 보인다. Prometheus → Alerts에 `CouponDltMessages`가 `Inactive`. **이것이 M3 완료 기준이다** (spec 8장: 클러스터에서 발급 성공, 대시보드에 지표 표시).
