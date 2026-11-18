# M1: 쿠폰 발급 앱 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** coupon-api(A 방식 + C baseline 발급)와 coupon-consumer를 구현하고, 맥북의 docker-compose와 Testcontainers 환경에서 spec 7장의 통합 테스트를 통과시킨다.

**Architecture:** Gradle 멀티모듈 모노레포. `coupon-api`는 Redis Lua로 발급을 판정하고 Kafka에 동기 발행한다. `coupon-consumer`는 Kafka 메시지를 PostgreSQL에 멱등 저장한다. Flyway 마이그레이션 SQL은 `coupon-schema` 모듈에 두고, 실행은 coupon-api만 한다.

**Tech Stack:** Kotlin 2.3.21, Spring Boot 4.1.2, JDK 21, Gradle 9.9.1 (wrapper), PostgreSQL 17, Redis 8, Kafka 4.1 (KRaft), Testcontainers 2.x, Flyway, Spring JDBC(`JdbcClient`), Micrometer Prometheus.

**Spec:** `docs/superpowers/specs/2026-11-18-coupon-issuance-design.md`

## Global Constraints

- 패키지 루트: `com.coupon.api`, `com.coupon.consumer`
- Kafka 토픽: `coupon.issued` (파티션 6), DLT: `coupon.issued.DLT`
- Kafka 메시지: key = userId, value = JSON `{"eventId":1,"userId":"u1","issuedAt":"2026-11-18T01:00:00Z"}` (String 직렬화)
- Producer: `acks=all`, `enable.idempotence=true`, 동기 발행 타임아웃 3초
- Redis 키: `coupon:{<eventId>}:stock`, `coupon:{<eventId>}:issued` (중괄호는 리터럴 해시태그. 예: `coupon:{42}:stock`)
- 사용자 식별: `X-User-Id` 헤더. 없거나 공백이면 `400`
- 발급 응답 본문: `{"result":"<RESULT>"}`. `ISSUED`=200, `DUPLICATE`/`SOLD_OUT`=409, `NOT_OPEN`=400, `ERROR`=503, `EVENT_NOT_FOUND`=404
- 메트릭: Micrometer counter `coupon.issue`, tag `result` (Prometheus에서 `coupon_issue_total{result=...}`), tag `mode=redis|db`
- Redis 장애 시 fail-closed: 판정 불가면 `503`, 절대 발급 성공으로 응답하지 않는다
- DB: 쿠폰 도메인 전체가 DB `coupon` 하나를 쓴다. spec의 "서비스별 스키마"는 도메인 단위(쿠폰 vs 티케팅)로 해석한다
- Dockerfile, k8s manifest는 M3 범위다. M1에서 만들지 않는다

## Review Focus

1. **Redis 데이터 유실 (재시작 후 stock 키 없음):** Lua가 키 부재를 감지해 `503`을 내야 한다. `SOLD_OUT`이나 발급 진행은 Set이 비어 중복 발급을 유발한다. → Task 3 테스트 `stock 키가 없으면 NOT_LOADED`.
2. **Kafka 브로커 다운으로 발행이 무한 대기:** 3초 타임아웃 후 Redis 보상 + `503`. → Task 4 테스트 `발행 실패 시 재고와 Set 복구`.
3. **존재하지 않는 eventId:** 세 엔드포인트 모두 `404 EVENT_NOT_FOUND`. → Task 2, 4, 5 테스트.
4. **`X-User-Id` 누락/공백:** `400`. 공백 userId가 Set에 들어가면 안 된다. → Task 4 테스트.
5. **보상 Lua 중복 실행:** 같은 userId로 보상이 두 번 돌아도 재고가 1만 증가해야 한다. → Task 3 테스트 `rollback은 멱등`.

---

## File Structure

```
settings.gradle.kts                 # include coupon-schema, coupon-api, coupon-consumer
build.gradle.kts                    # 공통 plugin/버전 (subprojects 설정)
gradlew, gradle/wrapper/*           # start.spring.io 생성본에서 복사
docker-compose.yml                  # postgres, redis, kafka (로컬 개발 실행용)
coupon-schema/
  src/main/resources/db/migration/V1__init.sql
coupon-api/
  build.gradle.kts
  src/main/kotlin/com/coupon/api/
    CouponApiApplication.kt
    event/EventController.kt        # POST /events, GET /events/{id}/my-coupon
    event/EventService.kt           # 이벤트 생성, 조회 캐시
    event/CouponEvent.kt            # data class
    issue/IssueController.kt        # POST /events/{id}/issue, /issue-db
    issue/IssueResult.kt            # enum + HTTP 매핑
    issue/StockRedisRepository.kt   # Lua 판정/보상
    issue/IssuedEventPublisher.kt   # Kafka 동기 발행 + NewTopic
    issue/RedisIssueService.kt      # A 방식 오케스트레이션 + 메트릭
    issue/DbIssueService.kt         # C baseline
  src/main/resources/
    application.yml
    redis/issue.lua, redis/rollback.lua
  src/test/kotlin/com/coupon/api/   # TestcontainersConfiguration + 테스트
coupon-consumer/
  build.gradle.kts
  src/main/kotlin/com/coupon/consumer/
    CouponConsumerApplication.kt
    IssuedCouponListener.kt         # @KafkaListener + INSERT ON CONFLICT
    KafkaErrorConfig.kt             # DefaultErrorHandler + DLT
  src/main/resources/application.yml
  src/test/kotlin/com/coupon/consumer/
```

---

### Task 1: 멀티모듈 골격, 스키마, docker-compose

**Files:**
- Create: `settings.gradle.kts`, `build.gradle.kts`, `gradlew`, `gradlew.bat`, `gradle/wrapper/*`, `.gitignore`
- Create: `docker-compose.yml`
- Create: `coupon-schema/build.gradle.kts`, `coupon-schema/src/main/resources/db/migration/V1__init.sql`
- Create: `coupon-api/build.gradle.kts`, `coupon-api/src/main/kotlin/com/coupon/api/CouponApiApplication.kt`, `coupon-api/src/main/resources/application.yml`
- Create: `coupon-consumer/build.gradle.kts`, `coupon-consumer/src/main/kotlin/com/coupon/consumer/CouponConsumerApplication.kt`, `coupon-consumer/src/main/resources/application.yml`
- Test: `coupon-api/src/test/kotlin/com/coupon/api/TestcontainersConfiguration.kt`, `coupon-api/src/test/kotlin/com/coupon/api/SchemaTest.kt`
- Test: `coupon-consumer/src/test/kotlin/com/coupon/consumer/TestcontainersConfiguration.kt`

**Interfaces:**
- Produces: 테이블 `coupon_event`, `coupon` (spec 3장 DDL 그대로). `TestcontainersConfiguration` (각 모듈 test에 1벌씩).

- [ ] **Step 1: Gradle wrapper와 의존성 기준 가져오기**

```bash
cd "$(mktemp -d)" && curl -s https://start.spring.io/starter.zip \
  -d type=gradle-project-kotlin -d language=kotlin -d bootVersion=4.1.2 -d javaVersion=21 \
  -d dependencies=web,data-redis,kafka,jdbc,postgresql,flyway,actuator,prometheus,testcontainers \
  -o s.zip && unzip -q s.zip && cp -r gradlew gradlew.bat gradle /Users/joonhee.song/projects/coupon/
```

생성된 `build.gradle.kts`의 plugin 버전, 의존성 목록, `kotlin.compilerOptions`를 기준으로 쓴다.

- [ ] **Step 2: 빌드 파일 작성**
  - 루트 `build.gradle.kts`: plugin은 `apply false`로 선언하고, `subprojects`에서 Kotlin/JVM toolchain 21, `-Xjsr305=strict`, `-Xannotation-default-target=param-property`, `useJUnitPlatform()`을 설정한다.
  - `coupon-schema`: plain `java-library`. 리소스만 가진다.
  - `coupon-api`: Step 1 의존성 전부 + `implementation(project(":coupon-schema"))`.
  - `coupon-consumer`: Step 1 의존성 중 data-redis, flyway-database-postgresql(main)을 뺀다. `testImplementation(project(":coupon-schema"))`, `testImplementation("org.springframework.boot:spring-boot-starter-flyway")`, `testImplementation("org.flywaydb:flyway-database-postgresql")`.
  - `.gitignore`: `.gradle/`, `build/`, `.idea/`, `*.iml`.

- [ ] **Step 3: `V1__init.sql` 작성.** spec 3장의 DDL 두 개를 그대로 쓴다.

- [ ] **Step 4: `TestcontainersConfiguration` 작성 (두 모듈 각각).** 이미지 태그를 고정한다: `apache/kafka-native:4.1.0`, `postgres:17-alpine`, `redis:8-alpine`. consumer 버전에는 Redis 빈이 없다.

- [ ] **Step 5: 실패하는 테스트 작성**

```kotlin
@Import(TestcontainersConfiguration::class)
@SpringBootTest
class SchemaTest(@Autowired val jdbc: JdbcClient) {
    @Test
    fun `마이그레이션 후 테이블이 존재한다`() {
        val tables = jdbc.sql("select table_name from information_schema.tables where table_schema='public'")
            .query(String::class.java).list()
        assertTrue(tables.containsAll(listOf("coupon_event", "coupon")))
    }
}
```

- [ ] **Step 6: 실행.** `./gradlew :coupon-api:test --tests '*SchemaTest'` → 애플리케이션 클래스가 없으면 FAIL. `CouponApiApplication.kt`, `CouponConsumerApplication.kt`를 작성하고 다시 실행한다. Expected: PASS.

- [ ] **Step 7: `application.yml`과 docker-compose 작성**
  - api `application.yml`
    - `spring.application.name: coupon-api`
    - datasource `jdbc:postgresql://localhost:5432/coupon` (user/pw `coupon`)
    - `spring.data.redis.host: localhost`
    - `spring.kafka.bootstrap-servers: localhost:9092`
    - `spring.kafka.producer.acks: all`, `spring.kafka.producer.properties.enable.idempotence: true`
    - `management.endpoints.web.exposure.include: health,prometheus`
  - consumer `application.yml`
    - `spring.application.name: coupon-consumer`
    - 같은 datasource와 kafka 설정
    - `spring.kafka.consumer.group-id: coupon-consumer`, `auto-offset-reset: earliest`
    - `spring.flyway.enabled: false`
  - `docker-compose.yml`
    - `postgres:17-alpine` (DB/user/pw `coupon`, 5432)
    - `redis:8-alpine` (6379)
    - `apache/kafka:4.1.0` 단일 노드 KRaft (9092, advertised `localhost:9092`)

- [ ] **Step 8: 확인.** `docker compose up -d && ./gradlew :coupon-api:bootRun`을 실행하고, 다른 터미널에서 `curl -s localhost:8080/actuator/health`를 호출한다. Expected: `{"status":"UP"}`. consumer는 `server.port: 8081`로 같은 방법으로 확인한다.

- [ ] **Step 9: 커밋**

```bash
git add . && git commit -m "chore: 멀티모듈 골격, 스키마, docker-compose 추가"
```

---

### Task 2: 이벤트 생성과 조회 캐시

**Files:**
- Create: `coupon-api/src/main/kotlin/com/coupon/api/event/{CouponEvent,EventService,EventController}.kt`
- Test: `coupon-api/src/test/kotlin/com/coupon/api/event/EventApiTest.kt`

**Interfaces:**
- Consumes: 테이블 `coupon_event`, Redis 키 규칙 (Global Constraints)
- Produces:
  - `data class CouponEvent(val id: Long, val name: String, val totalQuantity: Int, val openAt: Instant)`
  - `EventService.create(name: String, totalQuantity: Int, openAt: Instant): CouponEvent`: DB insert 후 `SET coupon:{id}:stock totalQuantity`
  - `EventService.get(id: Long): CouponEvent`: `ConcurrentHashMap` 캐시. 미스면 DB 조회. 없으면 `EventNotFoundException`
  - `class EventNotFoundException(id: Long) : RuntimeException`: `@ResponseStatus(NOT_FOUND)`가 아니라 `@RestControllerAdvice`에서 `404 {"result":"EVENT_NOT_FOUND"}`로 매핑 (advice는 이 task의 `EventController.kt` 파일 하단에 둔다)
  - `POST /events` body `{"name":"...","totalQuantity":100,"openAt":"2026-11-18T01:00:00Z"}` → `201` + `CouponEvent` JSON

- [ ] **Step 1: 실패하는 테스트 작성** (`@SpringBootTest(webEnvironment = RANDOM_PORT)` + `RestClient` 또는 `MockMvcTester`)
  - `이벤트를 생성하면 Redis에 재고가 적재된다`: totalQuantity=100으로 생성 → 201, `redis.opsForValue().get("coupon:{${id}}:stock") == "100"`
  - `totalQuantity가 0 이하면 400`: totalQuantity=0 → 400
  - `없는 이벤트는 404`: `eventService.get(999999)` → `assertThrows<EventNotFoundException>`

- [ ] **Step 2: 실행.** `./gradlew :coupon-api:test --tests '*EventApiTest'` → FAIL (클래스 없음).

- [ ] **Step 3: 구현.** 요청 DTO에 `@field:Positive totalQuantity`와 `@Valid`를 쓴다 (`spring-boot-starter-validation`을 api 의존성에 추가). 캐시는 이벤트가 생성 후 불변이라 무효화가 필요 없다.

- [ ] **Step 4: 실행.** Expected: PASS.

- [ ] **Step 5: 커밋**

```bash
git add . && git commit -m "feat(api): 이벤트 생성과 Redis 재고 적재"
```

---

### Task 3: Redis Lua 판정과 보상

**Files:**
- Create: `coupon-api/src/main/resources/redis/issue.lua`, `coupon-api/src/main/resources/redis/rollback.lua`
- Create: `coupon-api/src/main/kotlin/com/coupon/api/issue/StockRedisRepository.kt`, `coupon-api/src/main/kotlin/com/coupon/api/issue/IssueResult.kt`
- Test: `coupon-api/src/test/kotlin/com/coupon/api/issue/StockRedisRepositoryTest.kt`

**Interfaces:**
- Produces:
  - `enum class IssueResult(val status: HttpStatus) { ISSUED(OK), DUPLICATE(CONFLICT), SOLD_OUT(CONFLICT), NOT_OPEN(BAD_REQUEST), ERROR(SERVICE_UNAVAILABLE) }`
  - `StockRedisRepository.tryIssue(eventId: Long, userId: String): IssueResult`: Lua 반환값을 1→`ISSUED`, 2→`DUPLICATE`, 3→`SOLD_OUT`으로 매핑. -1이면 `StockNotLoadedException` throw
  - `StockRedisRepository.rollback(eventId: Long, userId: String)`
  - `class StockNotLoadedException(eventId: Long) : RuntimeException`

- [ ] **Step 1: 실패하는 테스트 작성** (Redis 컨테이너만 쓰는 `@SpringBootTest`. 각 테스트 전에 고유 eventId를 쓰거나 `flushAll`을 호출한다)
  - `재고 100에 사용자 1000명 동시 요청 시 정확히 100건 발급`: `Executors.newFixedThreadPool(64)`로 userId `u0..u999`를 요청 → `ISSUED` 100, `SOLD_OUT` 900, stock `"0"`, Set 크기 100
  - `같은 사용자 10회 동시 요청 시 1건만 발급`: `ISSUED` 1, `DUPLICATE` 9
  - `stock 키가 없으면 NOT_LOADED`: 키를 적재하지 않은 eventId → `assertThrows<StockNotLoadedException>`
  - `rollback은 재고와 Set을 복구`: 재고 1 → `tryIssue` → `rollback` → stock `"1"`, Set에 userId 없음
  - `rollback은 멱등`: 위 상태에서 `rollback`을 한 번 더 호출해도 stock `"1"`

- [ ] **Step 2: 실행.** `./gradlew :coupon-api:test --tests '*StockRedisRepositoryTest'` → FAIL.

- [ ] **Step 3: Lua 스크립트 작성** (KEYS[1]=stock, KEYS[2]=issued, ARGV[1]=userId)

`issue.lua`:
```lua
local stock = redis.call('GET', KEYS[1])
if not stock then return -1 end
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return 2 end
if tonumber(stock) <= 0 then return 3 end
redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[1])
return 1
```

`rollback.lua`:
```lua
if redis.call('SREM', KEYS[2], ARGV[1]) == 1 then
  redis.call('INCR', KEYS[1])
end
return 0
```

- [ ] **Step 4: `StockRedisRepository` 구현.** `RedisScript.of(ClassPathResource("redis/issue.lua"), Long::class.java)`를 빈 생성 시 한 번만 만들고, `StringRedisTemplate.execute`로 실행한다.

- [ ] **Step 5: 실행.** Expected: PASS.

- [ ] **Step 6: 커밋**

```bash
git add . && git commit -m "feat(api): Redis Lua 발급 판정과 보상"
```

---

### Task 4: A 방식 발급 엔드포인트 (Kafka 발행, 보상, 메트릭)

**Files:**
- Create: `coupon-api/src/main/kotlin/com/coupon/api/issue/{IssuedEventPublisher,RedisIssueService,IssueController}.kt`
- Test: `coupon-api/src/test/kotlin/com/coupon/api/issue/RedisIssueApiTest.kt`, `coupon-api/src/test/kotlin/com/coupon/api/issue/RedisIssueFailureTest.kt`

**Interfaces:**
- Consumes: `EventService.get`, `EventNotFoundException`, `StockRedisRepository.tryIssue/rollback`, `StockNotLoadedException`, `IssueResult`
- Produces:
  - `IssuedEventPublisher.publish(eventId: Long, userId: String, issuedAt: Instant)`: `kafkaTemplate.send("coupon.issued", userId, json).get(3, SECONDS)`. 실패하면 예외를 그대로 전파한다. 같은 파일에 `@Bean NewTopic`(`coupon.issued`, 파티션 6, 복제 1)을 둔다
  - `RedisIssueService.issue(eventId: Long, userId: String): IssueResult`
  - `IssueController`: `POST /events/{id}/issue`, 헤더 `X-User-Id` → `ResponseEntity.status(result.status).body(mapOf("result" to result.name))`
  - `@Bean Clock` (`Clock.systemUTC()`). 테스트에서 교체할 수 있게 한다

`RedisIssueService.issue` 흐름:
1. `event = eventService.get(eventId)`. `clock.instant() < event.openAt`이면 `NOT_OPEN`
2. `tryIssue`가 `ISSUED`가 아니면 그 결과를 반환한다
3. `publish`가 예외를 던지면 `rollback` 후 `ERROR`
4. `DataAccessException`(Redis 연결 실패)이나 `StockNotLoadedException`이면 `ERROR`
5. 모든 결과를 `meterRegistry.counter("coupon.issue", "result", r.name, "mode", "redis").increment()`로 집계한다

- [ ] **Step 1: 실패하는 테스트 작성. `RedisIssueApiTest`** (전체 컨테이너, RANDOM_PORT)
  - `발급 성공 시 200 ISSUED이고 Kafka에 메시지가 발행된다`: 이벤트 생성(openAt=과거) → issue → 200 `{"result":"ISSUED"}`. 테스트 `KafkaConsumer`로 `coupon.issued`를 poll해서 key=userId, value에 `"eventId":<id>`가 있는지 확인
  - `두 번째 요청은 409 DUPLICATE`
  - `재고 소진 시 409 SOLD_OUT`: 재고 1, 다른 사용자 2명
  - `오픈 전이면 400 NOT_OPEN`: openAt=현재+1시간
  - `없는 이벤트는 404 EVENT_NOT_FOUND`
  - `X-User-Id가 없거나 공백이면 400`: 헤더 없음, `"  "` 각각
  - `메트릭이 결과별로 집계된다`: 성공 1회 후 `/actuator/prometheus` 본문에 `coupon_issue_total{mode="redis",result="ISSUED"`가 포함

- [ ] **Step 2: 실패하는 테스트 작성. `RedisIssueFailureTest`**
  - `@MockitoBean lateinit var publisher: IssuedEventPublisher`
  - `발행 실패 시 재고와 Set 복구`: `Mockito.doThrow(KafkaException("down")).`when`(publisher).publish(any(), any(), any())` → issue → 503 `{"result":"ERROR"}`, stock = 원래 값, Set에 userId 없음
  - `stock 키가 없으면 503`: Redis에서 stock 키를 삭제한 뒤 issue → 503

- [ ] **Step 3: 실행.** `./gradlew :coupon-api:test --tests '*RedisIssue*'` → FAIL.

- [ ] **Step 4: 구현.** userId 검증은 컨트롤러에서 `@RequestHeader("X-User-Id") @NotBlank userId: String`과 `@Validated`로 한다. 직렬화는 `JsonMapper`(`tools.jackson.databind.json`)로 `mapOf("eventId", "userId", "issuedAt" to issuedAt.toString())`을 문자열로 만든다.

- [ ] **Step 5: 실행.** Expected: PASS. 그다음 `./gradlew :coupon-api:test` 전체를 실행한다. Expected: PASS.

- [ ] **Step 6: 커밋**

```bash
git add . && git commit -m "feat(api): Redis+Kafka 발급 엔드포인트와 보상, 메트릭"
```

---

### Task 5: C baseline 발급 엔드포인트

**Files:**
- Create: `coupon-api/src/main/kotlin/com/coupon/api/issue/DbIssueService.kt`
- Modify: `coupon-api/src/main/kotlin/com/coupon/api/issue/IssueController.kt` (`POST /events/{id}/issue-db` 추가)
- Test: `coupon-api/src/test/kotlin/com/coupon/api/issue/DbIssueTest.kt`

**Interfaces:**
- Consumes: 테이블 `coupon_event`, `coupon`, `IssueResult`, `EventNotFoundException`
- Produces: `DbIssueService.issue(eventId: Long, userId: String): IssueResult`

흐름 (`TransactionTemplate` 하나):
1. `UPDATE coupon_event SET issued_quantity = issued_quantity + 1 WHERE id = :id AND issued_quantity < total_quantity AND open_at <= now()`
2. 갱신 행이 0개면 `SELECT open_at FROM coupon_event WHERE id = :id`. 행이 없으면 `EventNotFoundException`. `open_at > now()`이면 `NOT_OPEN`, 아니면 `SOLD_OUT`
3. 갱신 행이 1개면 `INSERT INTO coupon(event_id, user_id, issued_at) VALUES (:id, :userId, now())`. `DuplicateKeyException`이면 트랜잭션을 롤백(`status.setRollbackOnly()`)하고 `DUPLICATE`
4. 메트릭은 Task 4와 같은 counter에 `mode=db` 태그를 단다

- [ ] **Step 1: 실패하는 테스트 작성** (`DbIssueService`를 직접 호출. 이벤트는 `EventService.create`로 만든다)
  - `재고 100에 사용자 1000명 동시 요청 시 정확히 100건 발급`: `ISSUED` 100, `select count(*) from coupon where event_id=?` = 100, `issued_quantity` = 100
  - `같은 사용자 10회 동시 요청 시 1건만 발급`: `ISSUED` 1, `DUPLICATE` 9, `issued_quantity` = 1
  - `오픈 전이면 NOT_OPEN`, `재고 소진 시 SOLD_OUT`
  - `없는 이벤트는 EventNotFoundException`
  - `엔드포인트가 200 ISSUED를 반환한다`: `POST /events/{id}/issue-db`, 1건

- [ ] **Step 2: 실행.** `./gradlew :coupon-api:test --tests '*DbIssueTest'` → FAIL.

- [ ] **Step 3: 구현.** HikariCP 기본 풀은 10이다. 동시성 테스트의 스레드 풀은 64로 두고 커넥션 대기를 그대로 받아들인다. baseline이 이 병목을 보여주는 게 목적이다.

- [ ] **Step 4: 실행.** Expected: PASS.

- [ ] **Step 5: 커밋**

```bash
git add . && git commit -m "feat(api): DB baseline 발급 엔드포인트"
```

---

### Task 6: 내 쿠폰 조회

**Files:**
- Modify: `coupon-api/src/main/kotlin/com/coupon/api/event/EventController.kt`
- Test: `coupon-api/src/test/kotlin/com/coupon/api/event/MyCouponTest.kt`

**Interfaces:**
- Consumes: 테이블 `coupon`, `EventService.get`
- Produces: `GET /events/{id}/my-coupon` (헤더 `X-User-Id`) → 쿠폰이 있으면 `200 {"eventId":..,"userId":..,"issuedAt":..}`, 없으면 `404`, 이벤트가 없으면 `404 EVENT_NOT_FOUND`

- [ ] **Step 1: 실패하는 테스트 작성**
  - `DB 발급 후 조회하면 200`: `issue-db`로 발급 → GET → 200, `userId` 일치
  - `발급 이력이 없으면 404`

- [ ] **Step 2: 실행.** `./gradlew :coupon-api:test --tests '*MyCouponTest'` → FAIL.

- [ ] **Step 3: 구현.** `JdbcClient`로 `select ... where event_id=? and user_id=?`를 조회하고 `.optional()`로 받는다.

- [ ] **Step 4: 실행.** Expected: PASS.

- [ ] **Step 5: 커밋**

```bash
git add . && git commit -m "feat(api): 내 쿠폰 조회"
```

---

### Task 7: coupon-consumer (멱등 저장, DLT)

**Files:**
- Create: `coupon-consumer/src/main/kotlin/com/coupon/consumer/{IssuedCouponListener,KafkaErrorConfig}.kt`
- Test: `coupon-consumer/src/test/kotlin/com/coupon/consumer/IssuedCouponListenerTest.kt`

**Interfaces:**
- Consumes: 메시지 포맷과 토픽 이름 (Global Constraints), 테이블 `coupon`
- Produces:
  - `IssuedCouponListener.onMessage(value: String)`: `@KafkaListener(topics = ["coupon.issued"])`. JSON을 파싱해 `INSERT INTO coupon(event_id, user_id, issued_at) VALUES (?, ?, ?) ON CONFLICT (event_id, user_id) DO NOTHING`
  - `KafkaErrorConfig`: `@Bean CommonErrorHandler = DefaultErrorHandler(DeadLetterPublishingRecoverer(kafkaTemplate), FixedBackOff(1000L, 3L))`. Boot가 기본 listener container factory에 자동 적용한다. 기본 DLT 이름은 `coupon.issued.DLT`다

- [ ] **Step 1: 실패하는 테스트 작성** (Kafka + Postgres 컨테이너. test 프로필에서 `spring.flyway.enabled=true`로 스키마를 만든다. `coupon_event` 행은 테스트에서 직접 insert한다)
  - `메시지를 소비하면 coupon에 저장된다`: `KafkaTemplate`으로 1건 발행 → Awaitility(`await().atMost(10, SECONDS)`)로 count = 1 확인 (`org.awaitility:awaitility-kotlin`을 testImplementation에 추가)
  - `같은 메시지를 두 번 소비해도 1건`: 같은 메시지 2회 발행 → 5초 후 count = 1
  - `처리 불가 메시지는 DLT로 간다`: 존재하지 않는 eventId(FK 위반) 메시지 발행 → `coupon.issued.DLT`를 poll해서 15초 안에 1건 수신

- [ ] **Step 2: 실행.** `./gradlew :coupon-consumer:test` → FAIL.

- [ ] **Step 3: 구현.**

- [ ] **Step 4: 실행.** Expected: PASS.

- [ ] **Step 5: 전체 확인.** `./gradlew test` Expected: 모든 모듈 PASS. 그다음 docker-compose 위에서 E2E를 확인한다.

```bash
docker compose up -d
./gradlew :coupon-api:bootRun   # 터미널 1
./gradlew :coupon-consumer:bootRun   # 터미널 2
ID=$(curl -s -XPOST localhost:8080/events -H 'Content-Type: application/json' \
  -d '{"name":"e2e","totalQuantity":10,"openAt":"2026-01-01T00:00:00Z"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')
curl -s -XPOST localhost:8080/events/$ID/issue -H 'X-User-Id: u1'   # {"result":"ISSUED"}
sleep 2; curl -s localhost:8080/events/$ID/my-coupon -H 'X-User-Id: u1'   # 200, userId u1
```

- [ ] **Step 6: 커밋**

```bash
git add . && git commit -m "feat(consumer): Kafka 발급 이벤트 멱등 저장과 DLT"
```
