package com.coupon.api.issue.redis

import com.coupon.api.TestHttp
import com.coupon.api.TestcontainersConfiguration
import com.coupon.api.event.EventService
import java.time.Duration
import java.time.Instant
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Import
import org.testcontainers.kafka.KafkaContainer

@Import(TestcontainersConfiguration::class)
@AutoConfigureMetrics
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RedisIssueApiTest(
    @LocalServerPort port: Int,
    @Autowired val eventService: EventService,
    @Autowired val kafka: KafkaContainer,
) {
    private val http = TestHttp(port)

    private fun openEvent(stock: Int = 100) = eventService.create("e", stock, Instant.parse("2026-01-01T00:00:00Z")).id
    private fun issue(eventId: Long, userId: String?) = http.post("/events/$eventId/issue", userId = userId)

    @Test
    fun `발급 성공 시 200 ISSUED이고 Kafka에 메시지가 발행된다`() {
        val eventId = openEvent()
        val userId = "u-${UUID.randomUUID()}"

        val res = issue(eventId, userId)

        assertEquals(200, res.status)
        assertEquals("""{"result":"ISSUED"}""", res.body)
        val record = KafkaConsumer<String, String>(
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "test-${UUID.randomUUID()}",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            ),
            StringDeserializer(), StringDeserializer(),
        ).use { consumer ->
            consumer.subscribe(listOf("coupon.issued"))
            val deadline = System.currentTimeMillis() + 10_000
            var found: org.apache.kafka.clients.consumer.ConsumerRecord<String, String>? = null
            while (found == null && System.currentTimeMillis() < deadline) {
                found = consumer.poll(Duration.ofMillis(500)).firstOrNull { it.key() == userId }
            }
            found
        }
        assertNotNull(record)
        assertTrue(record.value().contains("\"eventId\":$eventId"), record.value())
    }

    @Test
    fun `두 번째 요청은 409 DUPLICATE`() {
        val eventId = openEvent()
        issue(eventId, "u1")

        val res = issue(eventId, "u1")

        assertEquals(409, res.status)
        assertEquals("""{"result":"DUPLICATE"}""", res.body)
    }

    @Test
    fun `재고 소진 시 409 SOLD_OUT`() {
        val eventId = openEvent(stock = 1)
        issue(eventId, "u1")

        val res = issue(eventId, "u2")

        assertEquals(409, res.status)
        assertEquals("""{"result":"SOLD_OUT"}""", res.body)
    }

    @Test
    fun `오픈 전이면 400 NOT_OPEN`() {
        val eventId = eventService.create("e", 10, Instant.now().plusSeconds(3600)).id

        val res = issue(eventId, "u1")

        assertEquals(400, res.status)
        assertEquals("""{"result":"NOT_OPEN"}""", res.body)
    }

    @Test
    fun `없는 이벤트는 404 EVENT_NOT_FOUND`() {
        val res = issue(999_999, "u1")

        assertEquals(404, res.status)
        assertEquals("""{"result":"EVENT_NOT_FOUND"}""", res.body)
    }

    @Test
    fun `X-User-Id가 없거나 공백이면 400`() {
        val eventId = openEvent()

        assertEquals(400, issue(eventId, null).status)
        assertEquals(400, issue(eventId, "  ").status)
    }

    @Test
    fun `메트릭이 결과별로 집계된다`() {
        issue(openEvent(), "u1")

        val body = http.get("/actuator/prometheus").body

        val issued = body.lines().firstOrNull { it.startsWith("coupon_issue_total{") && "result=\"ISSUED\"" in it }
        assertTrue(issued != null && "mode=\"redis\"" in issued, body.take(500))
        // Grafana에서 서비스별로 나눠 보기 위한 공통 태그
        assertTrue("application=\"coupon-api\"" in issued, issued)
        // p99 지연 계산용 histogram (histogram_quantile)
        assertTrue(body.contains("http_server_requests_seconds_bucket{"), "histogram 없음")
    }
}
