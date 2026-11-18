package com.coupon.consumer

import java.time.Duration
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.awaitility.kotlin.await
import org.awaitility.kotlin.untilAsserted
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.testcontainers.kafka.KafkaContainer

@Import(TestcontainersConfiguration::class)
@SpringBootTest(properties = ["spring.flyway.enabled=true"])
class IssuedCouponListenerTest(
    @Autowired val kafka: KafkaTemplate<String, String>,
    @Autowired val jdbc: JdbcClient,
    @Autowired val container: KafkaContainer,
) {
    private fun newEvent(total: Int = 10): Long =
        jdbc.sql("INSERT INTO coupon_event(name, total_quantity, open_at) VALUES ('c', ?, now()) RETURNING id")
            .param(total).query(Long::class.java).single()

    private fun message(eventId: Long, userId: String) =
        """{"eventId":$eventId,"userId":"$userId","issuedAt":"2026-11-18T01:00:00Z"}"""

    private fun count(eventId: Long): Int =
        jdbc.sql("select count(*) from coupon where event_id = ?").param(eventId).query(Int::class.java).single()

    private fun count(eventId: Long, userId: String): Int =
        jdbc.sql("select count(*) from coupon where event_id = ? and user_id = ?")
            .params(eventId, userId).query(Int::class.java).single()

    @Test
    fun `메시지를 소비하면 coupon에 저장된다`() {
        val eventId = newEvent()

        kafka.send("coupon.issued", "u1", message(eventId, "u1")).get()

        await.atMost(Duration.ofSeconds(10)) untilAsserted { assertEquals(1, count(eventId)) }
    }

    @Test
    fun `같은 메시지를 두 번 소비해도 1건`() {
        val eventId = newEvent()
        val key = "dup-${UUID.randomUUID()}"

        kafka.send("coupon.issued", key, message(eventId, "dup")).get()
        kafka.send("coupon.issued", key, message(eventId, "dup")).get()
        // 같은 key → 같은 파티션. sentinel이 저장됐으면 앞의 두 메시지도 처리 완료.
        kafka.send("coupon.issued", key, message(eventId, "sentinel")).get()

        await.atMost(Duration.ofSeconds(10)) untilAsserted { assertEquals(1, count(eventId, "sentinel")) }
        assertEquals(1, count(eventId, "dup"))
    }

    @Test
    fun `total_quantity를 넘는 메시지는 저장되지 않는다`() {
        // 발행 타임아웃 후 보상됐지만 실제로는 전달된 메시지가 늦게 도착하는 경우 (리뷰 C1)
        val eventId = newEvent(total = 1)
        val sentinelEvent = newEvent()
        val key = "cap-${UUID.randomUUID()}"

        kafka.send("coupon.issued", key, message(eventId, "late")).get()
        kafka.send("coupon.issued", key, message(eventId, "new")).get()
        kafka.send("coupon.issued", key, message(sentinelEvent, "sentinel")).get()

        await.atMost(Duration.ofSeconds(20)) untilAsserted { assertEquals(1, count(sentinelEvent)) }
        assertEquals(1, count(eventId))
    }

    @Test
    fun `처리 불가 메시지는 DLT로 간다`() {
        val key = "poison-${UUID.randomUUID()}"

        kafka.send("coupon.issued", key, message(999_999, key)).get()

        val record = KafkaConsumer<String, String>(
            mapOf(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to container.bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG to "test-${UUID.randomUUID()}",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            ),
            StringDeserializer(), StringDeserializer(),
        ).use { consumer ->
            consumer.subscribe(listOf("coupon.issued.DLT"))
            val deadline = System.currentTimeMillis() + 15_000
            var found: org.apache.kafka.clients.consumer.ConsumerRecord<String, String>? = null
            while (found == null && System.currentTimeMillis() < deadline) {
                found = consumer.poll(Duration.ofMillis(500)).firstOrNull { it.key() == key }
            }
            found
        }
        assertNotNull(record)
    }
}
