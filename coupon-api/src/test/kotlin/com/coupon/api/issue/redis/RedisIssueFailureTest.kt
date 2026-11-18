package com.coupon.api.issue.redis

import com.coupon.api.TestHttp
import com.coupon.api.TestcontainersConfiguration
import com.coupon.api.event.EventService
import com.coupon.api.messaging.IssuedEventPublisher
import com.coupon.domain.message.CouponIssuedMessage
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import org.apache.kafka.common.KafkaException
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Import
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.test.context.bean.override.mockito.MockitoBean

@Import(TestcontainersConfiguration::class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RedisIssueFailureTest(
    @LocalServerPort port: Int,
    @Autowired val eventService: EventService,
    @Autowired val redis: StringRedisTemplate,
) {
    @MockitoBean
    lateinit var publisher: IssuedEventPublisher

    private val http = TestHttp(port)

    @Test
    fun `발행 실패 시 재고와 Set 복구`() {
        Mockito.doThrow(KafkaException("down")).`when`(publisher)
            .publish(any(CouponIssuedMessage::class.java) ?: CouponIssuedMessage(0, "", Instant.EPOCH))
        val eventId = eventService.create("e", 5, Instant.parse("2026-01-01T00:00:00Z")).id

        val res = http.post("/events/$eventId/issue", userId = "u1")

        assertEquals(503, res.status)
        assertEquals("""{"result":"ERROR"}""", res.body)
        assertEquals("5", redis.opsForValue().get(RedisKeys.stock(eventId)))
        assertFalse(redis.opsForSet().isMember(RedisKeys.issued(eventId), "u1")!!)
    }

    @Test
    fun `stock 키가 없으면 503`() {
        val eventId = eventService.create("e", 5, Instant.parse("2026-01-01T00:00:00Z")).id
        redis.delete(RedisKeys.stock(eventId))

        val res = http.post("/events/$eventId/issue", userId = "u1")

        assertEquals(503, res.status)
    }
}
