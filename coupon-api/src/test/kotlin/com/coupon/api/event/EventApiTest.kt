package com.coupon.api.event

import com.coupon.api.TestHttp
import com.coupon.api.TestcontainersConfiguration
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Import
import org.springframework.data.redis.core.StringRedisTemplate
import tools.jackson.databind.json.JsonMapper
import kotlin.test.assertEquals
import org.junit.jupiter.api.assertThrows

@Import(TestcontainersConfiguration::class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class EventApiTest(
    @LocalServerPort port: Int,
    @Autowired val redis: StringRedisTemplate,
    @Autowired val eventService: EventService,
) {
    private val http = TestHttp(port)

    @Test
    fun `이벤트를 생성하면 Redis에 재고가 적재된다`() {
        val res = http.post("/events", """{"name":"e","totalQuantity":100,"openAt":"2026-01-01T00:00:00Z"}""")

        assertEquals(201, res.status)
        val id = JsonMapper.builder().build().readTree(res.body)["id"].asLong()
        assertEquals("100", redis.opsForValue().get("coupon:{$id}:stock"))
    }

    @Test
    fun `totalQuantity가 0 이하면 400`() {
        val res = http.post("/events", """{"name":"e","totalQuantity":0,"openAt":"2026-01-01T00:00:00Z"}""")
        assertEquals(400, res.status)
    }

    @Test
    fun `없는 이벤트는 404`() {
        assertThrows<EventNotFoundException> { eventService.get(999_999) }
    }
}
