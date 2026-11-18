package com.coupon.api.event

import com.coupon.api.TestHttp
import com.coupon.api.TestcontainersConfiguration
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Import
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@Import(TestcontainersConfiguration::class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MyCouponTest(
    @LocalServerPort port: Int,
    @Autowired val eventService: EventService,
) {
    private val http = TestHttp(port)

    private fun openEvent() = eventService.create("my", 10, Instant.parse("2026-01-01T00:00:00Z")).id

    @Test
    fun `DB 발급 후 조회하면 200`() {
        val eventId = openEvent()
        http.post("/events/$eventId/issue-db", userId = "u1")

        val res = http.get("/events/$eventId/my-coupon", userId = "u1")

        assertEquals(200, res.status)
        assertTrue(res.body.contains("\"userId\":\"u1\""), res.body)
    }

    @Test
    fun `발급 이력이 없으면 404`() {
        assertEquals(404, http.get("/events/${openEvent()}/my-coupon", userId = "u1").status)
    }

    @Test
    fun `없는 이벤트는 404 EVENT_NOT_FOUND`() {
        val res = http.get("/events/999999/my-coupon", userId = "u1")

        assertEquals(404, res.status)
        assertEquals("""{"result":"EVENT_NOT_FOUND"}""", res.body)
    }
}
