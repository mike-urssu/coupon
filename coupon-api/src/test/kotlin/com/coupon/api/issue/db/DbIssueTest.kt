package com.coupon.api.issue.db

import com.coupon.api.TestHttp
import com.coupon.api.TestcontainersConfiguration
import com.coupon.api.event.EventNotFoundException
import com.coupon.api.event.EventService
import com.coupon.api.issue.IssueResult
import java.time.Instant
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import kotlin.test.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient

@Import(TestcontainersConfiguration::class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DbIssueTest(
    @LocalServerPort port: Int,
    @Autowired val service: DbIssueService,
    @Autowired val eventService: EventService,
    @Autowired val jdbc: JdbcClient,
) {
    private val http = TestHttp(port)

    private fun openEvent(stock: Int) = eventService.create("db", stock, Instant.parse("2026-01-01T00:00:00Z")).id

    private fun concurrently(userIds: List<String>, eventId: Long): Map<IssueResult, Int> {
        val pool = Executors.newFixedThreadPool(64)
        try {
            return pool.invokeAll(userIds.map { u -> Callable { service.issue(eventId, u) } })
                .map { it.get() }.groupingBy { it }.eachCount()
        } finally {
            pool.shutdown()
        }
    }

    private fun couponCount(eventId: Long) =
        jdbc.sql("select count(*) from coupon where event_id = ?").param(eventId).query(Int::class.java).single()

    private fun issuedQuantity(eventId: Long) =
        jdbc.sql("select issued_quantity from coupon_event where id = ?").param(eventId).query(Int::class.java).single()

    @Test
    fun `재고 100에 사용자 1000명 동시 요청 시 정확히 100건 발급`() {
        val eventId = openEvent(100)

        val counts = concurrently((0 until 1000).map { "u$it" }, eventId)

        assertEquals(100, counts[IssueResult.ISSUED])
        assertEquals(100, couponCount(eventId))
        assertEquals(100, issuedQuantity(eventId))
    }

    @Test
    fun `같은 사용자 10회 동시 요청 시 1건만 발급`() {
        val eventId = openEvent(100)

        val counts = concurrently(List(10) { "same" }, eventId)

        assertEquals(1, counts[IssueResult.ISSUED])
        assertEquals(9, counts[IssueResult.DUPLICATE])
        assertEquals(1, issuedQuantity(eventId))
    }

    @Test
    fun `오픈 전이면 NOT_OPEN`() {
        val eventId = eventService.create("db", 10, Instant.now().plusSeconds(3600)).id
        assertEquals(IssueResult.NOT_OPEN, service.issue(eventId, "u1"))
    }

    @Test
    fun `재고 소진 시 SOLD_OUT`() {
        val eventId = openEvent(1)
        service.issue(eventId, "u1")
        assertEquals(IssueResult.SOLD_OUT, service.issue(eventId, "u2"))
    }

    @Test
    fun `재고 소진 후 기존 발급자는 DUPLICATE`() {
        val eventId = openEvent(1)
        service.issue(eventId, "u1")
        assertEquals(IssueResult.DUPLICATE, service.issue(eventId, "u1"))
    }

    @Test
    fun `없는 이벤트는 EventNotFoundException`() {
        assertThrows<EventNotFoundException> { service.issue(999_999, "u1") }
    }

    @Test
    fun `엔드포인트가 200 ISSUED를 반환한다`() {
        val res = http.post("/events/${openEvent(1)}/issue-db", userId = "u1")

        assertEquals(200, res.status)
        assertEquals("""{"result":"ISSUED"}""", res.body)
    }
}
