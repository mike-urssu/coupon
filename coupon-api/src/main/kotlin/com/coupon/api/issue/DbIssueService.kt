package com.coupon.api.issue

import com.coupon.api.event.EventNotFoundException
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.dao.DuplicateKeyException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Service
import org.springframework.transaction.support.TransactionTemplate
import java.time.Instant

/** C baseline: DB 조건부 UPDATE만으로 판정한다. A 방식과 성능을 비교하기 위한 용도. */
@Service
class DbIssueService(
    private val jdbc: JdbcClient,
    private val tx: TransactionTemplate,
    private val meters: MeterRegistry,
) {
    fun issue(eventId: Long, userId: String): IssueResult {
        val result = tx.execute { status ->
            val updated = jdbc.sql(
                """
                UPDATE coupon_event SET issued_quantity = issued_quantity + 1
                 WHERE id = ? AND issued_quantity < total_quantity AND open_at <= now()
                """
            ).params(eventId).update()
            if (updated == 0) return@execute whyNotIssued(eventId)
            try {
                jdbc.sql("INSERT INTO coupon(event_id, user_id, issued_at) VALUES (?, ?, now())")
                    .params(eventId, userId).update()
                IssueResult.ISSUED
            } catch (e: DuplicateKeyException) {
                status.setRollbackOnly()
                IssueResult.DUPLICATE
            }
        }!!
        meters.counter("coupon.issue", "result", result.name, "mode", "db").increment()
        return result
    }

    private fun whyNotIssued(eventId: Long): IssueResult {
        val openAt = jdbc.sql("SELECT open_at FROM coupon_event WHERE id = ?").param(eventId)
            .query { rs, _ -> rs.getTimestamp("open_at").toInstant() }
            .optional().orElseThrow { EventNotFoundException(eventId) }
        return if (openAt > Instant.now()) IssueResult.NOT_OPEN else IssueResult.SOLD_OUT
    }
}
