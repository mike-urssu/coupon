package com.coupon.api.issue.redis

import com.coupon.api.event.EventService
import com.coupon.api.issue.IssueMetrics
import com.coupon.api.issue.IssueResult
import com.coupon.api.messaging.IssuedEventPublisher
import com.coupon.domain.message.CouponIssuedMessage
import java.time.Clock
import org.slf4j.LoggerFactory
import org.springframework.dao.DataAccessException
import org.springframework.stereotype.Service

/** A 방식: Redis Lua로 판정하고 DB 저장은 Kafka를 거쳐 consumer에 맡긴다. */
@Service
class RedisIssueService(
    private val eventService: EventService,
    private val stock: StockRedisRepository,
    private val publisher: IssuedEventPublisher,
    private val clock: Clock,
    private val metrics: IssueMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    fun issue(eventId: Long, userId: String): IssueResult {
        val event = eventService.get(eventId)
        val result = if (clock.instant() < event.openAt) IssueResult.NOT_OPEN else decide(eventId, userId)
        metrics.record("redis", result)
        return result
    }

    private fun decide(eventId: Long, userId: String): IssueResult {
        val result = try {
            stock.tryIssue(eventId, userId)
        } catch (e: StockNotLoadedException) {
            log.error("stock missing, failing closed", e)
            return IssueResult.ERROR
        } catch (e: DataAccessException) {
            log.error("redis unavailable, failing closed", e)
            return IssueResult.ERROR
        }
        if (result != IssueResult.ISSUED) return result

        return try {
            publisher.publish(CouponIssuedMessage(eventId, userId, clock.instant()))
            IssueResult.ISSUED
        } catch (e: Exception) {
            log.error("publish failed, rolling back eventId={} userId={}", eventId, userId, e)
            stock.rollback(eventId, userId)
            IssueResult.ERROR
        }
    }
}
