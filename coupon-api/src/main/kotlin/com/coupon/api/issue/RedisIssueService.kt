package com.coupon.api.issue

import com.coupon.api.event.EventService
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.dao.DataAccessException
import org.springframework.stereotype.Service
import java.time.Clock

/** A 방식: Redis Lua로 판정하고 Kafka로 비동기 저장을 맡긴다. */
@Service
class RedisIssueService(
    private val eventService: EventService,
    private val stock: StockRedisRepository,
    private val publisher: IssuedEventPublisher,
    private val clock: Clock,
    private val meters: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    fun issue(eventId: Long, userId: String): IssueResult {
        val event = eventService.get(eventId)
        val result = if (clock.instant() < event.openAt) IssueResult.NOT_OPEN else decide(eventId, userId)
        meters.counter("coupon.issue", "result", result.name, "mode", "redis").increment()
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
            publisher.publish(eventId, userId, clock.instant())
            IssueResult.ISSUED
        } catch (e: Exception) {
            log.error("publish failed, rolling back eventId={} userId={}", eventId, userId, e)
            stock.rollback(eventId, userId)
            IssueResult.ERROR
        }
    }
}
