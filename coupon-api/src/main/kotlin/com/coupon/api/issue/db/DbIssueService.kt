package com.coupon.api.issue.db

import com.coupon.api.event.EventNotFoundException
import com.coupon.api.issue.IssueMetrics
import com.coupon.api.issue.IssueResult
import com.coupon.domain.coupon.Coupon
import com.coupon.domain.coupon.CouponRepository
import com.coupon.domain.event.CouponEventRepository
import java.time.Clock
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/** C baseline: 이벤트 행을 비관적 락으로 잡고 DB만으로 판정한다. A 방식과 성능 비교용. */
@Service
class DbIssueService(
    private val eventRepository: CouponEventRepository,
    private val couponRepository: CouponRepository,
    private val clock: Clock,
    private val metrics: IssueMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Transactional
    fun issue(eventId: Long, userId: String): IssueResult {
        val now = clock.instant()
        val event = eventRepository.findByIdForUpdate(eventId) ?: throw EventNotFoundException(eventId)
        log.debug("[db] row lock acquired: eventId={} userId={} issued={}/{}",
            eventId, userId, event.issuedQuantity, event.totalQuantity)
        val result = when {
            !event.isOpen(now) -> IssueResult.NOT_OPEN
            couponRepository.existsByEventIdAndUserId(eventId, userId) -> IssueResult.DUPLICATE
            !event.hasStock() -> IssueResult.SOLD_OUT
            else -> {
                event.issue()
                couponRepository.save(Coupon(eventId, userId, now))
                IssueResult.ISSUED
            }
        }
        metrics.record("db", result)
        log.debug("[db] issue done: eventId={} userId={} result={}", eventId, userId, result)
        return result
    }
}
